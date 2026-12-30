//! Optional AES-256-GCM at-rest encryption for secret variables powered by `ring`.

use std::fmt;

use ring::aead::{AES_256_GCM, Aad, LessSafeKey, Nonce, UnboundKey};
use ring::digest::{SHA256, digest};
use ring::rand::{SecureRandom, SystemRandom};
use rustflow_core::{Result, RustflowError};
use serde_json::{Value, json};

const ENCRYPTED_MARKER: &str = "__rustflow_encrypted";
const ENCRYPTED_VERSION: &str = "v1";
const NONCE_LEN: usize = 12;

/// Encrypts and decrypts secret JSON values using AES-256-GCM.
#[derive(Clone)]
pub struct SecretCipher {
    key_bytes: Option<[u8; 32]>,
    rng: SystemRandom,
}

impl fmt::Debug for SecretCipher {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SecretCipher")
            .field("enabled", &self.key_bytes.is_some())
            .finish()
    }
}

impl SecretCipher {
    /// Creates a cipher derived from an optional `secret_key` via SHA-256.
    #[must_use]
    pub fn from_optional_key(secret_key: Option<&str>) -> Self {
        let key_bytes = secret_key
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|raw| {
                let hashed = digest(&SHA256, raw.as_bytes());
                let mut out = [0u8; 32];
                out.copy_from_slice(hashed.as_ref());
                out
            });
        Self {
            key_bytes,
            rng: SystemRandom::new(),
        }
    }

    /// Returns `true` when encryption at rest is enabled.
    #[must_use]
    pub fn is_enabled(&self) -> bool {
        self.key_bytes.is_some()
    }

    /// Encrypts `value` into an envelope when enabled; otherwise returns `value` unchanged.
    pub fn encrypt_json(&self, value: &Value) -> Result<Value> {
        let Some(key_bytes) = self.key_bytes else {
            return Ok(value.clone());
        };
        let plaintext = serde_json::to_vec(value)
            .map_err(|err| RustflowError::Serialization(err.to_string()))?;

        let mut nonce_bytes = [0u8; NONCE_LEN];
        self.rng
            .fill(&mut nonce_bytes)
            .map_err(|_| RustflowError::Internal("failed to generate random nonce".to_string()))?;

        let unbound = UnboundKey::new(&AES_256_GCM, &key_bytes).map_err(|_| {
            RustflowError::Internal("failed to initialize AES-256-GCM key".to_string())
        })?;
        let key = LessSafeKey::new(unbound);

        let mut in_out = plaintext;
        key.seal_in_place_append_tag(
            Nonce::assume_unique_for_key(nonce_bytes),
            Aad::empty(),
            &mut in_out,
        )
        .map_err(|_| RustflowError::Internal("failed to encrypt secret variable".to_string()))?;

        Ok(json!({
            ENCRYPTED_MARKER: ENCRYPTED_VERSION,
            "nonce": hex_encode(&nonce_bytes),
            "ciphertext": hex_encode(&in_out),
        }))
    }

    /// Decrypts an encrypted envelope; passes through plaintext JSON rows unchanged.
    pub fn decrypt_json(&self, stored: &Value) -> Result<Value> {
        let Some(obj) = stored.as_object() else {
            return Ok(stored.clone());
        };
        if obj.get(ENCRYPTED_MARKER).and_then(Value::as_str) != Some(ENCRYPTED_VERSION) {
            return Ok(stored.clone());
        }

        let Some(key_bytes) = self.key_bytes else {
            return Err(RustflowError::Config(
                "secret variable is encrypted at rest; configure `server.secret_key` to decrypt"
                    .to_string(),
            ));
        };

        let nonce_hex = obj
            .get("nonce")
            .and_then(Value::as_str)
            .ok_or_else(|| RustflowError::Internal("encrypted secret missing nonce".to_string()))?;
        let ct_hex = obj
            .get("ciphertext")
            .and_then(Value::as_str)
            .ok_or_else(|| {
                RustflowError::Internal("encrypted secret missing ciphertext".to_string())
            })?;

        let nonce_vec = hex_decode(nonce_hex)?;
        let nonce_bytes: [u8; NONCE_LEN] = nonce_vec.try_into().map_err(|_| {
            RustflowError::Internal("invalid encrypted secret nonce length".to_string())
        })?;
        let mut ct_bytes = hex_decode(ct_hex)?;

        let unbound = UnboundKey::new(&AES_256_GCM, &key_bytes).map_err(|_| {
            RustflowError::Internal("failed to initialize AES-256-GCM key".to_string())
        })?;
        let key = LessSafeKey::new(unbound);

        let plaintext = key
            .open_in_place(
                Nonce::assume_unique_for_key(nonce_bytes),
                Aad::empty(),
                &mut ct_bytes,
            )
            .map_err(|_| {
                RustflowError::Internal(
                    "failed to decrypt secret variable (wrong secret_key or corrupted data)"
                        .to_string(),
                )
            })?;

        serde_json::from_slice(plaintext).map_err(|err| {
            RustflowError::Serialization(format!("decrypted secret is invalid JSON: {err}"))
        })
    }
}

fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut s = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        s.push(HEX[(b >> 4) as usize] as char);
        s.push(HEX[(b & 0x0f) as usize] as char);
    }
    s
}

fn hex_decode(input: &str) -> Result<Vec<u8>> {
    if !input.len().is_multiple_of(2) {
        return Err(RustflowError::Internal("invalid hex length".to_string()));
    }
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len() / 2);
    let mut i = 0;
    while i < bytes.len() {
        let hi = nibble(bytes[i])?;
        let lo = nibble(bytes[i + 1])?;
        out.push((hi << 4) | lo);
        i += 2;
    }
    Ok(out)
}

fn nibble(b: u8) -> Result<u8> {
    match b {
        b'0'..=b'9' => Ok(b - b'0'),
        b'a'..=b'f' => Ok(b - b'a' + 10),
        b'A'..=b'F' => Ok(b - b'A' + 10),
        _ => Err(RustflowError::Internal("invalid hex character".to_string())),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_encryption_uses_unique_nonces_and_rejects_wrong_key() {
        let cipher = SecretCipher::from_optional_key(Some("my-master-secret"));
        let secret = json!({ "token": "abc-123", "retries": 3 });

        let enc1 = cipher.encrypt_json(&secret).expect("encrypt 1");
        let enc2 = cipher.encrypt_json(&secret).expect("encrypt 2");
        assert_eq!(enc1[ENCRYPTED_MARKER], ENCRYPTED_VERSION);
        assert_ne!(enc1["nonce"], enc2["nonce"]);
        assert_ne!(enc1["ciphertext"], enc2["ciphertext"]);

        assert_eq!(cipher.decrypt_json(&enc1).expect("decrypt 1"), secret);
        assert_eq!(cipher.decrypt_json(&enc2).expect("decrypt 2"), secret);

        let wrong = SecretCipher::from_optional_key(Some("different-secret"));
        assert!(wrong.decrypt_json(&enc1).is_err());

        let disabled = SecretCipher::from_optional_key(None);
        assert!(disabled.decrypt_json(&enc1).is_err());
        assert_eq!(disabled.encrypt_json(&secret).expect("passthrough"), secret);
        assert_eq!(disabled.decrypt_json(&secret).expect("plaintext"), secret);
    }
}
