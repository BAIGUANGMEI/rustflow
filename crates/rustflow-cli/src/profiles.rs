//! Local multi-environment CLI profiles persisted at `RUSTFLOW_PROFILES_PATH`
//! or `~/.rustflow/profiles.json`.

use std::collections::BTreeMap;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};

use rustflow_core::{Result, RustflowError};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct CliProfile {
    pub(crate) api_url: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) api_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) workspace: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ProfilesFile {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) active: Option<String>,
    #[serde(default)]
    pub(crate) profiles: BTreeMap<String, CliProfile>,
}

impl ProfilesFile {
    /// Serializes profiles for CLI display with all `api_key` values masked.
    pub(crate) fn redacted_json(&self) -> Value {
        let mut profiles_map = serde_json::Map::new();
        for (name, p) in &self.profiles {
            let mut obj = serde_json::Map::new();
            obj.insert("api_url".to_string(), json!(p.api_url));
            if let Some(ref key) = p.api_key
                && !key.trim().is_empty()
            {
                obj.insert("api_key".to_string(), json!("********"));
            }
            if let Some(ref ws) = p.workspace {
                obj.insert("workspace".to_string(), json!(ws));
            }
            profiles_map.insert(name.clone(), Value::Object(obj));
        }
        let mut root = serde_json::Map::new();
        if let Some(ref active) = self.active {
            root.insert("active".to_string(), json!(active));
        }
        root.insert("profiles".to_string(), Value::Object(profiles_map));
        Value::Object(root)
    }
}

pub(crate) fn profiles_path() -> PathBuf {
    if let Ok(custom) = std::env::var("RUSTFLOW_PROFILES_PATH")
        && !custom.trim().is_empty()
    {
        return PathBuf::from(custom);
    }
    let home = std::env::var_os("USERPROFILE")
        .or_else(|| std::env::var_os("HOME"))
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("."));
    home.join(".rustflow").join("profiles.json")
}

pub(crate) fn load_profiles_from(path: &Path) -> Result<ProfilesFile> {
    let raw = match std::fs::read_to_string(path) {
        Ok(content) => content,
        Err(err) if err.kind() == ErrorKind::NotFound => return Ok(ProfilesFile::default()),
        Err(err) => {
            return Err(RustflowError::Config(format!(
                "failed to read profiles file {}: {err}",
                path.display()
            )));
        }
    };
    serde_json::from_str(&raw).map_err(|err| {
        RustflowError::Config(format!(
            "corrupted profiles file {}: {err}",
            path.display()
        ))
    })
}

pub(crate) fn load_profiles() -> Result<ProfilesFile> {
    load_profiles_from(&profiles_path())
}

pub(crate) fn save_profiles_to(path: &Path, file: &ProfilesFile) -> Result<()> {
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    std::fs::create_dir_all(parent).map_err(|err| {
        RustflowError::Config(format!(
            "failed to create profiles dir {}: {err}",
            parent.display()
        ))
    })?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(parent, std::fs::Permissions::from_mode(0o700));
    }

    let encoded = serde_json::to_string_pretty(file)
        .map_err(|err| RustflowError::Serialization(err.to_string()))?;

    let tmp_path = parent.join(format!(
        ".profiles.{}.tmp",
        std::process::id()
    ));
    {
        use std::io::Write;
        let mut opts = std::fs::OpenOptions::new();
        opts.write(true).create(true).truncate(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        let mut f = opts.open(&tmp_path).map_err(|err| {
            RustflowError::Config(format!(
                "failed to create temp profiles file {}: {err}",
                tmp_path.display()
            ))
        })?;
        f.write_all(encoded.as_bytes()).map_err(|err| {
            let _ = std::fs::remove_file(&tmp_path);
            RustflowError::Config(format!(
                "failed to write temp profiles file {}: {err}",
                tmp_path.display()
            ))
        })?;
        f.sync_all().map_err(|err| {
            let _ = std::fs::remove_file(&tmp_path);
            RustflowError::Config(format!(
                "failed to sync temp profiles file {}: {err}",
                tmp_path.display()
            ))
        })?;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(&tmp_path, std::fs::Permissions::from_mode(0o600));
    }
    std::fs::rename(&tmp_path, path).map_err(|err| {
        let _ = std::fs::remove_file(&tmp_path);
        RustflowError::Config(format!(
            "failed to replace profiles file {}: {err}",
            path.display()
        ))
    })
}

pub(crate) fn save_profiles(file: &ProfilesFile) -> Result<()> {
    save_profiles_to(&profiles_path(), file)
}

pub(crate) fn active_profile() -> Option<CliProfile> {
    let file = load_profiles().ok()?;
    let name = file.active?;
    file.profiles.get(&name).cloned()
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[test]
    fn profiles_redacts_api_keys_and_rejects_corrupt_json() {
        let dir = TempDir::new().expect("temp dir");
        let path = dir.path().join("profiles.json");

        let mut file = ProfilesFile {
            active: Some("prod".to_string()),
            profiles: BTreeMap::new(),
        };
        file.profiles.insert(
            "prod".to_string(),
            CliProfile {
                api_url: "https://example.com".to_string(),
                api_key: Some("rf_super_secret_1234".to_string()),
                workspace: Some("prod".to_string()),
            },
        );
        save_profiles_to(&path, &file).expect("save profiles");

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600);
        }

        let redacted = file.redacted_json().to_string();
        assert!(!redacted.contains("rf_super_secret_1234"), "{redacted}");
        assert!(redacted.contains("********"), "{redacted}");

        let loaded = load_profiles_from(&path).expect("load saved");
        assert_eq!(loaded, file);

        std::fs::write(&path, "{not valid json").expect("corrupt file");
        assert!(matches!(
            load_profiles_from(&path),
            Err(RustflowError::Config(_))
        ));
    }
}
