//! Hardware inventory shared between the worker and control plane.
use crate::{Result, RustflowError};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;

/// An instantaneous observation. Explicit leases determine ownership.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct GpuDevice {
    pub uuid: String,
    pub name: String,
    pub total_bytes: u64,
    pub free_bytes: u64,
    pub utilization_pct: Option<u32>,
    pub temperature_c: Option<u32>,
    pub power_mw: Option<u32>,
}

/// Never accept ordinals, partial IDs or lists as a physical device identity.
pub fn valid_gpu_id(id: &str) -> bool {
    id.strip_prefix("GPU-").is_some_and(|s| {
        s.len() == 36 && uuid::Uuid::parse_str(s).is_ok_and(|u| !u.is_nil() && u.to_string() == s)
    })
}

pub fn validate_inventory(devices: &[GpuDevice]) -> Result<()> {
    let mut ids = HashSet::new();
    if devices.len() > 128
        || devices.iter().any(|d| {
            !valid_gpu_id(&d.uuid)
                || !ids.insert(&d.uuid)
                || d.name.trim().is_empty()
                || d.name.len() > 128
                || d.name.chars().any(char::is_control)
                || d.total_bytes == 0
                || d.free_bytes > d.total_bytes
                || d.utilization_pct.is_some_and(|p| p > 100)
        })
    {
        return Err(RustflowError::InvalidInput(
            "invalid or duplicate GPU inventory entry".into(),
        ));
    }
    Ok(())
}

/// An all-or-nothing request for whole devices on a single worker.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GpuRequest {
    pub count: u32,
    #[serde(default)]
    pub min_memory_mib: u64,
    #[serde(default)]
    pub min_free_mib: u64,
    #[serde(default)]
    pub model: Option<String>,
}

impl GpuRequest {
    pub fn from_template(template: &serde_json::Value) -> Result<Option<Self>> {
        let Some(value) = template.get("gpu") else {
            return Ok(None);
        };
        let request: Self = serde_json::from_value(value.clone())
            .map_err(|err| RustflowError::InvalidInput(format!("invalid GPU request: {err}")))?;
        request.validate()?;
        Ok(Some(request))
    }
    pub fn validate(&self) -> Result<()> {
        if self.model.as_ref().is_some_and(|m| {
            m.trim().is_empty() || m != m.trim() || m.len() > 128 || m.chars().any(char::is_control)
        }) {
            return Err(RustflowError::InvalidInput(
                "gpu.model must be a nonempty device name without surrounding whitespace".into(),
            ));
        }
        if !(1..=128).contains(&self.count) {
            return Err(RustflowError::InvalidInput(
                "gpu.count must be between 1 and 128".into(),
            ));
        }
        Ok(())
    }
}

/// Stamped by the control plane on receipt of a session-bound report.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GpuSnapshot {
    pub sampled_at: chrono::DateTime<chrono::Utc>,
    pub devices: Vec<GpuDevice>,
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn only_unique_whole_devices_and_consistent_readings() {
        let mut d = GpuDevice {
            uuid: "GPU-21111111-1111-4111-8111-111111111111".into(),
            name: "test".into(),
            total_bytes: 20,
            free_bytes: 10,
            utilization_pct: None,
            temperature_c: None,
            power_mw: None,
        };
        assert!(validate_inventory(&[]).is_ok());
        assert!(validate_inventory(std::slice::from_ref(&d)).is_ok());
        assert!(validate_inventory(&[d.clone(), d.clone()]).is_err());
        d.free_bytes = 21;
        assert!(validate_inventory(std::slice::from_ref(&d)).is_err());
        for s in ["", "0", "GPU-211111", "MIG-device", "GPU-0,1", "all"] {
            assert!(!valid_gpu_id(s));
        }
    }
}
