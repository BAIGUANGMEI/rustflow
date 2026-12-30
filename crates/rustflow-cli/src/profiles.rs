//! Local multi-environment CLI profiles persisted at `RUSTFLOW_PROFILES_PATH`
//! or `~/.rustflow/profiles.json`.

use std::collections::BTreeMap;
use std::path::PathBuf;

use rustflow_core::{Result, RustflowError};
use serde::{Deserialize, Serialize};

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

pub(crate) fn load_profiles() -> ProfilesFile {
    let path = profiles_path();
    let Ok(raw) = std::fs::read_to_string(&path) else {
        return ProfilesFile::default();
    };
    serde_json::from_str(&raw).unwrap_or_default()
}

pub(crate) fn save_profiles(file: &ProfilesFile) -> Result<()> {
    let path = profiles_path();
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent).map_err(|err| {
            RustflowError::Config(format!(
                "failed to create profiles dir {}: {err}",
                parent.display()
            ))
        })?;
    }
    let encoded = serde_json::to_string_pretty(file)
        .map_err(|err| RustflowError::Serialization(err.to_string()))?;
    std::fs::write(&path, encoded).map_err(|err| {
        RustflowError::Config(format!(
            "failed to write profiles file {}: {err}",
            path.display()
        ))
    })
}

pub(crate) fn active_profile() -> Option<CliProfile> {
    let file = load_profiles();
    let name = file.active?;
    file.profiles.get(&name).cloned()
}
