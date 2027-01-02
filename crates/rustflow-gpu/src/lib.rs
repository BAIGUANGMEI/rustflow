//! Native, read-only NVIDIA device discovery. No driver is linked at build time.
use rustflow_core::{Result, RustflowError, gpu::GpuDevice};

/// Return full devices only. Never invent measurements when a metric is unavailable.
#[cfg(any(target_os = "linux", windows))]
pub fn discover() -> Result<Vec<GpuDevice>> {
    use nvml_wrapper::{Nvml, enum_wrappers::device::TemperatureSensor, error::NvmlError};
    let fail = |e: NvmlError| RustflowError::Internal(format!("NVML discovery failed: {e}"));
    #[cfg(windows)]
    let nvml = {
        let root = std::env::var_os("SystemRoot")
            .ok_or_else(|| RustflowError::Config("missing SystemRoot".into()))?;
        let path = std::path::Path::new(&root)
            .join("System32")
            .join("nvml.dll");
        if !path.is_absolute() {
            return Err(RustflowError::Config("invalid SystemRoot".into()));
        }
        Nvml::builder()
            .lib_path(path.as_os_str())
            .init()
            .map_err(fail)?
    };
    #[cfg(target_os = "linux")]
    let nvml = Nvml::init().map_err(fail)?;
    let mut devices = Vec::new();
    for index in 0..nvml.device_count().map_err(fail)? {
        let dev = nvml.device_by_index(index).map_err(fail)?;
        match dev.mig_mode() {
            Ok(m) if m.current != 0 || m.pending != 0 => continue,
            Ok(_) | Err(NvmlError::NotSupported) => {}
            Err(e) => return Err(fail(e)),
        }
        let memory = dev.memory_info().map_err(fail)?;
        devices.push(GpuDevice {
            uuid: dev.uuid().map_err(fail)?,
            name: dev.name().map_err(fail)?,
            total_bytes: memory.total,
            free_bytes: memory.free,
            utilization_pct: dev.utilization_rates().ok().map(|r| r.gpu),
            temperature_c: dev.temperature(TemperatureSensor::Gpu).ok(),
            power_mw: dev.power_usage().ok(),
        });
    }
    rustflow_core::gpu::validate_inventory(&devices)?;
    Ok(devices)
}

#[cfg(not(any(target_os = "linux", windows)))]
pub fn discover() -> Result<Vec<GpuDevice>> {
    Err(RustflowError::Config(
        "native NVML discovery requires Linux or Windows".into(),
    ))
}

#[cfg(test)]
mod tests {
    #[test]
    #[ignore = "requires a full NVIDIA GPU and an installed driver"]
    fn native_inventory() {
        let devices = super::discover().expect("NVML query");
        assert!(!devices.is_empty());
        for d in devices {
            println!("{} ({} MiB)", d.name, d.total_bytes >> 20);
        }
    }
}
