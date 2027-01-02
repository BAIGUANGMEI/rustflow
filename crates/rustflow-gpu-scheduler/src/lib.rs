//! Deterministic, single-host placement for exclusive NVIDIA devices.
//! This crate is pure and can run on a server without a GPU or CUDA libraries.
use rustflow_core::{
    Result,
    gpu::{GpuDevice, GpuRequest, validate_inventory},
};
use serde::Serialize;
use std::cmp::Reverse;
use std::collections::HashSet;

#[derive(Debug, Default, Serialize, PartialEq, Eq)]
pub struct Placement {
    /// Empty when the whole request cannot be fulfilled.
    pub selected: Vec<String>,
    pub eligible: usize,
    pub leased: usize,
    pub insufficient_capacity: usize,
    pub insufficient_free: usize,
    pub model_mismatch: usize,
}

/// Prefer the smallest adequate cards, then the most free memory, then
/// physical identity. Low utilization is never evidence of a free lease.
pub fn plan(
    devices: &[GpuDevice],
    held: &HashSet<String>,
    request: &GpuRequest,
) -> Result<Placement> {
    validate_inventory(devices)?;
    request.validate()?;
    let mut candidates = Vec::new();
    let mut plan = Placement::default();
    for d in devices {
        if held.contains(&d.uuid) {
            plan.leased += 1;
        } else if request
            .model
            .as_ref()
            .is_some_and(|model| !model.eq_ignore_ascii_case(&d.name))
        {
            plan.model_mismatch += 1;
        } else if (d.total_bytes >> 20) < request.min_memory_mib {
            plan.insufficient_capacity += 1;
        } else if (d.free_bytes >> 20) < request.min_free_mib {
            plan.insufficient_free += 1;
        } else {
            candidates.push(d);
        }
    }
    plan.eligible = candidates.len();
    if plan.eligible >= request.count as usize {
        candidates.sort_unstable_by_key(|d| (d.total_bytes, Reverse(d.free_bytes), &d.uuid));
        plan.selected = candidates
            .iter()
            .take(request.count as usize)
            .map(|d| d.uuid.clone())
            .collect();
    }
    Ok(plan)
}

#[cfg(test)]
mod tests {
    use super::*;
    fn device(n: u8, total: u64, free: u64) -> GpuDevice {
        GpuDevice {
            uuid: format!("GPU-10000000-0000-4000-8000-{n:012}"),
            name: "Sample".into(),
            total_bytes: total << 20,
            free_bytes: free << 20,
            utilization_pct: Some(0),
            temperature_c: None,
            power_mw: None,
        }
    }
    fn request() -> GpuRequest {
        GpuRequest {
            count: 1,
            model: None,
            min_memory_mib: 8,
            min_free_mib: 6,
        }
    }
    #[test]
    fn tight_fit_then_headroom_then_identity() {
        let mut devices = [
            device(1, 80, 79),
            device(2, 24, 8),
            device(4, 24, 15),
            device(3, 24, 15),
        ];
        let a = plan(&devices, &HashSet::new(), &request()).unwrap();
        assert_eq!(a.selected, [devices[3].uuid.clone()]);
        devices.reverse();
        assert_eq!(a, plan(&devices, &HashSet::new(), &request()).unwrap());
    }
    #[test]
    fn rejected_devices_are_counted_once_and_no_partial_gang_is_returned() {
        let mut devices = [
            device(1, 80, 79),
            device(2, 7, 7),
            device(3, 8, 5),
            device(4, 8, 6),
            device(5, 16, 8),
        ];
        devices[4].name = "other".into();
        let held = HashSet::from([devices[0].uuid.clone()]);
        let mut req = request();
        req.count = 2;
        req.model = Some("sample".into());
        assert_eq!(
            plan(&devices, &held, &req).unwrap(),
            Placement {
                selected: vec![],
                eligible: 1,
                leased: 1,
                insufficient_capacity: 1,
                insufficient_free: 1,
                model_mismatch: 1
            }
        );
        req.count = 1;
        devices[3].free_bytes -= 1;
        assert!(plan(&devices, &held, &req).unwrap().selected.is_empty());
        req.model = Some(" ".into());
        assert!(plan(&devices, &held, &req).is_err());
    }
}
