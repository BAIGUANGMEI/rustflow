//! Bounded workbench summaries share a half-open creation window with history pages.
use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use rustflow_core::{Result, RustflowError};
use serde::Serialize;

const BINS: i64 = 12;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct HistoryScope {
    pub search: Option<String>,
    pub created_from: Option<DateTime<Utc>>,
    pub created_before: Option<DateTime<Utc>>,
}

#[derive(Debug, Serialize)]
pub struct RunActivity {
    pub created_from: DateTime<Utc>,
    pub created_before: DateTime<Utc>,
    pub bucket_us: i64,
    pub buckets: Vec<BTreeMap<String, i64>>,
}

impl RunActivity {
    pub(crate) fn new(from: DateTime<Utc>, before: DateTime<Utc>) -> Result<Self> {
        let span = before.timestamp_micros() - from.timestamp_micros();
        if span <= 0 {
            return Err(RustflowError::InvalidInput(
                "invalid creation window".into(),
            ));
        }
        Ok(Self {
            created_from: from,
            created_before: before,
            bucket_us: (span + BINS - 1) / BINS,
            buckets: vec![BTreeMap::new(); BINS as usize],
        })
    }

    pub(crate) fn fill(mut self, rows: Vec<(i64, String, i64)>) -> Result<Self> {
        for (bin, state, count) in rows {
            let counts = self.buckets.get_mut(bin as usize).ok_or_else(|| {
                RustflowError::Database("run bucket outside requested window".into())
            })?;
            counts.insert(state, count);
        }
        Ok(self)
    }
}
