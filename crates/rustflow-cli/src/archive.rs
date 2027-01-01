//! Explicit, local maintenance commands. Never overwrite an archive or delete a run.
use std::{
    fs::File,
    io::{BufRead, BufReader, BufWriter, Write},
    path::PathBuf,
    sync::Arc,
};

use chrono::{DateTime, Utc};
use rustflow_core::{LogEntry, Result, RustflowConfig, RustflowError};
use rustflow_storage::{StorageBackend, open_storage};

#[derive(Debug, clap::Args)]
pub(crate) struct Export {
    #[arg(short, long)]
    config: Option<PathBuf>,
    /// Exclusive RFC3339 timestamp (e.g. 2026-01-01T00:00:00Z).
    #[arg(long)]
    before: DateTime<Utc>,
    /// New local JSON Lines file. Protect it as sensitive application data.
    #[arg(long)]
    output: PathBuf,
}

fn io(err: std::io::Error) -> RustflowError {
    RustflowError::Internal(format!("archive I/O failed: {err}"))
}

fn record(file: &mut BufWriter<File>, row: &impl serde::Serialize) -> Result<()> {
    serde_json::to_writer(&mut *file, row)
        .map_err(|e| RustflowError::Serialization(e.to_string()))?;
    file.write_all(b"\n").map_err(io)
}

impl Export {
    async fn storage(&self) -> Result<Arc<dyn StorageBackend>> {
        if self.before > Utc::now() {
            return Err(RustflowError::InvalidInput(
                "archive cutoff must not be in the future".into(),
            ));
        }
        let config = RustflowConfig::load(self.config.as_deref())?;
        open_storage(&config.storage, false).await
    }

    fn create(&self) -> Result<BufWriter<File>> {
        let mut options = File::options();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        options.open(&self.output).map(BufWriter::new).map_err(io)
    }

    fn sync(&self, mut file: BufWriter<File>) -> Result<()> {
        file.flush().map_err(io)?;
        file.get_ref().sync_all().map_err(io)?;
        #[cfg(unix)]
        if let Some(parent) = self.output.parent() {
            let dir = if parent.as_os_str().is_empty() {
                std::path::Path::new(".")
            } else {
                parent
            };
            File::open(dir).and_then(|f| f.sync_all()).map_err(io)?;
        }
        Ok(())
    }

    pub(crate) async fn runs(self) -> Result<()> {
        let store = self.storage().await?;
        let mut file = self.create()?;
        let mut cursor = None;
        let mut count = 0u64;
        loop {
            let runs = store.flow_runs().finished_page(self.before, cursor).await?;
            let Some(last) = runs.last() else { break };
            let end = last
                .end_time
                .ok_or_else(|| RustflowError::Internal("missing run end time".into()))?;
            cursor = Some((end, last.id));
            for run in &runs {
                record(&mut file, run)?;
            }
            count += runs.len() as u64;
        }
        self.sync(file)?;
        println!("Exported {count} finished flow runs");
        Ok(())
    }

    pub(crate) async fn logs(self, limit: u32, prune: bool) -> Result<()> {
        let store = self.storage().await?;
        let rows = store.logs().archive_candidates(self.before, limit).await?;
        let mut file = self.create()?;
        for row in &rows {
            record(&mut file, row)?;
        }
        self.sync(file)?;
        if prune && !rows.is_empty() {
            let mut lines = BufReader::new(File::open(&self.output).map_err(io)?).lines();
            for row in &rows {
                let line = lines.next().transpose().map_err(io)?;
                if line
                    .as_deref()
                    .and_then(|s| serde_json::from_str::<LogEntry>(s).ok())
                    .as_ref()
                    != Some(row)
                {
                    return Err(RustflowError::Conflict(
                        "archive verification failed".into(),
                    ));
                }
            }
            if lines.next().is_some() {
                return Err(RustflowError::Conflict(
                    "unexpected archive contents".into(),
                ));
            }
            store.logs().prune_archived(self.before, &rows).await?;
        }
        println!(
            "Exported {} logs, pruned {} payloads",
            rows.len(),
            if prune { rows.len() } else { 0 }
        );
        Ok(())
    }
}
