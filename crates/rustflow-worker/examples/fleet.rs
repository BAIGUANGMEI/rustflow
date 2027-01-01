//! Local control-plane load generator for scripts/bench_fleet.py.
//! Never launches a command supplied by a work pool.
use std::{io, sync::Arc, time::Duration};

use async_trait::async_trait;
use rustflow_worker::{ExecutionReport, InfraDriver, RenderedJob, RustflowWorker, WorkerConfig};
use tokio_util::sync::CancellationToken;

#[derive(Debug)]
struct Probe(CancellationToken);

#[async_trait]
impl InfraDriver for Probe {
    fn driver_type(&self) -> &'static str {
        "probe"
    }

    async fn execute(
        &self,
        job: RenderedJob,
        cancel: CancellationToken,
    ) -> rustflow_core::Result<ExecutionReport> {
        println!("started {}", job.env["RUSTFLOW_FLOW_RUN_ID"]);
        tokio::select! {
            () = self.0.cancelled() => {},
            () = cancel.cancelled() => {},
        }
        // Deliberately exercise the worker failure path, including session fencing.
        Ok(ExecutionReport {
            exit_code: Some(1),
            stdout_tail: String::new(),
            stderr_tail: "fleet test".into(),
            success: false,
        })
    }
}

#[tokio::main(worker_threads = 4)]
async fn main() {
    let mut args = std::env::args().skip(1);
    let port = args.next().unwrap().parse::<u16>().unwrap();
    let first = args.next().unwrap().parse::<usize>().unwrap();
    let count = args.next().unwrap().parse::<usize>().unwrap();
    assert!((1..=1000).contains(&count));

    let stop = CancellationToken::new();
    let release = CancellationToken::new();
    let control = (release.clone(), stop.clone());
    std::thread::spawn(move || {
        let mut line = String::new();
        if io::stdin().read_line(&mut line).is_ok() && line.trim() == "release" {
            control.0.cancel();
            let _ = io::stdin().read_line(&mut line);
        }
        control.1.cancel();
    });

    let mut tasks = tokio::task::JoinSet::new();
    for i in first..first + count {
        let mut config = WorkerConfig::new(
            format!("http://127.0.0.1:{port}"),
            "fleet",
            format!("worker-{i}"),
        )
        .with_api_key(None)
        .with_workspace(None)
        .with_retry_startup(true);
        config.max_concurrent = 1;
        tasks
            .spawn(RustflowWorker::new(config, Arc::new(Probe(release.clone()))).run(stop.clone()));
        if i % 10 == 0 {
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    }
    while let Some(result) = tasks.join_next().await {
        result.unwrap().unwrap();
        assert!(stop.is_cancelled(), "premature worker exit");
    }
}
