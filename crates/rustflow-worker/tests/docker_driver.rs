//! Live Docker daemon integration test (uses locally pulled `python:3.12-slim`).

#![cfg(feature = "docker")]

use std::collections::HashMap;

use rustflow_worker::{DockerDriver, InfraDriver, RenderedJob};
use tokio_util::sync::CancellationToken;

#[tokio::test]
#[ignore = "Requires running Docker daemon with python:3.12-slim available"]
async fn docker_driver_runs_container_captures_logs_and_cleans_up() {
    let driver = DockerDriver::connect_local(None).expect("connect local docker daemon");

    let mut env = HashMap::new();
    env.insert("TEST_VAR".to_string(), "m3".to_string());

    let ok_job = RenderedJob {
        command: vec![
            "python".to_string(),
            "-c".to_string(),
            "import os, sys; print('rustflow-docker-ok', os.environ.get('TEST_VAR')); sys.stderr.write('err-tail\\n')"
                .to_string(),
        ],
        working_dir: None,
        env,
        image: Some("python:3.12-slim".to_string()),
        network_mode: None,
        namespace: None,
        service_account: None,
    };

    let report = driver
        .execute(ok_job, CancellationToken::new())
        .await
        .expect("execute ok docker job");
    assert!(report.success, "expected success report: {report:?}");
    assert_eq!(report.exit_code, Some(0));
    assert!(
        report.stdout_tail.contains("rustflow-docker-ok m3"),
        "unexpected stdout: {}",
        report.stdout_tail
    );
    assert!(
        report.stderr_tail.contains("err-tail"),
        "unexpected stderr: {}",
        report.stderr_tail
    );

    let fail_job = RenderedJob {
        command: vec![
            "python".to_string(),
            "-c".to_string(),
            "import sys; sys.stderr.write('boom\\n'); sys.exit(7)".to_string(),
        ],
        working_dir: None,
        env: HashMap::new(),
        image: Some("python:3.12-slim".to_string()),
        network_mode: None,
        namespace: None,
        service_account: None,
    };

    let fail_report = driver
        .execute(fail_job, CancellationToken::new())
        .await
        .expect("execute failing docker job");
    assert!(!fail_report.success);
    assert_eq!(fail_report.exit_code, Some(7));
    assert!(fail_report.stderr_tail.contains("boom"));
}

#[tokio::test]
#[ignore = "Requires running Docker daemon with python:3.12-slim available"]
async fn docker_streams_large_records_without_losing_fragment_boundaries() {
    use rustflow_worker::LogStream;
    let driver = DockerDriver::connect_local(None).unwrap();
    let job = RenderedJob {
        command: vec![
            "python".into(),
            "-c".into(),
            r#"import sys
sys.stdout.buffer.write(b'x' * 65536 + b'\n' + b'a' * 65534 + '雪🚀-out'.encode() + b'\n')
sys.stderr.buffer.write(b'b' * 65533 + '🚀-err'.encode())"#
                .into(),
        ],
        working_dir: None,
        env: HashMap::new(),
        image: Some("python:3.12-slim".into()),
        network_mode: Some("none".into()),
        namespace: None,
        service_account: None,
    };
    let (tx, mut rx) = tokio::sync::mpsc::channel(16);
    let report = driver
        .execute_with_logs(job, CancellationToken::new(), Some(tx))
        .await
        .unwrap();
    assert!(report.success);
    assert!(report.stdout_tail.ends_with("雪🚀-out\n"));
    assert!(report.stderr_tail.ends_with("🚀-err"));
    let (mut out, mut err) = (String::new(), String::new());
    while let Some(entry) = rx.recv().await {
        assert!(!entry.line.is_empty() && entry.line.len() <= 65_536);
        match entry.stream {
            LogStream::Stdout => out.push_str(&entry.line),
            LogStream::Stderr => err.push_str(&entry.line),
        }
    }
    assert!(out == format!("{}{}雪🚀-out", "x".repeat(65_536), "a".repeat(65_534)));
    assert!(err == format!("{}🚀-err", "b".repeat(65_533)));
}

#[tokio::test]
#[ignore = "Requires running Docker daemon with python:3.12-slim available"]
async fn docker_cancel_closes_the_follow_stream_and_removes_the_running_container() {
    use std::time::Duration;
    let daemon = bollard::Docker::connect_with_local_defaults().unwrap();
    let driver = DockerDriver::new(daemon.clone(), None);
    let job = RenderedJob {
        command: vec![
            "python".into(),
            "-c".into(),
            "import socket, time; print(socket.gethostname(), flush=True); time.sleep(20)".into(),
        ],
        working_dir: None,
        env: HashMap::new(),
        image: Some("python:3.12-slim".into()),
        network_mode: Some("none".into()),
        namespace: None,
        service_account: None,
    };
    let cancel = CancellationToken::new();
    let (tx, mut rx) = tokio::sync::mpsc::channel(8);
    let (report, id) = tokio::join!(
        driver.execute_with_logs(job, cancel.clone(), Some(tx)),
        async {
            let first = tokio::time::timeout(Duration::from_secs(10), rx.recv()).await;
            cancel.cancel();
            first.unwrap().unwrap().line
        }
    );
    let report = report.unwrap();
    assert!(!report.success);
    assert_eq!(report.exit_code, None);
    assert!(rx.is_closed());
    assert!(report.stdout_tail.contains(&id));
    assert!(matches!(
        daemon.inspect_container(&id, None).await,
        Err(bollard::errors::Error::DockerResponseServerError {
            status_code: 404,
            ..
        })
    ));
}
