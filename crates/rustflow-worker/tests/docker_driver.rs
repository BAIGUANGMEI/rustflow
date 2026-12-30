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
