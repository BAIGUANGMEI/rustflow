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
        gpu: None,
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
        gpu: None,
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
        gpu: None,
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
    let suffix =
        |text: &str| text[text.ceil_char_boundary(text.len().saturating_sub(32))..].to_owned();
    assert!(
        report.stdout_tail.ends_with("雪🚀-out\n"),
        "stdout tail length {} ending {:?}, stderr tail length {} ending {:?}",
        report.stdout_tail.len(),
        suffix(&report.stdout_tail),
        report.stderr_tail.len(),
        suffix(&report.stderr_tail)
    );
    assert!(
        report.stderr_tail.ends_with("🚀-err"),
        "stderr tail length {} ending {:?}",
        report.stderr_tail.len(),
        suffix(&report.stderr_tail)
    );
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
        gpu: None,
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

#[derive(Clone, Copy, PartialEq, Eq)]
enum Startup {
    CancelDuringCreate,
    CancelDuringAttach,
    CancelDuringStart,
    RejectAttach,
}

// A loopback API makes the gaps between create, attach, start and wait deterministic.
async fn exercise_startup(mode: Startup) {
    use axum::http::{Method, StatusCode, Uri};
    use axum::response::IntoResponse;
    use axum::{Json, Router};
    use std::time::Duration;
    use tokio_util::task::AbortOnDropHandle;

    let cancel = CancellationToken::new();
    let trigger = cancel.clone();
    let (tx, mut requests) = tokio::sync::mpsc::unbounded_channel();
    let api = Router::new().fallback(move |method: Method, uri: Uri| async move {
        let path = uri.path();
        if method == Method::POST && path.ends_with("/containers/create") {
            tx.send("create").unwrap();
            if mode == Startup::CancelDuringCreate {
                trigger.cancel();
            }
            return Json(serde_json::json!({"Id":"owned", "Warnings":[]})).into_response();
        }
        if method == Method::POST && path.ends_with("/containers/owned/attach") {
            let query = uri.query().unwrap();
            assert!(query.contains("stream=true"));
            assert!(query.contains("stdout=true") && query.contains("stderr=true"));
            assert!(!query.contains("stdin=true"));
            tx.send("attach").unwrap();
            if mode == Startup::CancelDuringAttach {
                trigger.cancel();
                std::future::pending::<()>().await;
            }
            return StatusCode::FORBIDDEN.into_response();
        }
        if method == Method::POST && path.ends_with("/containers/owned/start") {
            tx.send("start").unwrap();
            if mode == Startup::CancelDuringStart {
                trigger.cancel();
                std::future::pending::<()>().await;
            }
            return StatusCode::NO_CONTENT.into_response();
        }
        if method == Method::POST && path.ends_with("/containers/owned/wait") {
            return Json(serde_json::json!({"StatusCode":0})).into_response();
        }
        if method == Method::GET && path.ends_with("/containers/owned/logs") {
            tx.send("logs").unwrap();
            let frame = b"\x01\0\0\0\0\0\0\x07backup\n";
            return (
                [("content-type", "application/vnd.docker.multiplexed-stream")],
                &frame[..],
            )
                .into_response();
        }
        if method == Method::DELETE && path.ends_with("/containers/owned") {
            assert!(uri.query().unwrap().contains("force=true"));
            tx.send("remove").unwrap();
            return StatusCode::NO_CONTENT.into_response();
        }
        StatusCode::NOT_FOUND.into_response()
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let docker = bollard::Docker::connect_with_http(
        &format!("http://{}", listener.local_addr().unwrap()),
        15,
        bollard::API_DEFAULT_VERSION,
    )
    .unwrap();
    let _server = AbortOnDropHandle::new(tokio::spawn(async move {
        axum::serve(listener, api).await.unwrap();
    }));
    let driver = DockerDriver::new(docker, Some("test".into()));
    let job = RenderedJob {
        gpu: None,
        command: vec!["test".into()],
        working_dir: None,
        env: HashMap::new(),
        image: None,
        network_mode: None,
        namespace: None,
        service_account: None,
    };
    let result = tokio::time::timeout(Duration::from_secs(2), driver.execute(job, cancel))
        .await
        .expect("start request blocked cancellation")
        .unwrap();
    assert_eq!(requests.try_recv().unwrap(), "create");
    if mode != Startup::CancelDuringCreate {
        assert_eq!(requests.try_recv().unwrap(), "attach");
    }
    if matches!(mode, Startup::CancelDuringStart | Startup::RejectAttach) {
        assert_eq!(requests.try_recv().unwrap(), "start");
    }
    if mode == Startup::RejectAttach {
        assert!(result.success);
        assert_eq!(requests.try_recv().unwrap(), "logs");
        assert_eq!(result.stdout_tail, "backup\n");
    } else {
        assert_eq!(result.exit_code, None);
        assert!(!result.success);
        assert!(result.stderr_tail.contains("cancelled"));
    }
    assert_eq!(requests.try_recv().unwrap(), "remove");
    assert!(requests.try_recv().is_err());
}

#[tokio::test]
async fn docker_cancellation_during_create_skips_start_and_removes_the_container() {
    exercise_startup(Startup::CancelDuringCreate).await;
}

#[tokio::test]
async fn docker_cancellation_interrupts_a_stalled_start_and_removes_the_container() {
    exercise_startup(Startup::CancelDuringStart).await;
}

#[tokio::test]
async fn cancellation_interrupts_pending_attach_before_start() {
    exercise_startup(Startup::CancelDuringAttach).await;
}

#[tokio::test]
async fn falls_back_to_logs_when_docker_rejects_attach() {
    exercise_startup(Startup::RejectAttach).await;
}
