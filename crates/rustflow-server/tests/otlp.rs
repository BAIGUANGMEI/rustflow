//! A loopback collector checks what actually crosses the OTLP wire.
use opentelemetry_proto::tonic::collector::trace::v1::{
    ExportTraceServiceRequest, ExportTraceServiceResponse,
    trace_service_server::{TraceService, TraceServiceServer},
};
use rustflow_server::ServerState;
use rustflow_storage::SqliteStorage;
use std::{sync::Arc, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::mpsc,
};
use tokio_util::sync::CancellationToken;
use tonic::{Request, Response, Status};

struct Collector(mpsc::UnboundedSender<ExportTraceServiceRequest>);

#[tonic::async_trait]
impl TraceService for Collector {
    async fn export(
        &self,
        request: Request<ExportTraceServiceRequest>,
    ) -> Result<Response<ExportTraceServiceResponse>, Status> {
        self.0.send(request.into_inner()).unwrap();
        Ok(Response::new(ExportTraceServiceResponse::default()))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn exports_server_span_with_remote_parent_and_no_raw_url() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let (tx, mut rx) = mpsc::unbounded_channel();
    let collector = tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(TraceServiceServer::new(Collector(tx)))
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
    );
    let storage = Arc::new(SqliteStorage::connect_in_memory(5000, true).await.unwrap());
    let state = ServerState::new(storage).with_background_services(false);
    assert!(
        state
            .clone()
            .with_otlp_endpoint(Some("http://user:x@localhost"))
            .is_err()
    );
    assert!(state.trace_provider.is_none());
    let state = state.with_otlp_endpoint(Some(&endpoint)).unwrap();
    let metrics = state.metrics.clone();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let stop = CancellationToken::new();
    let server = tokio::spawn(rustflow_server::serve(listener, state, stop.clone()));
    let mut socket = TcpStream::connect(addr).await.unwrap();
    socket.write_all(b"GET /api/v1/flow-runs/private-id?query=private-query HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\ntraceparent: 00-11111111111111111111111111111111-2222222222222222-01\r\n\r\n").await.unwrap();
    let mut body = Vec::new();
    tokio::time::timeout(Duration::from_secs(10), socket.read_to_end(&mut body))
        .await
        .unwrap()
        .unwrap();
    stop.cancel();
    tokio::time::timeout(Duration::from_secs(10), server)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let request = tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .unwrap()
        .unwrap();
    let span = &request.resource_spans[0].scope_spans[0].spans[0];
    assert_eq!(span.trace_id, [0x11; 16]);
    assert_eq!(span.parent_span_id, [0x22; 8]);
    assert!(
        span.name.contains("/api/v1/flow-runs/{id}"),
        "{}",
        span.name
    );
    assert!(!format!("{span:?}").contains("private-"));
    assert!(
        metrics
            .render_prometheus()
            .contains("rustflow_http_response_seconds_count 1\n")
    );
    collector.abort();
}
