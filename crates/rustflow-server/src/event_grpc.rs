//! `EventService` Tonic gRPC server implementation (`IngestEvents` + `SubscribeEvents`).

use std::sync::Arc;

use futures_util::StreamExt;
use rustflow_core::Event;
use rustflow_events::EventIngestor;
use rustflow_messaging::EventBroker;
use rustflow_proto::v1;
use rustflow_proto::v1::event_service_server::EventService;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tokio_util::sync::CancellationToken;
use tonic::{Request, Response, Status};

use crate::grpc::map_err_to_status;

const SUBSCRIBER_BUFFER: usize = 256;

/// Tonic handler implementing `rustflow.v1.EventService`.
#[derive(Clone, Debug)]
pub struct EventGrpcService {
    ingestor: Arc<EventIngestor>,
    broker: Arc<dyn EventBroker>,
    shutdown: CancellationToken,
}

impl EventGrpcService {
    #[must_use]
    pub fn new(ingestor: Arc<EventIngestor>, broker: Arc<dyn EventBroker>) -> Self {
        Self {
            ingestor,
            broker,
            shutdown: CancellationToken::new(),
        }
    }

    #[must_use]
    pub fn with_shutdown(mut self, shutdown: CancellationToken) -> Self {
        self.shutdown = shutdown;
        self
    }
}

fn event_matches_filter(event: &Event, prefixes: &[String], resource_kinds: &[String]) -> bool {
    if !prefixes.is_empty()
        && !prefixes
            .iter()
            .any(|p| p == "*" || p.is_empty() || event.name.starts_with(p))
    {
        return false;
    }
    if !resource_kinds.is_empty() && !resource_kinds.iter().any(|k| k == &event.resource_kind) {
        return false;
    }
    true
}

#[tonic::async_trait]
impl EventService for EventGrpcService {
    type SubscribeEventsStream = ReceiverStream<Result<v1::EventMessage, Status>>;

    async fn ingest_events(
        &self,
        request: Request<v1::IngestEventsRequest>,
    ) -> Result<Response<v1::IngestEventsResponse>, Status> {
        let req = request.into_inner();
        let mut domain_events = Vec::with_capacity(req.events.len());
        for raw in req.events {
            domain_events.push(Event::try_from(raw).map_err(map_err_to_status)?);
        }

        let accepted = self
            .ingestor
            .ingest_batch(domain_events)
            .await
            .map_err(map_err_to_status)?;

        Ok(Response::new(v1::IngestEventsResponse { accepted }))
    }

    async fn subscribe_events(
        &self,
        request: Request<v1::SubscribeEventsRequest>,
    ) -> Result<Response<Self::SubscribeEventsStream>, Status> {
        let req = request.into_inner();
        let prefixes = req.event_name_prefixes;
        let resource_kinds = req.resource_kinds;

        let mut stream = self.broker.subscribe().await.map_err(map_err_to_status)?;
        let (tx, rx) = mpsc::channel(SUBSCRIBER_BUFFER);
        let shutdown = self.shutdown.clone();

        tokio::spawn(async move {
            loop {
                tokio::select! {
                    () = shutdown.cancelled() => break,
                    () = tx.closed() => break,
                    maybe_event = stream.next() => {
                        match maybe_event {
                            Some(event) => {
                                if event_matches_filter(&event, &prefixes, &resource_kinds)
                                    && tx.send(Ok(event.into())).await.is_err()
                                {
                                    break;
                                }
                            }
                            None => break,
                        }
                    }
                }
            }
        });

        Ok(Response::new(ReceiverStream::new(rx)))
    }
}
