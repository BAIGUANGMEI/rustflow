//! Optional server spans. Only route templates and bounded protocol fields leave the process.
use axum::{
    extract::{MatchedPath, Request},
    http::HeaderMap,
};
use opentelemetry::{
    KeyValue,
    propagation::{Extractor, TextMapPropagator},
    trace::{Span, SpanKind, Tracer, TracerProvider},
};
use opentelemetry_otlp::{WithExportConfig, WithTonicConfig};
use opentelemetry_sdk::{
    Resource,
    propagation::TraceContextPropagator,
    trace::{SdkTracer, SdkTracerProvider},
};
use rustflow_core::{Result, RustflowError};
use std::time::Duration;

pub(crate) fn provider(endpoint: &str) -> Result<SdkTracerProvider> {
    let invalid = || {
        RustflowError::Config(
            "expected HTTP(S) OTLP/gRPC collector origin without credentials, path or query".into(),
        )
    };
    let uri = endpoint.parse::<axum::http::Uri>().map_err(|_| invalid())?;
    if !matches!(uri.scheme_str(), Some("http" | "https"))
        || uri.host().is_none()
        || uri.authority().is_some_and(|a| a.as_str().contains('@'))
        || uri.query().is_some()
        || !matches!(uri.path(), "" | "/")
    {
        return Err(invalid());
    }
    let mut builder = opentelemetry_otlp::SpanExporter::builder()
        .with_tonic()
        .with_endpoint(endpoint)
        .with_timeout(Duration::from_secs(3));
    if uri.scheme_str() == Some("https") {
        builder =
            builder.with_tls_config(tonic::transport::ClientTlsConfig::new().with_webpki_roots());
    }
    let exporter = builder
        .build()
        .map_err(|_| RustflowError::Config("cannot configure OTLP/gRPC trace exporter".into()))?;
    Ok(SdkTracerProvider::builder()
        .with_resource(Resource::builder().with_service_name("rustflow").build())
        .with_batch_exporter(exporter)
        .build())
}

struct Headers<'a>(&'a HeaderMap);
impl Extractor for Headers<'_> {
    fn get(&self, key: &str) -> Option<&str> {
        self.0.get(key)?.to_str().ok()
    }
    fn keys(&self) -> Vec<&str> {
        vec!["traceparent", "tracestate"]
    }
}

#[derive(Clone)]
pub(crate) struct ServerTracer(SdkTracer);
impl ServerTracer {
    pub(crate) fn new(provider: &SdkTracerProvider) -> Self {
        Self(provider.tracer("rustflow-server"))
    }

    pub(crate) fn start(&self, request: &Request, grpc: bool) -> opentelemetry_sdk::trace::Span {
        let parent = TraceContextPropagator::new().extract(&Headers(request.headers()));
        let route = request
            .extensions()
            .get::<MatchedPath>()
            .map_or("unmatched", |path| path.as_str());
        let method = match request.method().as_str() {
            m @ ("GET" | "POST" | "PUT" | "PATCH" | "DELETE" | "HEAD" | "OPTIONS") => m,
            _ => "_OTHER",
        };
        let protocol = if grpc { "gRPC" } else { "HTTP" };
        self.0
            .span_builder(format!("{protocol} {method} {route}"))
            .with_kind(SpanKind::Server)
            .with_attributes([
                KeyValue::new("http.route", route.to_owned()),
                KeyValue::new("http.request.method", method.to_owned()),
            ])
            .start_with_context(&self.0, &parent)
    }
}

pub(crate) fn finish(
    mut span: opentelemetry_sdk::trace::Span,
    response: &axum::response::Response,
) {
    span.set_attribute(KeyValue::new(
        "http.response.status_code",
        i64::from(response.status().as_u16()),
    ));
    if response.status().is_server_error()
        || response
            .headers()
            .get("grpc-status")
            .is_some_and(|status| status != "0")
    {
        span.set_status(opentelemetry::trace::Status::error("request failed"));
    }
    span.end();
}
