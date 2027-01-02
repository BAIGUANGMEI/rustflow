//! OpenAPI 3.1.0 specification generated from canonical `rustflow-core` metadata.

use std::sync::OnceLock;

use rustflow_core::{PullStep, RunKind, StateType};
use serde_json::{Value, json};

/// Returns the cached OpenAPI 3.1.0 specification document served at `GET /openapi.json`.
#[must_use]
pub fn openapi_document() -> &'static Value {
    static SPEC: OnceLock<Value> = OnceLock::new();
    SPEC.get_or_init(build_openapi_spec)
}

fn schema_ref(name: &str) -> Value {
    json!({ "$ref": format!("#/components/schemas/{name}") })
}

fn pagination_params() -> Vec<Value> {
    vec![
        json!({
            "name": "limit",
            "in": "query",
            "required": false,
            "description": "Maximum number of rows to return.",
            "schema": { "type": "integer", "minimum": 1, "default": 50 }
        }),
        json!({
            "name": "offset",
            "in": "query",
            "required": false,
            "description": "Zero-based pagination offset.",
            "schema": { "type": "integer", "minimum": 0, "default": 0 }
        }),
    ]
}

fn path_id_param(name: &str, description: &str) -> Value {
    json!({
        "name": name,
        "in": "path",
        "required": true,
        "description": description,
        "schema": { "type": "string", "format": "uuid" }
    })
}

fn json_response(description: &str, schema: Value) -> Value {
    json!({
        "description": description,
        "content": {
            "application/json": { "schema": schema }
        }
    })
}

fn error_responses() -> Value {
    json!({
        "400": json_response("Invalid input or malformed JSON", schema_ref("ErrorResponse")),
        "404": json_response("Entity not found", schema_ref("ErrorResponse")),
        "409": json_response("Conflict, version mismatch, or invalid state transition", schema_ref("ErrorResponse")),
        "429": json_response("Concurrency limit exceeded", schema_ref("ErrorResponse")),
        "500": json_response("Internal server or storage error", schema_ref("ErrorResponse")),
    })
}

fn merge_responses(mut base: Value, extra: Value) -> Value {
    if let (Some(base_map), Some(extra_map)) = (base.as_object_mut(), extra.as_object()) {
        for (k, v) in extra_map {
            base_map.insert(k.clone(), v.clone());
        }
    }
    base
}

fn build_openapi_spec() -> Value {
    let state_types: Vec<&str> = StateType::all().iter().map(|s| s.as_str()).collect();
    let run_kinds = [RunKind::Flow.as_str(), RunKind::Task.as_str()];

    let mut flow_runs_params = vec![
        json!({
            "name": "flow_id",
            "in": "query",
            "required": false,
            "description": "Filter runs belonging to this flow UUID.",
            "schema": { "type": "string", "format": "uuid" }
        }),
        json!({
            "name": "deployment_id",
            "in": "query",
            "required": false,
            "description": "Filter runs belonging to this deployment UUID.",
            "schema": { "type": "string", "format": "uuid" }
        }),
        json!({
            "name": "work_pool_id",
            "in": "query",
            "required": false,
            "description": "Filter runs belonging to this work pool UUID.",
            "schema": { "type": "string", "format": "uuid" }
        }),
        json!({
            "name": "work_queue_id",
            "in": "query",
            "required": false,
            "description": "Filter runs belonging to this work queue UUID.",
            "schema": { "type": "string", "format": "uuid" }
        }),
        json!({
            "name": "root_flow_run_id",
            "in": "query",
            "required": false,
            "description": "Filter subflow runs belonging to this root flow run UUID.",
            "schema": { "type": "string", "format": "uuid" }
        }),
        json!({
            "name": "state_type",
            "in": "query",
            "required": false,
            "description": "Filter runs matching a canonical StateType value.",
            "schema": schema_ref("StateType")
        }),
        json!({
            "name": "state_types",
            "in": "query",
            "required": false,
            "description": "Comma-separated list of StateType values to include.",
            "schema": { "type": "string" }
        }),
        json!({
            "name": "phase",
            "in": "query",
            "required": false,
            "description": "Filter runs by lifecycle phase matching the Web UI (active, upcoming, or past).",
            "schema": { "type": "string", "enum": ["active", "upcoming", "past"] }
        }),
    ];
    flow_runs_params.extend(pagination_params());

    let mut events_params = vec![
        json!({
            "name": "name_prefix",
            "in": "query",
            "required": false,
            "description": "Filter events whose name begins with this prefix.",
            "schema": { "type": "string" }
        }),
        json!({
            "name": "resource_kind",
            "in": "query",
            "required": false,
            "description": "Filter events by resource_kind (e.g. flow_run, webhook).",
            "schema": { "type": "string" }
        }),
        json!({
            "name": "resource_id",
            "in": "query",
            "required": false,
            "description": "Filter events by exact resource_id.",
            "schema": { "type": "string" }
        }),
    ];
    events_params.extend(vec![
        json!({
            "name": "limit",
            "in": "query",
            "required": false,
            "schema": { "type": "integer", "minimum": 1, "default": 100 }
        }),
        json!({
            "name": "offset",
            "in": "query",
            "required": false,
            "schema": { "type": "integer", "minimum": 0, "default": 0 }
        }),
    ]);

    let logs_params = vec![
        path_id_param("id", "Flow run UUID."),
        json!({
            "name": "task_run_id",
            "in": "query",
            "required": false,
            "description": "Filter logs belonging to a specific task run UUID.",
            "schema": { "type": "string", "format": "uuid" }
        }),
        json!({
            "name": "level",
            "in": "query",
            "required": false,
            "description": "Filter by level, ignoring case. WARN and WARNING are aliases.",
            "schema": { "type": "string" }
        }),
        json!({
            "name": "q",
            "in": "query",
            "required": false,
            "description": "Literal substring in the message or logger name, ignoring ASCII case.",
            "schema": { "type": "string" }
        }),
        json!({
            "name": "since",
            "in": "query",
            "required": false,
            "description": "Include logs at or after this RFC 3339 timestamp.",
            "schema": { "type": "string", "format": "date-time" }
        }),
        json!({
            "name": "until",
            "in": "query",
            "required": false,
            "description": "Include logs at or before this RFC 3339 timestamp.",
            "schema": { "type": "string", "format": "date-time" }
        }),
        json!({
            "name": "limit",
            "in": "query",
            "required": false,
            "schema": { "type": "integer", "minimum": 1, "default": 200 }
        }),
        json!({
            "name": "offset",
            "in": "query",
            "required": false,
            "schema": { "type": "integer", "minimum": 0, "default": 0 }
        }),
    ];

    let global_logs_params = vec![
        json!({
            "name": "flow_run_id",
            "in": "query",
            "required": false,
            "description": "Filter logs belonging to a specific flow run UUID.",
            "schema": { "type": "string", "format": "uuid" }
        }),
        json!({
            "name": "task_run_id",
            "in": "query",
            "required": false,
            "description": "Filter logs belonging to a specific task run UUID.",
            "schema": { "type": "string", "format": "uuid" }
        }),
        json!({
            "name": "level",
            "in": "query",
            "required": false,
            "description": "Filter by level, ignoring case. WARN and WARNING are aliases.",
            "schema": { "type": "string" }
        }),
        json!({
            "name": "q",
            "in": "query",
            "required": false,
            "description": "Literal substring in the message or logger name, ignoring ASCII case.",
            "schema": { "type": "string" }
        }),
        json!({
            "name": "since",
            "in": "query",
            "required": false,
            "description": "Include logs at or after this RFC 3339 timestamp.",
            "schema": { "type": "string", "format": "date-time" }
        }),
        json!({
            "name": "until",
            "in": "query",
            "required": false,
            "description": "Include logs at or before this RFC 3339 timestamp.",
            "schema": { "type": "string", "format": "date-time" }
        }),
        json!({
            "name": "limit",
            "in": "query",
            "required": false,
            "schema": { "type": "integer", "minimum": 1, "default": 200 }
        }),
        json!({
            "name": "offset",
            "in": "query",
            "required": false,
            "schema": { "type": "integer", "minimum": 0, "default": 0 }
        }),
    ];

    let concurrency_list_params = vec![
        json!({
            "name": "limit",
            "in": "query",
            "required": false,
            "schema": { "type": "integer", "minimum": 1, "default": 100 }
        }),
        json!({
            "name": "offset",
            "in": "query",
            "required": false,
            "schema": { "type": "integer", "minimum": 0, "default": 0 }
        }),
    ];

    let std_errors = error_responses();

    let paths = build_paths(
        flow_runs_params,
        events_params,
        logs_params,
        global_logs_params,
        concurrency_list_params,
        &std_errors,
    );
    let schemas = build_schemas(&state_types, &run_kinds);

    json!({
        "openapi": "3.1.0",
        "info": {
            "title": "rustflow HTTP API",
            "version": env!("CARGO_PKG_VERSION"),
            "description": "REST/JSON, SSE, Prometheus metrics, and webhook endpoints multiplexed on the same TCP port as gRPC (`rustflow.v1.OrchestrationService`, `WorkerService`, `EventService`). See `docs/api.md` and `proto/rustflow/v1/*.proto` for gRPC contracts.",
            "license": {
                "name": "Apache-2.0 OR MIT"
            }
        },
        "servers": [
            {
                "url": "/",
                "description": "Current rustflow server origin"
            }
        ],
        "tags": [
            { "name": "System", "description": "Probes, runtime metrics, and OpenAPI schema." },
            { "name": "Flows & Runs", "description": "Inspect workflows, task runs, transition audits, logs, and cancellations." },
            { "name": "Deployments", "description": "Scheduled flow definitions and manual triggers." },
            { "name": "Work Pools", "description": "Execution pools, job templates, and registered workers." },
            { "name": "Concurrency", "description": "Global slot concurrency limits." },
            { "name": "Events & Webhooks", "description": "Historical events, live SSE stream, and webhook ingress." },
            { "name": "Automations", "description": "Reactive sliding-window and proactive SLA timer rules." },
            { "name": "Variables", "description": "Global variables and optionally AES-256-GCM encrypted secrets." },
            { "name": "Logs", "description": "Cross-run log search, HTTP ingestion, and live SSE streaming." },
            { "name": "Artifacts", "description": "Structured flow/task run outputs (markdown, table, link, progress, JSON)." },
            { "name": "Blocks", "description": "Typed, schema-validated connectors and encrypted secret blocks." },
            { "name": "Governance", "description": "RBAC identity, dynamic API keys, workspaces, and audit logs." }
        ],
        "paths": paths,
        "components": {
            "securitySchemes": {
                "BearerAuth": {
                    "type": "http",
                    "scheme": "bearer",
                    "description": "Required on `/api/v1/*` and gRPC when auth is enabled (static keys, scoped keys, or dynamic DB API keys)."
                },
                "BasicAuth": {
                    "type": "http",
                    "scheme": "basic",
                    "description": "Supported on `/api/v1/*` and gRPC when `server.basic_auth` is configured."
                },
                "ApiKeyHeader": {
                    "type": "apiKey",
                    "in": "header",
                    "name": "x-api-key",
                    "description": "Alternative header for passing a static, scoped, or dynamic API key."
                }
            },
            "parameters": {
                "WorkspaceHeader": {
                    "name": "X-Rustflow-Workspace",
                    "in": "header",
                    "required": false,
                    "description": "Target workspace scope (defaults to `default`). Required to match workspace-scoped keys.",
                    "schema": { "type": "string", "default": "default" }
                }
            },
            "schemas": schemas
        }
    })
}

fn wait_paths(map: &mut serde_json::Map<String, Value>) {
    let id = json!({"type":"string","pattern":"^[A-Za-z0-9][A-Za-z0-9._:-]{0,159}$"});
    let kinds = json!({"type":"string","enum":["timer","signal","approval"]});
    let duration = json!({"type":["integer","null"],"minimum":0,"maximum":315360000000i64});
    let timestamp = json!({"type":["integer","null"], "format":"int64"});
    let args = ["execution", "key"]
        .map(|name| json!({"name":name,"in":"path","required":true,"schema":id}));
    let definition = json!({"type":"object","required":["kind","version"],"additionalProperties":false,
        "properties":{"kind":kinds,"version":id,"timeout_ms":duration,
            "prompt":{"type":["string","null"],"description":"Required only for approvals. Maximum 4096 UTF-8 bytes."}}});
    let response = json_response(
        "Durable wait",
        json!({"type":"object","required":["status","spec","created_ms","deadline_ms","remaining_ms"],
        "properties":{"status":{"type":"string","enum":["waiting","elapsed","signalled","approved","rejected","timed_out","cancelled"]},
        "created_ms":{"type":"integer"},"deadline_ms":timestamp,"remaining_ms":timestamp,"spec":definition,
        "outcome":{"type":"object","properties":{"request_id":id,"actor":{"type":"string"},"status":{"type":"string"},
            "recorded_ms":timestamp,"value":{}}}}}),
    );
    let responses = merge_responses(json!({"200":response}), error_responses());
    let body =
        |schema: Value| json!({"required":true,"content":{"application/json":{"schema":schema}}});
    let path = "/api/v1/waits/{execution}/{key}";
    map.insert(path.into(),json!({
        "get":{"operationId":"getWait","tags":["Flows & Runs"],"summary":"Inspect a wait (operator)",
            "parameters":args,"responses":responses},
        "put":{"operationId":"registerWait","tags":["Flows & Runs"],"summary":"Register a wait once per execution and key (operator)",
            "parameters":args,"requestBody":body(definition),"responses":responses}
    }));
    let count = json!({"type":"integer","minimum":0});
    let summary = json_response(
        "Wait backlog and wake eligibility",
        json!({"type":"object","required":["timers","signals","approvals","oldest_pending_ms","ready_runs","blocked_runs"],"properties":{
            "timers":count,"signals":count,"approvals":count,"oldest_pending_ms":count,
            "ready_runs":count,"blocked_runs":count
        }}),
    );
    map.insert("/api/v1/waits/summary".into(),json!({"get":{
        "operationId":"getWaitSummary","tags":["Flows & Runs"],"summary":"Inspect aggregate wait health (operator)",
        "responses":merge_responses(json!({"200":summary,"503":{"description":"Storage unavailable"}}),error_responses())}}));
    let pending = json_response(
        "Pending wait metadata",
        json!({"type":"object","required":["waits"],
        "properties":{"waits":{"type":"array","items":{"type":"object","properties":{
            "execution_id":id,"key":id,"kind":kinds,"created_ms":{"type":"integer"},"deadline_ms":timestamp
        }}}}}),
    );
    map.insert("/api/v1/waits".into(),json!({"get":{
        "operationId":"listPendingWaits","tags":["Flows & Runs"],"summary":"List pending metadata (operator)",
        "parameters":[{"name":"kind","in":"query","schema":kinds},
            {"name":"limit","in":"query","schema":{"type":"integer","minimum":1,"maximum":200}},
            {"name":"after_execution","in":"query","schema":id,"description":"Use together with after_key."},
            {"name":"after_key","in":"query","schema":id,"description":"Use together with after_execution."}],
        "responses":merge_responses(json!({"200":pending}),error_responses())}}));
    for (suffix, operation, field, summary) in [
        (
            "signal",
            "signalWait",
            "value",
            "Deliver a signal (operator)",
        ),
        (
            "decision",
            "decideWait",
            "approve",
            "Approve or reject (authenticated operator)",
        ),
        (
            "cancel",
            "cancelWait",
            "reason",
            "Cancel a pending wait (authenticated operator)",
        ),
    ] {
        let mut properties = json!({"version":id,"request_id":id});
        properties[field] = match field {
            "approve" => {
                properties["comment"] = json!({"type":["string","null"],"maxLength":4096});
                json!({"type":"boolean"})
            }
            "reason" => json!({"type":"string","minLength":1,"maxLength":4096}),
            _ => json!({}),
        };
        let request = json!({"type":"object","required":["version","request_id",field],
            "additionalProperties":false,"properties":properties});
        map.insert(
            format!("{path}/{suffix}"),
            json!({"post":{
            "operationId":operation,"tags":["Flows & Runs"],"summary":summary,
            "parameters":args,"requestBody":body(request),"responses":responses}}),
        );
    }
}

fn build_paths(
    flow_runs_params: Vec<Value>,
    events_params: Vec<Value>,
    logs_params: Vec<Value>,
    global_logs_params: Vec<Value>,
    concurrency_list_params: Vec<Value>,
    std_errors: &Value,
) -> Value {
    let mut map = serde_json::Map::new();
    map.insert(
        "/healthz".to_string(),
        json!({"get":{"operationId":"getHealthz","tags":["System"],"summary":"Storage and recent event publication status","responses":{"200":json_response("Healthy or degraded",json!({"type":"object"})),"503":json_response("Storage unavailable or probe timed out",json!({"type":"object"}))}}}),
    );
    map.insert(
        "/livez".to_string(),
        json!({
            "get": {
                "operationId": "getLivez",
                "tags": ["System"],
                "summary": "Liveness probe",
                "description": "Returns HTTP 200 when the HTTP server process is alive.",
                "responses": {
                    "200": json_response("Server is alive", json!({
                        "type": "object",
                        "required": ["status"],
                        "properties": {
                            "status": { "type": "string", "const": "ok" }
                        }
                    }))
                }
            }
        }),
    );
    map.insert(
        "/readyz".to_string(),
        json!({
            "get": {
                "operationId": "getReadyz",
                "tags": ["System"],
                "summary": "Readiness probe",
                "description": "Checks storage connectivity and durable delivery capacity.",
                "responses": {
                    "200": json_response("Server is ready", json!({
                        "type": "object",
                        "required": ["status", "backend"],
                        "properties": {
                            "status": { "type": "string", "const": "ready" },
                            "backend": { "type": "string" }
                        }
                    })),
                    "503": json_response("Storage backend unavailable", json!({
                        "type": "object",
                        "required": ["status", "error"],
                        "properties": {
                            "status": { "type": "string", "const": "unavailable" },
                            "error": { "type": "string" }
                        }
                    }))
                }
            }
        }),
    );
    map.insert(
        "/metrics".to_string(),
        json!({
            "get": {
                "operationId": "getMetrics",
                "tags": ["System"],
                "summary": "Prometheus metrics",
                "description": "Exports process-local atomic counters in Prometheus text exposition format (0.0.4).",
                "responses": {
                    "200": {
                        "description": "Prometheus text metrics payload",
                        "content": {
                            "text/plain; version=0.0.4; charset=utf-8": {
                                "schema": { "type": "string" }
                            }
                        }
                    }
                }
            }
        }),
    );
    map.insert(
        "/openapi.json".to_string(),
        json!({
            "get": {
                "operationId": "getOpenApiSpec",
                "tags": ["System"],
                "summary": "OpenAPI 3.1.0 specification",
                "description": "Returns the canonical OpenAPI JSON description of the HTTP/JSON, SSE, and webhook API.",
                "responses": {
                    "200": json_response("OpenAPI 3.1.0 document", json!({ "type": "object" }))
                }
            }
        }),
    );
    map.insert(
        "/api/v1/deliveries".to_string(),
        json!({"get":{"operationId":"listDeliveries","tags":["Events"],"summary":"Global admin queue counts and dead letters",
          "parameters":[{"name":"after","in":"query","schema":{"type":"integer"}},{"name":"limit","in":"query","schema":{"type":"integer","maximum":100}}],
          "responses":{"200":json_response("Queues and safe job summaries",json!({"type":"object"})),"403":{"description":"Global admin required"}}}}),
    );
    map.insert(
        "/api/v1/deliveries/replay".to_string(),
        json!({"post":{"operationId":"replayDelivery","tags":["Events"],"summary":"Requeue a reviewed dead letter as global admin",
            "requestBody":{"required":true,"content":{"application/json":{"schema":{"type":"object","required":["kind","job_id","replays","reason"],"properties":{
              "kind":{"type":"string"},"job_id":{"type":"string"},"replays":{"type":"integer"},"reason":{"type":"string","maxLength":512}
            }}}}},
            "responses":{"202":{"description":"Queued"},"403":{"description":"Global admin required"},"409":{"description":"Stale job"}}}}),
    );
    map.insert(
        "/api/v1/stats".to_string(),
        json!({
            "get": {
                "operationId": "getStats",
                "tags": ["System"],
                "summary": "Runtime backend info and metric counters",
                "responses": {
                    "200": json_response("Runtime statistics snapshot", schema_ref("StatsResponse"))
                }
            }
        }),
    );
    map.insert(
        "/api/v1/overview".to_string(),
        json!({
            "get": {
                "operationId": "getOverview",
                "tags": ["System"],
                "summary": "All pool, online worker and enabled rule counts with a five-pool preview",
                "responses": merge_responses(
                    json!({ "200": json_response("Storage snapshot", schema_ref("Overview")) }),
                    std_errors.clone()
                )
            }
        }),
    );
    map.insert(
        "/api/v1/flows".to_string(),
        json!({
            "get": {
                "operationId": "listFlows",
                "tags": ["Flows & Runs"],
                "summary": "List registered flows",
                "parameters": pagination_params(),
                "responses": merge_responses(
                    json!({
                        "200": json_response("List of flows", json!({
                            "type": "object",
                            "required": ["flows"],
                            "properties": {
                                "flows": { "type": "array", "items": schema_ref("Flow") }
                            }
                        }))
                    }),
                    std_errors.clone()
                )
            },
            "post": {
                "operationId": "upsertFlow",
                "tags": ["Flows & Runs"],
                "summary": "Register or update a flow",
                "requestBody": {
                    "required": true,
                    "content": {
                        "application/json": {
                            "schema": {
                                "type": "object",
                                "required": ["name"],
                                "properties": {
                                    "namespace": { "type": "string", "default": "default" },
                                    "name": { "type": "string" },
                                    "labels": {
                                        "type": ["object", "null"],
                                        "additionalProperties": true,
                                        "description": "Omit or send null to preserve labels. An object replaces all labels. Send {} to clear them."
                                    }
                                }
                            }
                        }
                    }
                },
                "responses": merge_responses(
                    json!({
                        "200": json_response("Upserted flow", json!({
                            "type": "object",
                            "required": ["flow"],
                            "properties": {
                                "flow": schema_ref("Flow")
                            }
                        }))
                    }),
                    std_errors.clone()
                )
            }
        }),
    );
    map.insert(
        "/api/v1/flow-runs".to_string(),
        json!({
            "get": {
                "operationId": "listFlowRuns",
                "tags": ["Flows & Runs"],
                "summary": "List flow runs",
                "description": "Supports filtering by `flow_id` and `state_type` with offset pagination.",
                "parameters": flow_runs_params,
                "responses": merge_responses(
                    json!({
                        "200": json_response("Filtered flow runs", json!({
                            "type": "object",
                            "required": ["flow_runs"],
                            "properties": {
                                "flow_runs": { "type": "array", "items": schema_ref("FlowRun") }
                            }
                        }))
                    }),
                    std_errors.clone()
                )
            }
        }),
    );
    map.insert(
        "/api/v1/flow-runs/{id}".to_string(),
        json!({
            "get": {
                "operationId": "getFlowRun",
                "tags": ["Flows & Runs"],
                "summary": "Get flow run and its task runs",
                "parameters": [path_id_param("id", "Flow run UUID.")],
                "responses": merge_responses(
                    json!({
                        "200": json_response("Flow run details", json!({
                            "type": "object",
                            "required": ["flow_run", "task_runs", "artifacts"],
                            "properties": {
                                "flow_run": schema_ref("FlowRun"),
                                "task_runs": { "type": "array", "items": schema_ref("TaskRun") },
                                "artifacts": { "type": "array", "items": schema_ref("Artifact") }
                            }
                        }))
                    }),
                    std_errors.clone()
                )
            }
        }),
    );
    map.insert(
        "/api/v1/flow-runs/{id}/transitions".to_string(),
        json!({
            "get": {
                "operationId": "listFlowRunTransitions",
                "tags": ["Flows & Runs"],
                "summary": "List state transition audit trail",
                "parameters": [path_id_param("id", "Flow run UUID.")],
                "responses": merge_responses(
                    json!({
                        "200": json_response("Chronological state transitions", json!({
                            "type": "object",
                            "required": ["transitions"],
                            "properties": {
                                "transitions": { "type": "array", "items": schema_ref("StateTransition") }
                            }
                        }))
                    }),
                    std_errors.clone()
                )
            }
        }),
    );
    map.insert(
        "/api/v1/flow-runs/{id}/logs".to_string(),
        json!({
            "get": {
                "operationId": "listFlowRunLogs",
                "tags": ["Flows & Runs"],
                "summary": "List execution logs for a flow run",
                "parameters": logs_params,
                "responses": merge_responses(
                    json!({
                        "200": json_response("Structured log entries", json!({
                            "type": "object",
                            "required": ["logs"],
                            "properties": {
                                "logs": { "type": "array", "items": schema_ref("LogEntry") }
                            }
                        }))
                    }),
                    std_errors.clone()
                )
            }
        }),
    );
    let attempt = json!({
        "type":"object","required":["flow_run","resumed_from"],
        "properties":{"flow_run":schema_ref("FlowRun"),"resumed_from":{"type":"string","format":"uuid"}}
    });
    map.insert(
        "/api/v1/flow-runs/{id}/resume".to_string(),
        json!({"post":{
            "operationId":"resumeFlowRun", "tags":["Flows & Runs"],
            "summary":"Re-enter a failed or crashed deployment with the original parameters",
            "parameters":[path_id_param("id","Source flow run UUID.")],
            "requestBody":{"required":true,"content":{"application/json":{"schema":{
                "type":"object","additionalProperties":false,"required":["execution_id"],
                "properties":{"execution_id":{"type":"string","description":"Must match the original execution_id parameter."}}
            }}}},
            "responses":merge_responses(json!({
                "200":json_response("Existing recovery attempt",attempt.clone()),
                "201":json_response("Scheduled recovery attempt",attempt)
            }),error_responses())
        }}),
    );
    map.insert(
        "/api/v1/flow-runs/{id}/cancel".to_string(),
        json!({
            "post": {
                "operationId": "cancelFlowRun",
                "tags": ["Flows & Runs"],
                "summary": "Cancel a flow run",
                "description": "Transitions a non-terminal run toward cancelling/cancelled and broadcasts a cancellation signal over gRPC.",
                "parameters": [path_id_param("id", "Flow run UUID.")],
                "requestBody": {
                    "required": false,
                    "content": {
                        "application/json": {
                            "schema": schema_ref("CancelRequest"),
                            "example": { "reason": "cancelled via API docs" }
                        }
                    }
                },
                "responses": merge_responses(
                    json!({
                        "200": json_response("Updated flow run", json!({
                            "type": "object",
                            "required": ["flow_run"],
                            "properties": {
                                "flow_run": schema_ref("FlowRun")
                            }
                        }))
                    }),
                    std_errors.clone()
                )
            }
        }),
    );
    map.insert(
        "/api/v1/deployments".to_string(),
        json!({
            "get": {
                "operationId": "listDeployments",
                "tags": ["Deployments"],
                "summary": "List deployments",
                "parameters": pagination_params(),
                "responses": merge_responses(
                    json!({
                        "200": json_response("List of deployments", json!({
                            "type": "object",
                            "required": ["deployments"],
                            "properties": {
                                "deployments": { "type": "array", "items": schema_ref("Deployment") }
                            }
                        }))
                    }),
                    std_errors.clone()
                )
            },
            "post": {
                "operationId": "upsertDeployment",
                "tags": ["Deployments"],
                "summary": "Create or update a deployment",
                "description": "Upserts a deployment keyed by `(flow_id, name)` and increments its version on update.",
                "requestBody": {
                    "required": true,
                    "content": {
                        "application/json": {
                            "schema": schema_ref("UpsertDeploymentRequest"),
                            "example": {
                                "flow_id": "01950000-0000-7000-8000-000000000001",
                                "work_pool_id": null,
                                "name": "nightly-etl",
                                "schedule": {
                                    "kind": "cron",
                                    "expression": "0 2 * * *",
                                    "timezone": "UTC"
                                },
                                "parameters": { "env": "prod" },
                                "paused": false
                            }
                        }
                    }
                },
                "responses": merge_responses(
                    json!({
                        "200": json_response("Upserted deployment", json!({
                            "type": "object",
                            "required": ["deployment"],
                            "properties": {
                                "deployment": schema_ref("Deployment")
                            }
                        }))
                    }),
                    std_errors.clone()
                )
            }
        }),
    );
    map.insert(
        "/api/v1/deployments/upcoming".to_string(),
        json!({
            "get": {
                "operationId": "listUpcomingDeployments",
                "tags": ["Deployments"],
                "summary": "List upcoming scheduled runs across active deployments",
                "parameters": [
                    {
                        "name": "limit",
                        "in": "query",
                        "required": false,
                        "schema": { "type": "integer", "minimum": 1, "maximum": 100, "default": 20 }
                    },
                    {
                        "name": "horizon_hours",
                        "in": "query",
                        "required": false,
                        "schema": { "type": "integer", "minimum": 1, "maximum": 720, "default": 168 }
                    }
                ],
                "responses": merge_responses(
                    json!({
                        "200": json_response("Upcoming scheduled occurrences sorted ascending", json!({
                            "type": "object",
                            "required": ["upcoming"],
                            "properties": {
                                "upcoming": {
                                    "type": "array",
                                    "items": {
                                        "type": "object",
                                        "required": ["deployment_id", "deployment_name", "flow_id", "scheduled_time", "schedule"],
                                        "properties": {
                                            "deployment_id": { "type": "string", "format": "uuid" },
                                            "deployment_name": { "type": "string" },
                                            "flow_id": { "type": "string", "format": "uuid" },
                                            "work_pool_id": { "type": ["string", "null"], "format": "uuid" },
                                            "work_queue_id": { "type": ["string", "null"], "format": "uuid" },
                                            "scheduled_time": { "type": "string", "format": "date-time" },
                                            "schedule": { "type": "object" }
                                        }
                                    }
                                }
                            }
                        }))
                    }),
                    std_errors.clone()
                )
            }
        }),
    );
    map.insert(
        "/api/v1/schedules/preview".to_string(),
        json!({
            "post": {
                "operationId": "previewSchedules",
                "tags": ["Deployments"],
                "summary": "Validate schedules and preview upcoming run timestamps",
                "requestBody": {
                    "required": true,
                    "content": {
                        "application/json": {
                            "schema": {
                                "type": "object",
                                "required": ["schedules"],
                                "properties": {
                                    "schedules": { "type": "array", "maxItems": 32, "items": schema_ref("Schedule") },
                                    "default_anchor": {
                                        "type": ["string", "null"],
                                        "format": "date-time",
                                        "description": "Use the existing deployment creation time for schedules without anchor_time or DTSTART. Defaults to the current time."
                                    },
                                    "count": { "type": "integer", "minimum": 1, "maximum": 25, "default": 5 },
                                    "horizon_hours": { "type": "integer", "minimum": 1, "maximum": 8760, "default": 720 }
                                }
                            }
                        }
                    }
                },
                "responses": merge_responses(
                    json!({
                        "200": json_response("Merged deduplicated upcoming occurrences", json!({
                            "type": "object",
                            "required": ["occurrences"],
                            "properties": {
                                "occurrences": {
                                    "type": "array",
                                    "items": { "type": "string", "format": "date-time" }
                                }
                            }
                        }))
                    }),
                    std_errors.clone()
                )
            }
        }),
    );
    map.insert(
        "/api/v1/deployments/{id}".to_string(),
        json!({
            "delete": {
                "operationId": "deleteDeployment",
                "tags": ["Deployments"],
                "summary": "Delete a deployment",
                "parameters": [path_id_param("id", "Deployment UUID.")],
                "responses": merge_responses(
                    json!({
                        "200": json_response("Deletion result", json!({
                            "type": "object",
                            "required": ["deleted"],
                            "properties": {
                                "deleted": { "type": "boolean" }
                            }
                        }))
                    }),
                    std_errors.clone()
                )
            }
        }),
    );
    map.insert(
        "/api/v1/deployments/{id}/run".to_string(),
        json!({
            "post": {
                "operationId": "triggerDeployment",
                "tags": ["Deployments"],
                "summary": "Trigger a deployment run",
                "description": "Creates a new `Scheduled` flow run using the deployment's parameters (or overrides in the request body) and notifies subscribed workers.",
                "parameters": [path_id_param("id", "Deployment UUID.")],
                "requestBody": {
                    "required": false,
                    "content": {
                        "application/json": {
                            "schema": schema_ref("TriggerDeploymentRequest"),
                            "example": {
                                "name": "manual-backfill",
                                "parameters": { "partition": "2026-12-30" }
                            }
                        }
                    }
                },
                "responses": merge_responses(
                    json!({
                        "201": json_response("Scheduled flow run created", json!({
                            "type": "object",
                            "required": ["flow_run"],
                            "properties": {
                                "flow_run": schema_ref("FlowRun")
                            }
                        }))
                    }),
                    std_errors.clone()
                )
            }
        }),
    );
    map.insert(
        "/api/v1/deployments/{id}/backfill".to_string(),
        json!({
            "post": {
                "operationId": "backfillDeployment",
                "tags": ["Deployments"],
                "summary": "Backfill scheduled deployment runs",
                "description": "Creates idempotent `Scheduled` flow runs across `[start_time, end_time]` using the deployment's schedule.",
                "parameters": [path_id_param("id", "Deployment UUID.")],
                "requestBody": {
                    "required": true,
                    "content": {
                        "application/json": {
                            "schema": schema_ref("BackfillDeploymentRequest"),
                            "example": {
                                "start_time": "2026-12-29T00:00:00Z",
                                "end_time": "2026-12-30T00:00:00Z",
                                "max_runs": 24
                            }
                        }
                    }
                },
                "responses": merge_responses(
                    json!({
                        "201": json_response("Backfill runs scheduled", json!({
                            "type": "object",
                            "required": ["flow_runs", "count"],
                            "properties": {
                                "flow_runs": { "type": "array", "items": schema_ref("FlowRun") },
                                "count": { "type": "integer" }
                            }
                        }))
                    }),
                    std_errors.clone()
                )
            }
        }),
    );
    wait_paths(&mut map);
    let checkpoint_response = json_response(
        "Current checkpoint",
        json!({
            "type": "object", "required": ["revision", "updated_at_ms", "value"],
            "properties": {
                "revision": {"type":"integer", "minimum":1},
                "updated_at_ms": {"type":"integer"}, "value": {}
            }
        }),
    );
    let checkpoint_params = ["execution", "step"].map(|name| {
        json!({
            "name": name, "in":"path", "required":true,
            "schema":{"type":"string", "pattern":"^[A-Za-z0-9][A-Za-z0-9._:-]{0,159}$"}
        })
    });
    map.insert(
        "/api/v1/checkpoints/{execution}".to_string(),
        json!({"get":{
            "operationId":"listCheckpoints", "tags":["Flows & Runs"],
            "summary":"Page through checkpoint metadata without payloads (operator)",
            "parameters":[checkpoint_params[0],
                {"name":"after","in":"query","description":"Exclusive step cursor","schema":{"type":"string"}},
                {"name":"limit","in":"query","schema":{"type":"integer","minimum":1,"maximum":200,"default":50}}
            ],
            "responses":merge_responses(json!({"200":json_response("Checkpoint metadata",json!({
                "type":"object","required":["checkpoints"],"properties":{
                    "checkpoints":{"type":"array","items":{
                        "type":"object","required":["step","revision","updated_at_ms"],
                        "properties":{"step":{"type":"string"},"revision":{"type":"integer"},"updated_at_ms":{"type":"integer"}}
                    }}
                }
            }))}),error_responses())
        }}),
    );
    map.insert(
        "/api/v1/checkpoints/{execution}/{step}".to_string(),
        json!({
            "get": {
                "parameters": checkpoint_params,
                "operationId":"getCheckpoint", "tags":["Flows & Runs"],
                "summary":"Read a logical step checkpoint (operator)",
                "responses":merge_responses(json!({"200":checkpoint_response}), error_responses())
            },
            "put": {
                "parameters": checkpoint_params,
                "operationId":"saveCheckpoint", "tags":["Flows & Runs"],
                "summary":"Save with the current revision or zero to create (operator)",
                "requestBody":{"required":true,"content":{"application/json":{"schema":{
                    "type":"object", "additionalProperties":false,
                    "required":["expected_revision","value"],
                    "properties":{"expected_revision":{"type":"integer","minimum":0},"value":{}}
                }}}},
                "responses":merge_responses(json!({"200":checkpoint_response}), error_responses())
            }
        }),
    );
    map.insert(
        "/api/v1/variables".to_string(),
        json!({
            "get": {
                "operationId": "listVariables",
                "tags": ["Variables"],
                "summary": "List variables (secret values masked)",
                "parameters": pagination_params(),
                "responses": merge_responses(
                    json!({
                        "200": json_response("List of variables", json!({
                            "type": "object",
                            "required": ["variables"],
                            "properties": {
                                "variables": { "type": "array", "items": schema_ref("Variable") }
                            }
                        }))
                    }),
                    std_errors.clone()
                )
            },
            "post": {
                "operationId": "upsertVariable",
                "tags": ["Variables"],
                "summary": "Create or update a variable or secret",
                "requestBody": {
                    "required": true,
                    "content": {
                        "application/json": {
                            "schema": schema_ref("UpsertVariableRequest"),
                            "example": {
                                "key": "warehouse_dsn",
                                "value": "postgres://reader:secret@dw:5432/analytics",
                                "is_secret": true,
                                "description": "Analytics warehouse connection string"
                            }
                        }
                    }
                },
                "responses": merge_responses(
                    json!({
                        "200": json_response("Upserted variable (secret values masked)", json!({
                            "type": "object",
                            "required": ["variable"],
                            "properties": {
                                "variable": schema_ref("Variable")
                            }
                        }))
                    }),
                    std_errors.clone()
                )
            }
        }),
    );
    map.insert(
        "/api/v1/variables/{key}".to_string(),
        json!({
            "get": {
                "operationId": "getVariable",
                "tags": ["Variables"],
                "summary": "Get variable by key (decrypts secrets when configured)",
                "parameters": [
                    {
                        "name": "key",
                        "in": "path",
                        "required": true,
                        "schema": { "type": "string" }
                    }
                ],
                "responses": merge_responses(
                    json!({
                        "200": json_response("Variable record", json!({
                            "type": "object",
                            "required": ["variable"],
                            "properties": {
                                "variable": schema_ref("Variable")
                            }
                        }))
                    }),
                    std_errors.clone()
                )
            },
            "delete": {
                "operationId": "deleteVariable",
                "tags": ["Variables"],
                "summary": "Delete variable by key",
                "parameters": [
                    {
                        "name": "key",
                        "in": "path",
                        "required": true,
                        "schema": { "type": "string" }
                    }
                ],
                "responses": merge_responses(
                    json!({
                        "200": json_response("Variable deleted", json!({
                            "type": "object",
                            "required": ["deleted"],
                            "properties": {
                                "deleted": { "type": "boolean" }
                            }
                        }))
                    }),
                    std_errors.clone()
                )
            }
        }),
    );
    let ws_header_param = json!({ "$ref": "#/components/parameters/WorkspaceHeader" });
    let limit_param = |default: u32| {
        json!({
            "name": "limit", "in": "query", "required": false,
            "schema": { "type": "integer", "minimum": 1, "maximum": 1000, "default": default }
        })
    };
    let offset_param = json!({
        "name": "offset", "in": "query", "required": false,
        "schema": { "type": "integer", "minimum": 0, "default": 0 }
    });
    let slug_param = |name: &str, desc: &str| {
        json!({
            "name": name, "in": "path", "required": true, "description": desc,
            "schema": { "type": "string", "minLength": 1 }
        })
    };
    let json_body = |schema: Value, example: Value| {
        json!({
            "required": true,
            "content": { "application/json": { "schema": schema, "example": example } }
        })
    };
    let ok_any = merge_responses(
        json!({ "200": json_response("OK", json!({ "type": "object", "additionalProperties": true })) }),
        std_errors.clone(),
    );
    let created_any = merge_responses(
        json!({ "201": json_response("Created", json!({ "type": "object", "additionalProperties": true })) }),
        std_errors.clone(),
    );

    map.insert(
        "/api/v1/logs".to_string(),
        json!({
            "get": {
                "operationId": "queryLogs",
                "tags": ["Logs"],
                "summary": "Search logs across flow/task runs",
                "parameters": global_logs_params,
                "responses": ok_any.clone(),
            },
            "post": {
                "operationId": "ingestLogs",
                "tags": ["Logs"],
                "summary": "Ingest structured log entries (single entry or `{ \"logs\": [...] }` batch)",
                "requestBody": json_body(
                    json!({
                        "oneOf": [
                            {
                                "type": "object",
                                "required": ["logs"],
                                "properties": { "logs": { "type": "array", "items": schema_ref("IngestLogItem") } }
                            },
                            schema_ref("IngestLogItem")
                        ]
                    }),
                    json!({
                        "logs": [{
                            "flow_run_id": null,
                            "level": "INFO",
                            "logger_name": "app",
                            "message": "pipeline started"
                        }]
                    })
                ),
                "responses": created_any.clone(),
            }
        }),
    );
    map.insert(
        "/api/v1/logs/stream".to_string(),
        json!({
            "get": {
                "operationId": "streamLogs",
                "tags": ["Logs"],
                "summary": "Real-time SSE log stream",
                "parameters": global_logs_params.iter()
                    .filter(|p| p["name"] != "limit" && p["name"] != "offset")
                    .cloned()
                    .chain([json!({
                        "name": "report_gaps",
                        "in": "query",
                        "required": false,
                        "description": "Opt in to an SSE gap event with {} data when the shared log buffer overruns. Reconcile with GET /api/v1/logs.",
                        "schema": { "type": "boolean", "default": false }
                    })])
                    .collect::<Vec<_>>(),
                "responses": merge_responses(
                    json!({
                        "200": {
                            "description": "Server-Sent Events stream of `LogEntry` JSON frames",
                            "content": { "text/event-stream": { "schema": { "type": "string" } } }
                        }
                    }),
                    std_errors.clone(),
                ),
            }
        }),
    );
    map.insert(
        "/api/v1/artifacts".to_string(),
        json!({
            "get": {
                "operationId": "listArtifacts",
                "tags": ["Artifacts"],
                "summary": "List run/task artifacts",
                "parameters": [
                    { "name": "flow_run_id", "in": "query", "required": false, "schema": { "type": "string", "format": "uuid" } },
                    { "name": "task_run_id", "in": "query", "required": false, "schema": { "type": "string", "format": "uuid" } },
                    { "name": "key", "in": "query", "required": false, "schema": { "type": "string" } },
                    { "name": "kind", "in": "query", "required": false, "schema": { "type": "string", "enum": ["markdown", "table", "link", "progress", "json"] } },
                    limit_param(100),
                    offset_param.clone(),
                ],
                "responses": merge_responses(
                    json!({
                        "200": json_response("List of artifacts", json!({
                            "type": "object",
                            "required": ["artifacts"],
                            "properties": { "artifacts": { "type": "array", "items": schema_ref("Artifact") } }
                        }))
                    }),
                    std_errors.clone(),
                ),
            },
            "post": {
                "operationId": "createArtifact",
                "tags": ["Artifacts"],
                "summary": "Create a visual artifact",
                "requestBody": json_body(
                    json!({
                        "type": "object",
                        "required": ["kind", "data"],
                        "properties": {
                            "key": { "type": ["string", "null"] },
                            "kind": { "type": "string", "enum": ["markdown", "table", "link", "progress", "json"] },
                            "flow_run_id": { "type": ["string", "null"], "format": "uuid" },
                            "task_run_id": { "type": ["string", "null"], "format": "uuid" },
                            "description": { "type": ["string", "null"] },
                            "data": {}
                        }
                    }),
                    json!({ "key": "summary", "kind": "markdown", "description": "Run report", "data": { "markdown": "# OK" } })
                ),
                "responses": created_any.clone(),
            }
        }),
    );
    map.insert(
        "/api/v1/artifacts/{id}".to_string(),
        json!({
            "get": {
                "operationId": "getArtifact",
                "tags": ["Artifacts"],
                "summary": "Get artifact by ID",
                "parameters": [path_id_param("id", "Artifact UUID.")],
                "responses": merge_responses(
                    json!({ "200": json_response("Artifact detail", json!({ "type": "object", "required": ["artifact"], "properties": { "artifact": schema_ref("Artifact") } })) }),
                    std_errors.clone(),
                ),
            },
            "delete": {
                "operationId": "deleteArtifact",
                "tags": ["Artifacts"],
                "summary": "Delete artifact by ID",
                "parameters": [path_id_param("id", "Artifact UUID.")],
                "responses": merge_responses(
                    json!({ "200": json_response("Deletion result", json!({ "type": "object", "required": ["deleted"], "properties": { "deleted": { "type": "boolean" } } })) }),
                    std_errors.clone(),
                ),
            }
        }),
    );
    map.insert(
        "/api/v1/block-types".to_string(),
        json!({
            "get": {
                "operationId": "listBlockTypes",
                "tags": ["Blocks"],
                "summary": "List built-in and custom block types",
                "responses": ok_any.clone(),
            },
            "post": {
                "operationId": "upsertBlockType",
                "tags": ["Blocks"],
                "summary": "Create or update a custom block type",
                "requestBody": json_body(
                    json!({
                        "type": "object",
                        "required": ["slug", "display_name", "schema"],
                        "properties": {
                            "slug": { "type": "string" },
                            "display_name": { "type": "string" },
                            "description": { "type": ["string", "null"] },
                            "schema": { "type": "object", "additionalProperties": true },
                            "secret_fields": { "type": "array", "items": { "type": "string" } }
                        }
                    }),
                    json!({
                        "slug": "custom-api",
                        "display_name": "Custom API",
                        "schema": { "type": "object", "properties": { "token": { "type": "string" } } },
                        "secret_fields": ["token"]
                    })
                ),
                "responses": ok_any.clone(),
            }
        }),
    );
    map.insert(
        "/api/v1/blocks".to_string(),
        json!({
            "get": {
                "operationId": "listBlocks",
                "tags": ["Blocks"],
                "summary": "List block documents (secret fields masked)",
                "parameters": [
                    { "name": "block_type_slug", "in": "query", "required": false, "schema": { "type": "string" } },
                    limit_param(100),
                    offset_param.clone(),
                ],
                "responses": ok_any.clone(),
            },
            "post": {
                "operationId": "upsertBlock",
                "tags": ["Blocks"],
                "summary": "Create or update a typed block document",
                "requestBody": json_body(
                    json!({
                        "type": "object",
                        "required": ["block_type_slug", "name", "data"],
                        "properties": {
                            "block_type_slug": { "type": "string" },
                            "name": { "type": "string" },
                            "description": { "type": ["string", "null"] },
                            "data": { "type": "object", "additionalProperties": true }
                        }
                    }),
                    json!({ "block_type_slug": "secret-credential", "name": "api-tok", "data": { "value": "secret" } })
                ),
                "responses": ok_any.clone(),
            }
        }),
    );
    map.insert(
        "/api/v1/blocks/{type_slug}/{name}".to_string(),
        json!({
            "get": {
                "operationId": "getBlock",
                "tags": ["Blocks"],
                "summary": "Get block document (decrypts secret fields)",
                "parameters": [
                    slug_param("type_slug", "Block type slug."),
                    slug_param("name", "Block document name."),
                ],
                "responses": ok_any.clone(),
            },
            "delete": {
                "operationId": "deleteBlock",
                "tags": ["Blocks"],
                "summary": "Delete block document",
                "parameters": [
                    slug_param("type_slug", "Block type slug."),
                    slug_param("name", "Block document name."),
                ],
                "responses": merge_responses(
                    json!({ "200": json_response("Deletion result", json!({ "type": "object", "required": ["deleted"], "properties": { "deleted": { "type": "boolean" } } })) }),
                    std_errors.clone(),
                ),
            }
        }),
    );
    map.insert(
        "/api/v1/automations/{id}".to_string(),
        json!({
            "delete": {
                "operationId": "deleteAutomation",
                "tags": ["Automations"],
                "summary": "Delete an automation rule",
                "parameters": [path_id_param("id", "Automation UUID.")],
                "responses": merge_responses(
                    json!({ "200": json_response("Deletion result", json!({ "type": "object", "required": ["deleted"], "properties": { "deleted": { "type": "boolean" } } })) }),
                    std_errors.clone(),
                ),
            }
        }),
    );
    map.insert(
        "/api/v1/auth/whoami".to_string(),
        json!({
            "get": {
                "operationId": "authWhoami",
                "tags": ["Governance"],
                "summary": "Inspect authenticated principal, role, and workspace",
                "parameters": [ws_header_param.clone()],
                "responses": ok_any.clone(),
            }
        }),
    );
    map.insert(
        "/api/v1/auth/keys".to_string(),
        json!({
            "get": {
                "operationId": "listApiKeys",
                "tags": ["Governance"],
                "summary": "List scoped API keys (hashes excluded)",
                "parameters": [ws_header_param.clone()],
                "responses": ok_any.clone(),
            },
            "post": {
                "operationId": "createApiKey",
                "tags": ["Governance"],
                "summary": "Create scoped API key (returns plaintext once)",
                "parameters": [ws_header_param.clone()],
                "requestBody": json_body(
                    json!({
                        "type": "object",
                        "required": ["name"],
                        "properties": {
                            "name": { "type": "string" },
                            "role": { "type": "string", "enum": ["viewer", "operator", "admin"], "default": "operator" },
                            "workspace": { "type": "string", "default": "default" },
                            "expires_at": { "type": ["string", "null"], "format": "date-time" }
                        }
                    }),
                    json!({ "name": "ci-bot", "role": "operator", "workspace": "default" })
                ),
                "responses": created_any.clone(),
            }
        }),
    );
    map.insert(
        "/api/v1/auth/keys/{id}".to_string(),
        json!({
            "delete": {
                "operationId": "revokeApiKey",
                "tags": ["Governance"],
                "summary": "Revoke an API key",
                "parameters": [ws_header_param.clone(), path_id_param("id", "API key UUID.")],
                "responses": merge_responses(
                    json!({ "200": json_response("Revocation result", json!({ "type": "object", "required": ["revoked"], "properties": { "revoked": { "type": "boolean" } } })) }),
                    std_errors.clone(),
                ),
            }
        }),
    );
    map.insert(
        "/api/v1/workspaces".to_string(),
        json!({
            "get": {
                "operationId": "listWorkspaces",
                "tags": ["Governance"],
                "summary": "List workspaces",
                "parameters": [ws_header_param.clone()],
                "responses": ok_any.clone(),
            },
            "post": {
                "operationId": "upsertWorkspace",
                "tags": ["Governance"],
                "summary": "Create or update a workspace",
                "parameters": [ws_header_param.clone()],
                "requestBody": json_body(
                    json!({
                        "type": "object",
                        "required": ["name"],
                        "properties": {
                            "name": { "type": "string" },
                            "description": { "type": ["string", "null"] }
                        }
                    }),
                    json!({ "name": "staging", "description": "Staging environment" })
                ),
                "responses": ok_any.clone(),
            }
        }),
    );
    map.insert(
        "/api/v1/workspaces/{name}".to_string(),
        json!({
            "delete": {
                "operationId": "deleteWorkspace",
                "tags": ["Governance"],
                "summary": "Delete a workspace",
                "parameters": [ws_header_param.clone(), slug_param("name", "Workspace name.")],
                "responses": merge_responses(
                    json!({ "200": json_response("Deletion result", json!({ "type": "object", "required": ["deleted"], "properties": { "deleted": { "type": "boolean" } } })) }),
                    std_errors.clone(),
                ),
            }
        }),
    );
    map.insert(
        "/api/v1/audit-logs".to_string(),
        json!({
            "get": {
                "operationId": "listAuditLogs",
                "tags": ["Governance"],
                "summary": "Query immutable audit logs",
                "parameters": [
                    ws_header_param,
                    { "name": "actor", "in": "query", "required": false, "schema": { "type": "string" } },
                    { "name": "workspace", "in": "query", "required": false, "schema": { "type": "string" } },
                    { "name": "method", "in": "query", "required": false, "schema": { "type": "string" } },
                    { "name": "since", "in": "query", "required": false, "schema": { "type": "string", "format": "date-time" } },
                    { "name": "until", "in": "query", "required": false, "schema": { "type": "string", "format": "date-time" } },
                    limit_param(100),
                    offset_param,
                ],
                "responses": ok_any,
            }
        }),
    );
    let exact_name = json!({
        "name": "name", "in": "query", "required": false,
        "description": "Return only the pool or queue with this exact name.",
        "schema": { "type": "string" }
    });
    let mut pool_params = pagination_params();
    pool_params.push(exact_name.clone());
    pool_params.push(json!({
        "name": "summary", "in": "query", "required": false,
        "description": "Only include id, name, pool_type and paused. Omit job templates and timestamps.",
        "schema": { "type": "boolean", "default": false }
    }));
    map.insert(
        "/api/v1/work-pools/{id}/queues".to_string(),
        json!({
            "get": {
                "operationId": "listWorkQueues",
                "tags": ["Work Pools"],
                "summary": "List work queues in a work pool",
                "parameters": [path_id_param("id", "Work pool UUID."), exact_name],
                "responses": merge_responses(
                    json!({
                        "200": json_response("List of work queues ordered by priority", json!({
                            "type": "object",
                            "required": ["work_queues"],
                            "properties": {
                                "work_queues": { "type": "array", "items": schema_ref("WorkQueue") }
                            }
                        }))
                    }),
                    std_errors.clone()
                )
            },
            "post": {
                "operationId": "upsertWorkQueue",
                "tags": ["Work Pools"],
                "summary": "Create or update a work queue in a work pool",
                "parameters": [path_id_param("id", "Work pool UUID.")],
                "requestBody": {
                    "required": true,
                    "content": {
                        "application/json": {
                            "schema": schema_ref("UpsertWorkQueueRequest")
                        }
                    }
                },
                "responses": merge_responses(
                    json!({
                        "200": json_response("Upserted work queue", json!({
                            "type": "object",
                            "required": ["work_queue"],
                            "properties": {
                                "work_queue": schema_ref("WorkQueue")
                            }
                        }))
                    }),
                    std_errors.clone()
                )
            }
        }),
    );
    map.insert(
        "/api/v1/work-queues/{id}".to_string(),
        json!({
            "get": {
                "operationId": "getWorkQueue",
                "tags": ["Work Pools"],
                "summary": "Get a work queue by ID",
                "parameters": [path_id_param("id", "Work queue UUID.")],
                "responses": merge_responses(
                    json!({
                        "200": json_response("Work queue details", json!({
                            "type": "object",
                            "required": ["work_queue"],
                            "properties": {
                                "work_queue": schema_ref("WorkQueue")
                            }
                        }))
                    }),
                    std_errors.clone()
                )
            },
            "delete": {
                "operationId": "deleteWorkQueue",
                "tags": ["Work Pools"],
                "summary": "Delete a work queue",
                "parameters": [path_id_param("id", "Work queue UUID.")],
                "responses": merge_responses(
                    json!({
                        "200": json_response("Deletion result", json!({
                            "type": "object",
                            "required": ["deleted"],
                            "properties": {
                                "deleted": { "type": "boolean" }
                            }
                        }))
                    }),
                    std_errors.clone()
                )
            }
        }),
    );
    map.insert(
        "/api/v1/work-pools".to_string(),
        json!({
            "get": {
                "operationId": "listWorkPools",
                "tags": ["Work Pools"],
                "summary": "List work pools",
                "parameters": pool_params,
                "responses": merge_responses(
                    json!({
                        "200": json_response("List of work pools", json!({
                            "type": "object",
                            "required": ["work_pools"],
                            "properties": {
                                "work_pools": {
                                    "type": "array",
                                    "items": { "oneOf": [schema_ref("WorkPool"), schema_ref("WorkPoolSummary")] }
                                }
                            }
                        }))
                    }),
                    std_errors.clone()
                )
            },
            "post": {
                "operationId": "upsertWorkPool",
                "tags": ["Work Pools"],
                "summary": "Create or update a work pool",
                "description": "Upserts a work pool keyed by unique `name`.",
                "requestBody": {
                    "required": true,
                    "content": {
                        "application/json": {
                            "schema": schema_ref("UpsertWorkPoolRequest"),
                            "example": {
                                "name": "docker-batch",
                                "pool_type": "docker",
                                "base_job_template": {
                                    "image": "python:3.12-slim",
                                    "command": ["python", "-m", "pipeline"]
                                },
                                "paused": false
                            }
                        }
                    }
                },
                "responses": merge_responses(
                    json!({
                        "200": json_response("Upserted work pool", json!({
                            "type": "object",
                            "required": ["work_pool"],
                            "properties": {
                                "work_pool": schema_ref("WorkPool")
                            }
                        }))
                    }),
                    std_errors.clone()
                )
            }
        }),
    );
    map.insert(
        "/api/v1/work-pools/{id}/workers".to_string(),
        json!({
            "get": {
                "operationId": "listWorkers",
                "tags": ["Work Pools"],
                "summary": "List workers in a work pool",
                "parameters": [path_id_param("id", "Work pool UUID.")],
                "responses": merge_responses(
                    json!({
                        "200": json_response("Registered workers", json!({
                            "type": "object",
                            "required": ["workers"],
                            "properties": {
                                "workers": { "type": "array", "items": schema_ref("Worker") },
                                "gpu": {"type":["object","null"],"description":"Optional native GPU requirement, per-worker admission reports and physical device leases."}
                            }
                        }))
                    }),
                    std_errors.clone()
                )
            }
        }),
    );
    map.insert(
        "/api/v1/concurrency-limits".to_string(),
        json!({
            "get": {
                "operationId": "listConcurrencyLimits",
                "tags": ["Concurrency"],
                "summary": "List global concurrency limits",
                "parameters": concurrency_list_params,
                "responses": merge_responses(
                    json!({
                        "200": json_response("List of concurrency limits", json!({
                            "type": "object",
                            "required": ["limits"],
                            "properties": {
                                "limits": { "type": "array", "items": schema_ref("ConcurrencyLimit") }
                            }
                        }))
                    }),
                    std_errors.clone()
                )
            },
            "post": {
                "operationId": "upsertConcurrencyLimit",
                "tags": ["Concurrency"],
                "summary": "Create or update a concurrency limit",
                "description": "Upserts a global concurrency limit keyed by unique `tag`.",
                "requestBody": {
                    "required": true,
                    "content": {
                        "application/json": {
                            "schema": schema_ref("UpsertConcurrencyLimitRequest"),
                            "example": {
                                "tag": "gpu-pool",
                                "max_slots": 4,
                                "slot_decay_per_second": 0.0,
                                "active": true
                            }
                        }
                    }
                },
                "responses": merge_responses(
                    json!({
                        "200": json_response("Upserted concurrency limit", json!({
                            "type": "object",
                            "required": ["limit"],
                            "properties": {
                                "limit": schema_ref("ConcurrencyLimit")
                            }
                        }))
                    }),
                    std_errors.clone()
                )
            }
        }),
    );
    map.insert(
        "/api/v1/events".to_string(),
        json!({
            "get": {
                "operationId": "listEvents",
                "tags": ["Events & Webhooks"],
                "summary": "Query historical domain events",
                "description": "Returns persisted events ordered by `occurred_at DESC, id DESC`.",
                "parameters": events_params,
                "responses": merge_responses(
                    json!({
                        "200": json_response("Persisted domain events", json!({
                            "type": "object",
                            "required": ["events"],
                            "properties": {
                                "events": { "type": "array", "items": schema_ref("Event") }
                            }
                        }))
                    }),
                    std_errors.clone()
                )
            }
        }),
    );
    map.insert(
        "/api/v1/events/stream".to_string(),
        json!({
            "get": {
                "operationId": "streamEvents",
                "tags": ["Events & Webhooks"],
                "summary": "Subscribe to live event stream (SSE)",
                "description": "Server-Sent Events endpoint emitting default `message` events with JSON-encoded `Event` payloads. Use `name_prefix` or `resource_kind` to filter.",
                "parameters": [
                    {
                        "name": "name_prefix",
                        "in": "query",
                        "required": false,
                        "description": "Optional event name prefix filter (`*` matches all).",
                        "schema": { "type": "string" }
                    },
                    {
                        "name": "resource_kind",
                        "in": "query",
                        "required": false,
                        "description": "Optional exact resource_kind filter.",
                        "schema": { "type": "string" }
                    }
                ],
                "responses": merge_responses(
                    json!({
                        "200": {
                            "description": "Live SSE stream of Event JSON payloads",
                            "content": {
                                "text/event-stream": {
                                    "schema": { "type": "string" }
                                }
                            }
                        }
                    }),
                    std_errors.clone()
                )
            }
        }),
    );
    map.insert(
        "/api/v1/automations".to_string(),
        json!({
            "get": {
                "operationId": "listAutomations",
                "tags": ["Automations"],
                "summary": "List automation rules",
                "parameters": pagination_params(),
                "responses": merge_responses(
                    json!({
                        "200": json_response("List of automations", json!({
                            "type": "object",
                            "required": ["automations"],
                            "properties": {
                                "automations": { "type": "array", "items": schema_ref("Automation") }
                            }
                        }))
                    }),
                    std_errors.clone()
                )
            },
            "post": {
                "operationId": "upsertAutomation",
                "tags": ["Automations"],
                "summary": "Create or update an automation rule",
                "description": "Upserts a reactive or proactive automation rule keyed by unique `name`. Note: POST uses `trigger` / `actions`, while GET returns `trigger_spec` / `actions_spec`.",
                "requestBody": {
                    "required": true,
                    "content": {
                        "application/json": {
                            "schema": schema_ref("UpsertAutomationRequest"),
                            "example": {
                                "name": "alert-on-webhook",
                                "enabled": true,
                                "trigger": {
                                    "kind": "reactive",
                                    "event_name_prefix": "rustflow.webhook.demo",
                                    "threshold": 1,
                                    "within_ms": 60000
                                },
                                "actions": [
                                    {
                                        "kind": "log_alert",
                                        "level": "info",
                                        "message": "Webhook received"
                                    }
                                ]
                            }
                        }
                    }
                },
                "responses": merge_responses(
                    json!({
                        "200": json_response("Upserted automation", json!({
                            "type": "object",
                            "required": ["automation"],
                            "properties": {
                                "automation": schema_ref("Automation")
                            }
                        }))
                    }),
                    std_errors.clone()
                )
            }
        }),
    );
    map.insert(
        "/webhooks/{slug}".to_string(),
        json!({
            "post": {
                "operationId": "receiveWebhook",
                "tags": ["Events & Webhooks"],
                "summary": "Ingest inbound webhook event",
                "description": "Persists and fans out an event named `rustflow.webhook.{slug}` with `resource_kind = \"webhook\"` and `resource_id = slug`.",
                "parameters": [
                    {
                        "name": "slug",
                        "in": "path",
                        "required": true,
                        "description": "Webhook endpoint identifier.",
                        "schema": { "type": "string", "minLength": 1 }
                    },
                    {
                        "name": "X-Rustflow-Webhook-Signature",
                        "in": "header",
                        "required": false,
                        "description": "Primary HMAC-SHA256 signature header (`sha256=<hex>`) when `[server.webhook_secrets]` is configured for this slug.",
                        "schema": { "type": "string" }
                    },
                    {
                        "name": "X-Rustflow-Signature-256",
                        "in": "header",
                        "required": false,
                        "description": "Alias for `X-Rustflow-Webhook-Signature` (`sha256=<hex>`).",
                        "schema": { "type": "string" }
                    },
                    {
                        "name":"Idempotency-Key", "in":"header", "required":false,
                        "description":"Scoped to the webhook slug. Reuse with the same JSON to return the original event. Different JSON returns 409.",
                        "schema":{"type":"string","minLength":1,"maxLength":256}
                    },
                    {
                        "name": "X-Rustflow-Webhook-Token",
                        "in": "header",
                        "required": false,
                        "description": "Legacy shared-secret token header accepted when `[server.webhook_secrets]` is configured for this slug.",
                        "schema": { "type": "string" }
                    }
                ],
                "requestBody": {
                    "required": false,
                    "content": {
                        "application/json": {
                            "schema": { "type": "object", "additionalProperties": true },
                            "example": { "source": "docs-explorer", "batch": 1 }
                        }
                    }
                },
                "responses": merge_responses(
                    json!({
                        "202": json_response("Webhook event persisted and published", json!({
                            "type": "object",
                            "required": ["event"],
                            "properties": {
                                "event": schema_ref("Event")
                            }
                        }))
                    }),
                    std_errors.clone()
                )
            }
        }),
    );
    Value::Object(map)
}

fn build_schemas(state_types: &[&str], run_kinds: &[&str]) -> Value {
    let mut map = serde_json::Map::new();
    map.insert(
        "ErrorResponse".to_string(),
        json!({
            "type": "object",
            "required": ["error"],
            "properties": {
                "error": { "type": "string" }
            }
        }),
    );
    map.insert(
        "StateType".to_string(),
        json!({
            "type": "string",
            "enum": state_types
        }),
    );
    map.insert(
        "RunKind".to_string(),
        json!({
            "type": "string",
            "enum": run_kinds
        }),
    );
    map.insert(
        "StatsResponse".to_string(),
        json!({
            "type": "object",
            "required": ["storage_backend", "messaging_broker", "metrics"],
            "properties": {
                "storage_backend": { "type": "string", "examples": ["sqlite", "postgres"] },
                "messaging_broker": { "type": "string", "examples": ["in_memory", "redis", "nats"] },
                "metrics": {
                    "type": "object",
                    "properties": {
                        "wait_wake_scheduled": { "type": "integer" },
                        "wait_wake_conflicts": { "type": "integer" },
                        "wait_wake_failures": { "type": "integer" },
                        "wait_wake_scan_errors": { "type": "integer" },
                        "wait_wake_last_scan_timestamp_seconds": { "type": "integer", "minimum":0 },
                        "flow_runs_created": { "type": "integer" },
                        "flow_runs_completed": { "type": "integer" },
                        "flow_runs_failed": { "type": "integer" },
                        "flow_runs_cancelled": { "type": "integer" },
                        "flow_runs_crashed": { "type": "integer" },
                        "task_runs_created": { "type": "integer" },
                        "task_runs_completed": { "type": "integer" },
                        "task_runs_failed": { "type": "integer" },
                        "events_ingested": { "type": "integer" },
                        "automations_triggered": { "type": "integer" },
                        "webhook_requests": { "type": "integer" }
                    }
                }
            }
        }),
    );
    map.insert(
        "Overview".to_string(),
        json!({
            "type": "object",
            "required": ["work_pool_count", "online_worker_count", "enabled_automation_count", "work_pools"],
            "properties": {
                "work_pool_count": { "type": "integer", "minimum": 0 },
                "online_worker_count": { "type": "integer", "minimum": 0 },
                "enabled_automation_count": { "type": "integer", "minimum": 0 },
                "work_pools": {
                    "type": "array", "maxItems": 5,
                    "description": "First five pools ordered by name. The worker total includes all statuses.",
                    "items": {
                        "type": "object",
                        "required": ["id", "name", "pool_type", "paused", "workers", "online", "draining"],
                        "properties": {
                            "id": { "type": "string", "format": "uuid" },
                            "name": { "type": "string" },
                            "pool_type": { "type": "string" },
                            "paused": { "type": "boolean" },
                            "workers": { "type": "integer", "minimum": 0 },
                            "online": { "type": "integer", "minimum": 0 },
                            "draining": { "type": "integer", "minimum": 0 }
                        }
                    }
                }
            }
        }),
    );
    map.insert(
        "Flow".to_string(),
        json!({
            "type": "object",
            "required": ["id", "namespace", "name", "labels", "created_at", "updated_at"],
            "properties": {
                "id": { "type": "string", "format": "uuid" },
                "namespace": { "type": "string" },
                "name": { "type": "string" },
                "labels": { "type": "object", "additionalProperties": true },
                "created_at": { "type": "string", "format": "date-time" },
                "updated_at": { "type": "string", "format": "date-time" }
            }
        }),
    );
    map.insert(
        "FlowRun".to_string(),
        json!({
            "type": "object",
            "required": [
                "id", "flow_id", "name", "state_type", "state_name",
                "state_details", "parameters", "version", "created_at", "updated_at"
            ],
            "properties": {
                "id": { "type": "string", "format": "uuid" },
                "flow_id": { "type": "string", "format": "uuid" },
                "deployment_id": { "type": ["string", "null"], "format": "uuid" },
                "work_pool_id": { "type": ["string", "null"], "format": "uuid" },
                "work_queue_id": { "type": ["string", "null"], "format": "uuid" },
                "worker_id": { "type": ["string", "null"], "format": "uuid" },
                "parent_task_run_id": { "type": ["string", "null"], "format": "uuid" },
                "root_flow_run_id": { "type": ["string", "null"], "format": "uuid" },
                "name": { "type": "string" },
                "state_type": schema_ref("StateType"),
                "state_name": { "type": "string" },
                "state_message": { "type": ["string", "null"] },
                "state_data_ref": { "type": ["string", "null"] },
                "state_details": { "type": "object", "additionalProperties": true },
                "parameters": { "type": "object", "additionalProperties": true },
                "idempotency_key": { "type": ["string", "null"] },
                "scheduled_start_time": { "type": ["string", "null"], "format": "date-time" },
                "start_time": { "type": ["string", "null"], "format": "date-time" },
                "end_time": { "type": ["string", "null"], "format": "date-time" },
                "version": { "type": "integer" },
                "created_at": { "type": "string", "format": "date-time" },
                "updated_at": { "type": "string", "format": "date-time" }
            }
        }),
    );
    map.insert(
        "TaskRun".to_string(),
        json!({
            "type": "object",
            "required": [
                "id", "flow_run_id", "task_key", "name", "state_type", "state_name",
                "state_details", "attempt", "version", "created_at", "updated_at"
            ],
            "properties": {
                "id": { "type": "string", "format": "uuid" },
                "flow_run_id": { "type": "string", "format": "uuid" },
                "task_key": { "type": "string" },
                "name": { "type": "string" },
                "cache_key": { "type": ["string", "null"] },
                "upstream_task_run_ids": {
                    "type": "array",
                    "items": { "type": "string", "format": "uuid" }
                },
                "state_type": schema_ref("StateType"),
                "state_name": { "type": "string" },
                "state_message": { "type": ["string", "null"] },
                "state_data_ref": { "type": ["string", "null"] },
                "state_details": { "type": "object", "additionalProperties": true },
                "attempt": { "type": "integer" },
                "start_time": { "type": ["string", "null"], "format": "date-time" },
                "end_time": { "type": ["string", "null"], "format": "date-time" },
                "version": { "type": "integer" },
                "created_at": { "type": "string", "format": "date-time" },
                "updated_at": { "type": "string", "format": "date-time" }
            }
        }),
    );
    map.insert(
        "StateTransition".to_string(),
        json!({
            "type": "object",
            "required": ["id", "run_kind", "run_id", "to_state", "state_name", "details", "occurred_at"],
            "properties": {
                "id": { "type": "string", "format": "uuid" },
                "run_kind": schema_ref("RunKind"),
                "run_id": { "type": "string", "format": "uuid" },
                "from_state": { "oneOf": [schema_ref("StateType"), { "type": "null" }] },
                "to_state": schema_ref("StateType"),
                "state_name": { "type": "string" },
                "reason": { "type": ["string", "null"] },
                "details": { "type": "object", "additionalProperties": true },
                "occurred_at": { "type": "string", "format": "date-time" }
            }
        }),
    );
    map.insert(
        "LogEntry".to_string(),
        json!({
            "type": "object",
            "required": ["id", "level", "message", "logger_name", "timestamp"],
            "properties": {
                "id": { "type": "string", "format": "uuid" },
                "flow_run_id": { "type": ["string", "null"], "format": "uuid" },
                "task_run_id": { "type": ["string", "null"], "format": "uuid" },
                "level": { "type": "string" },
                "message": { "type": "string" },
                "logger_name": { "type": "string" },
                "timestamp": { "type": "string", "format": "date-time" }
            }
        }),
    );
    map.insert(
        "IngestLogItem".to_string(),
        json!({
            "type": "object",
            "required": ["message"],
            "properties": {
                "flow_run_id": { "type": ["string", "null"], "format": "uuid" },
                "task_run_id": { "type": ["string", "null"], "format": "uuid" },
                "level": { "type": "string", "default": "INFO" },
                "message": { "type": "string" },
                "logger_name": { "type": "string", "default": "http" },
                "timestamp": { "type": ["string", "null"], "format": "date-time" }
            }
        }),
    );
    map.insert(
        "CancelRequest".to_string(),
        json!({
            "type": "object",
            "properties": {
                "reason": { "type": "string" }
            }
        }),
    );
    map.insert(
        "Schedule".to_string(),
        json!({
            "oneOf": [
                {
                    "type": "object",
                    "required": ["kind", "expression", "timezone"],
                    "properties": {
                        "kind": { "type": "string", "const": "cron" },
                        "expression": { "type": "string" },
                        "timezone": { "type": "string" }
                    }
                },
                {
                    "type": "object",
                    "required": ["kind", "seconds"],
                    "properties": {
                        "kind": { "type": "string", "const": "interval" },
                        "seconds": { "type": "integer", "minimum": 1 },
                        "anchor_time": { "type": ["string", "null"], "format": "date-time" }
                    }
                },
                {
                    "type": "object",
                    "required": ["kind", "rrule", "timezone"],
                    "properties": {
                        "kind": { "type": "string", "const": "rrule" },
                        "rrule": { "type": "string" },
                        "timezone": { "type": "string" }
                    }
                }
            ]
        }),
    );
    let pull_bytes = json!({
        "type": ["integer", "null"], "minimum": 1, "maximum": PullStep::MAX_BYTES,
        "description": "Maximum downloaded bytes for this step, summed across all S3 pages. Defaults to 100 MiB."
    });
    let pull_files = json!({
        "type": ["integer", "null"], "minimum": 1, "maximum": PullStep::MAX_FILES,
        "description": "Maximum archive entries (including directories) or S3 files for this step. Defaults to 10,000."
    });
    map.insert(
        "PullStep".to_string(),
        json!({
            "oneOf": [
                {
                    "type": "object",
                    "required": ["kind", "repository"],
                    "properties": {
                        "kind": { "type": "string", "const": "git_clone" },
                        "repository": { "type": "string", "pattern": "\\S" },
                        "branch": { "type": ["string", "null"] },
                        "commit": { "type": ["string", "null"] },
                        "directory": { "type": ["string", "null"] },
                        "credentials_block": { "type": ["string", "null"] }
                    }
                },
                {
                    "type": "object",
                    "required": ["kind"],
                    "anyOf": [
                        { "required": ["bucket"], "properties": { "bucket": { "type": "string", "pattern": "\\S" } } },
                        { "required": ["s3_bucket_block"], "properties": { "s3_bucket_block": { "type": "string", "pattern": "\\S" } } }
                    ],
                    "properties": {
                        "kind": { "type": "string", "const": "s3_pull" },
                        "max_bytes": pull_bytes,
                        "max_files": pull_files,
                        "bucket": { "type": ["string", "null"] },
                        "prefix": { "type": "string", "default": "" },
                        "s3_bucket_block": { "type": ["string", "null"] },
                        "credentials_block": { "type": ["string", "null"] },
                        "directory": { "type": ["string", "null"] }
                    }
                },
                {
                    "type": "object",
                    "required": ["kind", "url"],
                    "properties": {
                        "kind": { "type": "string", "const": "http_archive" },
                        "max_bytes": pull_bytes,
                        "max_files": pull_files,
                        "url": { "type": "string", "format": "uri", "description": "HTTP or HTTPS archive URL with a host." },
                        "credentials_block": { "type": ["string", "null"] },
                        "directory": { "type": ["string", "null"] }
                    }
                },
                {
                    "type": "object",
                    "required": ["kind", "directory"],
                    "properties": {
                        "kind": { "type": "string", "const": "set_working_directory" },
                        "directory": { "type": "string", "pattern": "\\S" }
                    }
                }
            ]
        }),
    );
    map.insert(
        "Deployment".to_string(),
        json!({
            "type": "object",
            "required": ["id", "flow_id", "name", "parameters", "paused", "version", "created_at", "updated_at"],
            "properties": {
                "id": { "type": "string", "format": "uuid" },
                "flow_id": { "type": "string", "format": "uuid" },
                "work_pool_id": { "type": ["string", "null"], "format": "uuid" },
                "work_queue_id": { "type": ["string", "null"], "format": "uuid" },
                "name": { "type": "string" },
                "schedule": { "oneOf": [schema_ref("Schedule"), { "type": "null" }] },
                "schedules": { "type": "array", "items": schema_ref("Schedule") },
                "parameters": { "type": "object", "additionalProperties": true },
                "parameter_schema": { "type": "object", "additionalProperties": true },
                "concurrency_limit": { "type": ["integer", "null"], "minimum": 1 },
                "collision_strategy": { "type": "string", "enum": ["enqueue", "cancel_new", "cancel_old"] },
                "misfire_policy": { "type": "string", "enum": ["skip", "catch_up_latest", "catch_up_all"] },
                "catchup_window_secs": { "type": ["integer", "null"], "minimum": 0 },
                "late_run_expiration_secs": { "type": ["integer", "null"], "minimum": 0 },
                "entrypoint": { "type": ["string", "null"] },
                "working_dir": { "type": ["string", "null"] },
                "pull_steps": { "type": "array", "items": schema_ref("PullStep") },
                "paused": { "type": "boolean" },
                "version": { "type": "integer" },
                "created_at": { "type": "string", "format": "date-time" },
                "updated_at": { "type": "string", "format": "date-time" }
            }
        }),
    );
    map.insert(
        "UpsertDeploymentRequest".to_string(),
        json!({
            "type": "object",
            "required": ["flow_id", "name"],
            "properties": {
                "flow_id": { "type": "string", "format": "uuid" },
                "work_pool_id": { "type": ["string", "null"], "format": "uuid" },
                "work_queue_id": { "type": ["string", "null"], "format": "uuid" },
                "name": { "type": "string" },
                "schedule": { "oneOf": [schema_ref("Schedule"), { "type": "null" }] },
                "schedules": { "type": "array", "items": schema_ref("Schedule") },
                "parameters": { "type": "object", "additionalProperties": true },
                "parameter_schema": { "type": "object", "additionalProperties": true },
                "concurrency_limit": { "type": ["integer", "null"], "minimum": 1 },
                "collision_strategy": { "type": "string", "enum": ["enqueue", "cancel_new", "cancel_old"], "default": "enqueue" },
                "misfire_policy": { "type": "string", "enum": ["skip", "catch_up_latest", "catch_up_all"], "default": "catch_up_latest" },
                "catchup_window_secs": { "type": ["integer", "null"], "minimum": 0 },
                "late_run_expiration_secs": { "type": ["integer", "null"], "minimum": 0 },
                "entrypoint": { "type": ["string", "null"] },
                "working_dir": { "type": ["string", "null"] },
                "pull_steps": { "type": "array", "items": schema_ref("PullStep"), "default": [] },
                "paused": { "type": "boolean", "default": false }
            }
        }),
    );
    map.insert(
        "WorkQueue".to_string(),
        json!({
            "type": "object",
            "required": ["id", "work_pool_id", "name", "priority", "paused", "created_at", "updated_at"],
            "properties": {
                "id": { "type": "string", "format": "uuid" },
                "work_pool_id": { "type": "string", "format": "uuid" },
                "name": { "type": "string" },
                "priority": { "type": "integer", "minimum": 1 },
                "concurrency_limit": { "type": ["integer", "null"], "minimum": 0 },
                "paused": { "type": "boolean" },
                "description": { "type": ["string", "null"] },
                "created_at": { "type": "string", "format": "date-time" },
                "updated_at": { "type": "string", "format": "date-time" }
            }
        }),
    );
    map.insert(
        "UpsertWorkQueueRequest".to_string(),
        json!({
            "type": "object",
            "required": ["name"],
            "properties": {
                "name": { "type": "string" },
                "if_not_exists": { "type": "boolean", "default": false, "description": "Return an existing queue without changing its settings." },
                "priority": { "type": "integer", "minimum": 1, "default": 1 },
                "concurrency_limit": { "type": ["integer", "null"], "minimum": 0 },
                "paused": { "type": "boolean", "default": false },
                "description": { "type": ["string", "null"] }
            }
        }),
    );
    map.insert(
        "BackfillDeploymentRequest".to_string(),
        json!({
            "type": "object",
            "required": ["start_time", "end_time"],
            "properties": {
                "start_time": { "type": "string", "format": "date-time" },
                "end_time": { "type": "string", "format": "date-time" },
                "max_runs": { "type": "integer", "minimum": 1, "maximum": 500, "default": 50 },
                "parameters": { "type": "object", "additionalProperties": true },
                "name_prefix": { "type": "string" }
            }
        }),
    );
    map.insert(
        "Variable".to_string(),
        json!({
            "type": "object",
            "required": ["key", "value", "is_secret", "created_at", "updated_at"],
            "properties": {
                "key": { "type": "string" },
                "value": {},
                "is_secret": { "type": "boolean" },
                "description": { "type": ["string", "null"] },
                "created_at": { "type": "string", "format": "date-time" },
                "updated_at": { "type": "string", "format": "date-time" }
            }
        }),
    );
    map.insert(
        "UpsertVariableRequest".to_string(),
        json!({
            "type": "object",
            "required": ["key", "value"],
            "properties": {
                "key": { "type": "string" },
                "value": {},
                "is_secret": { "type": "boolean", "default": false },
                "description": { "type": ["string", "null"] }
            }
        }),
    );
    map.insert(
        "TriggerDeploymentRequest".to_string(),
        json!({
            "type": "object",
            "properties": {
                "parameters": { "type": "object", "additionalProperties": true },
                "name": { "type": "string" }
            }
        }),
    );
    map.insert(
        "WorkPoolSummary".to_string(),
        json!({
            "type": "object",
            "additionalProperties": false,
            "required": ["id", "name", "pool_type", "paused"],
            "properties": {
                "id": { "type": "string", "format": "uuid" },
                "name": { "type": "string" },
                "pool_type": { "type": "string" },
                "paused": { "type": "boolean" }
            }
        }),
    );
    map.insert(
        "WorkPool".to_string(),
        json!({
            "type": "object",
            "required": ["id", "name", "pool_type", "base_job_template", "paused", "created_at", "updated_at"],
            "properties": {
                "id": { "type": "string", "format": "uuid" },
                "name": { "type": "string" },
                "pool_type": { "type": "string", "examples": ["process", "docker", "kubernetes"] },
                "base_job_template": { "type": "object", "additionalProperties": true },
                "paused": { "type": "boolean" },
                "created_at": { "type": "string", "format": "date-time" },
                "updated_at": { "type": "string", "format": "date-time" }
            }
        }),
    );
    map.insert(
        "UpsertWorkPoolRequest".to_string(),
        json!({
            "type": "object",
            "required": ["name", "pool_type"],
            "properties": {
                "name": { "type": "string" },
                "if_not_exists": { "type": "boolean", "default": false, "description": "Return an existing pool without changing its settings." },
                "pool_type": { "type": "string" },
                "base_job_template": { "type": "object", "additionalProperties": true },
                "paused": { "type": "boolean", "default": false }
            }
        }),
    );
    map.insert(
        "Worker".to_string(),
        json!({
            "type": "object",
            "required": ["id", "work_pool_id", "name", "status", "metadata", "last_heartbeat_at", "created_at", "updated_at"],
            "properties": {
                "id": { "type": "string", "format": "uuid" },
                "work_pool_id": { "type": "string", "format": "uuid" },
                "name": { "type": "string" },
                "status": { "type": "string", "enum": ["online", "draining", "offline"] },
                "session_id": { "type": ["string", "null"], "format": "uuid" },
                "metadata": { "type": "object", "additionalProperties": true },
                "last_heartbeat_at": { "type": "string", "format": "date-time" },
                "created_at": { "type": "string", "format": "date-time" },
                "updated_at": { "type": "string", "format": "date-time" }
            }
        }),
    );
    map.insert(
        "ConcurrencyLimit".to_string(),
        json!({
            "type": "object",
            "required": ["id", "tag", "max_slots", "active_slots", "slot_decay_per_second", "active", "created_at", "updated_at"],
            "properties": {
                "id": { "type": "string", "format": "uuid" },
                "tag": { "type": "string" },
                "max_slots": { "type": "integer", "minimum": 0 },
                "active_slots": { "type": "integer", "minimum": 0 },
                "slot_decay_per_second": { "type": "number" },
                "active": { "type": "boolean" },
                "created_at": { "type": "string", "format": "date-time" },
                "updated_at": { "type": "string", "format": "date-time" }
            }
        }),
    );
    map.insert(
        "UpsertConcurrencyLimitRequest".to_string(),
        json!({
            "type": "object",
            "required": ["tag", "max_slots"],
            "properties": {
                "tag": { "type": "string" },
                "max_slots": { "type": "integer", "minimum": 0 },
                "slot_decay_per_second": { "type": "number", "default": 0.0 },
                "active": { "type": "boolean", "default": true }
            }
        }),
    );
    map.insert(
        "Event".to_string(),
        json!({
            "type": "object",
            "required": ["id", "name", "resource_id", "resource_kind", "payload", "occurred_at", "received_at"],
            "properties": {
                "id": { "type": "string", "format": "uuid" },
                "name": { "type": "string" },
                "resource_id": { "type": "string" },
                "resource_kind": { "type": "string" },
                "payload": { "type": "object", "additionalProperties": true },
                "occurred_at": { "type": "string", "format": "date-time" },
                "received_at": { "type": "string", "format": "date-time" }
            }
        }),
    );
    map.insert(
        "TriggerSpec".to_string(),
        json!({
            "oneOf": [
                {
                    "type": "object",
                    "required": ["kind", "event_name_prefix", "within_ms"],
                    "properties": {
                        "kind": { "type": "string", "const": "reactive" },
                        "event_name_prefix": { "type": "string" },
                        "resource_kind": { "type": ["string", "null"] },
                        "resource_id": { "type": ["string", "null"] },
                        "threshold": { "type": "integer", "minimum": 1, "default": 1 },
                        "within_ms": { "type": "integer", "minimum": 1 },
                        "group_by_resource": { "type": "boolean", "default": false }
                    }
                },
                {
                    "type": "object",
                    "required": ["kind", "after_event_prefix", "expect_event_prefix", "within_ms"],
                    "properties": {
                        "kind": { "type": "string", "const": "proactive" },
                        "after_event_prefix": { "type": "string" },
                        "expect_event_prefix": { "type": "string" },
                        "resource_kind": { "type": ["string", "null"] },
                        "within_ms": { "type": "integer", "minimum": 1 }
                    }
                }
            ]
        }),
    );
    map.insert(
        "ActionSpec".to_string(),
        json!({
            "oneOf": [
                {
                    "type": "object",
                    "required": ["kind", "deployment_id"],
                    "properties": {
                        "kind": { "type": "string", "const": "trigger_deployment" },
                        "deployment_id": { "type": "string", "format": "uuid" },
                        "parameters": { "type": "object", "additionalProperties": true },
                        "name_prefix": { "type": ["string", "null"] }
                    }
                },
                {
                    "type": "object",
                    "required": ["kind"],
                    "properties": {
                        "kind": { "type": "string", "const": "cancel_flow_run" },
                        "flow_run_id": { "type": ["string", "null"], "format": "uuid" },
                        "reason": { "type": ["string", "null"] }
                    }
                },
                {
                    "type": "object",
                    "required": ["kind", "url"],
                    "properties": {
                        "kind": { "type": "string", "const": "webhook" },
                        "url": { "type": "string", "format": "uri" },
                        "headers": {
                            "type": "object",
                            "additionalProperties": { "type": "string" }
                        }
                    }
                },
                {
                    "type": "object",
                    "required": ["kind", "level", "message"],
                    "properties": {
                        "kind": { "type": "string", "const": "log_alert" },
                        "level": { "type": "string" },
                        "message": { "type": "string" }
                    }
                }
            ]
        }),
    );
    map.insert(
        "Automation".to_string(),
        json!({
            "type": "object",
            "required": ["id", "name", "enabled", "trigger_spec", "actions_spec", "created_at", "updated_at"],
            "properties": {
                "id": { "type": "string", "format": "uuid" },
                "name": { "type": "string" },
                "enabled": { "type": "boolean" },
                "trigger_spec": schema_ref("TriggerSpec"),
                "actions_spec": { "type": "array", "items": schema_ref("ActionSpec") },
                "created_at": { "type": "string", "format": "date-time" },
                "updated_at": { "type": "string", "format": "date-time" }
            }
        }),
    );
    map.insert(
        "UpsertAutomationRequest".to_string(),
        json!({
            "type": "object",
            "required": ["name", "trigger", "actions"],
            "properties": {
                "name": { "type": "string" },
                "enabled": { "type": "boolean", "default": true },
                "trigger": schema_ref("TriggerSpec"),
                "actions": { "type": "array", "items": schema_ref("ActionSpec") }
            }
        }),
    );
    map.insert(
        "Artifact".to_string(),
        json!({
            "type": "object",
            "required": ["id", "kind", "data", "created_at", "updated_at"],
            "properties": {
                "id": { "type": "string", "format": "uuid" },
                "key": { "type": ["string", "null"] },
                "kind": {
                    "type": "string",
                    "enum": ["markdown", "table", "link", "progress", "json"]
                },
                "flow_run_id": { "type": ["string", "null"], "format": "uuid" },
                "task_run_id": { "type": ["string", "null"], "format": "uuid" },
                "description": { "type": ["string", "null"] },
                "data": {},
                "created_at": { "type": "string", "format": "date-time" },
                "updated_at": { "type": "string", "format": "date-time" }
            }
        }),
    );
    Value::Object(map)
}

#[cfg(test)]
mod tests {
    use super::*;

    const REGISTERED_API_PATHS: &[(&str, &[&str])] = &[
        ("/healthz", &["get"]),
        ("/livez", &["get"]),
        ("/readyz", &["get"]),
        ("/metrics", &["get"]),
        ("/openapi.json", &["get"]),
        ("/api/v1/deliveries", &["get"]),
        ("/api/v1/deliveries/replay", &["post"]),
        ("/api/v1/stats", &["get"]),
        ("/api/v1/overview", &["get"]),
        ("/api/v1/flows", &["get", "post"]),
        ("/api/v1/flow-runs", &["get"]),
        ("/api/v1/flow-runs/{id}", &["get"]),
        ("/api/v1/flow-runs/{id}/transitions", &["get"]),
        ("/api/v1/flow-runs/{id}/logs", &["get"]),
        ("/api/v1/flow-runs/{id}/cancel", &["post"]),
        ("/api/v1/flow-runs/{id}/resume", &["post"]),
        ("/api/v1/deployments", &["get", "post"]),
        ("/api/v1/deployments/upcoming", &["get"]),
        ("/api/v1/deployments/{id}", &["delete"]),
        ("/api/v1/deployments/{id}/run", &["post"]),
        ("/api/v1/deployments/{id}/backfill", &["post"]),
        ("/api/v1/schedules/preview", &["post"]),
        ("/api/v1/work-pools", &["get", "post"]),
        ("/api/v1/work-pools/{id}/workers", &["get"]),
        ("/api/v1/work-pools/{id}/queues", &["get", "post"]),
        ("/api/v1/work-queues/{id}", &["get", "delete"]),
        ("/api/v1/concurrency-limits", &["get", "post"]),
        ("/api/v1/events", &["get"]),
        ("/api/v1/events/stream", &["get"]),
        ("/api/v1/automations", &["get", "post"]),
        ("/api/v1/waits", &["get"]),
        ("/api/v1/waits/summary", &["get"]),
        ("/api/v1/waits/{execution}/{key}", &["get", "put"]),
        ("/api/v1/waits/{execution}/{key}/signal", &["post"]),
        ("/api/v1/waits/{execution}/{key}/decision", &["post"]),
        ("/api/v1/waits/{execution}/{key}/cancel", &["post"]),
        ("/api/v1/checkpoints/{execution}", &["get"]),
        ("/api/v1/checkpoints/{execution}/{step}", &["get", "put"]),
        ("/api/v1/variables", &["get", "post"]),
        ("/api/v1/variables/{key}", &["get", "delete"]),
        ("/api/v1/logs", &["get", "post"]),
        ("/api/v1/logs/stream", &["get"]),
        ("/api/v1/artifacts", &["get", "post"]),
        ("/api/v1/artifacts/{id}", &["get", "delete"]),
        ("/api/v1/block-types", &["get", "post"]),
        ("/api/v1/blocks", &["get", "post"]),
        ("/api/v1/blocks/{type_slug}/{name}", &["get", "delete"]),
        ("/api/v1/automations/{id}", &["delete"]),
        ("/api/v1/auth/whoami", &["get"]),
        ("/api/v1/auth/keys", &["get", "post"]),
        ("/api/v1/auth/keys/{id}", &["delete"]),
        ("/api/v1/workspaces", &["get", "post"]),
        ("/api/v1/workspaces/{name}", &["delete"]),
        ("/api/v1/audit-logs", &["get"]),
        ("/webhooks/{slug}", &["post"]),
    ];

    fn collect_refs(node: &Value, out: &mut Vec<String>) {
        match node {
            Value::Object(map) => {
                if let Some(Value::String(r)) = map.get("$ref") {
                    out.push(r.clone());
                }
                for val in map.values() {
                    collect_refs(val, out);
                }
            }
            Value::Array(arr) => {
                for val in arr {
                    collect_refs(val, out);
                }
            }
            _ => {}
        }
    }

    #[test]
    fn openapi_spec_is_valid_3_1_and_all_refs_resolve() {
        let doc = openapi_document();
        assert_eq!(doc["openapi"], "3.1.0");
        assert_eq!(doc["info"]["version"], env!("CARGO_PKG_VERSION"));

        let schemas = doc["components"]["schemas"]
            .as_object()
            .expect("components.schemas object");
        let params_comp = doc["components"]["parameters"]
            .as_object()
            .expect("components.parameters object");
        let mut refs = Vec::new();
        collect_refs(doc, &mut refs);
        assert!(!refs.is_empty());

        for r in refs {
            if let Some(name) = r.strip_prefix("#/components/schemas/") {
                assert!(
                    schemas.contains_key(name),
                    "unresolved OpenAPI schema $ref: {r}"
                );
            } else if let Some(name) = r.strip_prefix("#/components/parameters/") {
                assert!(
                    params_comp.contains_key(name),
                    "unresolved OpenAPI parameter $ref: {r}"
                );
            } else {
                panic!("unexpected $ref format: {r}");
            }
        }

        let paths = doc["paths"].as_object().expect("paths object");
        for (path, item) in paths {
            let methods = item.as_object().expect("path item object");
            let path_placeholders: Vec<&str> = path
                .split('/')
                .filter_map(|seg| seg.strip_prefix('{').and_then(|s| s.strip_suffix('}')))
                .collect();
            for (method, op) in methods {
                assert!(
                    op["operationId"].as_str().is_some_and(|s| !s.is_empty()),
                    "{method} {path} missing operationId"
                );
                assert!(
                    op["summary"].as_str().is_some_and(|s| !s.is_empty()),
                    "{method} {path} missing summary"
                );
                assert!(
                    op["tags"].as_array().is_some_and(|a| !a.is_empty()),
                    "{method} {path} missing tags"
                );
                assert!(
                    op["responses"].as_object().is_some_and(|m| !m.is_empty()),
                    "{method} {path} missing responses"
                );
                if !path_placeholders.is_empty() {
                    let params = op["parameters"].as_array().unwrap_or_else(|| {
                        panic!("{method} {path} has path placeholders {path_placeholders:?} but no parameters")
                    });
                    for ph in &path_placeholders {
                        assert!(
                            params.iter().any(|p| p["in"] == "path" && p["name"] == *ph),
                            "{method} {path} missing `in: path` parameter for `{{{ph}}}`"
                        );
                    }
                }
                if let Some(params) = op["parameters"].as_array() {
                    for p in params {
                        if p["in"] == "path" {
                            let pname = p["name"].as_str().unwrap_or("");
                            assert!(
                                path_placeholders.contains(&pname),
                                "{method} {path} declares extraneous `in: path` parameter `{pname}` absent from template"
                            );
                        }
                    }
                }
            }
        }
        for post_path in [
            "/api/v1/logs",
            "/api/v1/artifacts",
            "/api/v1/block-types",
            "/api/v1/blocks",
            "/api/v1/auth/keys",
            "/api/v1/workspaces",
        ] {
            assert!(
                paths[post_path]["post"]["requestBody"].is_object(),
                "POST {post_path} missing requestBody"
            );
        }
    }

    #[test]
    fn openapi_pull_limits_match_the_deployment_contract() {
        let variants = openapi_document()["components"]["schemas"]["PullStep"]["oneOf"]
            .as_array()
            .unwrap();
        for step in variants {
            let fields = &step["properties"];
            let download = matches!(
                fields["kind"]["const"].as_str(),
                Some("s3_pull" | "http_archive")
            );
            for (key, limit) in [
                ("max_bytes", PullStep::MAX_BYTES),
                ("max_files", PullStep::MAX_FILES),
            ] {
                assert_eq!(fields.get(key).is_some(), download);
                if download {
                    assert_eq!(fields[key]["minimum"], 1);
                    assert_eq!(fields[key]["maximum"], limit);
                }
            }
        }
    }

    #[test]
    fn openapi_state_type_enum_matches_core_exactly() {
        let doc = openapi_document();
        let enum_vals: Vec<&str> = doc["components"]["schemas"]["StateType"]["enum"]
            .as_array()
            .expect("StateType enum array")
            .iter()
            .map(|v| v.as_str().expect("string enum value"))
            .collect();
        let expected: Vec<&str> = StateType::all().iter().map(|s| s.as_str()).collect();
        assert_eq!(enum_vals, expected);
    }

    #[test]
    fn openapi_covers_all_registered_http_api_routes() {
        let doc = openapi_document();
        let paths = doc["paths"].as_object().expect("paths object");
        for (path, methods) in REGISTERED_API_PATHS {
            let item = paths
                .get(*path)
                .unwrap_or_else(|| panic!("missing OpenAPI path: {path}"));
            for method in *methods {
                assert!(
                    item.get(*method).is_some(),
                    "missing OpenAPI operation: {method} {path}"
                );
            }
        }
    }
}
