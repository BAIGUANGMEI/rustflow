# Changelog

All notable changes to `rustflow` are documented in this file.

## [0.12.6] - 2027-01-02

### GPU lease recovery and hardware validation
- Inspect retained leases with `rustflow db reconcile-gpu`. After verifying process exit, operators can reclaim a specific abandoned claim with a recorded reason. Single-board RTX 5080 drills cover CUDA execution, contention, cancellation, failed jobs and worker loss on SQLite and PostgreSQL 17.

## [0.12.5] - 2027-01-02

### GPU workbench
- Add native GPU requirements in the pool editor. Inspect memory, utilization, temperature and power alongside admission reasons and lease links in the bilingual console. Worker rosters omit registration session IDs.

## [0.12.4] - 2027-01-02

### Native GPU execution
- GPU workers activate leases once, recheck the selected boards and bind Process and Docker jobs by UUID. Unknown exits keep their leases. Includes opt-in hardware tests for both drivers.

## [0.12.3] - 2027-01-02

### Memory-aware GPU placement
- Select the smallest adequate set of unleased devices by model and per-card memory requirements. Preview local decisions with `rustflow gpu plan`. Legacy workers skip GPU pools during candidate selection.

## [0.12.2] - 2027-01-02

### Exclusive GPU reservations
- Add whole-device pool requirements and transactional SQLite and PostgreSQL leases. Duplicate agents cannot allocate the same UUID. Unlaunched claims release on invalidation while active devices stay reserved until confirmed exit. Native launch support follows separately.

## [0.12.1] - 2027-01-02

### GPU worker telemetry
- Start Process or local Docker workers with `--gpu` to sample NVML on each heartbeat. Both databases fence inventory by session. Failed probes clear stale readings.

## [0.12.0] - 2027-01-02

### Native NVIDIA inventory
- Inspect physical GPUs with `rustflow gpu list`. Read stable UUIDs, memory and optional telemetry directly from NVML on demand. CPU-only hosts need no driver.

## [0.11.6] - 2027-01-02

### Mobile run history and keyboard navigation
- Run history adapts to phone widths with labeled fields and larger touch targets. Dialogs keep keyboard focus and return it to the trigger. Charts support keyboard inspection and reduced motion. The palette and global dialogs load on demand. A reproducible browser smoke test covers filters, task logs and recovery against the embedded console.

## [0.11.5] - 2027-01-02

### Worker and operations views
- Filter workers by status, name or ID, jump from a queue to its runs and expand job templates on demand. Operators can open pending waits from the overview. Global admins can also track pending deliveries and dead letters without fetching individual jobs.

## [0.11.4] - 2027-01-02

### Parallel DAGs and task timelines
- Collapse groups of at least four completed tasks with the same task key and upstream dependencies. Search the responsive Gantt view, put long-running tasks first and open their logs by keyboard. Queued tasks no longer get a fabricated duration bar.

## [0.11.3] - 2027-01-02

### Failure diagnosis and recovery
- Inspect failed tasks and request their logs directly. On demand, browse checkpoint step names, revisions and timestamps. Eligible failed or crashed deployments can request a separate recovery run after confirmation, subject to the existing server checks.

## [0.11.2] - 2027-01-02

### Search run history
- Find run names, flow and deployment names, run IDs and execution IDs across pages in the workbench and command palette. Run links retain filters, grouping and pagination and clear the selection on a workspace change.

## [0.11.1] - 2027-01-02

### Run activity and drill-downs
- The overview counts all runs created in the selected window in SQLite and PostgreSQL. State links keep the same time bounds. The success rate uses completed, failed and crashed runs, while the duration chart shows the latest 18 runs.

## [0.11.0] - 2027-01-02

### Roomier workbench controls
- Increase button targets, type sizes, spacing and table row heights across the workbench. Collapse filters on phones, lay out narrow task graphs vertically and translate run states in both the inspector and charts.

## [0.10.6] - 2027-01-01

### Wake recovery and release verification
- Expose the time of the last successful wake scan and summarize failed transitions per page. Exercise two background replicas against a full page of rejected PostgreSQL writes. Verify the embedded inbox and metrics in packaged releases and update the operations guides.

## [0.10.5] - 2027-01-01

### Suspension details and wait lookup
- Inspect and resolve a suspended wait from its run. Find completed waits by execution ID and key, check the recorded actor and request ID, and distinguish paused runs from future schedules.

## [0.10.4] - 2027-01-01

### Confirmed operator actions
- Approve or reject requests, send JSON signals and cancel waits from the workbench. Confirm the execution and key, reuse the same request ID after a lost response and refresh the outcome on conflicts.

## [0.10.3] - 2027-01-01

### Wait inbox in the workbench
- Open Waits to filter pending timers, approvals and signals, follow cursor pages and inspect deadlines. Operator-only details load on demand, with responsive English and Chinese layouts.

## [0.10.2] - 2027-01-01

### Bounded health probes
- Give storage probes two seconds and return HTTP 503 for an unavailable health snapshot. Keep liveness independent, preserve process metrics and expose missing storage gauges with rustflow_collector_up. Add a PostgreSQL contention and recovery check to CI.

## [0.10.1] - 2027-01-01

### Wait backlog and wake diagnostics
- Track pending timers, signals, approvals and the oldest wait. An operator endpoint and Prometheus gauges separate eligible runs from blocked deployments. Process counters distinguish scheduling, conflicts and failures.

## [0.10.0] - 2027-01-01

### Fair recovery of suspended runs
- Scan up to four indexed pages per tick on PostgreSQL and SQLite. The wake cursor advances past failed transitions, wraps at the end and keeps version checks for cancellation races.

## [0.9.6] - 2027-01-01

### Approval recovery and DAG snapshots
- Export logical DAG snapshots with `to_mermaid()`, discover the wait API in OpenAPI, and verify concurrent approval across two API replicas with a shared PostgreSQL database. Release smoke tests now check waits and signal replay.

## [0.9.5] - 2027-01-01

### Wait cancellation and late signals
- Cancel pending waits from the CLI, Python or HTTP with an authenticated identity and reason. A cancellation cannot replace a completed or expired wait, and late signals cannot restart a cancelled run.

## [0.9.4] - 2027-01-01

### Wait inbox and operator CLI
- List pending waits without exposing prompts or results. Use `rustflow wait` to inspect a key, send a JSON signal or record an authenticated decision.

## [0.9.3] - 2027-01-01

### Suspend and resume deployments
- Opt into worker-free waits with `suspend_on_wait=True`. Requeue the same paused run when ready, preserving deployment routing and guarding cancellation with a run version check.

## [0.9.2] - 2027-01-01

### Human approval gates
- Open a review request with an optional deadline. Authenticated operators can approve or reject once. Store the principal, time and optional comment, with explicit Python exceptions for rejection and expiry.

## [0.9.1] - 2027-01-01

### External signals
- Open a durable mailbox with an optional deadline. The first accepted signal wins and identical retries return the recorded result. Python supports synchronous and asynchronous waiting.

## [0.9.0] - 2027-01-01

### Durable timers
- Register versioned timers with stable database deadlines in SQLite and PostgreSQL. Inspect them through the operator API or wait from synchronous and asynchronous Python flows.

## [0.8.6] - 2027-01-01

### Dynamic DAG scale and recovery checks
- Release outgoing edge memory as parents finish. Add a million-node scheduler benchmark, a real SDK and CLI scale check, crash recovery for partially mapped work on SQLite and PostgreSQL, and replay checks for packaged releases.

## [0.8.5] - 2027-01-01

### Durable dynamic DAGs
- Opt in with `DAG(durable=...)` to verify stage definitions, reuse confirmed task results and replay loop decisions. Resolve uncertain work at the exact iteration, map slot or reduction group before resuming.

## [0.8.4] - 2027-01-01

### Nested DAG flow runs
- Run sync or async child flows with `DAG.subflow`, parent task lineage, isolated contexts and failure propagation. Keep the sole in-memory SQLite connection alive during idle periods and avoid cancelling a health check while acquiring it.

## [0.8.3] - 2027-01-01

### Runtime map and reduce
- Expand list outputs into tasks under a graph-wide concurrency bound. Reduce ordered groups in a tree with bounded fan-in and record positional edges without all-to-all links.

## [0.8.2] - 2027-01-01

### Bounded loop execution
- DAG.loop unfolds each iteration into a distinct task with explicit edges and a hard iteration limit. A skipped loop preserves its upstream dependencies. This release also fixes the v0.8.1 source checkout’s rrweb-cssom lock entry for clean frontend builds.

## [0.8.1] - 2027-01-01

### Conditional routing
- DAG.branch and DAG.switch choose a single task from boolean or string results. Joins use the selected task's actual run ID. Unselected functions are never submitted.

## [0.8.0] - 2027-01-01

### Dynamic DAG scheduling
- Validate dependencies and cycles before dispatch with a shared Rust scheduler. Python DAG stages support forward references, bounded parallel task submission and adding nodes based on completed results. See docs/dynamic-dag.md.

## [0.7.6] - 2027-01-01

### Durable recovery verification
- Preserve floating-point values and send compact UTF-8 checkpoint requests. Test abrupt job exit, server restarts, explicit reconciliation and duplicate recovery requests on SQLite and PostgreSQL. Verify checkpoint reuse and conflict handling in the packaged CLI and Python SDK. See docs/durable-execution.md.

## [0.7.5] - 2027-01-01

### Deployment re-entry
- Use rustflow run resume with the original execution_id to schedule a recovery attempt after a failed or crashed deployment. Concurrent duplicate requests for a source converge on one attempt. See docs/durable-execution.md for the checks required before re-entry.

## [0.7.4] - 2027-01-01

### Checkpoint inspection
- Page through checkpoint metadata without loading results. Use rustflow checkpoint list and checkpoint get for explicit recovery inspection. Both commands use existing API credentials.

## [0.7.3] - 2027-01-01

### Asynchronous recovery
- Use DurableExecution.run_async for concurrent async steps. Cancellation waits for outstanding checkpoint writes to settle. Interrupted calls retain a pending intent for explicit reconciliation.

## [0.7.2] - 2027-01-01

### Recoverable Python steps
- DurableExecution.run records intent before execution, checks input identity and reuses committed JSON results. After interruption, reconcile pending steps with resolve or allow_retry using the exact revision. External actions still require idempotency.

## [0.7.1] - 2027-01-01

### Python checkpoint client
- Use Checkpoints to save and resume cursors across flow runs. Reject lossy JSON conversions and distinguish missing keys, stored nulls and revision conflicts. See docs/durable-execution.md.

## [0.7.0] - 2027-01-01

### Durable checkpoint storage
- Add atomic JSON checkpoints on SQLite and PostgreSQL with conditional revisions and a 1 MiB payload limit. Operator-only HTTP reads and writes are documented in docs/api.md. Allow one upgraded server to apply migration 22 before clients use checkpoints.

## [0.6.6] - 2027-01-01

### Endurance and recovery verification
- Exercise the real Worker, Python SDK, PostgreSQL and Redis with repeated Webhook keys under a sustained workload. Check task results, complete queue drain and elapsed time with progress checkpoints.
- Verify broker interruption, scheduler takeover and recovery separately. The short smoke test passed. The 72-hour run stopped early after about 2 hours 12 minutes with 794 completed runs for 794 keys and an empty delivery queue. See docs/soak.md for the measured scope.

## [0.6.5] - 2027-01-01

### Helm and Kubernetes
- Deploy a server and optional Kubernetes worker with namespace-scoped RBAC, secrets and health probes. Build the image from the tagged source and supply its repository.
- Add a live cluster drill for Job creation, log delivery and cleanup. See deploy/helm/rustflow.

## [0.6.4] - 2027-01-01

### History archives and log retention
- Export finished runs as paged JSON Lines with db archive-runs. Run records remain in the database.
- Export old logs in bounded batches with db archive-logs. Only --prune clears matching payloads after a synced, verified export. Migration 21 preserves log IDs to prevent replay.

## [0.6.3] - 2027-01-01

### Request observability
- Connect observability.otlp_endpoint to a batched OTLP/gRPC exporter. Inbound HTTP and gRPC spans inherit W3C trace context and record route templates instead of raw URLs.
- Expose cumulative HTTP and gRPC response-time histograms. Times stop at response headers, including for long-lived streams.

## [0.6.2] - 2027-01-01

### Scheduler coordination
- Enable scheduler.sharding on all PostgreSQL scheduler replicas to split deployment evaluation by ID. Each member refreshes its lease against database time.
- Redistribute work after membership changes, keeping persistent slot keys during handoff. Migration 20 is PostgreSQL-only. Single-replica scheduling remains the default.

## [0.6.1] - 2027-01-01

### Distributed worker polling
- Share short-lived, indexed due-work probes for idle streams on the same pool. Immediate notifications and session-fenced claims remain authoritative.
- Add a loopback Worker fleet test for registration, database load, capacity, assignment IDs, failure reporting and drain.

## [0.6.0] - 2027-01-01

### Million-run history
- Benchmark the real HTTP list API against an isolated PostgreSQL 17 database. Check IDs and order on recent, filtered, empty and deep pages across upgrades.
- Migration 19 indexes stable run history by time, state and deployment. Back up first and budget maintenance time and disk for index creation.

## [0.5.6] - 2027-01-01

### Load and regression verification
- Evaluate independent deployments concurrently within the primary pool budget, up to eight per replica. Slots within each deployment stay ordered.
- Add a burst suite that checks the persisted schedule key for every due deployment and repeats the tick to detect duplicates.
- Run scripts/check_performance.py against isolated SQLite or disposable PostgreSQL 17 databases. Smoke and stress profiles cover scheduling, claims, fanout, gRPC and delivery recovery. Optional baseline comparisons check medians for matching workloads.
- CI validates smoke counts and timing reports. See docs/benchmarks.md for measured results and limitations.

## [0.5.5] - 2027-01-01

### Delivery catch-up
- Load event bodies and acknowledge successes by claim page. Individual failures retain their retry budgets. Lease checks protect reassigned jobs.
- Run --suite backlog to preload publication and evaluation work, check delivered IDs and measure time to empty the queues.

## [0.5.4] - 2027-01-01

### Work claiming and database capacity
- Apply locked PostgreSQL claims and their transition audit entries in ordered pages. Capacity checks still use transaction locks and a fresh count after lock acquisition.
- Prometheus exposes rustflow_db_pool_size, rustflow_db_pool_idle and rustflow_db_pool_max for the primary PostgreSQL or SQLite writer pool.

## [0.5.3] - 2027-01-01

### PostgreSQL event storage
- Insert events with both delivery lanes in bounded batches. Ordering and rollback across chunk boundaries are tested on PostgreSQL 17.
- Migration 18 adds event history and resource indexes. Plan a maintenance window for large existing tables.
- Vary benchmark connection counts with --pool-size and requested runs with --claim-batch. JSON reports the number of latency samples.

## [0.5.2] - 2027-01-01

### Indexed automation matching
- Decode enabled rules once per database revision and find candidate rules by event prefix. Wildcards and overlapping proactive prefixes retain their order and single evaluation semantics.
- Migration 17 tracks committed edits, disables and deletes across replicas. Custom repositories can keep reloading definitions without revision support.

## [0.5.1] - 2027-01-01

### Incremental scheduler
- Read changed deployments and due work using indexed SQLite and PostgreSQL queries. An in-memory wakeup index skips idle schedules between lookahead windows.
- A cold start or clock rollback rebuilds timing hints. Manual work and unfinished catch-up remain eligible. Tick summaries count the deployments actually evaluated.
- Back up the database before applying migration 16. Each replica keeps its own cursor.

## [0.5.0] - 2027-01-01

### Background workload benchmarks
- Benchmark full-server gRPC traffic with scheduling, automation and delivery enabled. JSON includes time to drain, and a dead letter or drain timeout fails the run.
- Measure cold and idle scheduler passes and verify newly added work. Select suites individually and compare with seeded rules and deployments.
- Use only an empty disposable PostgreSQL database. The benchmark now refuses populated databases before migration. See docs/benchmarks.md.

## [0.4.3] - 2027-01-01

### Event reliability verification
- The server retains publications when a remote broker is unavailable at startup and retries cancellation subscriptions. Transient timer recovery failures no longer stop durable consumption.
- Added isolated PostgreSQL 17, Redis 7 and NATS JetStream drills covering rejected writes, process termination, lost acknowledgements, real lease expiry and two replicas. Added a deployment repair and replay regression.
- The recovery table fits narrow screens and provides translated failure descriptions.
- See docs/event-recovery.md for the coordinated upgrade from 0.3.x. Use stable incoming request keys and downstream deduplication for external side effects.

## [0.4.2] - 2027-01-01

### Dead letters and recovery
- Inspect publication, evaluation and action queues in Events → Delivery or through the new deliveries API. The workbench supports English and Chinese.
- Global admins can review and requeue one failed job with an audited reason and a generation check. Review external outcomes before replay.
- Queue depths, oldest age and dead letters appear in Prometheus and health diagnostics. Stop previous instances before schema migration. See docs/event-recovery.md for retry limits.

## [0.4.1] - 2027-01-01

### Durable automation actions
- Rule and timer firings commit ordered action snapshots in the same transaction. Background workers recover expired claims and retry individual failures.
- Deployment creation uses a stable run key. Outbound webhooks receive a stable Idempotency-Key. Receivers must deduplicate external effects.
- Stop older servers before migration. Protect the database and backups because pending snapshots include configured webhook headers.

## [0.4.0] - 2027-01-01

### Durable delivery
- Webhooks commit the event, broker outbox and automation inbox together. Retry with an Idempotency-Key scoped to the webhook slug. A changed payload returns 409.
- Expiring claims recover interrupted publications. Rules read the database even when the broker rejects writes. Flow and task state updates now commit their events in the same transaction.
- Back up storage and stop old writers and background instances before upgrading. No automatic historical replay. Automation actions still run in memory in this version. See docs/event-recovery.md.

## [0.3.6] - 2027-01-01

### Event diagnostics
- Publication failures now include the event ID and increment a Prometheus counter. Check /healthz for degradation, /livez for liveness and /readyz for storage and the 30-second failure cooldown.
- Added a PostgreSQL and Redis regression test and a read-only incident review query in docs/event-recovery.md. This diagnostic release still requires manual reconciliation after a failed publication.

## [0.3.5] - 2027-01-01

### Worker launch safety
- CLI workers subscribe to cancellation signals and verify the assigned run is still pending at the original version. A rejected start, a failed check or a lost control stream before acknowledgement prevents launch.
- SQLite and PostgreSQL check the pool, owner, live worker session and pending version in one database snapshot. A newly registered worker with the same name invalidates the older session for subsequent launch checks.
- A cancelled assignment can finish while its start response is stalled. Only the original pending claim can acknowledge a pre-launch cancellation. Transient reads and versioned pre-launch state changes get up to two retries within a shared 15-second deadline per operation. Workers do not retry the start event.

### Upgrade
- Upgrade every server first, then restart CLI workers. The database schema is unchanged since v0.3.4. Existing gRPC clients can omit the new field. Rust callers using request literals can set `ReportInfraEventRequest.expected_version` to `None` for the previous behavior.
- A skipped pending claim is subject to the configured reaper timeout. Cancellation may race driver startup, so keep external actions idempotent.

## [0.3.4] - 2027-01-01

### Log delivery and storage
- SQLite and PostgreSQL write logs in batches. Replaying a gRPC stream with the same IDs keeps each original record, delivers new entries and avoids duplicate live events. `accepted` counts rows newly inserted by the acknowledged attempt. REST submissions and empty gRPC IDs still get fresh IDs.
- The Rust and Python SDKs drain queued logs in bounded batches. SDKs and workers retry transient failures with the original IDs. The SDK log sender splits oversized messages on UTF-8 boundaries. Full queues and exhausted retries can still lose logs.
- Long-running streams flush sparse entries after 100 ms. A shutdown that interrupts a stream returns `Unavailable` so clients can retry. PostgreSQL displays NUL bytes as `␀` in log and worker diagnostic text so a failed process can reach its terminal state.
- History and live streams share inclusive microsecond time filters and match both `WARN` and `WARNING`. Add `report_gaps=true` to the SSE subscription to detect a slow reader. Refresh history and merge by ID after a gap or reconnect.

### Upgrade
- Upgrade every server first, then restart workers and update the SDKs. The database schema is unchanged since v0.3.3. Custom log repositories that skip only some entries must implement `insert_logs_returning_ids` to report the newly persisted IDs.

## [0.3.3] - 2026-12-31

### Worker output and cancellation
- Process and Docker workers preserve long lines, blank lines and UTF-8 characters across read boundaries. Oversized lines are split into fragments of at most 64 KiB. Each stream has a separate 4 KiB diagnostic tail. Live forwarding remains best effort when the queue is full.
- A child that inherits open pipes no longer delays a completed process indefinitely. Output collection allows 500 ms after process exit or 2 seconds after Docker exit. The worker stops pending log forwarding after a 5-second flush budget. Windows uses cancellable pipes and Unix cancellation no longer requires an external `kill` command.
- Docker skips startup if cancellation arrived during creation and force-removes the assigned container on cancellation. CI now exercises the real Docker daemon.
- Docker connects to stdout and stderr before starting the container to avoid character corruption at `json-file` record boundaries. If attach is unavailable it falls back to the log API, which may already have replaced characters.
- Shutdown interrupts a stalled registration or work stream handshake. After the drain deadline, an interrupted pre-launch request leaves an unstarted pending claim available for orphan recovery.
- Kubernetes forwards up to 200 lines and 64 KiB of combined pod output after completion. Status polling and final logs are interruptible. Request timeouts bound retries and best-effort cleanup. The Kubernetes tests use a real client against an in-memory API.

### Upgrade
- Restart workers with the new CLI. No server, SDK or database changes are required since v0.3.2. Redirect output from background processes that need to continue writing after their parent exits. Kubernetes workers need permission to get `jobs/status`, list `pods` and get `pods/log` in addition to creating and deleting Jobs.

## [0.3.2] - 2026-12-31

### Faster embedded workbench
- The server precompresses the workbench and API explorer at build time. Clients supporting gzip download smaller responses. Browsers can revalidate unchanged entry files with ETags and reuse cached scripts with content hashes.
- The overview loads without the other eleven views or the run inspector. The task graph and Markdown renderer load only when needed. Cargo builds still work without Node, a CDN or a separate static server.
- An open tab that loses access to a script after an upgrade can recover with a manual reload. A failed view leaves navigation available. Release checks exercise compressed assets and conditional requests in each packaged CLI.

### Upgrade
- No database migration, SDK or worker changes since v0.3.1. Update the server and refresh the workbench. Forward `/`, `/docs` and all of `/assets/*` to the same release. Preserve `Vary: Accept-Encoding`, `ETag` and `If-None-Match`. Only the hashed scripts may be cached as immutable.

## [0.3.1] - 2026-12-31

### Accurate workbench counts
- The overview now counts all pools, online workers and enabled rules. SQLite and PostgreSQL return the complete counts and a five-pool preview in one query through `GET /api/v1/overview`. Failed requests show an error with a retry button.
- Work pool selectors use `GET /api/v1/work-pools?summary=true` and traverse all pages without loading job templates. The full response remains the default. Deployment editors fetch queues only for the selected pool.
- Manage five pools or twenty automation rules per page. Only visible pools poll for workers and queues. The command palette opens the selected pool by its exact name. Shared Flow, Deployment and Block lookups use the same first 200 records across views.
- Narrow screens keep the page title and toolbar controls visible. Use the navigation drawer for timezone, automatic refresh, language and theme settings on phones.

### Upgrade
- No new migration since v0.3.0. Update all servers before refreshing the embedded workbench. Proxies restricting API paths must allow the new authenticated overview endpoint. The SDK and worker changes in v0.3.0 still apply when upgrading from v0.2.x.

## [0.3.0] - 2026-12-31

### Deployment downloads
- HTTP and S3 steps now store and enforce optional `max_bytes` and `max_files`. Use positive integers up to 104,857,600 bytes and 10,000 entries per step. Omit either limit for its maximum. Archive directories count as entries, S3 prefix totals span pages, and extraction has a separate 512 MiB ceiling.
- The API and Python SDK reject incomplete sources before saving a deployment. When custom limits are set, Python checks `GET /openapi.json` before writing and verifies the returned settings. Make that public endpoint available through reverse proxies. Private HTTP access requires worker configuration. `allow_private_network=True` is for local execution only.
- S3 sync streams downloads to disk, closes response bodies and SDK-owned clients, and stops on missing or repeated pagination tokens. HTTP and S3 archives over 4 MiB use temporary disk space. Each file is replaced only after it is written successfully. Direct callers can still see earlier completed files if a later file fails.

### Workbench
- Both pull editors validate the source and limits. Recover the last valid list after a JSON error. Block suggestions use the expected type and exact stored name. Review earlier selections that included an extra type prefix.
- Notification timers are cancelled on dismissal, eviction, workspace changes and unmount.

### Upgrade
- Upgrade all servers, then the Python SDK on registration hosts and workers. Restart workers and long-running processes. Register affected deployments again and verify saved limits. Old servers discarded the fields and old runners may ignore them. No new database migration since v0.2.5.
- In Rust, add `max_bytes: None, max_files: None` to existing `PullStep::HttpArchive` and `PullStep::S3Pull` constructors. Use `..` in matches where the new fields are unused. Existing serialized steps remain readable.

## [0.2.5] - 2026-12-31

### Work pools and queues
- Pool and queue list endpoints support exact `?name=` filters. Send `if_not_exists: true` on creation to keep existing settings. Ordinary upserts still replace settings.
- Python deployment registration trims names and looks up the requested records directly. SQLite and PostgreSQL preserve the operator's template, pause state, priority and limits when registration races with another writer.

### Deployment execution
- Python loads the current source for local entrypoints and helper modules even when the file size and modification second match an older bytecode cache.
- Python checks deployment options and `serve()` limits before registration. Both databases reject blank deployment and pool names, blank pool types and malformed template or schema objects.
- Run parameters must be a JSON object, including when there is no schema. Invalid arguments cannot trigger cancellation of an active run under `cancel_old`.

### Upgrade
- Upgrade all servers first, then SDKs and workers. Restart `flow.serve()` processes. Older servers ignore `if_not_exists`, so the pagination fallback cannot protect against concurrent overwrites. Review settings that older clients may have reset. No new database migration since v0.2.4.
- Custom backends with concurrent writers should provide atomic implementations of `WorkPoolRepo::get_or_create_work_pool` and `WorkQueueRepo::get_or_create_work_queue`.

## [0.2.4] - 2026-12-31

### Schedule correctness
- SQLite and PostgreSQL validate every effective rule before activating a deployment. Invalid updates leave the saved version intact. Keep an unfinished schedule paused until it is ready.
- `POST /api/v1/schedules/preview` accepts an optional RFC 3339 `default_anchor`. Send an existing deployment's `created_at` to preserve the original phase and expiry. Explicit interval anchors and RRULE start dates take precedence.
- The workbench preserves multiline RRULEs, cancels obsolete previews and rejects blank rows and fractional intervals. Remove a row explicitly to clear its schedule.

### Upcoming runs and catch-up
- Upcoming runs now include older active deployments beyond the first 500 records. The server retains only the earliest requested slots, merging coincident rules per deployment.
- Interval and plain UTC or fixed `Etc/` RRULE calculations seek directly into the requested window. Simple local recurrences with steps of at least one minute and no `COUNT` can skip old periods while retaining the library's clock-change behavior.
- Complex RRULEs, sub-minute local rules and local rules with a count still use a bounded scan. Reaching 50,000 steps can cause evaluation to fail even when the syntax is valid.

### Upgrade
- Upgrade servers first and refresh the workbench. Review existing schedules with errors before reactivating them. No new database migration since v0.2.3.
- Rust consumers can keep using `rustflow_services::schedule`. Include the new `rustflow-schedule` crate when copying a workspace or packaging a source build.

## [0.2.3] - 2026-12-31

### Flow registration
- Running, deploying or serving a Python flow, starting a Rust flow, or leaving the workbench labels field blank now preserves existing labels and the update timestamp. Repeated registration by name uses a read on SQLite and PostgreSQL. Concurrent first registrations cannot overwrite an explicit label update.
- Omit HTTP `labels` or gRPC `labels_json` to keep metadata. Send an object to replace all labels, or `{}` to clear them. The Rust runner defaults to unspecified labels. The gRPC service trims flow identity fields, rejects blank names and namespaces, and requires JSON objects for labels and run parameters.

### Idempotency and retries
- `FlowRunner` can resume a matching pending run but will not enter an active or completed flow again on a keyed retry. gRPC rejects blank keys and key reuse with a different flow, routing context or parameters.
- The shared SDK retries keyed flow creation after a lost response. For unkeyed flow creation, task creation and lease acquisition it reports the transport error. Check existing records or slots before trying again because the write may have committed.

### Upgrade
- Upgrade all servers before SDKs and workers. Refresh the workbench and restart long-lived clients. Older clients may still send an explicit `{}`. This update cannot restore labels previously cleared. No new database migration since v0.2.2.
- Custom storage backends with concurrent writers should implement `FlowRepo::get_or_create_flow` with a conflict-safe insert.

## [0.2.2] - 2026-12-31

### Deployment execution
- `execute_entrypoint()` applies the working directory to imports and relative files, restores local modules and search paths after each call, and resolves qualified names and package-relative imports. Two deployments with the same module names can run in sequence without reusing the first deployment's code.
- Deployments that pull their code infer relative entrypoints. Specify the path explicitly if the remote checkout has a different layout. The SDK validates deployment options such as intervals and concurrency limits before registration.

### Flow parameters
- Flow and subflow history now includes supplied positional arguments. The runner and `flow.serve()` bind positional-only parameters and accept arrays for `*args`.
- Enum values and Pydantic v2 models use their JSON representation. Nested, recursive and same-name models keep distinct schemas. Invalid enum and model conversions stop before user code starts.

### Schedules and upgrades
- The server accepts both `rrule` and the legacy `r_rule` spelling. HTTP responses use `rrule`. Stored records keep the legacy encoding. No new migration since v0.2.1.
- Upgrade servers first, then the Python SDK and workers. Restart `flow.serve()` and re-register deployments to refresh saved paths and schemas. Direct calls to `execute_entrypoint()` in one interpreter are serialized because Python shares its current directory and import state across threads. Use process workers to run different code directories in parallel.

## [0.2.1] - 2026-12-31

### Scheduling and retries
- `catch_up_all` resumes a bounded scan on the next tick. More than 10,240 existing slots can no longer hide missing runs. Changing a deployment, moving the window earlier or restarting the scheduler causes a safe recheck.
- SQLite and PostgreSQL now identify which request inserted an idempotent run. Overlapping scheduler ticks count only newly inserted runs. Concurrent gRPC retries and HTTP backfills return the existing run without duplicating its creation events or metrics.
- Manual, scheduled and automation triggers persist the replacement before cancelling older work. A retry, a newly claimed slot or a deferred run is protected against stale cancellation decisions.

### Database performance
- Enqueue skips the active-run query. `cancel_new` checks capacity using an index probe. `cancel_old` reads only the IDs and versions of eligible older runs.
- In a local Windows debug build with SQLite, 500 active runs and 4 KiB parameters per run, the median enqueue request took 1.26 ms, down from 19.55 ms. This was a single-endpoint comparison over a persistent HTTP connection.

### Upgrade notes
No new database migration since v0.2.0. Update all servers first. If upgrading from v0.1.x, update the SDK and workers next, then restart `flow.serve()`. Custom storage backends should implement `FlowRunRepo::create_flow_run_with_outcome` atomically for concurrent requests. The default implementation recognizes sequential retries.

## [0.2.0] - 2026-12-31

### Worker dispatch
- Python `flow.serve()` now uses the new `PollDeploymentWork` RPC. SQLite and PostgreSQL apply the deployment filter, worker session and remaining capacity in the claim transaction. A shared pool can hold runs for several deployments without one served flow claiming another's work.
- The server loads code settings once per deployment in each polling batch. A failed read returns the affected run to the queue as `AwaitingDeployment` for 30 seconds. Other ready runs can proceed. The original scheduled time still determines late expiration.
- A relative deployment directory is resolved once when a worker starts the runner. Explicit environment overrides are preserved.

### Python execution
- Invalid assignment parameters and conversion errors are reported before user code starts. The runner rejects invalid parameters and pull step JSON. Passing `--pull-steps '[]'` overrides inherited pull steps.
- Release tests now check that an installed CLI and wheel on Windows, Linux and macOS can execute just the requested deployment from a shared pool.

### Upgrade notes
Upgrade **all servers first**, then the Python SDK and workers. Restart existing `flow.serve()` processes before sharing pools. The new SDK stops serving on older servers that lack `PollDeploymentWork`. Ordinary `PollWork` and `StreamWork` clients still claim pool-wide work. Custom gRPC servers must implement the new method and custom storage backends need deployment filtering in `FlowRunRepo::claim_work`. No new database migrations since v0.1.4.

## [0.1.4] - 2026-12-31

### Deployment parameters
- The workbench and the interactive documentation now use the same parameter validator. Both run the same 25 examples as the Rust server, including nested objects, local references, Unicode strings, numeric bounds and duplicate array entries.
- Trigger forms distinguish omitted inputs from explicit `false` and `null`. The Python SDK preserves the unrestricted alternative in `Any | None`.
- The workbench resolves a chain of schema references once per link. The server checks array uniqueness in one pass and stops validation at the first step beyond its budget.

### Scheduled runs
- SQLite and PostgreSQL reject invalid defaults before activating or updating a schedule. A failed update leaves the previous deployment intact. Manual deployments and paused drafts may defer required inputs.
- The scheduler checks older deployments before creating future runs, recovering missed runs or cancelling existing work.

### Upgrade notes
No new database migrations since v0.1.3. Review the default parameters of active schedules. If the defaults fail validation, the scheduler logs the error and skips the deployment until it is corrected. Update the SDK and register affected Python flows again to refresh stored schemas.

## [0.1.3] - 2026-12-31

### Python task execution
- Flows wait for submitted dependency chains and capture task logs through shutdown, including on failure. A failed or cancelled dependency now settles deep graphs without recursive callbacks.
- Async cancellation waits for in-flight native state changes, releases leases and settles the run. Both sync and async tasks observe server cancellation while waiting for retries or concurrency slots.
- Both `@task` and `@flow` work with or without parentheses. Served flows use the workspace selected by the runtime. Release checks now exercise a mixed sync and async task chain with one worker on each platform.

### Results and deployment parameters
- Missing or malformed cached results return a `CachedResult` reference. Valid JSON nulls and the string `"DELAY"` round-trip as ordinary values.
- S3 reads respect the configured bucket and prefix, handle encoded object keys and close the response stream.
- Invalid retry and concurrency settings fail at task definition. Parameters without a Python default are required even when they accept null.

### Workbench workspace changes
- Reconnecting clears revealed values, editor drafts and selections. Previously a variable with the same name could still show its value from the last workspace.
- Pending requests from the previous connection are cancelled. Late responses cannot reopen the login dialog or continue a bulk cancellation in a different workspace.

### Upgrade notes
No new migrations since v0.1.2. Update the server and reload open workbench tabs. Update the Python wheel, restart workers and refresh deployed schemas with `.deploy()` or `.serve()`. For a nullable argument that callers may omit, declare a default such as `label: str | None = None`.

## [0.1.2] - 2026-12-31

### Reliable retries and automation
- A full automation action queue now waits for capacity before acknowledging delivery. Previously, a committed trigger could lose its action when all 256 task slots were occupied.
- Flow and task retries preserve their attempt number when a client resumes from `AwaitingRetry` without resending it. Backoff increases correctly and retries stop when the budget is exhausted.
- The server checks worker ownership before recording process events or applying crash and cancellation reports. Legacy clients can still report with the owning worker ID alone.

### Database performance and concurrency
- A live lease renewal uses a single conditional update. Out-of-order renewals cannot shorten the lease, and both databases check the exact duration bounds.
- PostgreSQL acquires ordered queue and deployment locks in one query and reads limits with candidates. A new limit under contention no longer traps the claimant on the same page or blocks unrelated work.
- Release builds now run a retrying flow against the packaged CLI and Python wheel on Linux, macOS and Windows before publishing.

### Upgrade notes
No new migrations since v0.1.1. Clients providing retry metadata should use integers in the ranges `1..2147483647` for `attempt` and `0..2147483646` for `max_retries`, inclusive. Invalid values are rejected before changing state.

## [0.1.1] - 2026-12-31

### Worker reliability and scheduling
- Concurrent work streams now share one worker capacity limit. SQLite and PostgreSQL check the pool, its pause state and the worker session inside the claim transaction.
- Active runs are counted by queue and deployment in SQL. Claims no longer transfer one row per active run to the scheduler.
- Fixed missed schedule recovery, collision handling, cancellation of unstarted runs and orphan retry limits. Superseded worker sessions can no longer claim work.

### Events, SDK and Web UI
- Redis and NATS consumers use explicit acknowledgement. A failed rule leaves the delivery eligible for retry while other matching rules can still succeed.
- Both built-in databases commit proactive timer changes and event deduplication together. One automation's retention window no longer removes another automation's records.
- Fixed workspace propagation, Python task submission and reconnect handling. Improved workspace checks, secret masking, SSE updates and reproducibility of embedded UI builds on Windows.

### Upgrading from v0.1.0
Back up your database, stop the old services and run `rustflow db migrate --config rustflow.toml` with the new binary to apply migrations 0009–0011. The migrator recognizes legacy Windows line endings while still rejecting modified SQL. Upgrade the server, workers and Python SDK together to use worker session tracking. Download the archive and wheel for your platform and verify their matching `.sha256` files.

## [0.1.0] - 2026-12-31

### Added
- **M11 — Restart Resilience, Display Timezone, Run-Phase UX, Radix UI Primitives & Full-Stack Hardening**:
  - **Misfire Catch-Up & Late-Run Expiration (`0008` migrations)**: Added `MisfirePolicy` (`skip` | `catch_up_latest` | `catch_up_all`), `catchup_window_secs`, `late_run_expiration_secs`, and `[scheduler]` config (`poll_interval_secs`, `lookahead_secs`, `max_runs_per_deployment`, `default_catchup_window_secs`, `default_late_run_expiration_secs`).
  - **Worker Session Tracking, Orphan Recovery & Graceful Drain**: Added `workers.session_id`, `flow_runs.worker_id` / `worker_session_id`, `[reaper]` recovery settings (`startup_grace_secs`, `pending_timeout_secs`, `orphan_pending_action`, `orphan_running_action`, `max_orphan_requeues`), `StreamWork` backpressure requeue, worker `--drain-timeout-secs` graceful shutdown (`draining` / `offline` status), and `m11_resilience_recovery` integration tests.
  - **Web UI Timezone, Run Phases & Radix UI Primitives**: Added configurable display timezone switcher (`Local` / `UTC` / IANA zones), `Active` / `Upcoming` / `Past` flow run phase badges & grouped sections with live countdowns, deployment misfire/recovery controls & draining worker status badges, and Radix UI (`@radix-ui/react-select`, `@radix-ui/react-switch`) form controls.
  - **Full-Stack Audit Hardening**: Fixed cross-layer edge cases across SQLite/PostgreSQL storage, services, server auth/SSE, worker process/Docker/K8s drivers, Python SDK (`pull_steps`, result store, logging bridge, task cancellation), and Web UI.
- **M10 — Embedded React 19 + TypeScript + Vite + Tailwind Workbench Upgrade**:
  - **Frontend Architecture (`web/`)**: Replaced the 4,433-line vanilla JS prototype with a modular **React 19 + TypeScript + Vite 6 + Tailwind CSS v4 + TanStack Query v5 + `@xyflow/react`** SPA under `web/`, compiled via deterministic single-bundle build (`scripts/sync-embedded.mjs`) into zero-CDN embedded assets (`crates/rustflow-server/src/ui/{index.html,app.css,app.js}`, preserving `docs.html`). Pure `cargo build` requires no Node toolchain.
  - **Schedule Helper Endpoints & OpenAPI 3.1**: Added `GET /api/v1/deployments/upcoming` (merged, deduplicated, pause-skipped sorted schedule feed) and `POST /api/v1/schedules/preview` (validation + next-N occurrence preview), documented in `openapi.rs` and covered by `crates/rustflow-server/tests/m10_webui_api.rs` (including Basic Auth SSE verification).
  - **12 Views, Zero-Flicker Data Layer & Fetch-SSE**: Implemented view-scoped TanStack Query polling (`keepPreviousData`), `fetch()`-based SSE streaming (`Authorization: Bearer` / `Basic` + `X-Rustflow-Workspace`, never leaking keys in URLs), full compile-time-checked EN/ZH i18n, Dark/Light themes, and `Ctrl/Cmd+K` Command Palette.
  - **Observability & Visual Builders**: Upgraded Overview (time-window throughput, clickable state donut, duration timeline, upcoming scheduled runs, pool health, seeded live events), Flow Runs (`Flow`/`Deployment`/`Work Pool`/`Work Queue` filters + bulk cancel), expandable Run Inspector (`@xyflow/react` interactive DAG with zoom/pan/fullscreen/`LR`/`TB`/lineage highlight, Gantt, Follow Tail log console, safe GFM Markdown artifacts via `marked` + `DOMPurify`), top-level **Artifacts Gallery**, visual **`Pull Steps`** and **`Automations`** builders with JSON dual-mode sync, live Next-5-Runs schedule preview, and Open / Bearer / Basic Auth modal.
  - **Testing & CI**: Added Vitest suite (`dagLayout`, `sse`, `schemaForm`, `markdown`, `components`) and a `web-ui` job (`npm ci` / `typecheck` / `test` / `build`) in `.github/workflows/ci.yml`; refreshed `docs/assets/webui-{dashboard,inspector}.png`.
- **M9 — Phase 2.2 `pull_steps` & Phase 2.3 Live Worker `stdout`/`stderr` Streaming**:
  - **Core, Migrations (`0007`), Proto & API**: Added `PullStep` tagged enum (`git_clone` | `s3_pull` | `http_archive` | `set_working_directory`) on `Deployment` / `UpsertDeployment` (SQLite `pull_steps_json`, PostgreSQL `pull_steps` JSONB), `WorkAssignment.pull_steps_json`, OpenAPI `PullStep` schema, and `RUSTFLOW_PULL_STEPS` worker template env injection.
  - **Live Worker Log Streaming**: Added `LogStream`/`LogLine`/`LogLineSender` and `InfraDriver::execute_with_logs`; implemented real-time async line streaming in `ProcessDriver` (with EOF drain on exit & bounded cancel drain) and `DockerDriver` (`follow: true` line buffering); `RustflowWorker` batches live child lines over `OrchestrationService::StreamLogs` (`worker.process` / `worker.docker`, `stdout` → `INFO`, `stderr` → `ERROR`) and drains completely before reporting terminal infra events so startup crashes (`SyntaxError`/`ImportError`) are always persisted.
  - **Python `pull_steps` Executor**: Added `rustflow/pull.py` (`git_clone_step`, `s3_pull_step`, `http_archive_step`, `set_working_directory_step`, `execute_pull_steps`) with `SecretCredential` env-injected Git auth (`GIT_CONFIG_*`, token redaction), `S3Bucket`/`AwsCredentials` integration, Zip Slip / symlink / workspace-escape guards, `runner.py` temp-workspace execution, `--pull-steps` in `python -m rustflow execute`, `pull_steps` on `flow.deploy()`/`flow.serve()`, and `PYTHONUNBUFFERED=1` in default pools.
  - **Web UI**: Added `pull:` badge in Deployments list and `Pull Steps (JSON array)` editor in the deployment modal (preserved on toggle).
- **M8 — Python Closed Loop (`deploy()`, `python -m rustflow execute`, Atomic `serve()`, Worker Cancel Linkage)**:
  - **Core, Migrations (`0006`) & Proto**: Added optional `entrypoint` and `working_dir` fields on `Deployment` / `UpsertDeployment` (SQLite & PostgreSQL migrations + conformance assertions) and on `rustflow.v1.WorkAssignment`.
  - **Server Control Plane & Worker**: Added `POST /api/v1/flows` (OpenAPI 3.1 documented), propagated deployment `entrypoint`/`working_dir` in `WorkerService::{PollWork, StreamWork}`, added `RUSTFLOW_ENTRYPOINT` / `RUSTFLOW_WORKING_DIR` / `{{ deployment.entrypoint }}` template support in `render_job_template_with_deployment`, subscribed `RustflowWorker` to `OrchestrationService::SubscribeSignals` (with subscribe-then-check guard) to kill running child processes on cancel, and handled `process_cancelled` / `Cancelling` -> `Cancelled` cleanly.
  - **SDK & Python Runner**: Added `register_worker` / `heartbeat_worker` / `poll_work` / `report_infra_event` on `RustflowClient` and GIL-releasing `NativeWorkerClient` in PyO3; added `rustflow/runner.py` (`RustflowLogHandler`, Windows-safe `parse_entrypoint`, module/file loader, parameter coercion) and `python -m rustflow execute` (`__main__.py`); added auto-parameter injection on `@flow` attach; added `flow.deploy(...)` (no daemon required) and upgraded `flow.serve(...)` to atomic `PollWork` claiming with concurrent `ThreadPoolExecutor`, `_attach_flow_override` `ContextVar`, and zero `serve-bootstrap` fake runs.
  - **Web UI**: Displayed deployment `entrypoint` in Deployments table and added optional `Entrypoint` & `Working Dir` fields in the deployment modal (preserved on pause/resume toggle).
- **M7 — P2 Security Governance, Artifacts, DAG Topology, Live Logs, Typed Blocks & CLI**:
  - **Core, Proto & Dual-Engine Storage (`0005` migrations)**: Added `task_runs.upstream_task_run_ids(_json)` (proto fields + SQLite/PostgreSQL), `artifacts`, `block_types`, `blocks`, `workspaces` (seeded `default`), `api_keys` (SHA-256 hashed), `audit_logs`, `LogRepo::query_logs` (escaped `LIKE`), and `AutomationRepo::delete_automation` with conformance coverage.
  - **Server `LogHub`, RBAC, Basic Auth & Governance**: Added broadcast `LogHub` + `GET/POST /api/v1/logs` + live SSE `GET /api/v1/logs/stream`; upgraded `ApiAuth` with `Admin`/`Operator`/`Viewer` RBAC, static `scoped_keys`, HTTP `basic_auth`, dynamic DB `api_keys` (`rf_*`), `X-Rustflow-Workspace` enforcement, and automatic `audit_logs` recording while keeping open-admin local mode transparent.
  - **Artifacts, Typed Blocks & Automation Delete**: Added `builtin_block_types()` (`secret-credential`, `postgres-connector`, `aws-credentials`, `slack-webhook`, `s3-bucket`, `http-webhook`), schema validation + AES-256-GCM secret-field encryption + response masking, `/api/v1/artifacts*`, `/api/v1/block-types`, `/api/v1/blocks*`, and `DELETE /api/v1/automations/{id}`.
  - **Python SDK & Management CLI**: Added `wait_for=` and automatic recursive `upstream_task_run_ids` capture in `.submit()`, `create_markdown_artifact`/`create_table_artifact`/`create_link_artifact`/`create_progress_artifact`/`list_artifacts`, typed `Block` classes (`SecretCredential`, `PostgresConnector`, `AwsCredentials`, `SlackWebhook`, `S3Bucket`), CLI `profiles.json`, `--workspace`, `run logs --follow`, `artifact`, `block`, `automation`, `auth`, `audit`, and `profile` subcommands.
  - **Web UI Workbench**: Added global **Logs** (`#logs`), **Blocks** (`#blocks`), and **Access & Audit** (`#access`) views; upgraded Run Inspector drawer with **Gantt / DAG** SVG topology toggle, **Artifacts** renderer, task-filtered live SSE log streaming, and Workspace selector in the Auth modal.
- **M6 — P1 Scheduling, Queues & Runtime Control Parity**:
  - **Work Queues**: Added `work_queues` table (`0004` SQLite/PostgreSQL migrations), `WorkQueueRepo`, `GET/POST /api/v1/work-pools/{id}/queues`, `GET/DELETE /api/v1/work-queues/{id}`, priority-ordered atomic claiming with queue-level `concurrency_limit` & `paused` skipping (zero head-of-line blocking), and `work-queue` CLI subcommands.
  - **Rate-Limit Decay**: Implemented fractional token-bucket `slot_decay_per_second` decay in both SQLite and PostgreSQL `LeaseRepo` (with live decayed `active_slots` reporting and non-bypassable `release_lease` / `reap_expired_leases` when decay > 0).
  - **JSON Schema Validation**: Added zero-dependency `rustflow_core::schema` validator (`$defs`/`$ref`, `anyOf`/`oneOf`/`allOf`, `enum`/`const`, bounds, lengths, arrays, `additionalProperties`) enforced server-side on deployment trigger & backfill with object parameter merging; upgraded Python `build_parameter_schema` (`Optional`, `Literal`, `Enum`, Pydantic `BaseModel`) and Web UI client-side validation + `<select>` enum controls.
  - **Deployment Concurrency & Multi-Schedules**: Added `concurrency_limit`, `collision_strategy` (`enqueue` | `cancel_new` | `cancel_old`), `schedules: Vec<Schedule>` (backward-compatible with `schedule`), `DELETE /api/v1/deployments/{id}`, scheduler + trigger + backfill enforcement, `flow.serve(...)` options, `deployment pause|resume|delete` CLI commands, and Web UI editors.
- **M5 — Prefect Parity Essentials (SDK Concurrency, `serve`, Auth/Multi-Active, Results/Secrets, Management CLI)**:
  - **Storage & Atomic Buckets**: Added `0003` migrations for `deployments.parameter_schema` and `variables` table (`VariableRepo` across SQLite & PostgreSQL), plus atomic SQL `increment_or_reset_reactive_bucket` eliminating multi-replica counter races.
  - **Security & Multi-Active Controls**: Optional constant-time Bearer / `x-api-key` / `?api_key=` auth on `/api/v1/*` and all gRPC services (`server.api_keys`), AES-256-GCM at-rest secret encryption (`server.secret_key` via `ring`), `ServerRole` (`all` / `api` / `background` + `--role` CLI), cross-node cancellation relay over `EventBroker`, and `WorkPool.paused` enforcement in `PollWork`/`StreamWork`.
  - **Backfill & Variables API**: Added `POST /api/v1/deployments/{id}/backfill`, `GET/POST /api/v1/variables`, `GET/DELETE /api/v1/variables/{key}`, `root_flow_run_id` filter on `GET /api/v1/flow-runs`, and updated OpenAPI 3.1.0 spec & `/docs`.
  - **Python SDK Upgrades**: Added `async def` `@flow`/`@task`, `.submit()` / `.map()` concurrent execution (`TaskFuture` with context propagation), nested subflow lineage (`root_flow_run_id` / `parent_task_run_id`), pluggable `LocalResultStore` / `S3ResultStore` automatic caching & hydration, `get_variable` / `set_variable` / `delete_variable`, `build_parameter_schema`, and `flow.serve(...)`.
  - **Management CLI & Workbench UI**: Added `flow`, `run`, `deployment` (`list`/`trigger`/`backfill`), `work-pool` (`list`/`create`/`pause`/`resume`), `concurrency`, and `variable` CLI commands with HTTP/HTTPS + Bearer auth; upgraded Web UI with API Key prompt, Variables & Secrets view, dynamic schema-driven trigger forms, Backfill modal, and Subflows drill-down.
- **M0 — Foundation & Dual-Engine Storage**:
  - Rust Edition 2024 workspace with `unsafe_code = "forbid"` and strict clippy lints.
  - `rustflow-core`: monotonic UUIDv7 IDs, microsecond-normalized UTC timestamps, state machine types, and layered `figment` config.
  - `rustflow-proto`: Protobuf/gRPC contracts (`OrchestrationService`, `WorkerService`, `EventService`) compiled via vendored `protoc`.
  - `rustflow-storage`: Dual SQLite (WAL read/write pool split) and PostgreSQL (`FOR UPDATE SKIP LOCKED`, `JSONB`, `TIMESTAMPTZ`) backends with `sea-query` dynamic filtering and shared conformance suite.
  - `rustflow-cli`: `init-config`, `db migrate`, `db status`, `version`.
- **M1 — Orchestration Engine, Control Plane & Rust SDK**:
  - `rustflow-orchestration`: pure I/O-free `RulePipeline` (`TerminalStateGuardRule`, `CancellationPropagatorRule`, `CacheLookupRule`, `ConcurrencyGateRule`, `RetryPolicyRule`) verified with `proptest`.
  - `rustflow-server`: single-port Axum 0.8 + Tonic 0.14 (`h2c`) server, optimistic CAS state transitions, lease rollback, live `SignalHub` cancellation streaming, and REST inspection/control routes.
  - `rustflow-sdk-core` & `rustflow-sdk-rust`: gRPC client with retry backoff, `LeaseGuard`, `LogBatcher`, and `FlowRunner`.
- **M2 — Scheduling, Workers & Python SDK**:
  - `rustflow-services`: Cron (`croner` + `chrono-tz`), anchored Interval, and RFC 5545 RRule evaluator, idempotent `SchedulerService`, and `LeaseReaperService`.
  - `rustflow-worker`: Hybrid Push+Pull `WorkerService` consumer, MiniJinja `base_job_template` renderer, and `ProcessDriver`.
  - `rustflow-sdk-python`: PyO3 0.30 (`abi3-py311`) GIL-releasing Python SDK with `@flow`, `@task`, `CachedResult`, and `get_run_logger()`.
- **M3 — Events, Automations, Observability UI & Docker Driver**:
  - `rustflow-messaging`: pluggable `EventBroker` (`InMemoryBroker`, `RedisStreamsBroker`, optional `NatsBroker` JetStream).
  - `rustflow-events`: durable `EventIngestor`, `ActionExecutor`, reactive sliding-window triggers, and proactive `DelayQueue` SLA timers with crash recovery.
  - `rustflow-server`: `EventService` gRPC, `POST /webhooks/{slug}`, `GET /api/v1/events`, SSE `GET /api/v1/events/stream`, `GET/POST /api/v1/automations`, Prometheus `GET /metrics`, `GET /api/v1/stats`, and zero-CDN embedded dark-mode Web UI.
  - `DockerDriver` (`bollard 0.22`) with log tail capture and forced container cleanup.
- **M4 — Production Hardening, Kubernetes Driver, Benchmarks & Release Readiness**:
  - Coordinated `CancellationToken` graceful shutdown across SSE, `SubscribeEvents`, `StreamWork`, and `SubscribeSignals`.
  - HTTPS/TLS outbound webhook support in `DefaultActionExecutor` via `rustls` (`ring` + `webpki-roots`).
  - `KubernetesDriver` (feature-gated `kubernetes`, `kube 5.3` + `k8s-openapi 0.29`) with MiniJinja `namespace` and `service_account` rendering, `build_job_manifest`, `evaluate_job_status`, and CLI `--driver kubernetes` / `--namespace`.
  - Live NATS JetStream integration test (`crates/rustflow-messaging/tests/nats_integration.rs`).
  - `criterion` micro-benchmarks (`rustflow-orchestration`, `rustflow-services`) and end-to-end `rustflow-bench` CLI measuring throughput and `p50`/`p95`/`p99` latencies.
  - Multi-stage `Dockerfile`, updated `docker-compose.yml`, `LICENSE-MIT`, `LICENSE-APACHE`, `docs/` (`architecture.md`, `deployment.md`, `benchmarks.md`), `CONTRIBUTING.md`, and `.github/workflows/release.yml`.
