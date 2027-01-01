# Getting started

rustflow is an open-source workflow engine written in Rust. A **flow** is a function that coordinates work. A **task** is a step you can retry, cache and monitor.

[Run your first flow](/guide/quickstart) or [try the browser demo](/demo) without installing anything.

## Write a workflow

- **[Python](/guide/sdk-python)** — Decorate functions with `@flow` and `@task`. Use `.submit()` to run independent tasks concurrently.
- **[Rust](/guide/sdk-rust-cli)** — Start a flow with `FlowRunner` and set retries or cache keys on individual tasks.

Run locally with SQLite. For scheduled jobs, register a deployment and start a worker in the matching work pool. Workers can launch processes, Docker containers or Kubernetes Jobs.

## Built-in dashboard {#workbench}

Open `http://127.0.0.1:4200/` after starting the server. The overview shows recent runs, upcoming schedules and worker health.

![Overview of recent runs and upcoming schedules](/assets/webui-dashboard.png)

Open a run to trace task dependencies, compare durations and inspect logs and results.

![Task dependencies and details for a single run](/assets/webui-inspector.png)

::: details Serving the dashboard behind a proxy

Forward `/`, `/assets/*` and `/docs` to the same server version. The workbench loads additional scripts when you open a view, inspect a task graph or display Markdown. If a tab was open during an upgrade and a script is unavailable, save any edits before reloading that tab.

Honor `Vary: Accept-Encoding` and pass through `ETag` and `If-None-Match`. The server can serve precompressed gzip files. Only the versioned `/assets/chunk-*.js` scripts are immutable. Revalidate the HTML, `app.js` and `app.css` on each visit. Keep this cache policy separate from API calls, SSE and gRPC.
:::

## Deployment and recovery

Use [PostgreSQL with Redis or NATS](/guide/deployment#cluster) to run multiple servers. You can shard schedules across PostgreSQL replicas and deploy workers using Helm.

Webhook retries can reuse an `Idempotency-Key`. A `202` response confirms durable receipt. Check the downstream run separately to verify completion.

See the [architecture](/guide/architecture), [API reference](/api/reference) and [performance tests](/guide/benchmarks) for details.
