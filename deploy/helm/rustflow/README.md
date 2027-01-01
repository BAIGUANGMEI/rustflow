# Deploy rustflow with Helm

Build the repository Dockerfile at the release tag, including the Kubernetes
feature, and push that image to a registry reachable by your nodes. Supply
the image repository at install time. The default tag follows the chart
appVersion. The chart does not provision PostgreSQL, broker credentials,
storage or a public ingress.

Prepare a private `rustflow.toml` using `config/rustflow.example.toml`.
Set up PostgreSQL, authentication and at least one administrator before
installing. Use an external broker for cross-replica signals. Set
`scheduler.sharding = true` on all replicas if sharing schedule evaluation.
Account for each replica's pool size. Run migrations during a maintenance
window for large installations. Store this file in a Secret.

```sh
kubectl create namespace workflows
kubectl -n workflows create secret generic rustflow-config --from-file=rustflow.toml
helm upgrade --install platform deploy/helm/rustflow -n workflows \
  --set image.repository=registry.example.org/team/rustflow --wait
```

The ClusterIP Service is `platform-rf.workflows.svc:4200`. Liveness and
readiness use separate endpoints. A Secret edit alone does not reload
settings. Restart the affected Deployment after rotating configuration.
Allow for migration time in the Helm timeout on large databases.

## Enable a Kubernetes worker

Create the `kubernetes` work pool and configure its base job template with
an SDK-enabled image and command. Supply different scoped API keys for
the worker and the job via private files, without trailing newlines.
Both must authorize the required RPCs. Use dedicated operator keys for
trusted workloads. Do not put administrator credentials into Jobs.

```sh
kubectl create namespace rustflow-jobs
kubectl -n workflows create secret generic rustflow-worker --from-file=api-key=worker.key
kubectl -n rustflow-jobs create secret generic rustflow-jobs --from-file=api-key=job.key
helm upgrade platform deploy/helm/rustflow -n workflows \
  --set image.repository=registry.example.org/team/rustflow --set worker.enabled=true --wait
```

The server disables service account token mounting. The worker's Role in the job
namespace allows creating and deleting Jobs, reading their status, listing
Pods and fetching Pod logs. Job creation can indirectly grant access to
other Secrets and service accounts in that namespace. Keep it dedicated to
trusted jobs and enforce workload policies and network controls there.
Disable token automount on the job service account when jobs do not need
the Kubernetes API.
Job API keys are injected via secretKeyRef. The worker connects over the
internal cluster network. Provide transport encryption via cluster controls
when required. The chart does not provide tenant isolation.

## Validate on a disposable kind cluster

Use a dedicated local kind context and preload three images into every node.
The job image needs Python and the rustflow SDK. For example, install the
matching Linux wheel in a Python 3.12 container. Use a distinct local tag
and an x86-64 node for the x86-64 wheel.

```sh
helm lint --strict deploy/helm/rustflow --set worker.enabled=true
kind load docker-image --name rf-test postgres:17-alpine rustflow:local flow-sdk:local
python scripts/test_kind.py --cluster rf-test --image rustflow:local --job-image flow-sdk:local
```

The script creates two temporary namespaces, installs a release, tests
a real Job, verifies a completed task, the Secret reference, pod logs and
Job cleanup, upgrades the release, then uninstalls it and requests namespace
deletion. The cluster remains yours. The first live check used a local
Kubernetes 1.34 single-node cluster, Helm 3.19, a v0.6.5 debug build
and the published v0.6.2 Linux SDK. It did not test multi-node failover.
