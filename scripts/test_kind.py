"""Test a Helm release in fresh namespaces on a named local kind cluster."""
import argparse
from contextlib import ExitStack
import json
from pathlib import Path
import secrets
import subprocess

from test_delivery_recovery import eventually

ROOT = Path(__file__).resolve().parents[1]
PROGRAM = """from rustflow import flow, task
@task
def twice(n):
    return n*2
@flow(name="demo",namespace="qa")
def demo():
    return twice(21)
assert demo() == 42
print("job-probe-ok",flush=True)
"""


def exercise(args, stack):
    context = "kind-"+args.cluster
    if args.cluster not in subprocess.check_output(["kind", "get", "clusters"], text=True).splitlines():
        raise SystemExit("expected a running local kind cluster")
    ns = "rf-test-"+secrets.token_hex(4)
    jobs = ns+"-jobs"
    password, token, job_token = (secrets.token_hex(22) for _ in range(3))

    def kubectl(*parts, data=None, namespace=ns):
        proc = subprocess.run(["kubectl", "--context", context, "-n", namespace, *parts],
                              input=data, text=True, capture_output=True, timeout=150)
        if proc.returncode:
            raise RuntimeError(proc.stderr.replace(password, "***").replace(token, "***").replace(job_token, "***")[-450:])
        return proc.stdout.strip()

    for namespace in (ns, jobs):
        kubectl("create", "namespace", namespace)
        stack.callback(kubectl, "delete", "namespace", namespace, "--wait=false")

    def create(kind, name, namespace=ns, **fields):
        kubectl("create", "-f", "-", namespace=namespace, data=json.dumps(
            dict(apiVersion="v1", kind=kind, metadata={"name": name}, **fields)))

    create("Secret", "pg", stringData={"password": password})
    create("Pod", "postgres", spec={
        "automountServiceAccountToken": False,
        "containers": [{"name": "db", "image": "postgres:17-alpine", "imagePullPolicy": "Never",
                        "env": [{"name": "POSTGRES_PASSWORD", "valueFrom": {
                            "secretKeyRef": {"name": "pg", "key": "password"}}}],
                        "readinessProbe": {"exec": {"command": ["pg_isready", "-h", "127.0.0.1", "-U", "postgres"]},
                                           "periodSeconds": 2}}]})
    kubectl("wait", "--for=condition=Ready", "pod/postgres", "--timeout=90s")
    ip = kubectl("get", "pod/postgres", "-o", "jsonpath={.status.podIP}")
    config = f"""[server]
host="0.0.0.0"
port=4200
graceful_shutdown_secs=15
require_auth=true
api_keys=["{secrets.token_hex(20)}"]
[[server.scoped_keys]]
name="worker"
key="{token}"
role="operator"
workspace="default"
[[server.scoped_keys]]
name="job"
key="{job_token}"
role="operator"
workspace="default"
[storage]
backend="postgres"
url="postgres://postgres:{password}@{ip}/postgres"
max_connections=12
min_connections=1
acquire_timeout_secs=10
"""
    create("Secret", "rustflow-config", stringData={"rustflow.toml": config})
    create("Secret", "rustflow-worker", stringData={"api-key": token})
    create("Secret", "rustflow-jobs", namespace=jobs, stringData={"api-key": job_token})
    repo, tag = args.image.rsplit(":", 1)
    helm = ["helm", "--kube-context", context, "-n", ns]
    options = ["--set-string", f"image.repository={repo},image.tag={tag},worker.jobNamespace={jobs}",
               "--set", "image.pullPolicy=Never,worker.enabled=true", "--wait", "--timeout", "120s"]
    release = ["probe", str(ROOT/"deploy"/"helm"/"rustflow")]
    print("Testing in", ns, jobs, flush=True)
    subprocess.run([*helm, "install", *release, *options], check=True, timeout=150)
    stack.callback(subprocess.run, [*helm, "uninstall", "probe"], timeout=120, check=True)

    def sql(stmt):
        return kubectl("exec", "-i", "postgres", "--", "psql", "-U", "postgres", "-Atq",
                       "-v", "ON_ERROR_STOP=1", data=stmt)

    template = json.dumps({"image": args.job_image, "command": ["python", "-c", PROGRAM]})
    sql("""INSERT INTO work_pools(id,name,pool_type,base_job_template,created_at,updated_at)
        VALUES(gen_random_uuid(),'kubernetes','kubernetes',$tpl$"""+template+"""$tpl$,now(),now());
        INSERT INTO flows(id,namespace,name,created_at,updated_at)
        VALUES(gen_random_uuid(),'qa','demo',now(),now());""")
    eventually("Worker online", lambda: sql("SELECT count(*) FROM workers WHERE status='online'") == "1", 40)
    sql("""INSERT INTO flow_runs(id,flow_id,work_pool_id,name,state_type,state_name,created_at,updated_at)
           SELECT gen_random_uuid(),f.id,p.id,'job-probe','scheduled','Scheduled',now(),now()
           FROM flows f, work_pools p""")
    eventually("Job created", lambda: kubectl("get", "jobs", "-o", "name", namespace=jobs), 45)
    specs = json.loads(kubectl("get", "jobs", "-o", "json", namespace=jobs))["items"]
    assert len(specs) == 1 and token not in str(specs) and job_token not in str(specs)
    env = specs[0]["spec"]["template"]["spec"]["containers"][0]["env"]
    key = next(v for v in env if v["name"] == "RUSTFLOW_API_KEY")
    assert key["valueFrom"]["secretKeyRef"]["name"] == "rustflow-jobs"
    eventually("Python SDK attached and task completed", lambda: sql(
        "SELECT count(*) FROM flow_runs WHERE state_type='completed'") == "1", 60)
    eventually("Worker delivered pod logs", lambda: sql(
        "SELECT count(*) FROM logs WHERE message LIKE '%job-probe-ok%'") == "1", 35)
    eventually("Worker removed Job", lambda: not kubectl("get", "jobs", "-o", "name", namespace=jobs))
    assert sql("SELECT count(*) FROM flow_runs") == "1"
    assert sql("SELECT count(*) FROM task_runs WHERE state_type='completed'") == "1"
    subprocess.run([*helm, "upgrade", *release, *options], check=True, timeout=150)
    print("PASS upgrade, one run, one task, one Job, Secret reference and cleanup")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cluster", required=True)
    parser.add_argument("--image", required=True)
    parser.add_argument("--job-image", required=True)
    args = parser.parse_args()
    if not __debug__:
        parser.error("enable assertions")
    with ExitStack() as stack:
        exercise(args, stack)
