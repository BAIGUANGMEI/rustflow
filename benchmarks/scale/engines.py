"""HTTP clients for installed deployments on the private benchmark network."""
import json
import os
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from windmill_job import definition


class Service:
    token = None

    def api(self, path, body=None, method=None):
        headers = {"Content-Type": "application/json"}
        if self.token:
            headers["Authorization"] = "Bearer " + self.token
        data = None if body is None else json.dumps(body).encode()
        request = Request(f"http://service:{self.port}{path}", data, headers, method=method)
        try:
            with urlopen(request, timeout=40) as res:
                raw = res.read().decode()
        except HTTPError as exc:
            raise RuntimeError(f"{path} HTTP {exc.code} {exc.read()[:280]!r}") from None
        try:
            return json.loads(raw)
        except json.JSONDecodeError:
            return raw

    def wait(self, fn):
        deadline = time.monotonic() + 180
        while True:
            detail = "empty response"
            try:
                value = fn()
                if value:
                    return value
            except (URLError, OSError, RuntimeError) as exc:
                detail = str(exc)
            if time.monotonic() > deadline:
                raise TimeoutError(f"service readiness: {detail}")
            time.sleep(1)


class Rustflow(Service):
    port = 4200

    def setup(self):
        self.wait(lambda: self.api("/readyz")["status"] == "ready")
        flow = self.api("/api/v1/flows", {"name": "orders", "namespace": "default"})["flow"]
        pool = self.api("/api/v1/work-pools", {"name": "orders", "pool_type": "process",
                        "base_job_template": {"command": ["python", "/tmp/lab/flow_job.py"],
                                              "env": {"ENGINE": "rustflow"}}})["work_pool"]
        dep = self.api("/api/v1/deployments", {"name": "scale", "flow_id": flow["id"],
                       "work_pool_id": pool["id"], "paused": False})["deployment"]
        self.submit_path = "/api/v1/deployments/" + dep["id"] + "/run"
        self.wait(lambda: self.api("/api/v1/work-pools/" + pool["id"] + "/workers")["workers"])

    def submit(self, params):
        return self.api(self.submit_path, {"parameters": params})["flow_run"]["id"]

    def status(self, run):
        return self.api("/api/v1/flow-runs/" + run)["flow_run"]["state_type"]


class Prefect(Service):
    port = 4200

    def setup(self):
        deployment = self.wait(lambda: self.api("/api/deployments/name/orders/scale"))
        self.submit_path = "/api/deployments/" + deployment["id"] + "/create_flow_run"

    def submit(self, params):
        return self.api(self.submit_path, {"parameters": params})["id"]

    def status(self, run):
        return self.api("/api/flow_runs/" + run)["state"]["type"].lower()


class Airflow(Service):
    port = 8080
    base = "/api/v2/dags/orders"

    def setup(self):
        self.token = self.wait(lambda: self.api("/auth/token", {
            "username": "lab", "password": os.environ["LAB_LOGIN"]})["access_token"])
        self.wait(lambda: self.api(self.base))
        self.api(self.base, {"is_paused": False}, method="PATCH")

    def submit(self, params):
        return self.api(self.base + "/dagRuns", {"dag_run_id": f"manual__lab_{params['batch']}",
                        "logical_date": None, "conf": params})["dag_run_id"]

    def status(self, run):
        return self.api(self.base + "/dagRuns/" + run)["state"]


class Dagster(Service):
    port = 3000

    def gql(self, query, **variables):
        out = self.api("/graphql", {"query": query, "variables": variables})
        if out.get("errors"):
            raise RuntimeError(str(out["errors"])[:400])
        return out["data"]

    def setup(self):
        repo = self.wait(lambda: self.gql("{repositoriesOrError{... on RepositoryConnection "
                                          "{nodes{name location{name}}}}}")["repositoriesOrError"].get("nodes"))[0]
        self.selector = dict(repositoryLocationName=repo["location"]["name"],
                             repositoryName=repo["name"], pipelineName="orders")

    def submit(self, params):
        result = self.gql("""mutation Run($p: ExecutionParams!) {
            launchRun(executionParams:$p) {
                __typename ... on LaunchRunSuccess {run{runId}} ... on PythonError {message}
            }}""", p={"selector": self.selector, "runConfigData": {
                      "ops": {"start_batch": {"config": params}}}})["launchRun"]
        if "run" not in result:
            raise RuntimeError(str(result)[:400])
        return result["run"]["runId"]

    def status(self, run):
        result = self.gql("query State($id: ID!) {runOrError(runId:$id){... on Run {status}}}",
                          id=run)["runOrError"]
        return result["status"].lower()


class Windmill(Service):
    port = 8000
    base = "/api/w/admins"

    def setup(self):
        self.wait(lambda: self.api("/api/version"))
        self.token = self.api("/api/auth/login", {"email": "admin@windmill.dev", "password": "changeme"})
        self.api(self.base + "/flows/create", definition())
        self.wait(lambda: self.api(self.base + "/flows/get/u/admin/orders"))
        self.wait(lambda: len(self.api("/api/workers/list?per_page=100")) >= 16)

    def submit(self, params):
        return self.api(self.base + "/jobs/run/f/u/admin/orders", params)

    def status(self, run):
        row = self.api(self.base + "/jobs_u/get/" + run)
        if row["type"] != "CompletedJob":
            return "running"
        if not row["success"]:
            raise RuntimeError(f"Windmill failure {str(row.get('result'))[:380]}")
        return "success"


CLIENTS = {"rustflow": Rustflow, "prefect": Prefect, "airflow": Airflow,
           "dagster": Dagster, "windmill": Windmill}
