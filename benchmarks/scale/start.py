"""Start an isolated service inside its own disposable container."""
import json
import os
from pathlib import Path
import secrets
import shutil
import subprocess
import sys
import time
from urllib.request import urlopen

engine = os.environ["ENGINE"]
database = os.environ["LAB_DB"]
root = Path("/tmp/lab")
os.chdir(root)
children = []


def start(*cmd):
    children.append(subprocess.Popen(cmd))


def wait_for(url):
    for _ in range(180):
        if any(p.poll() is not None for p in children):
            raise RuntimeError("child exited during startup")
        try:
            with urlopen(url, timeout=2):
                return
        except OSError:
            time.sleep(1)
    raise TimeoutError(url)


if engine == "rustflow":
    os.environ.update(RUSTFLOW_STORAGE__BACKEND="postgres", RUSTFLOW_STORAGE__URL=database,
                      RUSTFLOW_STORAGE__MAX_CONNECTIONS="32", RUSTFLOW_STORAGE__MIN_CONNECTIONS="1",
                      RUSTFLOW_STORAGE__ACQUIRE_TIMEOUT_SECS="10")
    start("rustflow", "server", "start", "--host", "0.0.0.0", "--port", "4200")
    wait_for("http://127.0.0.1:4200/readyz")
    # The driver registers the work pool before starting this worker.
    wait_for("http://127.0.0.1:4200/api/v1/work-pools")
    while True:
        with urlopen("http://127.0.0.1:4200/api/v1/work-pools", timeout=5) as response:
            if any(p["name"] == "orders" for p in json.load(response)["work_pools"]):
                break
        time.sleep(.2)
    start("rustflow", "worker", "start", "--pool", "orders", "--name", "local",
          "--max-concurrent", "16", "--api-url", "http://127.0.0.1:4200")
elif engine == "airflow":
    home = Path("/tmp/airflow")
    dags = home / "dags"
    dags.mkdir(parents=True)
    shutil.copyfile(root / "airflow_job.py", dags / "orders.py")
    auth = home / "simple.json"
    auth.write_text(json.dumps({"lab": os.environ["LAB_LOGIN"]}))
    os.environ.update(
        AIRFLOW_HOME=str(home), AIRFLOW__CORE__DAGS_FOLDER=str(dags),
        AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_USERS="lab:admin",
        AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_PASSWORDS_FILE=str(auth),
        AIRFLOW__API_AUTH__JWT_SECRET=secrets.token_hex(32),
        AIRFLOW__API_AUTH__JWT_EXPIRATION_TIME="7200",
        AIRFLOW__CORE__LOAD_EXAMPLES="False", AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION="False",
        AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=database.replace("postgresql:", "postgresql+psycopg2:"),
        AIRFLOW__CORE__EXECUTOR="LocalExecutor", AIRFLOW__CORE__PARALLELISM="16",
        AIRFLOW__CORE__EXECUTION_API_SERVER_URL="http://127.0.0.1:8080/execution/",
        AIRFLOW__API__WORKERS="2", AIRFLOW__SCHEDULER__SCHEDULER_IDLE_SLEEP_TIME="0.2",
        AIRFLOW__SCHEDULER__SCHEDULER_HEARTBEAT_SEC="1",
        AIRFLOW__SCHEDULER__MIN_FILE_PROCESS_INTERVAL="300", AIRFLOW__LOGGING__LOGGING_LEVEL="WARNING")
    subprocess.run(["airflow", "db", "migrate"], check=True)
    start("airflow", "api-server", "--host", "0.0.0.0", "--port", "8080")
    start("airflow", "dag-processor")
    start("airflow", "scheduler")
elif engine == "prefect":
    os.environ.update(
        PREFECT_SERVER_DATABASE_CONNECTION_URL=database.replace("postgresql:", "postgresql+asyncpg:"),
        PREFECT_API_URL="http://127.0.0.1:4200/api", PREFECT_SERVER_ANALYTICS_ENABLED="false",
        PREFECT_SERVER_EPHEMERAL_ENABLED="false", PREFECT_LOGGING_LEVEL="WARNING",
        PREFECT_RUNNER_POLL_FREQUENCY="1", PREFECT_RUNNER_PROCESS_LIMIT="16")
    start("prefect", "server", "start", "--host", "0.0.0.0", "--port", "4200")
    wait_for("http://127.0.0.1:4200/api/health")
    start(sys.executable, "flow_job.py")
elif engine == "dagster":
    home = Path("/tmp/dagster")
    home.mkdir()
    os.environ["DAGSTER_HOME"] = str(home)
    (home / "dagster.yaml").write_text("""
telemetry:
  enabled: false
storage:
  postgres:
    postgres_url:
      env: LAB_DB
run_coordinator:
  module: dagster.core.run_coordinator
  class: DefaultRunCoordinator
""")
    start("dagster-webserver", "-h", "0.0.0.0", "-p", "3000", "-f", "dagster_job.py")
else:
    raise ValueError(engine)

while all(p.poll() is None for p in children):
    time.sleep(1)
raise SystemExit("service stopped unexpectedly")
