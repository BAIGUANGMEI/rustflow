"""Run integration benchmarks only on loopback and a fresh PostgreSQL database."""
from contextlib import contextmanager
from pathlib import Path
import os
import secrets
import socket
import subprocess
import tempfile
from urllib.error import URLError

from test_delivery_recovery import api, container, eventually, stop


class Sandbox:
    def __init__(self, stack):
        self.folder = stack.enter_context(tempfile.TemporaryDirectory())
        password = secrets.token_hex(20)
        self.pg, address = container(stack, "postgres:17-alpine", 5432,
                                     ["-e", "POSTGRES_PASSWORD=" + password])
        self.env = {k: v for k, v in os.environ.items() if not k.upper().startswith("RUSTFLOW_")}
        self.env.update(RUSTFLOW_STORAGE__BACKEND="postgres",
                        RUSTFLOW_STORAGE__URL=f"postgres://postgres:{password}@{address}/postgres",
                        RUSTFLOW_STORAGE__MAX_CONNECTIONS="16",
                        RUSTFLOW_STORAGE__MIN_CONNECTIONS="1", RUSTFLOW_STORAGE__ACQUIRE_TIMEOUT_SECS="10")
        eventually("PostgreSQL ready", lambda: subprocess.run(
            ["docker", "exec", self.pg, "pg_isready", "-h", "127.0.0.1", "-U", "postgres"],
            stdout=subprocess.DEVNULL, timeout=5).returncode == 0)

    def sql(self, sql):
        return subprocess.check_output(
            ["docker", "exec", "-i", self.pg, "psql", "-U", "postgres", "-Atq",
             "-v", "ON_ERROR_STOP=1"], text=True, input=sql, timeout=900).strip()

    def migrate(self, binary):
        subprocess.run([str(Path(binary).resolve(strict=True)), "db", "migrate"],
                       cwd=self.folder, env=self.env, timeout=900, check=True)

    @contextmanager
    def server(self, binary, role="api", config=None, **settings):
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        url = f"http://127.0.0.1:{port}"
        process = subprocess.Popen(
            [str(Path(binary).resolve(strict=True)), "server", "start", "--host", "127.0.0.1",
             "--port", str(port), "--role", role,
             *(["--config", str(config)] if config else [])], cwd=self.folder, env={**self.env, **settings},
            stdout=subprocess.DEVNULL)
        try:
            def ready():
                if process.poll() is not None:
                    raise RuntimeError("benchmark server exited early")
                try:
                    api(url, "/readyz")
                    return True
                except (URLError, TimeoutError, AssertionError):
                    return False
            eventually("server ready", ready)
            yield url
        finally:
            stop(process)
