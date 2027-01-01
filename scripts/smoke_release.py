"""Exercise the published CLI and Python wheel together on the current platform."""

import argparse
import gzip
import http.client
import json
import os
from pathlib import Path
import re
import socket
import subprocess
import sys
import tarfile
import tempfile
import time
import urllib.request
from zipfile import ZipFile

from check_release import check_digest, check_versions, python_version, require


PLATFORMS = {
    "linux": ("x86_64-unknown-linux-gnu.tar.gz", "manylinux*_x86_64"),
    "darwin": ("aarch64-apple-darwin.tar.gz", "macosx_*_arm64"),
    "win32": ("x86_64-pc-windows-msvc.zip", "win_amd64"),
}


def select(folder: Path, pattern: str) -> Path:
    matches = list(folder.glob(pattern))
    require(len(matches) == 1, f"expected one file matching {pattern}")
    check_digest(matches[0])
    return matches[0]


def unpack_cli(archive: Path, work: Path) -> Path:
    # Copy only the expected regular file to a fixed path.
    if archive.suffix == ".zip":
        cli = work / "rustflow.exe"
        with ZipFile(archive) as src:
            require(src.namelist() == [cli.name], f"unexpected contents in {archive.name}")
            cli.write_bytes(src.read(cli.name))
    else:
        cli = work / "rustflow"
        with tarfile.open(archive, "r:gz") as src:
            require(src.getnames() == [cli.name] and src.getmember(cli.name).isfile(),
                    f"unexpected contents in {archive.name}")
            cli.write_bytes(src.extractfile(cli.name).read())
        cli.chmod(0o755)
    return cli


def check_embedded_ui(port: int) -> set[str]:
    """Follow the packaged HTML and JS references without a checkout or Node."""
    chunk = re.compile(rb"chunk-[A-Za-z0-9_-]+-[A-Za-z0-9_-]{12}\.js")
    pending = ["/", "/docs", "/assets/app.js", "/assets/app.css"]
    checked = set()
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
    try:
        while pending:
            path = pending.pop()
            if path in checked:
                continue
            headers = {"Accept-Encoding": "gzip"}
            conn.request("GET", path, headers=headers)
            with conn.getresponse() as response:
                require(response.status == 200, f"missing embedded asset: {path}")
                require(response.getheader("Content-Encoding") == "gzip", f"gzip missing: {path}")
                tag = response.getheader("ETag")
                require(bool(tag), f"ETag missing: {path}")
                cache = response.getheader("Cache-Control", "")
                if path.startswith("/assets/chunk-"):
                    require("immutable" in cache, f"chunk is not cacheable: {path}")
                else:
                    require(cache == "no-cache", f"entry must revalidate: {path}")
                body = gzip.decompress(response.read())
                require(bool(body), f"empty embedded asset: {path}")
                if path == "/" or path.endswith(".js"):
                    pending.extend("/assets/" + name.decode("ascii") for name in chunk.findall(body))
            conn.request("GET", path, headers={**headers, "If-None-Match": tag})
            with conn.getresponse() as response:
                require(response.status == 304 and not response.read(), f"cache miss: {path}")
            checked.add(path)
    finally:
        conn.close()
    require(len(checked) > 4, "workbench has no referenced chunks")
    print(f"Verified {len(checked)} embedded assets with gzip and conditional GET")
    return checked


def run_smoke(folder: Path, work: Path, version: str) -> None:
    target, platform = PLATFORMS[sys.platform]
    cli = unpack_cli(select(folder, f"rustflow-*-{target}"), work)
    wheel = select(folder, f"rustflow-{python_version(version)}-cp311-abi3-{platform}.whl")
    env = {k: v for k, v in os.environ.items() if not k.upper().startswith("RUSTFLOW_")}
    env.update(NO_PROXY="127.0.0.1,localhost", no_proxy="127.0.0.1,localhost")
    output = subprocess.check_output([cli, "version"], text=True, env=env, cwd=work, timeout=15)
    require(output.split()[:2] == ["rustflow", version], f"unexpected CLI version: {output}")

    # A fresh, isolated installation prevents a local editable SDK masking a broken wheel.
    subprocess.run([sys.executable, "-I", "-m", "pip", "--isolated", "install", "--no-index",
                    "--no-deps", "--target", str(work / "sdk"), str(wheel)],
                   check=True, cwd=work, env=env, timeout=60)
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    url = f"http://127.0.0.1:{port}"
    config = work / "smoke.toml"
    config.write_text(
        f'[server]\nhost = "127.0.0.1"\nport = {port}\n'
        '[storage]\nbackend = "sqlite"\npath = "smoke.db"\n'
        '[observability]\nlog_level = "warn"\n', encoding="utf-8")
    subprocess.run([cli, "db", "migrate", "--config", config],
                   check=True, cwd=work, env=env, timeout=30)
    server = subprocess.Popen([cli, "server", "start", "--config", config], cwd=work, env=env)
    try:
        opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            require(server.poll() is None, "server exited before readiness")
            try:
                with opener.open(url + "/readyz", timeout=2) as response:
                    if response.status == 200:
                        break
            except OSError:
                time.sleep(0.1)
        else:
            raise SystemExit("server readiness timed out")
        with opener.open(url + "/openapi.json", timeout=5) as response:
            require(json.load(response)["info"]["version"] == version, "incorrect API version")
        if tuple(map(int, version.split("-")[0].split("."))) >= (0, 3, 2):
            checked = check_embedded_ui(port)
            if tuple(map(int, version.split("-")[0].split("."))) >= (0, 10, 6):
                require(any(path.startswith("/assets/chunk-WaitsView-") for path in checked),
                        "wait inbox missing from the embedded workbench")
        flow = Path(__file__).resolve().with_name("release_flow.py")
        subprocess.run([sys.executable, "-I", "-S", flow, url, version], check=True, cwd=work,
                       env=env, timeout=45)
        if tuple(map(int, version.split("-")[0].split("."))) >= (0, 9, 6):
            inbox = subprocess.check_output(
                [cli, "wait", "list", "--kind", "approval", "--api-url", url, "--json"],
                text=True, cwd=work, env=env, timeout=15,
            )
            entries = json.loads(inbox)["waits"]
            require(len(entries) == 1 and entries[0]["key"] == "review"
                    and "Continue?" not in inbox, "incorrect pending approval metadata")
    finally:
        if server.poll() is None:
            server.terminate()
            try:
                server.wait(timeout=10)
            except subprocess.TimeoutExpired:
                server.kill()
                server.wait()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--artifacts", type=Path, required=True)
    parser.add_argument("--version", help="Override the checkout version to test an older release")
    args = parser.parse_args()
    version = args.version or check_versions(None)
    with tempfile.TemporaryDirectory(prefix="rustflow-release-") as tmp:
        run_smoke(args.artifacts.resolve(), Path(tmp), version)
    print(f"CLI and Python SDK v{version} passed on {sys.platform}")
