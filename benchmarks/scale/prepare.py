"""Build only from the named public images, pinned requirements and verified release files."""
import argparse
import hashlib
from pathlib import Path
import shutil
import subprocess
import tempfile
from urllib.request import urlopen

from launch import HERE, IMAGES, PG, PYTHON

FILES = {
    "rustflow-0.6.6-cp311-abi3-manylinux_2_28_x86_64.whl":
        "f7a50b3de1cab5efdfd7a3d5fabd738bb3a6b9672f7f08addc1d5c76eee9fa9d",
    "rustflow-v0.6.6-x86_64-unknown-linux-gnu.tar.gz":
        "689a72911d47091490373d84ccbaa8ff88f5150714f7fc5ed64af8dface9c93c",
}
RELEASE = "https://github.com/BAIGUANGMEI/rustflow/releases/download/v0.6.6/"


def stage(folder, assets):
    for name, expected in FILES.items():
        path = folder / name
        if assets:
            shutil.copyfile(assets / name, path)
        else:
            with urlopen(RELEASE + name, timeout=120) as response, path.open("xb") as out:
                shutil.copyfileobj(response, out)
        with path.open("rb") as fp:
            if hashlib.file_digest(fp, "sha256").hexdigest() != expected:
                raise ValueError(f"bad checksum for {name}")
    for name in ("Dockerfile", "dagster.txt", "prefect.txt"):
        shutil.copyfile(HERE / name, folder / name)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--assets", type=Path, help="existing directory of v0.6.6 Linux release files")
    p.add_argument("--check", action="store_true", help="check inputs and existing images without building")
    args = p.parse_args()
    with tempfile.TemporaryDirectory() as tmp:
        stage(Path(tmp), args.assets)
        for image in (PYTHON, PG, IMAGES["airflow"], IMAGES["windmill"]):
            if not args.check:
                subprocess.run(["docker", "pull", image], check=True)
            subprocess.run(["docker", "image", "inspect", "--format", "{{.Id}}", image], check=True)
        for engine in ("rustflow", "prefect", "dagster"):
            tag = IMAGES[engine]
            if not args.check:
                subprocess.run(["docker", "build", "--target", engine, "-t", tag, tmp], check=True)
            cmd = ["docker", "run", "--rm", "--network", "none", tag]
            if engine == "rustflow":
                version = subprocess.check_output([*cmd, "rustflow", "version"], text=True)
                if version.split()[:2] != ["rustflow", "0.6.6"]:
                    raise ValueError("unexpected CLI")
                expected = ["rustflow==0.6.6"]
            else:
                expected = (HERE / f"{engine}.txt").read_text().splitlines()
            actual = subprocess.check_output([*cmd, "python", "-m", "pip", "list", "--format=freeze",
                                              "--exclude", "pip"], text=True).splitlines()
            if sorted(actual) != sorted(expected):
                raise ValueError(f"package mismatch for {engine}: {set(actual) ^ set(expected)}")
            print(f"{engine} packages verified")


if __name__ == "__main__":
    main()
