"""Check release versions and staged GitHub assets with Python 3.11+."""

import argparse
import hashlib
import json
import re
import tomllib
from email.parser import BytesParser
from pathlib import Path
from zipfile import ZipFile


ROOT = Path(__file__).resolve().parents[1]
SDK = ROOT / "crates" / "rustflow-sdk-python"


def require(condition: bool, message: str) -> None:
    if not condition:
        raise SystemExit(message)


def read_toml(path: Path) -> dict:
    with path.open("rb") as src:
        return tomllib.load(src)


def python_version(version: str) -> str:
    # Cargo's 1.0.0-rc.1 is written as 1.0.0rc1 in wheel metadata.
    return re.sub(r"-(alpha|beta|rc)\.?([0-9]+)$",
                  lambda m: {"alpha": "a", "beta": "b", "rc": "rc"}[m[1]] + m[2],
                  version)


def check_versions(tag: str | None) -> str:
    version = read_toml(ROOT / "Cargo.toml")["workspace"]["package"]["version"]
    if tag is not None:
        require(tag == f"v{version}", f"tag {tag} does not match v{version}")
    versions = {
        "SDK crate": read_toml(SDK / "Cargo.toml")["package"]["version"],
    }
    py_version = read_toml(SDK / "pyproject.toml")["project"]["version"]
    require(python_version(py_version) == python_version(version),
            f"Python package has version {py_version}, expected {version}")
    for folder in (ROOT, SDK):
        for package in read_toml(folder / "Cargo.lock")["package"]:
            if "source" not in package and package["name"].startswith("rustflow-"):
                versions[f"{folder.name}/Cargo.lock {package['name']}"] = package["version"]
    web = ROOT / "web"
    versions["web/package.json"] = json.loads((web / "package.json").read_bytes())["version"]
    lock = json.loads((web / "package-lock.json").read_bytes())
    versions["web/package-lock.json"] = lock["version"]
    versions["workbench lock entry"] = lock["packages"][""]["version"]
    chart = (ROOT / "deploy/helm/rustflow/Chart.yaml").read_text(encoding="utf8")
    for field in ("version", "appVersion"):
        entries = [line.split(":", 1)[1].strip().strip('"') for line in chart.splitlines()
                   if line.startswith(field + ":")]
        require(entries == [version], f"chart {field} must match {version}")
    for name, actual in versions.items():
        require(actual == version, f"{name} has version {actual}, expected {version}")
    return version


def check_assets(folder: Path, version: str) -> None:
    names = {
        f"rustflow-v{version}-x86_64-unknown-linux-gnu.tar.gz",
        f"rustflow-v{version}-aarch64-apple-darwin.tar.gz",
        f"rustflow-v{version}-x86_64-pc-windows-msvc.zip",
    }
    for platform in ("manylinux*_x86_64", "macosx_*_arm64", "win_amd64"):
        wheels = list(folder.glob(f"rustflow-{python_version(version)}-cp311-abi3-{platform}.whl"))
        require(len(wheels) == 1, f"expected one {platform} wheel, found {len(wheels)}")
        wheel = wheels[0]
        with ZipFile(wheel) as archive:
            metadata = [p for p in archive.namelist() if p.endswith(".dist-info/METADATA")]
            require(len(metadata) == 1, f"bad wheel metadata in {wheel.name}")
            info = BytesParser().parsebytes(archive.read(metadata[0]))
            require(info["Name"] == "rustflow" and info["Version"] == python_version(version),
                    f"incorrect package name or version in {wheel.name}")
        names.add(wheel.name)
    expected = names | {name + ".sha256" for name in names}
    actual = {p.name for p in folder.iterdir()}
    require(actual == expected, f"missing or unexpected release files: {sorted(actual ^ expected)}")
    for name in sorted(names):
        check_digest(folder / name)


def check_digest(asset: Path) -> None:
    name = asset.name
    require(asset.stat().st_size > 0, f"empty asset: {name}")
    with asset.open("rb") as src:
        digest = hashlib.file_digest(src, "sha256").hexdigest()
    fields = asset.with_name(name + ".sha256").read_text(encoding="ascii").split()
    require(fields == [digest, name], f"incorrect checksum or filename for {name}")
    print(f"Verified {name}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--tag")
    parser.add_argument("--artifacts", type=Path)
    parser.add_argument("--notes", type=Path)
    args = parser.parse_args()
    version = check_versions(args.tag)
    if args.artifacts:
        check_assets(args.artifacts, version)
    if args.notes:
        changelog = (ROOT / "CHANGELOG.md").read_text(encoding="utf-8")
        sections = re.split(r"(?m)^## ", changelog)
        entry = next((s for s in sections if s.startswith(f"[{version}] ")), "")
        body = entry.partition("\n")[2].strip()
        require(bool(body), f"missing CHANGELOG entry for {version}")
        args.notes.write_text(body + "\n", encoding="utf-8")
    print(f"Release versions match v{version}")


if __name__ == "__main__":
    main()
