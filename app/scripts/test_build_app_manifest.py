"""Exercise the release bundle boundary with real OpenSSL keys and signatures."""

import gzip
from io import BytesIO
import json
import os
from platform import machine, system
from pathlib import Path
import subprocess
import tarfile
from tempfile import TemporaryDirectory
import zipfile

from build_app_manifest import CHECKSUMS, INSTALLERS, MANIFEST, POINTER, SIGNATURE, TARGETS, build, digest, generate_key, read_keys, verify
from package_app import package
from test_check_migrations import rejects

SCRIPTS = Path(__file__).resolve().parent
LICENSE = (SCRIPTS.parents[1] / "LICENSE").read_bytes()


def archives(binary: Path, directory: Path, tag: str) -> list[Path]:
    for target in TARGETS:
        package(binary, directory, tag, target)
    paths = list(directory.iterdir())
    assert len(paths) == 10
    for path in paths:
        if path.suffix == ".zip":
            with zipfile.ZipFile(path) as archive:
                assert archive.namelist() == ["owlagent.exe", "LICENSE"]
                assert archive.read("owlagent.exe") == binary.read_bytes()
                assert archive.read("LICENSE") == LICENSE
                entry = archive.getinfo("LICENSE")
                assert entry.create_system == 3 and (entry.external_attr >> 16) & 0o777 == 0o644
                assert entry.date_time == (1980, 1, 1, 0, 0, 0)
                assert entry.extra == bytes.fromhex("55 54 05 00 01 00 00 00 00 75 78 05 00 01 01 00 01 00")
        else:
            if path.suffix == ".zst":
                tar = subprocess.check_output(["zstd", "-dc", path])
                assert tar == gzip.decompress(path.with_suffix(".gz").read_bytes())
            else:
                tar = gzip.decompress(path.read_bytes())
            with tarfile.open(fileobj=BytesIO(tar), mode="r:") as archive:
                assert archive.getnames() == ["owlagent", "LICENSE"]
                assert archive.extractfile("owlagent").read() == binary.read_bytes()
                assert archive.extractfile("LICENSE").read() == LICENSE
                entry = archive.getmember("LICENSE")
                assert entry.isfile() and (entry.mode, entry.mtime, entry.uid, entry.gid) == (0o644, 0, 0, 0)
    return paths


def test_signed_bundle() -> None:
    with TemporaryDirectory() as tmp:
        root = Path(tmp)
        secret, public = root / "key.pem", root / "keys.json"
        generate_key(secret, "test", public)
        rejects(generate_key, secret, "test", public)
        keys = read_keys(public.read_text(encoding="utf-8"))
        binary = root / "binary"
        binary.write_bytes(b"fixture executable bytes")
        for invalid in ('{}', '[]', '{"": "wrong"}', '{"test": 0}'):
            rejects(read_keys, invalid)
        for version in ("1.2.3", "1.2.3-rc.1"):
            directory = root / version
            directory.mkdir()
            tag = f"v{version}"
            paths = archives(binary, directory, tag)
            build(directory, tag, "test", secret, keys, False, "1.0.0")
            rejects(build, directory, tag, "wrong", secret, keys, False, "1.0.0")
            verify(directory, tag, keys)
            manifest = json.loads((directory / MANIFEST).read_bytes())
            assert manifest["tag"] == tag
            assert manifest["version"] == version and manifest["min_auto_upgrade_from"] == "1.0.0"
            assert len(manifest["targets"]) == 6
            assert not any(item["archive_name"].endswith(".tar.zst") for item in manifest["targets"])
            sums = dict(line.split()[::-1] for line in (directory / CHECKSUMS).read_text(encoding="ascii").splitlines())
            for name in INSTALLERS:
                assert (directory / name).read_bytes() == (SCRIPTS / name).read_bytes()
                (directory / name).write_bytes(b"altered bootstrap")
                rejects(verify, directory, tag, keys)
                (directory / name).write_bytes((SCRIPTS / name).read_bytes())
            expected_assets = paths + [directory / name for name in INSTALLERS]
            assert sums == {path.name: digest(path) for path in expected_assets}
            assert {item["archive_name"] for item in manifest["targets"]}.isdisjoint(INSTALLERS)
            if "-" in version:
                assert not (directory / POINTER).exists()
            else:
                assert (directory / POINTER).read_text(encoding="ascii") == f"{tag} {digest(directory / MANIFEST)}\n"
            alternate = next(path for path in paths if path.name.endswith(".tar.zst"))
            original = alternate.read_bytes()
            alternate.write_bytes(b"changed alternate archive")
            rejects(verify, directory, tag, keys)
            alternate.write_bytes(original)
            raw = (directory / MANIFEST).read_bytes()
            (directory / MANIFEST).write_bytes(raw + b"\n")
            rejects(verify, directory, tag, keys)
            (directory / MANIFEST).write_bytes(raw)
            original = (directory / SIGNATURE).read_bytes()
            (directory / SIGNATURE).write_bytes(original.replace(b'"test"', b'"unknown"'))
            rejects(verify, directory, tag, keys)
            (directory / SIGNATURE).write_bytes(original)
            verify(directory, tag, keys)
            alternate.unlink()
            rejects(build, directory, tag, "test", secret, keys, False, "1.0.0")


def test_posix_bootstrap_release_selection() -> None:
    suffix = {"Linux": "unknown-linux-gnu", "Darwin": "apple-darwin"}.get(system())
    arch = {"x86_64": "x86_64", "arm64": "aarch64", "aarch64": "aarch64"}.get(machine())
    if not suffix or not arch:
        return
    with TemporaryDirectory() as tmp:
        root = Path(tmp)
        binary = root / "binary"
        binary.write_text("#!/bin/sh\nexit 0\n", encoding="ascii")
        fixture = root / "fixture"
        fixture.mkdir()
        (fixture / "releases").write_text(json.dumps([
            {"tag_name": tag, "draft": False, "prerelease": False, "assets": [{"name": asset}]}
            for tag, asset in [("v0.3.0", ""), ("v0.4.0", CHECKSUMS), ("v0.5.0", MANIFEST), ("v0.6.0-rc.1", CHECKSUMS)]
        ]), encoding="ascii")
        target = f"{arch}-{suffix}"
        for tag in ("v0.4.0", "v0.5.0-rc.1"):
            directory = fixture / tag
            package(binary, directory, tag, target)
            name = f"owlagent-{tag[1:]}-{target}.tar.gz"
            (directory / CHECKSUMS).write_text(f"{digest(directory / name)}  {name}\n", encoding="ascii")
        pointer = fixture / POINTER
        pointer.write_text(f"v0.4.0 {'0' * 64}\n", encoding="ascii")
        curl = root / "curl"
        curl.write_text('''#!/bin/sh
set -eu
while [ "$#" -gt 0 ]; do
    case "$1" in
        -o) output=$2; shift ;;
        --write-out) status=200; shift ;;
        https://*) url=$1 ;;
    esac
    shift
done
case "$url" in
    https://api.github.com/*) path=releases ;;
    https://dl.owlfoundry.org/owlagent/*) path=${url#*owlfoundry.org/owlagent/} ;;
    https://github.com/*/releases/download/*) path=${url#*/releases/download/} ;;
    *) exit 1 ;;
esac
cp "$INSTALL_FIXTURE/$path" "$output"
printf '%s' "${status:-}"
''', encoding="ascii")
        curl.chmod(0o755)
        env = {**os.environ, "PATH": f"{root}{os.pathsep}{os.environ['PATH']}", "INSTALL_FIXTURE": str(fixture)}

        def install(*args: str) -> subprocess.CompletedProcess[str]:
            return subprocess.run(["sh", SCRIPTS / "install.sh", "--bin-dir", root / "bin", *args],
                                  env=env, capture_output=True, text=True)

        for source in ("github", "mirror"):
            result = install("--source", source)
            assert result.returncode == 0 and "Installed v0.4.0" in result.stdout, result
        result = install("--source", "github", "--version", "v0.5.0-rc.1")
        assert result.returncode == 0 and "Installed v0.5.0-rc.1" in result.stdout, result
        for tag in ("app-v0.4.0", "v0.0.0-dev", "v0.5.0-rc.01"):
            assert install("--version", tag).returncode == 2, tag


if __name__ == "__main__":
    test_signed_bundle()
    test_posix_bootstrap_release_selection()
    print("Signed release bundle tests passed")
