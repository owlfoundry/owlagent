"""Exercise the release bundle boundary with real OpenSSL keys and signatures."""

import json
from pathlib import Path
from tempfile import TemporaryDirectory

from build_app_manifest import CHECKSUMS, MANIFEST, POINTER, SIGNATURE, TARGETS, build, generate_key, read_keys, verify
from test_check_migrations import rejects


def archives(directory: Path, version: str) -> list[Path]:
    paths = []
    for target in TARGETS:
        suffixes = ("zip",) if target.endswith("windows-msvc") else ("tar.gz", "tar.zst")
        for suffix in suffixes:
            path = directory / f"owlagent-{version}-{target}.{suffix}"
            path.write_bytes(path.name.encode("ascii"))
            paths.append(path)
    return paths


def test_signed_bundle() -> None:
    with TemporaryDirectory() as tmp:
        root = Path(tmp)
        secret, public = root / "key.pem", root / "keys.json"
        generate_key(secret, "test", public)
        rejects(generate_key, secret, "test", public)
        keys = read_keys(public.read_text(encoding="utf-8"))
        for invalid in ('{}', '[]', '{"": "wrong"}', '{"test": 0}'):
            rejects(read_keys, invalid)
        for version in ("1.2.3", "1.2.3-rc.1"):
            directory = root / version
            directory.mkdir()
            tag = f"app-v{version}"
            paths = archives(directory, version)
            build(directory, tag, "test", secret, keys, False, "1.0.0")
            rejects(build, directory, tag, "wrong", secret, keys, False, "1.0.0")
            verify(directory, tag, keys)
            manifest = json.loads((directory / MANIFEST).read_bytes())
            assert manifest["version"] == version and manifest["min_auto_upgrade_from"] == "1.0.0"
            assert len(manifest["targets"]) == 6
            assert not any(item["archive_name"].endswith(".tar.zst") for item in manifest["targets"])
            assert len((directory / CHECKSUMS).read_bytes().splitlines()) == 10
            assert (directory / POINTER).exists() == ("-" not in version)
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


if __name__ == "__main__":
    test_signed_bundle()
    print("Signed release bundle tests passed")
