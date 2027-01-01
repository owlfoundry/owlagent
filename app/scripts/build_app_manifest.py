#!/usr/bin/env python3
"""Sign and verify OwlAgent release bundles using Python 3.11+ and OpenSSL 3."""

import argparse
import base64
from hashlib import file_digest, sha256
import json
import os
from pathlib import Path
import re
import subprocess
from tempfile import TemporaryDirectory

from prepare_app_release import APP, release_version

TARGETS = (
    "x86_64-unknown-linux-gnu",
    "aarch64-unknown-linux-gnu",
    "x86_64-apple-darwin",
    "aarch64-apple-darwin",
    "x86_64-pc-windows-msvc",
    "aarch64-pc-windows-msvc",
)
MANIFEST = "release-manifest.json"
SIGNATURE = "release-manifest.sig"
CHECKSUMS = "SHA256SUMS"
INSTALLERS = ("install.sh", "install.ps1")
POINTER = "latest"
MAX_ARCHIVE = 128 * 1024 * 1024  # Native updater limit, also applied to alternate archives.
ED25519_SPKI = bytes.fromhex("302a300506032b6570032100")


def openssl(*args: str | Path) -> bytes:
    result = subprocess.run(["openssl", *args], capture_output=True, check=False)
    if result.returncode:
        raise ValueError(f"OpenSSL {args[0]} failed")
    return result.stdout


def json_bytes(value: object) -> bytes:
    return (json.dumps(value, indent=2) + "\n").encode("utf-8")


def read_keys(raw: str) -> dict[str, str]:
    keys = json.loads(raw)
    if not isinstance(keys, dict) or not keys or any(
        not re.fullmatch(r"[A-Za-z0-9._-]{1,64}", key_id)
        or not isinstance(key, str)
        or not re.fullmatch(r"[a-f0-9]{64}", key)
        for key_id, key in keys.items()
    ):
        raise ValueError("expected a nonempty {key_id: lowercase Ed25519 public key hex} map")
    return keys


def public_key(private_key: Path) -> str:
    der = openssl("pkey", "-in", private_key, "-passin", "pass:", "-pubout", "-outform", "DER")
    if len(der) != len(ED25519_SPKI) + 32 or not der.startswith(ED25519_SPKI):
        raise ValueError("expected an Ed25519 private key")
    return der[len(ED25519_SPKI):].hex()


def generate_key(private_key: Path, key_id: str, public_keys: Path) -> None:
    if private_key.exists():
        raise ValueError("private key already exists")
    with open(private_key, "xb", opener=private_opener) as private:
        private.write(openssl("genpkey", "-algorithm", "ED25519"))
    keys = {key_id: public_key(private_key)}
    read_keys(json.dumps(keys))
    public_keys.write_bytes(json_bytes(keys))


def private_opener(path: str, flags: int) -> int:
    return os.open(path, flags, 0o600)


def protocol_version() -> int:
    source = (APP / "crates/owlagent-protocol/src/lib.rs").read_text(encoding="utf-8")
    (version,) = re.findall(r"^pub const VERSION: u32 = ([0-9]+);$", source, re.MULTILINE)
    return int(version)


def digest(path: Path) -> str:
    with path.open("rb") as file:
        return file_digest(file, "sha256").hexdigest()


def metadata(directory: Path, tag: str, breaking: bool, min_auto_upgrade_from: str) -> tuple[bytes, bytes]:
    version = release_version(tag)
    release_version(f"app-v{min_auto_upgrade_from}")
    primary = {}
    expected = set()
    for target in TARGETS:
        stem = f"owlagent-{version}-{target}"
        windows = target.endswith("-windows-msvc")
        primary[target] = name = stem + (".zip" if windows else ".tar.gz")
        expected.add(name)
        if not windows:
            expected.add(stem + ".tar.zst")
    found = {p.name for p in directory.iterdir() if p.name.endswith((".tar.gz", ".tar.zst", ".zip"))}
    if found != expected:
        raise ValueError(f"archive set mismatch: missing {sorted(expected - found)}, unexpected {sorted(found - expected)}")
    sizes, checksums = {}, {}
    for name in sorted(expected):
        path = directory / name
        sizes[name] = path.stat().st_size
        if not path.is_file() or not 0 < sizes[name] <= MAX_ARCHIVE:
            raise ValueError(f"invalid archive size or type: {name}")
        checksums[name] = digest(path)
    for name in INSTALLERS:
        checksums[name] = digest(directory / name)
    manifest = json_bytes({
        "schema": 1,
        "product": "owlagent",
        "tag": tag,
        "version": version,
        "protocol_version": protocol_version(),
        "breaking": breaking,
        "min_auto_upgrade_from": min_auto_upgrade_from,
        "targets": [
            {"target": target, "archive_name": name, "size": sizes[name], "sha256": checksums[name]}
            for target, name in primary.items()
        ],
    })
    return manifest, "".join(f"{checksum}  {name}\n" for name, checksum in checksums.items()).encode("ascii")


def latest(tag: str, raw: bytes) -> bytes | None:
    if "-" not in release_version(tag):
        return f"{tag} {sha256(raw).hexdigest()}\n".encode("ascii")
    return None


def build(directory: Path, tag: str, key_id: str, private_key: Path, keys: dict[str, str],
          breaking: bool, min_auto_upgrade_from: str) -> None:
    if keys.get(key_id) != public_key(private_key):
        raise ValueError("signing key does not match the trusted public key for its ID")
    for name in INSTALLERS:
        (directory / name).write_bytes((APP / "scripts" / name).read_bytes())
    raw, checksums = metadata(directory, tag, breaking, min_auto_upgrade_from)
    with TemporaryDirectory() as tmp:
        message = Path(tmp) / MANIFEST
        message.write_bytes(raw)
        signature = openssl("pkeyutl", "-sign", "-rawin", "-inkey", private_key, "-passin", "pass:", "-in", message)
    (directory / MANIFEST).write_bytes(raw)
    (directory / SIGNATURE).write_bytes(json_bytes({
        "schema": 1,
        "signatures": [{"key_id": key_id, "sig_b64": base64.b64encode(signature).decode("ascii")}],
    }))
    (directory / CHECKSUMS).write_bytes(checksums)
    pointer = latest(tag, raw)
    if pointer is None:
        (directory / POINTER).unlink(missing_ok=True)
    else:
        (directory / POINTER).write_bytes(pointer)


def verify(directory: Path, tag: str, keys: dict[str, str]) -> None:
    message = directory / MANIFEST
    raw = message.read_bytes()
    envelope = json.loads((directory / SIGNATURE).read_bytes())
    if envelope["schema"] != 1:
        raise ValueError("invalid signature schema")
    with TemporaryDirectory() as tmp:
        pub = Path(tmp) / "public.der"
        sig = Path(tmp) / "signature"
        for item in envelope["signatures"]:
            if key := keys.get(item["key_id"]):
                pub.write_bytes(ED25519_SPKI + bytes.fromhex(key))
                try:
                    sig.write_bytes(base64.b64decode(item["sig_b64"], validate=True))
                    openssl("pkeyutl", "-verify", "-rawin", "-pubin", "-keyform", "DER", "-inkey", pub,
                            "-in", message, "-sigfile", sig)
                except ValueError:
                    continue
                break
        else:
            raise ValueError("no valid Ed25519 release signature")
    manifest = json.loads(raw)
    if not isinstance(manifest["breaking"], bool):
        raise ValueError("invalid breaking flag")
    expected, checksums = metadata(directory, tag, manifest["breaking"], manifest["min_auto_upgrade_from"])
    if raw != expected or (directory / CHECKSUMS).read_bytes() != checksums:
        raise ValueError("manifest or SHA256SUMS does not match the release assets")
    pointer = latest(tag, raw)
    if pointer is None and (directory / POINTER).exists():
        raise ValueError("prereleases must not contain a latest pointer")
    if pointer is not None and (directory / POINTER).read_bytes() != pointer:
        raise ValueError("latest does not match the signed manifest")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    keygen = commands.add_parser("keygen", help="Generate an Ed25519 PEM key and public key map")
    keygen.add_argument("--signing-key", type=Path, required=True)
    keygen.add_argument("--key-id", required=True)
    keygen.add_argument("--public-keys", type=Path, required=True)
    commands.add_parser("public-keys", help="Validate and print the production public key map")
    for command in ("build", "verify"):
        sub = commands.add_parser(command)
        sub.add_argument("--dir", type=Path, required=True)
        sub.add_argument("--tag", required=True)
        sub.add_argument("--public-keys", type=Path, required=True)
        if command == "build":
            sub.add_argument("--signing-key", type=Path, required=True)
            sub.add_argument("--key-id", required=True)
            sub.add_argument("--breaking", action="store_true")
            sub.add_argument("--min-auto-upgrade-from", default="0.0.0")
    args = parser.parse_args()
    try:
        if args.command == "keygen":
            generate_key(args.signing_key, args.key_id, args.public_keys)
        elif args.command == "public-keys":
            raw = os.environ.get("OWLAGENT_RELEASE_PUBLIC_KEYS") or (APP / "release-keys.json").read_text(encoding="utf-8")
            print(json.dumps(read_keys(raw), separators=(",", ":")))
        else:
            keys = read_keys(args.public_keys.read_text(encoding="utf-8"))
            if args.command == "build":
                build(args.dir, args.tag, args.key_id, args.signing_key, keys, args.breaking, args.min_auto_upgrade_from)
            else:
                verify(args.dir, args.tag, keys)
    except (ValueError, KeyError, TypeError, OSError) as error:
        parser.error(str(error))


if __name__ == "__main__":
    main()
