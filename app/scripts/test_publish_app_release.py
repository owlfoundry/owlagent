"""Test publish ordering and immutable asset checks without contacting either origin."""

import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory

SCRIPT = Path(__file__).resolve()
TAG = "v0.4.0"


def fake_github(root: Path, args: list[str]) -> None:
    release = root / "github"
    mode = os.environ["PUBLISH_TEST_LOOKUP"]
    if args[0] == "api":
        if args[1] == "graphql":
            if mode == "draft-query-failed":
                sys.exit("fixture GraphQL failure")
            match = {"isDraft": True} if mode == "draft" else None
            repository = None if mode == "missing-repo" else {"release": match}
            print(json.dumps({"data": {"repository": repository}}))
            return
        assert args == ["api", "--include", f"repos/example/fixture/releases/tags/{TAG}"]
        if mode == "offline":
            sys.exit("fixture network error")
        if mode in ("500", "403", "429"):
            print(f"HTTP/2.0 {mode}")
            sys.exit(1)
        if not release.exists():
            print("HTTP/2.0 404 Not Found")
            sys.exit(1)
        print("HTTP/2.0 200 OK")
        return
    assert args[0] == "release" and args[2] == TAG
    match args[1]:
        case "download":
            destination = Path(args[args.index("--dir") + 1])
            for index, argument in enumerate(args):
                if argument == "--pattern":
                    name = args[index + 1]
                    shutil.copyfile(release / name, destination / name)
        case "create":
            assert args[args.index("--title") + 1] == f"OwlAgent {TAG}"
            release.mkdir()
            start = args.index("--notes-file") + 2
            for asset in map(Path, args[start:]):
                shutil.copyfile(asset, release / asset.name)
        case "view":
            assert release.exists()
            print("false\tfalse")
        case _:
            raise AssertionError(args)


def fake_s3(root: Path, args: list[str]) -> None:
    assert args[0] == "s3api"
    key_index = args.index("--key") + 1
    key = args[key_index]
    target = root / "r2" / key
    if args[1] == "get-object":
        if not target.exists():
            sys.exit("fixture (NoSuchKey)")
        shutil.copyfile(target, args[key_index + 1])
        print('"fixture-etag"')
        return
    assert args[1] == "put-object"
    with (root / "writes").open("a", encoding="utf-8") as log:
        print(key, file=log)
    if "--if-none-match" in args and target.exists():
        sys.exit("fixture (PreconditionFailed)")
    if key == "owlagent/latest":
        assert (root / "github" / "release-manifest.json").exists()
        assert (root / "r2/owlagent" / TAG / "release-manifest.json").exists()
        if target.exists():
            assert args[args.index("--if-match") + 1] == '"fixture-etag"'
    if key in {"owlagent/install.sh", "owlagent/install.ps1"}:
        assert (root / "r2/owlagent/latest").exists()
    mutable_keys = {"owlagent/latest", "owlagent/install.sh", "owlagent/install.ps1"}
    wanted_cache = "no-cache" if key in mutable_keys else "public, max-age=31536000, immutable"
    assert args[args.index("--cache-control") + 1] == wanted_cache
    target.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(args[args.index("--body") + 1], target)


def test_publish_bundle() -> None:
    with TemporaryDirectory() as tmp:
        root = Path(tmp)
        bindir = root / "bin"
        bindir.mkdir()
        for name in ("aws", "gh"):
            wrapper = bindir / name
            wrapper.write_text(f'#!/bin/sh\nexec python3 "$PUBLISH_TEST_SCRIPT" {name} "$@"\n', encoding="utf-8")
            wrapper.chmod(0o755)
        bundle = root / "bundle"
        bundle.mkdir()
        assets = {"native.tar.gz", "native.tar.zst", "native.zip", "install.sh", "install.ps1",
                  "SHA256SUMS", "release-manifest.json", "release-manifest.sig"}
        for name in assets:
            (bundle / name).write_bytes(name.encode("ascii"))
        (bundle / "latest").write_text(f"{TAG} {'0' * 64}\n", encoding="utf-8")
        notes = root / "notes.md"
        notes.touch()
        writes = root / "writes"
        env = {**os.environ, "PATH": f"{bindir}{os.pathsep}{os.environ['PATH']}",
               "PUBLISH_TEST_ROOT": str(root), "PUBLISH_TEST_SCRIPT": str(SCRIPT),
               "GITHUB_REPOSITORY": "example/fixture", "R2_ENDPOINT": "http://127.0.0.1:1",
               "R2_BUCKET": "fixture", "AWS_ACCESS_KEY_ID": "fixture", "AWS_SECRET_ACCESS_KEY": "fixture"}

        def publish(mode: str) -> subprocess.CompletedProcess[str]:
            return subprocess.run(["bash", SCRIPT.with_name("publish_app_release.sh"), bundle, notes, TAG, "false"],
                                  env={**env, "PUBLISH_TEST_LOOKUP": mode}, capture_output=True, text=True)

        for mode in ("offline", "500", "403", "429", "draft-query-failed", "missing-repo", "draft"):
            result = publish(mode)
            assert result.returncode != 0 and "nothing was published" in result.stderr, (mode, result)
            assert not writes.exists() and not (root / "r2").exists(), mode
            assert not (root / "github").exists(), mode

        result = publish("normal")
        assert result.returncode == 0, result.stderr
        assert set(writes.read_text().splitlines()) == {
            "owlagent/latest",
            "owlagent/install.sh",
            "owlagent/install.ps1",
            *(f"owlagent/{TAG}/{name}" for name in assets),
        }
        for name in assets:
            expected = (bundle / name).read_bytes()
            assert (root / "github" / name).read_bytes() == expected
            assert (root / "r2/owlagent" / TAG / name).read_bytes() == expected
        for name in ("install.sh", "install.ps1"):
            assert (root / "r2/owlagent" / name).read_bytes() == (bundle / name).read_bytes()
        result = publish("normal")
        assert result.returncode == 0, result.stderr
        pointer = root / "r2/owlagent/latest"
        newer = f"v0.10.0 {'1' * 64}\n"
        pointer.write_text(newer, encoding="ascii")
        for name in ("install.sh", "install.ps1"):
            (root / "r2/owlagent" / name).write_bytes(b"newer installer")
        assert publish("normal").returncode == 0
        assert pointer.read_text() == newer
        for name in ("install.sh", "install.ps1"):
            assert (root / "r2/owlagent" / name).read_bytes() == b"newer installer"
        pointer.write_text(f"v0.3.0 {'1' * 64}\n", encoding="ascii")
        assert publish("normal").returncode == 0
        assert pointer.read_bytes() == (bundle / "latest").read_bytes()
        for name in ("install.sh", "install.ps1"):
            assert (root / "r2/owlagent" / name).read_bytes() == (bundle / name).read_bytes()

        for name in ("install.sh", "install.ps1"):
            installer = root / "github" / name
            installer.write_bytes(b"different installer on GitHub")
            writes.write_text("")
            assert publish("normal").returncode != 0
            assert not writes.read_text(), name
            shutil.copyfile(bundle / name, installer)


if __name__ == "__main__":
    if len(sys.argv) == 1:
        test_publish_bundle()
        print("Release publishing stub tests passed")
    else:
        fake = {"aws": fake_s3, "gh": fake_github}[sys.argv[1]]
        fake(Path(os.environ["PUBLISH_TEST_ROOT"]), sys.argv[2:])
