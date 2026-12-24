#!/usr/bin/env python3
"""Exercise release validation against copies of the actual workspace manifests."""

from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
import json
import os
import shutil
import subprocess
import tomllib

from prepare_release import PUBLISH_ORDER, ROOT, check_dev, prepare, release_version, verify_workspace


def copy_workspace(root: Path):
    shutil.copyfile(ROOT / "Cargo.toml", root / "Cargo.toml")
    for name in PUBLISH_ORDER:
        relative = Path("crates", name, "Cargo.toml")
        (root / relative).parent.mkdir(parents=True)
        shutil.copyfile(ROOT / relative, root / relative)


def expect_error(action, message):
    try:
        action()
    except ValueError as error:
        assert message in str(error), str(error)
    else:
        raise AssertionError(f"expected error containing {message!r}")


def test_validates_stable_and_prerelease_tags():
    assert release_version("v1.2.3") == "1.2.3"
    assert release_version("v0.1.0-rc.1") == "0.1.0-rc.1"
    for tag in ("0.1.0", "v01.2.3", "v1.2.3-rc.01", "v1.2.3+local", "v0.0.0-dev", "v1.2.3\n"):
        expect_error(lambda: release_version(tag), "version" if tag in {"v0.0.0-dev", "v1.2.3-rc.01"} else "SemVer")


def test_prepares_workspace_and_dependencies_without_editing_member_manifests():
    with TemporaryDirectory() as folder:
        root = Path(folder)
        copy_workspace(root)
        check_dev(root)
        assert prepare(root, "v2.3.4-rc.1") == "2.3.4-rc.1"
        workspace_text = (root / "Cargo.toml").read_text(encoding="utf-8")
        verify_workspace(root, workspace_text, "2.3.4-rc.1")
        assert "0.0.0-dev" not in workspace_text
        workspace = tomllib.loads(workspace_text)["workspace"]
        assert workspace["dependencies"]["owlagent-core"] == {"path": "crates/owlagent-core", "version": "=2.3.4-rc.1"}
        assert workspace["dependencies"]["owlagent-prices"] == {"path": "crates/owlagent-prices", "version": "=2.3.4-rc.1"}
        assert (root / "crates/owlagent/Cargo.toml").read_bytes() == (ROOT / "crates/owlagent/Cargo.toml").read_bytes()
        expect_error(lambda: prepare(root, "v2.3.5"), "workspace package version")


def test_rejects_missing_pins_and_out_of_order_target_dependencies_before_writing():
    with TemporaryDirectory() as folder:
        root = Path(folder)
        copy_workspace(root)
        path = root / "Cargo.toml"
        original = path.read_text(encoding="utf-8")
        missing_exact_pin = original.replace('"=0.0.0-dev"', '"0.0.0-dev"', 1)
        path.write_text(missing_exact_pin, encoding="utf-8")
        expect_error(lambda: prepare(root, "v1.0.0"), "canonical path and exact version")
        assert path.read_text(encoding="utf-8") == missing_exact_pin
        path.write_text(original, encoding="utf-8")
        member = root / "crates/owlagent-core/Cargo.toml"
        with member.open("a", encoding="utf-8") as file:
            file.write('\n[target.\'cfg(unix)\'.dependencies]\nowlagent-prices.workspace = true\n')
        expect_error(lambda: prepare(root, "v1.0.0"), "must be published after its dependency owlagent-prices")
        assert path.read_text(encoding="utf-8") == original


COMMAND_STUB = '''#!/usr/bin/env python3
import json
import os
from pathlib import Path
import sys

command = Path(sys.argv[0]).name
args = sys.argv[1:]
root = Path(os.environ["PUBLISH_FIXTURE"])
state_file = root / "state.json"
state = json.loads(state_file.read_text())
operation = args[0] if command == "cargo" else command
state["calls"].append(operation)

def save():
    state_file.write_text(json.dumps(state))

if command == "curl":
    assert "CARGO_REGISTRY_TOKEN" not in os.environ
    status = state["responses"].pop(0)
    output = Path(args[args.index("--output") + 1])
    output.write_text(json.dumps({"version": {"checksum": state["checksum"]}}))
    save()
    print(status, end="")
elif command == "sleep":
    save()
elif operation == "publish":
    assert os.environ["CARGO_REGISTRY_TOKEN"] == "fixture-only"
    code = state["publish"].pop(0)
    save()
    sys.exit(code)
elif operation == "metadata":
    assert "CARGO_REGISTRY_TOKEN" not in os.environ
    save()
    print(json.dumps({"packages": [{"name": "owlagent-core", "version": state["version"],
                                    "manifest_path": str(root / "Cargo.toml")}],
                      "target_directory": str(root / "custom-target")}))
elif operation == "package":
    assert "CARGO_REGISTRY_TOKEN" not in os.environ
    save()
    archive = root / "custom-target" / "package" / f"owlagent-core-{state['version']}.crate"
    archive.parent.mkdir(parents=True, exist_ok=True)
    archive.write_bytes(b"local package fixture")
else:
    raise AssertionError(operation)
'''


def publisher_fixture(responses, publish=(), *, checksum=None, version="0.1.0"):
    # Replace every external command that could publish, probe, or wait.
    # The real release script runs without using credentials or a registry.
    with TemporaryDirectory() as folder:
        root = Path(folder)
        commands = root / "bin"
        commands.mkdir()
        for name in ("cargo", "curl", "sleep"):
            executable = commands / name
            executable.write_text(COMMAND_STUB, encoding="utf-8")
            executable.chmod(0o755)
        manifest = root / "Cargo.toml"
        manifest.touch()
        state_file = root / "state.json"
        state_file.write_text(json.dumps({
            "version": version, "responses": responses, "publish": publish, "calls": [],
            "checksum": checksum or sha256(b"local package fixture").hexdigest(),
        }), encoding="utf-8")
        result = subprocess.run(
            ["bash", ROOT / "scripts/release/publish-crate.sh", manifest, "0.1.0"],
            env={**os.environ, "PATH": f"{commands}{os.pathsep}{os.environ['PATH']}",
                 "CARGO_REGISTRY_TOKEN": "fixture-only", "PUBLISH_FIXTURE": str(root)},
            capture_output=True, text=True, timeout=10,
        )
        return result, json.loads(state_file.read_text(encoding="utf-8"))["calls"]


def test_existing_package_requires_matching_checksum_without_publication():
    result, calls = publisher_fixture([200])
    assert result.returncode == 0, result.stderr
    assert calls == ["metadata", "curl", "package"]
    mismatch, calls = publisher_fixture([200], checksum="0" * 64)
    assert mismatch.returncode == 1 and "checksum does not match" in mismatch.stderr
    assert "publish" not in calls


def test_publish_retries_propagation_and_reconciles_existing_version():
    result, calls = publisher_fixture([404, 404, 404, 200], publish=[1, 0])
    assert result.returncode == 0, result.stderr
    assert calls.count("publish") == 2 and calls[-1] == "package"
    assert "retrying" in result.stderr
    result, calls = publisher_fixture([404, 200], publish=[1])
    assert result.returncode == 0, result.stderr
    assert calls.count("publish") == 1 and calls[-1] == "package"


def test_publish_refuses_unexpected_version_and_registry_response():
    result, calls = publisher_fixture([], version="0.0.0-dev")
    assert result.returncode == 1 and "refusing to publish" in result.stderr
    assert calls == ["metadata"]
    result, calls = publisher_fixture([403])
    assert result.returncode == 1 and "HTTP 403" in result.stderr
    assert "publish" not in calls


if __name__ == "__main__":
    test_validates_stable_and_prerelease_tags()
    test_prepares_workspace_and_dependencies_without_editing_member_manifests()
    test_rejects_missing_pins_and_out_of_order_target_dependencies_before_writing()
    test_existing_package_requires_matching_checksum_without_publication()
    test_publish_retries_propagation_and_reconciles_existing_version()
    test_publish_refuses_unexpected_version_and_registry_response()
    print("Release tooling tests passed")
