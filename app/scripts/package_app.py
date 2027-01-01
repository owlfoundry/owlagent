#!/usr/bin/env python3
"""Package a native OwlAgent executable with fixed archive metadata."""

import argparse
import gzip
from pathlib import Path
import shutil
import subprocess
import tarfile
from tempfile import TemporaryDirectory
import zipfile

from build_app_manifest import TARGETS
from prepare_app_release import release_version


def package(binary: Path, output: Path, tag: str, target: str) -> None:
    output.mkdir(parents=True, exist_ok=True)
    stem = f"owlagent-{release_version(tag)}-{target}"
    if target.endswith("-windows-msvc"):
        with zipfile.ZipFile(output / f"{stem}.zip", "w") as archive, binary.open("rb") as source:
            info = zipfile.ZipInfo("owlagent.exe")  # Fixed DOS epoch and no host-dependent path.
            info.create_system = 0
            info.compress_type = zipfile.ZIP_DEFLATED
            with archive.open(info, "w") as entry:
                shutil.copyfileobj(source, entry)
        return
    with TemporaryDirectory() as tmp:
        tar_path = Path(tmp) / "owlagent.tar"
        with tarfile.open(tar_path, "w", format=tarfile.USTAR_FORMAT) as archive, binary.open("rb") as source:
            info = tarfile.TarInfo("owlagent")
            info.mode = 0o755
            info.size = binary.stat().st_size
            archive.addfile(info, source)
        with (output / f"{stem}.tar.gz").open("wb") as compressed, tar_path.open("rb") as source:
            with gzip.GzipFile(filename="", mode="wb", fileobj=compressed, mtime=0, compresslevel=6) as gzip_file:
                shutil.copyfileobj(source, gzip_file)
        subprocess.run(["zstd", "-q", "-10", "-o", output / f"{stem}.tar.zst", tar_path], check=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--dir", type=Path, required=True)
    parser.add_argument("--tag", required=True)
    parser.add_argument("--target", choices=TARGETS, required=True)
    args = parser.parse_args()
    package(args.binary, args.dir, args.tag, args.target)
