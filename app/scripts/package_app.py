#!/usr/bin/env python3
"""Package a native OwlAgent executable with fixed archive metadata."""

import argparse
import gzip
from pathlib import Path
import shutil
from stat import S_IFREG
from struct import pack
import subprocess
import tarfile
from tempfile import TemporaryDirectory
import zipfile

from build_app_manifest import TARGETS
from prepare_app_release import APP, release_version

LICENSE = APP.parent / "LICENSE"


def package(binary: Path, output: Path, tag: str, target: str) -> None:
    output.mkdir(parents=True, exist_ok=True)
    stem = f"owlagent-{release_version(tag)}-{target}"
    if target.endswith("-windows-msvc"):
        with zipfile.ZipFile(output / f"{stem}.zip", "w") as archive:
            for path, name, mode in ((binary, "owlagent.exe", 0o755), (LICENSE, "LICENSE", 0o644)):
                info = zipfile.ZipInfo(name)  # DOS timestamp starts at 1980; record Unix mtime separately.
                info.create_system = 3
                info.external_attr = (S_IFREG | mode) << 16
                info.compress_type = zipfile.ZIP_DEFLATED
                # Info-ZIP extended timestamp (mtime only), then Unix UID/GID (one byte each).
                info.extra = pack("<HHBIHH5B", 0x5455, 5, 1, 0, 0x7875, 5, 1, 1, 0, 1, 0)
                with path.open("rb") as source, archive.open(info, "w") as entry:
                    shutil.copyfileobj(source, entry)
        return
    with TemporaryDirectory() as tmp:
        tar_path = Path(tmp) / "owlagent.tar"
        with tarfile.open(tar_path, "w", format=tarfile.USTAR_FORMAT) as archive:
            for path, name, mode in ((binary, "owlagent", 0o755), (LICENSE, "LICENSE", 0o644)):
                info = tarfile.TarInfo(name)  # mtime and owner IDs default to zero.
                info.mode = mode
                info.size = path.stat().st_size
                with path.open("rb") as source:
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
