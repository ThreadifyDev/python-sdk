#!/usr/bin/env python3
"""Generate/check standalone SDK messages from the canonical Engine schema."""

import argparse
import importlib.metadata
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path


def main():
    sdk = Path(__file__).resolve().parents[1]
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true")
    parser.add_argument(
        "schema", nargs="?", type=Path, default=sdk.parent / "proto/threadify/v1/sdk.proto"
    )
    args = parser.parse_args()
    if importlib.metadata.version("grpcio-tools") != "1.86.0":
        parser.error("grpcio-tools==1.86.0 is required for reproducible generation")
    target = sdk / "threadify/_generated/sdk_pb2.py"
    with tempfile.TemporaryDirectory() as directory:
        work = Path(directory)
        shutil.copyfile(args.schema, work / "sdk.proto")
        subprocess.run(
            [
                sys.executable,
                "-m",
                "grpc_tools.protoc",
                f"-I{work}",
                f"--python_out={work}",
                str(work / "sdk.proto"),
            ],
            check=True,
        )
        generated = work / "sdk_pb2.py"
        if args.check:
            if target.read_bytes() != generated.read_bytes():
                parser.error("generated protobuf messages differ; run scripts/generate_proto.py")
        else:
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(generated, target)
            (target.parent / "__init__.py").touch()


if __name__ == "__main__":
    main()
