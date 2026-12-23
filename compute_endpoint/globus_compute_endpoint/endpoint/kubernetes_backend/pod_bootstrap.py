from __future__ import annotations

import argparse
import os
import pathlib
import sys

from .bootstrap import BOOTSTRAP_PATH


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--endpoint-name", required=True)
    args = parser.parse_args(argv)

    endpoint_dir = (
        pathlib.Path(os.environ["HOME"]) / ".globus_compute" / args.endpoint_name
    )
    endpoint_dir.mkdir(mode=0o700, parents=True, exist_ok=True)

    with open(BOOTSTRAP_PATH, encoding="utf-8") as bootstrap_file:
        os.dup2(bootstrap_file.fileno(), 0)
    os.environ["GLOBUS_COMPUTE_ENDPOINT_NAME"] = args.endpoint_name
    os.execv(
        sys.executable,
        [
            sys.executable,
            "-m",
            "globus_compute_endpoint.cli",
            "_start-user-endpoint",
            "--log-to-console",
            "--no-color",
            args.endpoint_name,
        ],
    )


if __name__ == "__main__":
    main()
