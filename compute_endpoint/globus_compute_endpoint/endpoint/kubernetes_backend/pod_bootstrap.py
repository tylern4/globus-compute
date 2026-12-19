from __future__ import annotations

import argparse
import os
import pathlib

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
    os.execvpe(
        "globus-compute-endpoint",
        args=["globus-compute-endpoint", "_start-user-endpoint", args.endpoint_name],
        env=os.environ,
    )


if __name__ == "__main__":
    main()
