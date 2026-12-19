from __future__ import annotations

import argparse
import os

from .bootstrap import BOOTSTRAP_PATH


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--endpoint-name", required=True)
    args = parser.parse_args(argv)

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
