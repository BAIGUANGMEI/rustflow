"""CLI entrypoint for `python -m rustflow execute` invoked by rustflow workers."""

from __future__ import annotations

import argparse
import os
import sys
import traceback

from .exceptions import RustflowError
from .runner import execute_entrypoint, parse_parameters_json, parse_pull_steps_json


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m rustflow", description="rustflow Python runner")
    sub = parser.add_subparsers(dest="command", required=True)

    exec_p = sub.add_parser("execute", help="Load and execute a @flow entrypoint")
    exec_p.add_argument("--entrypoint", default=os.environ.get("RUSTFLOW_ENTRYPOINT"))
    exec_p.add_argument("--working-dir", default=os.environ.get("RUSTFLOW_WORKING_DIR"))
    exec_p.add_argument("--parameters", default=os.environ.get("RUSTFLOW_FLOW_RUN_PARAMETERS") or "{}")
    exec_p.add_argument("--pull-steps", default=(os.environ.get("RUSTFLOW_PULL_STEPS") or "").strip() or "[]")

    args = parser.parse_args(argv)
    if args.command == "execute":
        if not args.entrypoint:
            print(
                "error: missing entrypoint (pass --entrypoint or set RUSTFLOW_ENTRYPOINT)",
                file=sys.stderr,
            )
            return 2
        try:
            params = parse_parameters_json(args.parameters)
            pull_steps = parse_pull_steps_json(args.pull_steps)
        except RustflowError as exc:
            print(f"error: {exc}", file=sys.stderr)
            return 2

        try:
            execute_entrypoint(
                args.entrypoint,
                parameters=params,
                working_dir=args.working_dir,
                pull_steps=pull_steps,
            )
            return 0
        except BaseException:
            traceback.print_exc(file=sys.stderr)
            return 1

    return 2


if __name__ == "__main__":
    raise SystemExit(main())
