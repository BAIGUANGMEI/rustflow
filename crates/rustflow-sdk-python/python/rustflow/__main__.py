"""CLI entrypoint for `python -m rustflow execute` invoked by rustflow workers."""

from __future__ import annotations

import argparse
import json
import os
import sys
import traceback

from .runner import execute_entrypoint


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m rustflow", description="rustflow Python runner")
    sub = parser.add_subparsers(dest="command", required=True)

    exec_p = sub.add_parser("execute", help="Load and execute a @flow entrypoint")
    exec_p.add_argument("--entrypoint", default=os.environ.get("RUSTFLOW_ENTRYPOINT"))
    exec_p.add_argument("--working-dir", default=os.environ.get("RUSTFLOW_WORKING_DIR"))
    exec_p.add_argument("--parameters", default=os.environ.get("RUSTFLOW_FLOW_RUN_PARAMETERS"))
    exec_p.add_argument("--pull-steps", default=os.environ.get("RUSTFLOW_PULL_STEPS"))

    args = parser.parse_args(argv)
    if args.command == "execute":
        if not args.entrypoint:
            print(
                "error: missing entrypoint (pass --entrypoint or set RUSTFLOW_ENTRYPOINT)",
                file=sys.stderr,
            )
            return 2
        params = None
        if args.parameters:
            try:
                parsed = json.loads(args.parameters)
            except json.JSONDecodeError as exc:
                print(f"error: invalid parameters JSON: {exc}", file=sys.stderr)
                return 2
            params = parsed if isinstance(parsed, dict) else {}

        pull_steps = None
        if args.pull_steps and args.pull_steps.strip() and args.pull_steps.strip() != "[]":
            try:
                parsed_steps = json.loads(args.pull_steps)
            except json.JSONDecodeError as exc:
                print(f"error: invalid pull steps JSON: {exc}", file=sys.stderr)
                return 2
            if not isinstance(parsed_steps, list):
                print("error: --pull-steps must be a JSON array", file=sys.stderr)
                return 2
            pull_steps = parsed_steps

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
