"""CLI: ``python -m dagrunner run|validate spec.json``."""

from __future__ import annotations

import argparse
import json
import sys

from .core import DAG, DAGError, Runner


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="dagrunner", description="DAG workflow execution engine")
    sub = parser.add_subparsers(dest="command", required=True)

    p = sub.add_parser("validate", help="check a spec and print topological order")
    p.add_argument("spec")

    p = sub.add_parser("run", help="execute a workflow spec")
    p.add_argument("spec")
    p.add_argument("--workers", type=int, default=4, help="max parallel tasks (default 4)")
    p.add_argument("--state", default=None, help="path for persistent run-state JSON")
    p.add_argument("--resume", action="store_true",
                   help="skip tasks already succeeded in the state file")
    p.add_argument("--report", default=None, help="also write the JSON report here")
    return parser


def main(argv=None) -> int:
    args = build_parser().parse_args(argv)
    try:
        dag = DAG.from_json_file(args.spec)
    except (OSError, ValueError, KeyError) as exc:
        print(f"error: cannot load spec: {exc}", file=sys.stderr)
        return 2

    if args.command == "validate":
        print(f"workflow {dag.name!r}: {len(dag.tasks)} tasks, valid DAG")
        print("order:", " -> ".join(dag.topological_order()))
        return 0

    runner = Runner(max_workers=args.workers, state_path=args.state)
    try:
        report = runner.run(dag, resume=args.resume)
    except DAGError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    print(report.summary())
    if args.report:
        with open(args.report, "w", encoding="utf-8") as fh:
            json.dump(report.to_dict(), fh, indent=2)
    return 0 if report.succeeded else 1


if __name__ == "__main__":
    sys.exit(main())
