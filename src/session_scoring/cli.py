"""Container and local entry points; importing this module does not load ML libraries."""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys

from .config import Settings, validate_run_id


def main(argv=None):
    parser = argparse.ArgumentParser(prog="session-scoring")
    commands = parser.add_subparsers(dest="command", required=True)
    for name in ["check", "worker", "health", "replay", "wait", "export", "report", "verify"]:
        command = commands.add_parser(name)
        command.add_argument("--root")
        if name in {"replay", "wait", "export", "report", "verify"}:
            command.add_argument("--run-id", default=os.getenv("RUN_ID"))
        if name == "verify":
            command.add_argument("--offline", action="store_true")
    commands.add_parser("test")
    args = parser.parse_args(argv)
    if args.command == "test":
        import unittest
        suite = unittest.defaultTestLoader.discover("tests")
        result = unittest.TextTestRunner(verbosity=2).run(suite)
        raise SystemExit(0 if result.wasSuccessful() else 1)
    settings = Settings.from_env(args.root)
    if hasattr(args, "run_id"):
        if args.run_id is None:
            parser.error("--run-id or RUN_ID is required")
        validate_run_id(args.run_id)
    if args.command == "check":
        from .scoring import Engine
        engine = Engine(settings)
        try:
            result = {"status": "ok", "model_version": engine.manifest["model_version"],
                      "model_sha256": engine.model_sha256, "risk_score": engine.manifest["smoke_risk_score"]}
        finally:
            engine.close()
    elif args.command == "worker":
        from .worker import run_worker
        asyncio.run(run_worker(settings))
        return
    elif args.command == "health":
        from .health import check_health
        result = check_health(settings)
    elif args.command == "replay":
        from .producer import replay
        asyncio.run(replay(settings, args.run_id))
        return
    else:
        from .reporting import export_run, report_run, verify_run, wait_for_run
        functions = {"wait": wait_for_run, "export": export_run, "report": report_run, "verify": verify_run}
        if args.command == "verify":
            result = verify_run(settings, args.run_id, offline=args.offline)
        else:
            result = functions[args.command](settings, args.run_id)
    print(json.dumps(result, indent=2, allow_nan=False))


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        raise SystemExit(130)
    except asyncio.CancelledError:
        raise SystemExit(130)
    except (ValueError, RuntimeError, OSError, TimeoutError) as exc:
        print(f"{type(exc).__name__}: {exc}", file=sys.stderr)
        raise SystemExit(1)
