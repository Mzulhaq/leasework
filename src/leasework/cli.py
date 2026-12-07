"""Local server entry point with redacted diagnostics."""

import argparse
import json
import os
import sqlite3
import sys
from collections import Counter

import uvicorn

from leasework.api import create_app
from leasework.store import Database, DomainError
from leasework.worker import run_once


class SafeParser(argparse.ArgumentParser):
    def error(self, message):
        self.exit(2, '{"error":"invalid_command_arguments"}\n')


def main(argv=None):
    parser = SafeParser(prog="leasework")
    parser.add_argument("--database", default=os.getenv("LEASEWORK_DATABASE", "leasework.db"))
    commands = parser.add_subparsers(dest="command", required=True)
    serve = commands.add_parser("serve")
    serve.add_argument("--host", default="127.0.0.1")
    serve.add_argument("--port", type=int, default=8000)
    work = commands.add_parser("work")
    work.add_argument("--max-jobs", type=int, default=10)
    work.add_argument("--lease-seconds", type=int, default=10)
    recover = commands.add_parser("recover")
    recover.add_argument("--limit", type=int, default=100)
    args = parser.parse_args(argv)
    if args.command == "serve" and not 0 <= args.port <= 65535:
        parser.error("invalid port")
    if args.command == "work" and not (1 <= args.max_jobs <= 100 and 1 <= args.lease_seconds <= 60):
        parser.error("invalid worker bounds")
    if args.command == "recover" and not 1 <= args.limit <= 100:
        parser.error("invalid recovery bounds")
    try:
        db = Database(args.database)
        db.initialize()
        if args.command == "serve":
            uvicorn.run(create_app(db), host=args.host, port=args.port, access_log=False)
        elif args.command == "recover":
            print(json.dumps(db.recover(args.limit)))
        else:
            outcomes = Counter()
            for _ in range(args.max_jobs):
                result = run_once(db, args.lease_seconds * 1000)
                if result["outcome"] == "idle":
                    break
                outcomes[result["outcome"]] += 1
            print(json.dumps({"processed": sum(outcomes.values()), "outcomes": dict(outcomes)}))
        return 0
    except DomainError as error:
        print(json.dumps({"error": error.code}), file=sys.stderr)
        return 1
    except (sqlite3.Error, ValueError, OSError):
        print('{"error":"database_or_configuration_error"}', file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
