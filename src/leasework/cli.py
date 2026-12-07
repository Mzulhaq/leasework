"""Local server entry point with redacted diagnostics."""

import argparse
import json
import os
import sqlite3
import sys

import uvicorn

from leasework.api import create_app
from leasework.store import Database, DomainError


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
    args = parser.parse_args(argv)
    if not 0 <= args.port <= 65535:
        parser.error("invalid port")
    try:
        db = Database(args.database)
        db.initialize()
        uvicorn.run(create_app(db), host=args.host, port=args.port, access_log=False)
        return 0
    except DomainError as error:
        print(json.dumps({"error": error.code}), file=sys.stderr)
        return 1
    except (sqlite3.Error, ValueError, OSError):
        print('{"error":"database_or_configuration_error"}', file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
