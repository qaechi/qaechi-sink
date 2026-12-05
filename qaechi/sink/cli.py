"""Command line.

  qaechi-sink run       consume result events and write them to QAECHI_SINK_TARGET
  qaechi-sink check     connect to the target and create tables or collections
"""

from __future__ import annotations

import argparse
import logging
import sys

from . import __version__, config


def _check(_args: argparse.Namespace) -> int:
    from .targets import open_target

    target = open_target(config.target_url(), prefix=config.table_prefix())
    try:
        target.prepare()
    finally:
        target.close()
    print(f"target {target.name}: ready")
    return 0


def _run(_args: argparse.Namespace) -> int:
    try:
        import confluent_kafka  # noqa: F401
    except ImportError:
        print("qaechi-sink run needs Kafka: pip install 'qaechi-sink[kafka]'", file=sys.stderr)
        return 2
    from .runner import run

    run()
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="qaechi-sink",
                                     description="Load finished Qaechi jobs into your database.")
    parser.add_argument("--version", action="version", version=f"qaechi-sink {__version__}")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("run", help="consume result events and write them").set_defaults(func=_run)
    sub.add_parser("check", help="connect and create tables").set_defaults(func=_check)
    args = parser.parse_args(argv)
    from . import logs

    logs.setup(logging.INFO)  # QAECHI_LOG_FORMAT=json|text, QAECHI_LOG_LEVEL (logs.py)
    try:
        return args.func(args)
    except config.MissingConfig as exc:
        print(str(exc), file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
