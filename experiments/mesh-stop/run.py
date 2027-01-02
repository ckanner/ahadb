"""All inputs are fixed synthetic records, private sockets and disposable processes."""

import argparse
import asyncio
import os
from pathlib import Path
import signal
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT / "experiments/mesh-workspace"), str(ROOT / "experiments/mesh-events"),
                str(ROOT / "clients/interop"), str(ROOT / "clients/python/src")]


def terminate(signum, _frame):
    raise SystemExit(128 + signum)


def main():
    if not __debug__:
        raise SystemExit("assertions required")
    parser = argparse.ArgumentParser()
    commands = parser.add_subparsers(dest="mode", required=True)
    commands.add_parser("legacy").add_argument("node", type=Path)
    commands.add_parser("isolation").add_argument("node", type=Path)
    commands.add_parser("pg").add_argument("pg", type=Path)
    service = commands.add_parser("service")
    service.add_argument("pg", type=Path)
    service.add_argument("node", type=Path)
    service.add_argument("--schedule", default="race",
                         choices=("race", "both-first", "write-first", "cancel-first", "stop-first"))
    args = parser.parse_args()
    os.umask(0o077)
    signal.signal(signal.SIGTERM, terminate)
    with tempfile.TemporaryDirectory(prefix="ah-stop-", dir="/tmp") as directory:
        root = Path(directory).resolve()
        if args.mode == "legacy":
            import legacy
            return legacy.run(root, args.node.resolve(strict=True))
        if args.mode == "isolation":
            import isolation
            check = isolation.run(root, args.node.resolve(strict=True))
            return asyncio.run(asyncio.wait_for(check, timeout=150))
        if not args.pg.is_absolute():
            parser.error("PG_BIN must be absolute")
        from postgres import private_pg
        from return_path import prepare
        binary = args.pg.resolve(strict=True)
        with private_pg(binary) as pg:
            prefix, expected = prepare(pg, binary, root)
            if args.mode == "pg":
                print("SOURCE sealed=2 sqlite_prefixes=4,5 missing_stop=rejected")
                print("NOT_RUN control, SDK, failover and online failback")
                return
            import online
            work = online.run(pg, binary, root, args.node.resolve(strict=True), prefix, expected, args.schedule)
            first, second, last, index, cut, rows, terminal, cancelled = asyncio.run(
                asyncio.wait_for(work, timeout=180))
    print(f"STOP PASS schedule={args.schedule} owners={first}->{second}->{last} index={index} cut={cut} rows={rows} "
          f"terminal={terminal} race_cancelled={int(cancelled)} epoch=4")
    print("NOT_RUN live Mesh, signed control receipts, external effects or production cutover")


if __name__ == "__main__":
    main()
