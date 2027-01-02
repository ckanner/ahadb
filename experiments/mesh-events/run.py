"""Synthetic PostgreSQL / ahadb input and round-trip acceptance. No external endpoints."""

import argparse
import asyncio
import os
from pathlib import Path
import signal
import tempfile

from facts import FRAMES
from postgres import private_pg
from rehearsal import exercise, request


def stop(*_):
    raise SystemExit(143)


def main():
    if not __debug__:
        raise SystemExit("assertions required")
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=("pg", "service"))
    parser.add_argument("pg_bin", type=Path, help="absolute PostgreSQL 18/19 bin directory with pgvector 1.0.0")
    parser.add_argument("node", type=Path, nargs="?", help="ahadb-node binary, required in service mode")
    args = parser.parse_args()
    if (args.node is None) != (args.mode == "pg"):
        parser.error("service requires an ahadb-node path, pg accepts none")
    os.umask(0o077)
    signal.signal(signal.SIGTERM, stop)
    with private_pg(args.pg_bin) as pg:
        if args.mode == "service":
            with tempfile.TemporaryDirectory(prefix="ahadb-metadata-") as root:
                asyncio.run(asyncio.wait_for(exercise(pg, Path(root), args.node.resolve(strict=True)), 150))
        else:
            pg.seed()
            for item in FRAMES[5:7]:
                pg.append(item, 1)
                pg.inspect(item.n)
            pg.freeze()
            assert pg.promote() == ""
            assert tuple(map(request, pg.history())) == tuple(map(request, FRAMES[:7]))
    if args.mode == "pg":
        print("PG PASS prefixes=5,6,7 candidates=5 dimension=1536")
        print("NOT_RUN service, restart, reverse")
    else:
        print("SERVICE PASS PG=5,6,7,8,9,10 ahadb=5,6,7,8,9 styles=4 voters=3 "
              "SIGKILL=3 reopened=2 owner_change=1 originals=9 events=9 reverse=2 resumed=1")
    print("NOT_RUN Mesh application, production data, shared library, ANN, live failback or cloud")


if __name__ == "__main__":
    main()
