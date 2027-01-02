"""Disposable child processes. The fixture token travels only over a private pipe."""

import asyncio
import json
import os
from pathlib import Path
import signal
import sys

from scenario import PROJECT, TASK, TURNS, attempt, command, sdk, serial, verify_change
import session


def receipt(path, key, *, crash):
    content, answer = map(bytes.fromhex, json.loads(sys.stdin.buffer.read()))
    with session.opened(path) as db:
        db.execute("BEGIN IMMEDIATE")
        old = db.execute("SELECT content,answer FROM effects WHERE id=?", (key,)).fetchone()
        if not old:
            db.execute("INSERT INTO effects VALUES (?,?,?)", (key, content, answer))
    if crash:
        assert not old
        os.kill(os.getpid(), signal.SIGKILL)
    print("accepted" if not old else "duplicate" if old == (content, answer) else "conflict")


async def take(root, turn, port):
    from cluster import save

    token = sys.stdin.buffer.readline().strip().decode("ascii")
    client = sdk.Client("localhost", int(port), "1/2/3", "4/5/6/7", ca=(root / "public.pem").read_text())
    seq = serial(4, turn)
    prior = await client.query(f"1/{3000 + seq}", sdk.row(PROJECT, TASK), token)
    assert prior.code == "READ" and prior.value.revision == 3
    verify_change(prior.value.change, 3, None)
    print("ready", flush=True)
    assert sys.stdin.buffer.readline() == b"commit\n"

    async def persist(journal):
        save(root / f"attempt-{seq}", journal)
        return True

    reply = await client.transaction(attempt(4, turn), token, persist)
    assert reply.code == "COMMITTED", reply.code
    sys.stdout.buffer.write(reply.raw)


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("assertions required")
    os.umask(0o077)
    mode, directory, *args = sys.argv[1:]
    root = Path(directory)
    if mode == "posting":
        operation = sys.stdin.buffer.readline().removesuffix(b"\n")
        assert operation == command(2) and session.apply(root, operation)
        print("local", flush=True)
        assert sys.stdin.buffer.readline() == b"durable\n"
        session.mark(root, 2)
    elif mode in ("receipt", "drop"):
        receipt(root, args[0], crash=mode == "drop")
    else:
        assert mode == "take" and args[0] in TURNS
        asyncio.run(take(root, *args))
