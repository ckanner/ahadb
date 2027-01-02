"""Local administrative transport for the disposable test processes."""

import asyncio
import json
import os
import re
import shlex

IDENTITY = dict(deployment=1, group=102, group_incarnation=8, tenant=2, database=4,
                branch=5, incarnation=6, generation=7, freeze_id=901)


def attach(c):
    """Select the real controlled entry point and keep the child PID across exec."""
    assert not c.children
    sockets = c.root.parent / "control"
    sockets.mkdir(mode=0o700)
    assert sockets.stat().st_uid == os.geteuid() and sockets.stat().st_mode & 0o777 == 0o700
    launcher = c.root.parent / "launch"
    program = shlex.quote(str(c.binary))
    local = shlex.quote(str(sockets))
    launcher.write_text(
        '#!/bin/sh\nset -eu\n[ "$#" = 3 ] && [ "$1" = serve ] || exit 64\n'
        f'exec {program} serve-controlled "$2" "$3" {local}/"${{2##*/}}"\n')
    launcher.chmod(0o700)
    c.binary = launcher


def path(c, voter):
    name = f"config-{voter}-{c.generation[voter - 1]}"
    socket = c.root.parent / "control" / name
    assert len(os.fsencode(socket)) <= 90
    return socket


def strict(pairs):
    assert len(pairs) == len(dict(pairs)), "duplicate result field"
    return dict(pairs)


def parse(data, identity):
    if not data:
        return "EOF"
    assert len(data) <= 2048 and data.endswith(b"\n") and data.count(b"\n") == 1
    result = json.loads(data.decode("utf-8"), object_pairs_hook=strict)
    assert type(result) is dict and "code" in result
    if result["code"] != "FROZEN":
        assert set(result) == {"code"} and result["code"] in ("OPEN", "CONFLICT", "UNKNOWN")
        return result["code"]
    assert set(result) == set(identity) | {"code", "index", "cut", "root"}
    for key, value in identity.items():
        assert type(result[key]) is int and result[key] == value
    assert type(result["index"]) is int and type(result["cut"]) is int
    assert 0 <= result["cut"] < result["index"] < 1 << 64
    assert re.fullmatch("[a-f0-9]{64}", result["root"])
    return result


def frame(op, identity):
    return json.dumps({"op": op, **identity}, separators=(",", ":")).encode() + b"\n"


async def ask(c, voter, op="inspect", identity=IDENTITY, *, raw=None, discard=False):
    async with asyncio.timeout(15):
        reader, writer = await asyncio.open_unix_connection(str(path(c, voter)), limit=2048)
        try:
            writer.write(frame(op, identity) if raw is None else raw)
            await writer.drain()
            writer.write_eof()
            if discard:
                # Observe that a response started, then lose it. Only a new
                # majority-backed inspection is accepted as the outcome.
                await reader.readexactly(1)
                return None
            data = await reader.read(2049)
            while data and len(data) < 2049:
                more = await reader.read(2049 - len(data))
                if not more:
                    break
                data += more
            return parse(data, identity)
        finally:
            writer.close()
            await writer.wait_closed()
