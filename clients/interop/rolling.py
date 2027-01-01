"""Every request goes through the standalone node. One voter stays off."""
import asyncio
from contextlib import closing
import hashlib
import os
import sys
import tempfile

from cluster import changed, issue, node_session, owner
from cluster_fixture import Cluster, record

LIVE = (2, 3)
WRITES = 256


def evidence(c, voter):
    # Independently decode the fixed progress contract. This inspection only
    # checks persisted state in the test. No routing or client reads depend on it.
    data = (c.root / f"witness-{voter}" / "102-8/progress").read_bytes()
    assert len(data) == 314 and data[:8] == b"AHADBRT1"
    assert hashlib.sha256(data[:282]).digest() == data[282:]
    assert data[120] in (0, 6) and data[201] in (0, 6)
    committed, last, floor = (int.from_bytes(data[pos:pos + 8], "big") for pos in (64, 72, 121))
    assert 0 <= floor <= committed <= last
    return committed, last, floor, data[201], data[88:120]


async def converge(c):
    async with asyncio.timeout(20):
        while True:
            c.check()
            left, right = [evidence(c, voter) for voter in LIVE]
            commit, last, floor, pending, _ = left
            if left == right and commit == last and floor == 225 and not pending:
                assert commit >= WRITES
                return
            await asyncio.sleep(0.05)


async def run(c):
    c.start(*LIVE)
    leader = await owner(c)
    client = c.client(leader)
    originals = {}
    for n in range(1, WRITES + 1):
        reply = await issue(c, client, n, 1, expected=n - 1)
        assert reply.code == "COMMITTED" and changed(reply.raw) == 1, (n, reply)
        assert int.from_bytes(reply.result[3:7], "big") == n
        originals[n] = reply.raw
    await converge(c)
    c.stop(*LIVE, crash=True)
    assert not list((c.root / "disk-1").iterdir())
    c.start(*LIVE)
    after = await owner(c, committed=originals[1])
    for first in range(1, WRITES + 1, 16):
        ids = range(first, first + 16)
        replies, _ = await node_session(c, after, "lookup", ids)
        assert replies == {n: originals[n] for n in ids}
    client = c.client(after)
    final = await issue(c, client, WRITES + 1, 1, expected=WRITES)
    assert final.code == "COMMITTED" and changed(final.raw) == 1, final
    assert (await client.lookup(record(WRITES + 1, 1, WRITES), c.tokens[2])) == final
    c.stop(*LIVE)
    print("ROLLING voters=2 floor=225 originals=256 last_version=257 resumed=2")


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("assertions required")
    os.umask(0o077)
    with tempfile.TemporaryDirectory(prefix="ahadb-rolling-") as tmp:
        with closing(Cluster(tmp, sys.argv[1], rotating=True)) as cluster:
            asyncio.run(asyncio.wait_for(run(cluster), timeout=480))
