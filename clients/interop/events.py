"""Cross-language acceptance for installed project grants, receipts and frozen watches."""
import asyncio
from contextlib import closing
import json
import os
import struct
import sys
import tempfile

from cluster import Cluster, HERE, TARGET, VOTERS, issue, owner, primary, save
from ahadb_cloud import decode_change, prepare_event, put, put_content, remove, row, search, watch


def vector(task):
    return struct.pack("<f", 1 if task % 2 else -1) + bytes(6140 if task < 3 else 2044)


def change(task, project="200"):
    return put(project, "201" if task < 3 else "203", "202", bytes([0, task, 255]),
               vector(task), bytes([task, 0, 254]))


def journal(task, *, n=None, expected=0, data=None):
    operation = str(n or task + 100)
    return prepare_event(primary(2), TARGET, "1/" + operation, task=task, expected=expected,
                         operation=operation, change=data or change(task))


def file(c, task):
    return c.root / f"tx-{task}"


async def submit(client, c, data, name):
    async def persist(raw):
        assert raw == data
        await asyncio.to_thread(save, file(c, name), raw)
        return True

    return await client.transaction(data, c.tokens[2], persist)


async def node(c, leader, phase, *calls):
    proc = await asyncio.create_subprocess_exec(
        "node", HERE / "events.mjs", c.root, str(c.ports[leader]), phase,
        stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, limit=128 * 1024)
    try:
        proc.stdin.write((c.tokens[2] + "\n").encode())
        await proc.stdin.drain()
        assert await proc.stdout.readline() == b"ready\n"
        proc.stdin.write(b"go\n")
        proc.stdin.close()
        data, *results = await asyncio.gather(proc.stdout.read(), *(call() for call in calls))
        assert await proc.wait() == 0
        return json.loads(data), results
    finally:
        if proc.returncode is None:
            proc.kill()
            await proc.wait()


async def read(c, leader, q, n, *, tenant=2, code="READ"):
    reply = await c.client(leader, tenant).query(f"1/{n}", q, c.tokens[tenant])
    assert reply.code == code, (n, reply.code, code)
    return reply.value


async def mixed(c, leader):
    client = c.client(leader)
    remote, local = await node(c, leader, "issue",
                               lambda: submit(client, c, journal(1), 1),
                               lambda: submit(client, c, journal(3), 3))
    assert [t for t, _ in remote] == [2, 4]
    assert all(r.code == "COMMITTED" and r.result[0] == 1 for r in local)
    replies = {1: local[0].raw, 3: local[1].raw, **{t: bytes.fromhex(b) for t, b in remote}}
    order = {}
    for t, raw in replies.items():
        assert file(c, t).read_bytes() == journal(t)
        actual = await client.lookup(journal(t), c.tokens[2])
        assert actual.code == "COMMITTED" and actual.raw == raw and actual.result[0] == 1
        assert int.from_bytes(actual.result[1:3], "big") == t
        order[t] = (int(actual.cut), actual.ordinal)
        save(c.root / f"ack-{t}", raw)
        value = await read(c, leader, row("200", t), 200 + t)
        assert (int(value.position.cut), value.position.member) == order[t]
        assert (value.operation, value.revision, value.change) == (str(100 + t), 1, change(t))
    assert len(set(order.values())) == 4
    for t in (1, 3):
        model = "201" if t == 1 else "203"
        hits = await read(c, leader, search("200", model, vector(t), 2, "202"), 210 + t)
        assert [(h.task, h.revision, h.score) for h in hits] == [(t, 1, 1.0), (t + 1, 1, -1.0)]
    return sorted(order, key=order.get)


async def controls(c, leader):
    client, token = c.client(leader), c.tokens[2]
    await read(c, leader, row("201", 1), 220, code="DENIED")
    assert (await submit(client, c, journal(5, data=change(5, "201")), 5)).code == "DENIED"
    mismatch = await client.lookup(journal(2, n=101), token)
    assert mismatch.code == "IDENTITY_MISMATCH", mismatch.code
    # The legacy claim omits the bound project, even with a matching expected version.
    plain = await issue(c, client, 230, 1, expected=1)
    assert plain.code == "DENIED", plain.code
    assert (await read(c, leader, row("200", 1), 232)).revision == 1
    assert (await client.lookup(journal(6), token)).code == "UNKNOWN"
    save(file(c, 6), journal(6))
    assert (await client.cancel(journal(6), token)).code == "CANCELLED"
    assert (await submit(client, c, journal(6), "cancelled")).code == "CANCELLED"
    miss = await submit(client, c, journal(2, n=107), 7)
    assert miss.code == "COMMITTED" and miss.result[0] == 0
    save(c.root / "miss", miss.raw)


async def content_case(binary):
    with tempfile.TemporaryDirectory() as directory, closing(
        Cluster(directory, binary, events=True, content=True)
    ) as c:
        c.start(1, 3)
        leader = await owner(c)
        client, token = c.client(leader), c.tokens[2]
        text = put_content("200", "第一版".encode() + bytes([0, 255]), b"changed")
        disabled = await owner(c, tenant=12)
        other = c.client(disabled, 12)
        blocked = prepare_event(primary(12), TARGET, "1/301", task=3, expected=0,
                                operation="301", change=text)

        async def persist(raw):
            assert raw == blocked
            await asyncio.to_thread(save, file(c, "disabled"), raw)
            return True

        assert (await other.transaction(blocked, c.tokens[12], persist)).code == "NOT_ADMITTED"
        assert (await other.lookup(blocked, c.tokens[12])).code == "NOT_ADMITTED"
        assert (await other.cancel(blocked, c.tokens[12])).code == "NOT_ADMITTED"
        assert await read(c, disabled, row("200", 3), 302, tenant=12) is None
        assert (await read(c, disabled, watch("200"), 303, tenant=12)).event is None
        denied = journal(3, n=304, data=put_content("201", b"private", b"changed"))
        assert (await submit(client, c, denied, 304)).code == "DENIED"

        first = await submit(client, c, journal(3), 3)
        assert first.code == "COMMITTED" and first.result[0] == 1
        query = search("200", "203", vector(3), 2, "202")
        assert [h.task for h in await read(c, leader, query, 305)] == [3]
        raw = journal(3, n=306, expected=1, data=text)
        ack = await submit(client, c, raw, 306)
        assert ack.code == "COMMITTED" and ack.result[0] == 1
        save(c.root / "ack-306", ack.raw)
        assert not await read(c, leader, query, 307)
        answer, _ = await node(c, leader, "content")
        final = put_content("200", b"\xff\x00", "第二版".encode())
        written = journal(3, n=308, expected=2, data=final)
        assert written == file(c, 308).read_bytes()
        c.stop(1, 3, crash=True)
        c.start(*(v for v in VOTERS if v != leader))
        successor = await owner(c)
        assert successor != leader
        for original, result in [(raw, ack.raw), (written, bytes.fromhex(answer))]:
            check = await c.client(successor).lookup(original, token)
            assert check.code == "COMMITTED" and check.raw == result
        live = await read(c, successor, row("200", 3), 309)
        assert (live.revision, live.change) == (3, final)
        detail = decode_change(live.change)
        assert (detail.model, detail.tag, detail.embedding) == (None, None, None)
        assert (detail.content, detail.payload) == (b"\xff\x00", "第二版".encode())
        assert not await read(c, successor, query, 310)
        cursor = None
        for i, expected in enumerate((change(3), text, final), start=1):
            page = await read(c, successor, watch("200", cursor) if cursor else watch("200"), 310 + i)
            assert page.end == (i == 3) and page.event.task == 3
            assert (page.event.revision, page.event.change) == (i, expected)
            cursor = page.cursor
        c.stop(*tuple(c.children))
        print("CONTENT voters=3 projects=1 mixed_groups=2 sdk_writes=2 replaced=1 stale_hits=0 receipts=2 gated=3")


async def run(binary):
    await content_case(binary)
    with tempfile.TemporaryDirectory() as directory, closing(Cluster(directory, binary, events=True)) as c:
        # Boot without the configured owner. This failed before the handoff fix.
        c.start(1, 3)
        first = await owner(c)
        assert first != 2
        assert await read(c, first, row("200", 1), 250) is None
        await read(c, first, row("201", 1), 251, code="DENIED")
        c.start(2)
        leader = await owner(c)
        order = await mixed(c, leader)
        await controls(c, leader)
        page = await read(c, leader, watch("200"), 260)
        assert not page.end and page.event.task == order[0] and page.event.change == change(order[0])
        save(c.root / "resume", page.cursor)
        other = await owner(c, tenant=12)
        assert await read(c, other, row("200", 1), 261, tenant=12) is None
        await read(c, other, watch("200", page.cursor), 262, tenant=12, code="CURSOR_INVALID")
        broken = bytes([page.cursor[0] ^ 1]) + page.cursor[1:]
        await read(c, leader, watch("200", broken), 263, code="CURSOR_INVALID")
        deletion = remove("200", b"retire")
        deleted = await submit(c.client(leader), c, journal(1, n=108, expected=1, data=deletion), 8)
        assert deleted.code == "COMMITTED" and deleted.result[0] == 1
        c.stop(*VOTERS, crash=True)
        c.start(*(v for v in VOTERS if v != leader))
        successor = await owner(c)
        assert successor != leader
        await read(c, successor, row("201", 3), 264, code="DENIED")
        resume, _ = await node(c, successor, "recover")
        assert (resume["cut"], resume["task"]) == (page.snapshot_cut, order[1])
        replay = await read(c, successor, watch("200", page.cursor), 265)
        assert replay.cursor.hex() == resume["cursor"] and replay.event.task == order[1]
        cursor = replay.cursor
        for index in (2, 3):
            current = await read(c, successor, watch("200", cursor), 270 + index)
            assert current.snapshot_cut == page.snapshot_cut and current.end == (index == 3)
            assert current.event.task == order[index] and current.event.change == change(order[index])
            cursor = current.cursor
        follow = await read(c, successor, watch("200", cursor), 280)
        assert follow.end and follow.event.change == deletion and follow.event.revision == 2
        assert follow.event.task == 1 and follow.snapshot_cut == deleted.cut
        client = c.client(successor)
        miss = await client.lookup(file(c, 7).read_bytes(), c.tokens[2])
        assert miss.code == "COMMITTED" and miss.raw == (c.root / "miss").read_bytes()
        duplicate = await submit(client, c, file(c, 8).read_bytes(), "duplicate")
        assert duplicate.code == "COMMITTED" and duplicate.raw == deleted.raw
        empty = await read(c, successor, watch("200", follow.cursor), 281)
        assert empty.end and empty.event is None and empty.snapshot_cut == follow.snapshot_cut
        again = await issue(c, client, 231, 1, expected=2)
        assert again.code == "DENIED", again.code
        fresh = await submit(client, c, journal(1, n=109, expected=2), 9)
        assert fresh.code == "COMMITTED" and fresh.result[0] == 1
        assert (await read(c, successor, row("200", 1), 282)).revision == 3
        c.stop(*tuple(c.children))
        print("EVENTS voters=3 non_seed_owner=1 sdk_writes=4 dimensions=512,1536 tenants=2")
        print("HANDOFF killed=3 reopened=2 receipts=4 missed=1 cancelled=1 frozen=4 deleted=1 fresh=1")


if __name__ == "__main__":
    if not __debug__ or len(sys.argv) != 2:
        raise SystemExit("run with assertions enabled and one ahadb-node path")
    os.umask(0o077)
    asyncio.run(asyncio.wait_for(run(sys.argv[1]), 150))
