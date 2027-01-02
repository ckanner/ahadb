"""Test-only observations over a frozen SDK, fresh localhost voters and a private PG."""

from contextlib import closing
from dataclasses import replace
import itertools
import json
import math
from pathlib import Path
import sqlite3
import struct
import sys

from facts import FRAMES, MODEL, PROJECT, QUERY, SEARCHES, TAGS, Frame, verify_order, visible

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "clients/python/src"))
import ahadb_cloud as sdk  # noqa: E402


def change(item):
    if item.content is None:
        return sdk.remove(PROJECT, item.payload)
    return sdk.put(PROJECT, MODEL, TAGS[item.genre], item.content, item.embedding, item.payload)


def request(item):
    return sdk.prepare_event("1/2/3", "4/5/6/7", f"1/{1000 + item.n}", task=item.task,
                             expected=item.version - 1, operation=item.operation, change=change(item))


def original(response):
    body = json.loads(response)
    flag, task, version, stamp = struct.unpack(">BHIq", bytes.fromhex(body["result"]))
    assert flag == 1
    return task, version, str(stamp), sdk.Position(body["cut"], body["ordinal"], 0)


def from_event(n, proof):
    """Reverse from the actual delivered event, then check it against independent inputs."""
    journal, response, event, cursor = proof
    data = sdk.decode_change(event)
    task, version, _, position = original(response)
    item = Frame(n, task, version, data.content, data.embedding)
    assert len(cursor) == 88 and int.from_bytes(cursor[:8], "big") >= int(position.cut)
    assert event == change(item) and request(item) == journal
    assert item == FRAMES[n - 1]
    return item


class Evidence:
    """A fresh SQLite witness for test observations. Reopen after each operation."""

    def __init__(self, path):
        self.path = path
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("""CREATE TABLE saved (
                n INTEGER PRIMARY KEY, journal BLOB UNIQUE NOT NULL, response BLOB UNIQUE,
                event BLOB, token BLOB UNIQUE CHECK(length(token)=88),
                CHECK ((event IS NULL) = (token IS NULL))
            ) STRICT""")

    def execute(self, sql, args=()):
        with closing(sqlite3.connect(self.path)) as db, db:
            assert db.execute("PRAGMA synchronous").fetchone()[0] >= 2
            cursor = db.execute(sql, args)
            if cursor.description is None:
                assert cursor.rowcount == 1
                return
            return cursor.fetchall()

    def proof(self, n):
        (proof,) = self.execute("SELECT journal,response,event,token FROM saved WHERE n=?", (n,))
        return proof

    def save_response(self, n, result):
        assert result.code == "COMMITTED" and result.result[0] == 1, (n, result.code)
        self.execute("UPDATE saved SET response=? WHERE n=? AND response IS NULL", (result.raw, n))

    def save_page(self, n, page):
        self.execute("""UPDATE saved SET event=?, token=? WHERE n=? AND event IS NULL
                        AND response IS NOT NULL AND (SELECT count(token) FROM saved) = ?""",
                     (page.event.change, page.cursor, n, n - 1))

    def complete(self):
        proofs = self.execute("SELECT journal,response,event,token FROM saved ORDER BY n")
        assert len(proofs) == 9 and all(all(row) for row in proofs)
        for n, proof in enumerate(proofs, 1):
            from_event(n, proof)
        return proofs


class Observation:
    def __init__(self, cluster, evidence):
        self.cluster = cluster
        self.db = evidence
        self.token = cluster.tokens[2]
        self.reads = itertools.count(9000)

    async def connect(self):
        from cluster import owner
        leader = await owner(self.cluster)
        self.client = self.cluster.client(leader, 2)
        return leader

    async def submit(self, item, *, withhold=False):
        async def save(data):
            assert data == request(item)
            self.db.execute("INSERT INTO saved(n,journal) VALUES (?,?)", (item.n, data))
            return True

        reply = await self.client.transaction(request(item), self.token, save)
        assert reply.code == "COMMITTED", (item.n, reply.code)
        assert original(reply.raw)[:2] == (item.task, item.version)
        if not withhold:
            self.db.save_response(item.n, reply)
        return reply

    async def query(self, data, code="READ", *, token=None):
        result = await self.client.query(f"1/{next(self.reads)}", data, token or self.token)
        assert result.code == code, (result.code, code)
        if code != "READ":
            assert result.raw == ('{"code":"%s"}' % code).encode()
        return result

    def record(self, item):
        task, version, stamp, position = original(self.db.proof(item.n)[1])
        assert (task, version) == (item.task, item.version)
        return sdk.Record(position, task, version, stamp, item.operation, change(item))

    async def inspect(self, n):
        active = visible(n)
        cut = self.record(FRAMES[n - 1]).position.cut
        for task in (1, 2, 3, 4, 5, 16):
            row = await self.query(sdk.row(PROJECT, task))
            assert row.cut == cut
            assert row.value == (self.record(active[task]) if task in active else None), (n, task)
        scores = []
        for index, (style, query) in enumerate(SEARCHES):
            result = await self.query(sdk.search(PROJECT, MODEL, query, 200, tag=TAGS.get(style)))
            assert result.cut == cut
            for hit in result.value:
                current = self.record(active[hit.task])
                assert (hit.revision, hit.stamp) == (current.revision, current.stamp)
            pairs = [(hit.task, hit.score) for hit in result.value]
            verify_order(n, index, pairs)
            scores.append(pairs)
        # The global nearest row may not match the selected style. Filtering must precede top-K.
        top = await self.query(sdk.search(PROJECT, MODEL, QUERY, 1, tag=TAGS["ambient"]))
        assert top.cut == cut and [(v.task, v.score) for v in top.value] == scores[0][:1]
        return scores

    async def consume(self, n, end):
        previous = self.db.proof(n - 1)[3] if n > 1 else None
        query = sdk.watch(PROJECT, previous)
        reply = await self.query(query)
        page = reply.value
        assert page.snapshot_cut == self.record(FRAMES[end - 1]).position.cut
        assert page.event == self.record(FRAMES[n - 1]) and page.end == (n == end)
        self.db.save_page(n, page)
        if n == 2:
            # A reader which lost the ACK can request the same frozen position.
            assert (await self.query(query)).raw == reply.raw
            assert self.db.proof(n)[2:] == (page.event.change, page.cursor)
        return page.cursor

    async def controls(self, cursor):
        await self.query(sdk.row("201", 1), "DENIED")
        await self.query(sdk.watch(PROJECT, cursor), "DENIED", token="invalid")
        await self.query(sdk.search(PROJECT, "999", QUERY, 1), "QUERY_INVALID")
        damaged = cursor[:-1] + bytes([cursor[-1] ^ 1])
        await self.query(sdk.watch(PROJECT, damaged), "CURSOR_INVALID")
        wrong = request(replace(FRAMES[0], task=16))
        assert (await self.client.lookup(wrong, self.token)).code == "IDENTITY_MISMATCH"

    async def receipts(self):
        proofs = self.db.complete()
        for n, (data, raw, _, _) in enumerate(proofs, 1):
            result = await self.client.lookup(data, self.token)
            assert result.code == "COMMITTED" and result.raw == raw, n
        assert (await self.client.cancel(proofs[0][0], self.token)).raw == proofs[0][1]
        return proofs


def compare(left, right):
    for a, b in zip(left, right, strict=True):
        for (task, score), (slot, candidate) in zip(a, b, strict=True):
            assert task == slot and math.isclose(score, candidate, abs_tol=1e-6, rel_tol=0)


def reverse(pg, proofs, scores):
    """All serving processes have exited. Only the test's reverse importer may write."""
    assert pg.gate() == [2, 7, 0] and pg.promote(proofs) == ""
    # A valid old Change for the same row cannot be paired with the newer receipt.
    stale = (*proofs[7][:2], proofs[2][2], proofs[7][3])
    try:
        from_event(8, stale)
    except AssertionError:
        pass
    else:
        raise AssertionError("accepted a stale event for the same task")
    pg.recover_first(proofs[:7])
    eight, nine = (from_event(n, proofs[n - 1]) for n in (8, 9))
    pg.append(nine, 2, proof=proofs[8], reject="gate or prefix")
    # Fail AFTER modifying tracks and the progress row but BEFORE committing proof 8.
    short = (*proofs[7][:3], proofs[7][-1][:-1])
    pg.append(eight, 2, proof=short, reject="recovered_token_check")
    assert pg.gate() == [2, 7, 7] and pg.proofs() == proofs[:7]
    pg.inspect(7)
    for item in (eight, nine):
        pg.append(item, 2, proof=proofs[item.n - 1])
        compare(pg.inspect(item.n), scores[item.n])
        assert pg.proofs() == proofs[:item.n]
        if item.n == 8:
            assert pg.promote(proofs) == ""
    wrong = [(proofs[0][0], proofs[0][1] + b"x", *proofs[0][2:]), *proofs[1:]]
    assert pg.promote(wrong) == "" and pg.gate() == [2, 9, 9]
    assert pg.promote(proofs) == "9"
    pg.append(FRAMES[9], 1, reject="gate or prefix")
    pg.append(nine, 2, proof=proofs[8], reject="gate or prefix")
    pg.append(replace(FRAMES[9], task=1, version=3), 3, reject="task revision or retirement")
    pg.append(FRAMES[9], 3)
    pg.inspect(10)
    assert pg.gate() == [3, 10, 9] and pg.proofs() == proofs


async def exercise(pg, root, binary):
    sys.path.insert(0, str(ROOT / "clients/interop"))
    from cluster_fixture import Cluster, VOTERS

    snapshot = pg.seed()
    db = Evidence(root / "proofs.db")
    with closing(Cluster(root, binary, events=True)) as cluster:
        cluster.start(*VOTERS)
        api = Observation(cluster, db)
        first = await api.connect()
        for item in snapshot:
            await api.submit(item)
        compare(pg.inspect(5), await api.inspect(5))
        await api.consume(1, 5)
        for item in FRAMES[5:7]:
            pg.append(item, 1)
            if item.n == 7:
                pg.freeze()
            await api.submit(pg.history()[-1])
            compare(pg.inspect(item.n), await api.inspect(item.n))
        for n in range(2, 8):
            cursor = await api.consume(n, 5 if n <= 5 else 7)
        await api.controls(cursor)

        # PG is frozen. Keep a copy of the response as an independent test witness,
        # but do not persist that response in the caller's journal before the outage.
        expected = await api.submit(FRAMES[7], withhold=True)
        cluster.stop(*VOTERS, crash=True)
        assert db.proof(8)[1:] == (None, None, None)
        # Keep the previous owner offline. A healthy majority must retain the
        # static project grant, frozen cursor and original write evidence.
        survivors = tuple(voter for voter in VOTERS if voter != first)
        cluster.start(*survivors)
        second = await api.connect()
        assert second != first
        found = await api.client.lookup(db.proof(8)[0], api.token)
        assert found == expected, (first, second, found.code, expected.code)
        print(f"RESTART old_owner={first} new_owner={second} original=equal", flush=True)
        db.save_response(8, found)
        scores = {8: await api.inspect(8)}
        await api.submit(FRAMES[8])
        scores[9] = await api.inspect(9)
        await api.consume(8, 9)
        cursor = await api.consume(9, 9)
        tail = (await api.query(sdk.watch(PROJECT, cursor))).value
        assert tail.end and tail.event is None and tail.cursor == cursor
        await api.controls(cursor)
        proofs = await api.receipts()
        cluster.stop(*survivors)
        assert not cluster.children
    # Reopen the SQLite file after the last voter exits. No service writes can race PG promotion.
    assert db.complete() == proofs
    reverse(pg, proofs, scores)
