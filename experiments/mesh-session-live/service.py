"""A real bounded session image over HTTPS. No recovery write retries."""

import asyncio
import itertools
import struct
import sys

from scenario import PROJECT, TASK, TURNS, attempt, sdk, serial, verify_change
from cluster import owner, save
from local import WORKER


class Observed:
    def __init__(self, cluster, views):
        self.cluster = cluster
        self.root = cluster.root
        self.token = cluster.tokens[2]
        self.ids = itertools.count(5000)
        self.views = views
        self.winner = None
        self.replies = {}

    async def connect(self):
        voter = await owner(self.cluster)
        self.client = self.cluster.client(voter, 2)
        self.port = self.cluster.ports[voter]
        return voter

    def request(self, number):
        return self.root / f"attempt-{number}"

    async def query(self, data, code="READ"):
        response = await self.client.query(f"1/{next(self.ids)}", data, self.token)
        assert response.code == code, (response.code, code)
        return response.value

    async def submit(self, n, *, event=None):
        number = serial(n, self.winner)

        async def persist(journal):
            save(self.request(number), journal)
            return True

        result = await self.client.transaction(
            attempt(n, self.winner, event=event), self.token, persist)
        assert result.code == "COMMITTED" and result.result[0] == 1, (n, result.code)
        assert self.request(number).read_bytes() == attempt(n, self.winner)
        self.replies[number] = result
        await self.current(n)
        return result.raw

    def check(self, record, n):
        number = serial(n, self.winner)
        receipt = self.replies[number]
        flag, task, revision, stamp = struct.unpack(">BHIq", receipt.result)
        assert (flag, task, revision) == (1, TASK, n)
        assert record.position == sdk.Position(receipt.cut, receipt.ordinal, 0)
        assert (record.task, record.revision, record.stamp) == (TASK, n, str(stamp))
        assert record.operation == str(10**27 + number)
        observed = verify_change(record.change, n, self.winner)
        assert observed.content == self.views[self.winner if n >= 4 else None, n]

    async def current(self, n):
        self.check(await self.query(sdk.row(PROJECT, TASK)), n)

    async def no_model(self):
        # An otherwise valid search must not discover the old synthetic model.
        probe = sdk.search(PROJECT, "701", struct.pack("<f", 1.0) + bytes(2044), 1)
        assert await self.query(probe, "QUERY_INVALID") is None

    async def race(self):
        """Both processes observe version 3 and independently persist a distinct proposal."""
        children = {}
        try:
            for turn in TURNS:
                child = await asyncio.create_subprocess_exec(
                    sys.executable, "-B", WORKER, "take", self.root, turn, str(self.port),
                    stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.PIPE)
                children[turn] = child
                child.stdin.write((self.token + "\n").encode())
                await child.stdin.drain()
            for child in children.values():
                assert await child.stdout.readline() == b"ready\n"
            for child in children.values():
                child.stdin.write(b"commit\n")
                child.stdin.close()
            concurrent = await self.query(sdk.row(PROJECT, TASK))
            results = {}
            for turn, child in children.items():
                raw, error = await child.communicate()
                assert child.returncode == 0, (turn, error[-160:])
                number = serial(4, turn)
                data = self.request(number).read_bytes()
                assert data == attempt(4, turn)
                found = await self.client.lookup(data, self.token)
                assert found.code == "COMMITTED" and found.raw == raw
                self.replies[number] = found
                results[turn] = found.result[0]
        finally:
            for child in children.values():
                if child.returncode is None:
                    child.kill()
                    await child.communicate()
        assert sorted(results.values()) == [0, 1]
        self.winner = next(t for t, hit in results.items() if hit)
        assert concurrent.revision in (3, 4)
        self.check(concurrent, concurrent.revision)
        await self.current(4)
        return next(serial(4, t) for t, hit in results.items() if not hit)

    def page(self, n):
        return self.root / f"delivered-{n}"

    async def advance(self, n, ceiling):
        cursor = self.page(n - 1).read_bytes()[:88] if n > 1 else None
        query = sdk.watch(PROJECT, cursor)
        page = await self.query(query)
        assert page.event is not None and page.end == (n == ceiling)
        self.check(page.event, n)
        # The losing conditional attempt may have its own cut but never has an event.
        high = max(int(reply.cut) for i, reply in self.replies.items() if i // 10 <= ceiling)
        assert int(page.snapshot_cut) == high
        if n == 7:
            assert await self.query(query) == page
        save(self.page(n), page.cursor + page.event.change)

    async def verify_all(self):
        evidence = []
        for number, reply in sorted(self.replies.items()):
            journal = self.request(number).read_bytes()
            assert await self.client.lookup(journal, self.token) == reply, number
            evidence.append((number, journal, reply.raw))
        assert await self.query(sdk.row("201", TASK), "DENIED") is None
        return evidence

    async def end(self):
        cursor = self.page(8).read_bytes()[:88]
        page = await self.query(sdk.watch(PROJECT, cursor))
        assert page.end and page.event is None and page.cursor == cursor
        corrupted = cursor[:-1] + bytes([cursor[-1] ^ 1])
        await self.query(sdk.watch(PROJECT, corrupted), "CURSOR_INVALID")
        proofs = await self.verify_all()
        assert len(proofs) == 9
        return proofs
