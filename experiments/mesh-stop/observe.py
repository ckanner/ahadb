"""Read-only comparisons and a finite journal of all writes attempted by this test."""

import asyncio
from dataclasses import dataclass
import struct

import ahadb_cloud as sdk
from cluster import save
from cluster_fixture import record
from journal import MESSAGES, Message, encode
from voters import PROJECT, change

MISS, CANCELLED, LATE_CANCEL = 70, 80, 81
REFUSED = ("UNKNOWN", "NOT_ADMITTED")


@dataclass(frozen=True)
class Observed:
    cut: int
    rows: tuple
    terminal: dict
    pages: tuple

    def image(self):
        return encode({
            "replies": [[n, request.hex(), answer.hex()]
                        for n, (request, answer) in sorted(self.terminal.items())],
            "pages": [(data.hex(), cursor.hex()) for data, cursor in self.pages],
        })


class Tape:
    def __init__(self, root):
        self.root = root
        self.attempts = {}

    async def send(self, actor, n, message, *, cancel=False, barrier=None, plain=False):
        assert n not in self.attempts
        request = (record(n, message.task, tenant=message.tenant)
                   if plain else actor.journal(n, message))
        path = self.root / f"attempt-{n}"

        async def persist(raw):
            assert raw == request
            await asyncio.to_thread(save, path, raw)
            if barrier:
                await barrier.wait()
            return True

        if cancel:
            await persist(request)
            result = await actor.client.cancel(request, actor.token)
        else:
            result = await actor.client.transaction(request, actor.token, persist)
        assert path.read_bytes() == request
        self.attempts[n] = request, result
        return result

    async def seed(self, actor, prefix):
        assert prefix == [(m.content,) for m in MESSAGES[:2]]
        for n, row in enumerate(MESSAGES[:4], 1):
            answer = await self.send(actor, n, row)
            assert answer.code == "COMMITTED" and answer.result[0] == 1
            assert int(answer.cut) == n
        # A real conditional miss still consumes a data cut. A cancellation
        # creates a terminal decision without advancing the data cut.
        miss = await self.send(actor, MISS, MESSAGES[0])
        assert miss.code == "COMMITTED" and miss.result[0] == 0 and miss.cut == "5"
        cancelled = await self.send(actor, CANCELLED, MESSAGES[4], cancel=True)
        assert cancelled.code == "CANCELLED"
        prior = await self.observe(actor, 5)
        assert len(prior.rows) == 4 and set(prior.terminal) == {1, 2, 3, 4, MISS, CANCELLED}

    async def denied(self, actor, serial):
        # A new task would succeed on the ordinary open service.
        fresh = Message(3, 1, "停写后")
        assert (await self.send(actor, serial, fresh)).code == "NOT_ADMITTED"
        assert (await self.send(actor, serial + 1, fresh, cancel=True)).code == "NOT_ADMITTED"
        assert await actor.query(sdk.row(PROJECT, fresh.task)) is None
        # A plain v1 request must not bypass the v2 stop.
        assert (await self.send(actor, serial + 100, fresh, plain=True)).code == "NOT_ADMITTED"
        cancel = await self.send(actor, serial + 101, fresh, plain=True, cancel=True)
        assert cancel.code == "NOT_ADMITTED"

    async def observe(self, actor, cut):
        terminal = {}
        for n, (request, response) in sorted(self.attempts.items()):
            result = await actor.client.lookup(request, actor.token)
            if response.code in ("COMMITTED", "CANCELLED"):
                assert response == result, n
            else:
                assert response.code in REFUSED, (n, response.code)
            if result.code == "UNKNOWN":
                # Never infer a rejected write solely from a missing reply.
                # The caller checks a certified stop and exact cut separately.
                assert result.raw == b'{"code":"UNKNOWN"}'
                assert n in (5, LATE_CANCEL) or n >= 90
                if n in (5, LATE_CANCEL):
                    assert response.code == "NOT_ADMITTED", "unresolved attempt at the stop"
                continue
            assert n < 90 and response.code != "NOT_ADMITTED"
            if n in (CANCELLED, LATE_CANCEL):
                assert result.code == "CANCELLED"
            else:
                assert result.code == "COMMITTED"
                assert result.result[0] == int(n != MISS)
                assert len(result.result) == (9 if n == MISS else 15)
                assert int(result.cut) == (6 if n == 5 else 5 if n == MISS else n)
            terminal[n] = request, result.raw
        size = 5 if 5 in terminal else 4
        assert cut == size + 1
        cursor, rows, pages = None, [], []
        for n, row in enumerate(MESSAGES[:size], 1):
            page = await actor.query(sdk.watch(PROJECT, cursor))
            assert int(page.snapshot_cut) == cut and page.end == (n == size)
            event = page.event
            assert event.task == row.task and event.revision == row.revision
            assert event.change == change(row) and event.operation == str(n)
            reply = await actor.client.lookup(terminal[n][0], actor.token)
            assert reply.raw == terminal[n][1]
            assert event.position == sdk.Position(reply.cut, reply.ordinal, 0)
            flag, task, version, stamp = struct.unpack(">BHIq", reply.result)
            assert (flag, task, version) == (1, row.task, row.revision)
            assert event.stamp == str(stamp)
            rows.append((sdk.decode_change(event.change).content,))
            pages.append((event.change, page.cursor))
            cursor = page.cursor
        assert (await actor.query(sdk.watch(PROJECT, cursor))).event is None
        for task in (1, 2):
            message = next(m for m in reversed(MESSAGES[:size]) if m.task == task)
            read = await actor.client.query(f"1/{14000 + task}", sdk.row(PROJECT, task), actor.token)
            assert read.code == "READ" and int(read.cut) == cut
            assert read.value.change == change(message) and read.value.revision == message.revision
        return Observed(cut, tuple(rows), terminal, tuple(pages))
