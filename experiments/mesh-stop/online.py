"""A real administrative stop followed by failback while the target still serves reads."""

import asyncio
from contextlib import closing

from cluster import owner
from cluster_fixture import Cluster, VOTERS
from control import IDENTITY, ask, attach, frame
from journal import MESSAGES, OTHER, Message
from observe import Tape, LATE_CANCEL, CANCELLED, MISS
from return_path import restore
from voters import Actor, install, rekey

REJECT = ("UNKNOWN", "EOF")
SECOND = {**IDENTITY, "group": 112, "tenant": 12}


async def no_stop(c, leader):
    assert await ask(c, leader) == "OPEN"
    for voter in VOTERS:
        if voter != leader:
            assert await ask(c, voter) in REJECT
            assert await ask(c, voter, "freeze") in REJECT
    for name in IDENTITY:
        if name != "freeze_id":
            changed = {**IDENTITY, name: IDENTITY[name] + 1}
            assert await ask(c, leader, "freeze", changed) in REJECT, name
    valid = frame("freeze", IDENTITY)
    too_long = valid[:1] + b" " * (1025 - len(valid)) + valid[1:]
    for invalid in (valid[:-1], valid * 2, valid.replace(b'"freeze_id"', b'"extra"'),
                    valid.replace(b'901', b'true'), b'{"op":"freeze",' + valid[1:],
                    valid[:-2] + b',"other":999}\n', too_long):
        assert await ask(c, leader, raw=invalid) in REJECT
    assert await ask(c, leader) == "OPEN"


EARLY = {"both-first": {5, LATE_CANCEL}, "write-first": {5},
         "cancel-first": {LATE_CANCEL}, "stop-first": set()}


async def stop_at(c, leader, actor, tape, schedule):
    async def send(n, gate=None):
        return await tape.send(actor, n, MESSAGES[4], cancel=n == LATE_CANCEL, barrier=gate)

    async def stop(gate=None):
        if gate:
            await gate.wait()
        await ask(c, leader, "freeze", discard=True)

    if schedule == "race":
        gate = asyncio.Barrier(3)
        await asyncio.gather(send(5, gate), send(LATE_CANCEL, gate), stop(gate))
    else:
        before = EARLY[schedule]
        for n in (5, LATE_CANCEL):
            if n in before:
                answer = await send(n)
                assert answer.code == ("COMMITTED" if n == 5 else "CANCELLED")
        await stop()
        for n in (5, LATE_CANCEL):
            if n not in before:
                assert (await send(n)).code == "NOT_ADMITTED"
    witness = await ask(c, leader)
    assert isinstance(witness, dict) and witness["cut"] in (5, 6)
    assert witness["root"] != "0" * 64
    return witness


async def frozen(c, leader, witness, actor, tape, serial):
    assert await ask(c, leader) == witness
    assert await ask(c, leader, "freeze") == witness
    different = {**IDENTITY, "freeze_id": 902}
    for op in ("inspect", "freeze"):
        assert await ask(c, leader, op, different) == "CONFLICT"
    await tape.denied(actor, serial)
    for n in (1, MISS, CANCELLED):
        raw, answer = tape.attempts[n]
        assert await actor.client.cancel(raw, actor.token) == answer
    observed = await tape.observe(actor, witness["cut"])
    assert await ask(c, leader) == witness
    return observed


async def run(pg, binary, root, node, prefix, expected, schedule):
    directory = root / "nodes"
    directory.mkdir()
    with closing(Cluster(directory, node, events=True, content=True)) as c:
        install(c)
        attach(c)
        c.start(*VOTERS)
        leader = await owner(c)
        await no_stop(c, leader)
        first = Actor(c, leader)
        tape = Tape(root)
        await tape.seed(first, prefix)
        witness = await stop_at(c, leader, first, tape, schedule)
        exported = await frozen(c, leader, witness, first, tape, 90)
        second = await owner(c, tenant=12)
        assert await ask(c, second, identity=SECOND) == "OPEN"
        elsewhere = Actor(c, second, tenant=12)
        other = await elsewhere.post(1, OTHER)
        # The same plain request shapes are accepted on the unfrozen group.
        control = Tape(directory)
        plain = Message(3, 1, "普通操作", tenant=12)
        answer = await control.send(elsewhere, 190, plain, plain=True)
        assert answer.code == "COMMITTED" and answer.result[0] == 1
        assert (await control.send(elsewhere, 191, plain, plain=True, cancel=True)).code == "CANCELLED"

        # A lone voter may have local evidence but cannot attest to current state.
        followers = tuple(v for v in VOTERS if v != leader)
        c.stop(*followers, crash=True)
        assert await ask(c, leader) in REJECT
        assert await ask(c, leader, "freeze") in REJECT
        c.stop(leader, crash=True)
        rekey(c)
        c.start(*followers)
        after = await owner(c)
        assert after != leader
        stale = Actor(c, after, token=first.token)
        await stale.lookup(tape.attempts[1][0], "DENIED")
        writer = Actor(c, after)
        reopened = await frozen(c, after, witness, writer, tape, 92)
        assert reopened == exported

        # While a real importer is blocked by the uncommitted PG promotion,
        # make the previous primary service reject two new decisions.
        loop = asyncio.get_running_loop()

        async def overlap():
            await tape.denied(writer, 94)
            assert await ask(c, after) == witness

        def during():
            asyncio.run_coroutine_threadsafe(overlap(), loop).result(timeout=3)

        await asyncio.to_thread(restore, pg, binary, root, expected, reopened, witness, during)
        assert await frozen(c, after, witness, writer, tape, 96) == exported
        second = await owner(c, tenant=12)
        elsewhere = Actor(c, second, tenant=12)
        assert await elsewhere.lookup(other[0]) == other[1]
        for request, original in control.attempts.values():
            assert await elsewhere.client.lookup(request, elsewhere.token) == original
        await elsewhere.post(2, Message(1, 2, "仍可追加", tenant=12))
        assert await ask(c, second, identity=SECOND) == "OPEN"
        c.stop(*followers)

        # The old leader is indispensable to the last two-voter quorum. Its
        # return after a successful PG write must not reactivate the old path.
        final = (leader, followers[0])
        c.start(*final)
        current = await owner(c)
        assert await frozen(c, current, witness, Actor(c, current), tape, 98) == exported
        c.stop(*final)
        return (leader, after, current, witness["index"], witness["cut"],
                len(exported.rows), len(exported.terminal), LATE_CANCEL in exported.terminal)
