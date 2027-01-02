"""Positive and negative controls for ordinary and controlled membership."""

import asyncio
from contextlib import closing

import ahadb_cloud as sdk
from cluster import owner
from cluster_fixture import Cluster, VOTERS
from control import ask, attach, path
from journal import MESSAGES
from observe import Tape
from voters import Actor, install


async def reopen(c, program, controlled):
    install(c)
    attach(c)
    initial, wrong = (c.binary, program) if controlled else (program, c.binary)
    c.binary = initial
    c.start(*VOTERS)
    leader = await owner(c)
    proof = await Actor(c, leader).post(1, MESSAGES[0])
    witness = await ask(c, leader, "freeze") if controlled else None
    if controlled:
        assert witness["cut"] == 1
    c.stop(*VOTERS)
    c.binary = wrong
    c.start(*VOTERS)
    for child in c.children.values():
        out, err = child.communicate(timeout=10)
        assert child.returncode == 1 and not out and err == b"ahadb-node: Startup\n"
    c.children.clear()
    c.binary = initial
    c.start(*VOTERS)
    after = await owner(c)
    assert await Actor(c, after).lookup(proof[0]) == proof[1]
    if controlled:
        assert await ask(c, after) == witness
    c.stop(*VOTERS)


async def mixed(c, program):
    install(c)
    attach(c)
    controlled = c.binary
    c.binary = program
    c.start(1)
    c.binary = controlled
    c.start(2)
    async with asyncio.timeout(10):
        while not path(c, 2).is_socket():
            c.check()
            await asyncio.sleep(0.05)
    # Observe a bounded interval longer than twenty 150 ms fixture ticks.
    # Readiness itself is proved below by adding a matching voter.
    loop = asyncio.get_running_loop()
    until = loop.time() + 4
    observations = 0
    while loop.time() < until:
        c.check()
        assert await ask(c, 2) == "UNKNOWN"
        observations += 1
        await asyncio.sleep(0.25)
    assert observations
    tape = Tape(c.root)
    for voter in (2, 1):
        reply = await tape.send(Actor(c, voter), 110 + voter, MESSAGES[0])
        assert reply.code in ("DENIED", "NOT_ADMITTED", "UNKNOWN")
    c.start(3)
    leader = await owner(c, after_pause=True)
    assert leader in (2, 3) and await ask(c, leader) == "OPEN"
    actor = Actor(c, leader)
    assert await actor.query(sdk.row("200", 1)) is None
    request, answer = await actor.post(1, MESSAGES[0])
    assert await actor.lookup(request) == answer
    assert (await ask(c, leader, "freeze"))["cut"] == 1
    c.stop(*VOTERS)


async def run(directory, program):
    for name in ("ordinary", "controlled", "mixed"):
        root = directory / name
        node = root / "nodes"
        node.mkdir(parents=True)
        with closing(Cluster(node, program, events=True, content=True)) as c:
            if name == "mixed":
                await mixed(c, program)
            else:
                await reopen(c, program, name == "controlled")
    print("ISOLATION wrong_boot=6 recovered=2 unlike_votes=2 same_mode_cut=1")
