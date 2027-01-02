"""An old binary must reject controlled mode with an otherwise valid configuration."""

import asyncio
from contextlib import closing
import subprocess

from cluster import owner
from cluster_fixture import Cluster, VOTERS
from journal import MESSAGES, OTHER
from voters import Actor, install
from observe import Tape, LATE_CANCEL
from control import attach, path


async def prove_legacy(c):
    writer = Actor(c, await owner(c))
    tape = Tape(c.root)
    await tape.seed(writer, [(m.content,) for m in MESSAGES[:2]])
    assert (await tape.send(writer, 5, MESSAGES[4])).code == "COMMITTED"
    assert (await tape.send(writer, LATE_CANCEL, MESSAGES[4], cancel=True)).code == "CANCELLED"
    observed = await tape.observe(writer, 6)
    assert len(observed.pages) == 5 and len(observed.terminal) == 8
    other = Actor(c, await owner(c, tenant=12), tenant=12)
    request, answer = await other.post(1, OTHER)
    assert await other.lookup(request) == answer


def run(root, program):
    directory = root / "nodes"
    directory.mkdir()
    with closing(Cluster(directory, program, events=True, content=True)) as c:
        install(c)
        attach(c)
        c.start(*VOTERS)
        for voter in VOTERS:
            child = c.children[voter]
            out, err = child.communicate(timeout=10)
            assert child.returncode == 1 and out == b"" and err == b"ahadb-node: Usage\n"
            assert not path(c, voter).exists() and not list((directory / f"disk-{voter}").iterdir())
        for voter in VOTERS:
            # Same executable, config and empty data path. Only the invocation differs.
            c.children[voter] = subprocess.Popen(
                [program, "serve", directory / f"config-{voter}-1", directory / f"disk-{voter}"],
                stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        asyncio.run(asyncio.wait_for(prove_legacy(c), timeout=60))
        c.stop(*VOTERS)
    print("LEGACY rejected=3 unchanged_configs=3 tenants=2 first_cut=6 first_terminal=8 first_events=5")
    print("NOT_RUN controlled server and online failback")
