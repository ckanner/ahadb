"""Controlled PG, SQLite and ahadb session exercise with disposable local data only."""

import argparse
import asyncio
from contextlib import closing
import os
from pathlib import Path
import signal
import tempfile

import local
from scenario import command, verify_change
from postgres import private_pg
import session
import source


def freeze(pg):
    assert source.handoff(pg, source.SOURCE, source.OFFLINE, 3)
    assert source.ship(pg, source.history(pg), source.SOURCE) == (False, 0)
    assert source.ship(pg, [(4, command(4, "red"))], source.OFFLINE) == (False, 0)
    assert len(source.history(pg)) == 3


def restore(pg, root, api, proofs, miss):
    # The three voters are down. Rebuild an empty session from the PG prefix,
    # then replay the exact operation bytes received from the v2 event stream.
    assert source.handoff(pg, source.OFFLINE, source.RESTORE, 3)
    cold = root / "cold.sqlite"
    session.rebuild(cold, source.history(pg))
    session.inspect(cold, 3)
    for n in range(4, 9):
        observed = verify_change(api.page(n).read_bytes()[88:], n, api.winner)
        local.announce(pg, cold, source.RESTORE, observed.payload)
        assert session.inspect(cold, n, api.winner) == observed.content
    # A conditional miss changes no message, yet its original reply is required.
    source.preserve(pg, [item for item in proofs if item[0] != miss])
    assert not source.handoff(pg, source.RESTORE, source.RETURNED, 8, proofs)
    source.preserve(pg, [item for item in proofs if item[0] == miss])
    assert source.preserved(pg) == proofs
    corrupted = [(proofs[0][0], proofs[0][1], proofs[0][2] + b"!"), *proofs[1:]]
    assert not source.handoff(pg, source.RESTORE, source.RETURNED, 8, corrupted)
    assert source.handoff(pg, source.RESTORE, source.RETURNED, 8, proofs)
    for retired in (source.SOURCE, source.RESTORE):
        assert source.ship(pg, [(9, command(9))], retired) == (False, 0)
    local.announce(pg, cold, source.RETURNED, command(9))
    assert session.inspect(cold, 9, api.winner) == api.views[api.winner, 9]
    assert source.preserved(pg) == proofs
    final = root / "recovered.sqlite"
    session.rebuild(final, source.history(pg))
    assert session.inspect(final, 9, api.winner) == api.views[api.winner, 9]


async def service(pg, root, binary, sink, records, views):
    from cluster_fixture import Cluster, VOTERS
    from service import Observed

    site = root / "voters"
    site.mkdir(mode=0o700)
    with closing(Cluster(site, binary, events=True, content=True)) as cluster:
        cluster.start(*VOTERS)
        api = Observed(cluster, views)
        first = await api.connect()
        for n, data in records:
            await api.submit(n, event=data)
        await api.no_model()
        await api.advance(1, 3)
        freeze(pg)
        miss = await api.race()
        await api.advance(2, 3)
        await api.advance(3, 3)
        await api.advance(4, 4)
        for n in (5, 6):
            await api.submit(n)
            await api.advance(n, n)

        # PG owns lifecycle delivery throughout. A public watch grants no dispatch right.
        source.emit(pg, "c1")
        packet = source.claimed(pg, "first", "c1")
        original = await api.submit(7, event=packet)
        assert local.consume(sink, "c1", packet, original, drop=True) == ""
        assert local.effects(sink)["c1"] == (source.NOTICES["c1"], original)
        assert source.claim(pg, "next") is None
        assert not source.handoff(pg, source.OFFLINE, source.RESTORE, 3)
        cluster.stop(*VOTERS, crash=True)
        fresh = tuple(v for v in VOTERS if v != first)
        cluster.start(*fresh)
        second = await api.connect()
        assert second != first
        before = await api.verify_all()
        assert len(before) == 8
        await api.current(7)
        await api.no_model()

        # Force expiry using the DB clock, reacquire and look up the recorded
        # request. Do not post a new message or retry the application transaction.
        source.expire(pg, "c1")
        retry = source.claimed(pg, "next", "c1")
        assert retry == packet
        recovered = await api.client.lookup(api.request(70).read_bytes(), api.token)
        assert recovered.code == "COMMITTED" and recovered.raw == original
        assert local.consume(sink, "c1", retry, recovered.raw) == "duplicate"
        assert local.consume(sink, "c1", retry + b"x", recovered.raw) == "conflict"
        source.ack(pg, "c1")
        assert source.claim(pg, "first") is None
        await api.submit(8)
        await api.advance(7, 8)
        await api.advance(8, 8)
        lost = await api.client.cancel(api.request(miss).read_bytes(), api.token)
        assert lost == api.replies[miss] and lost.result[0] == 0
        await api.current(8)
        proofs = await api.end()
        assert proofs[:-1] == before
        cluster.stop(*fresh)
        assert not cluster.children
    restore(pg, root, api, proofs, miss)
    assert local.effects(sink) == {
        "a1": (source.NOTICES["a1"], b""), "a2": (source.NOTICES["a2"], command(3)),
        "b1": (source.NOTICES["b1"], command(2)), "c1": (source.NOTICES["c1"], original)}
    print(f"RECOVER old_owner={first} new_owner={second} winner={api.winner} miss={miss}", flush=True)


def terminate(*_):
    raise SystemExit(143)


def main():
    if not __debug__:
        raise SystemExit("assertions required")
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=("pg", "service"))
    parser.add_argument("pg_bin", type=Path)
    parser.add_argument("node", type=Path, nargs="?")
    args = parser.parse_args()
    if (args.node is None) != (args.mode == "pg"):
        parser.error("service requires an ahadb-node path, pg accepts none")
    signal.signal(signal.SIGTERM, terminate)
    os.umask(0o077)
    with private_pg(args.pg_bin) as pg, tempfile.TemporaryDirectory(prefix="ahadb-inbox-") as temp:
        root = Path(temp)
        sink = root / "receiver.sqlite"
        records = local.source_side(pg, root / "active.sqlite", sink, args.pg_bin)
        views = local.oracle(root, records)
        for n in range(1, 4):
            earlier = root / f"prefix-{n}.sqlite"
            session.rebuild(earlier, records[:n])
            views[None, n] = session.inspect(earlier, n)
        if args.mode == "service":
            scenario = service(pg, root, args.node.resolve(strict=True), sink, records, views)
            asyncio.run(asyncio.wait_for(scenario, timeout=150))
        else:
            freeze(pg)
    if args.mode == "service":
        print("SESSION PASS voters=3 reopened=2 contenders=2 replies=9 events=8 "
              "effects=4 SIGKILL=5 reverse=5 resumed=1")
    else:
        print("PG PASS shipped=3 branches=2 effects=3 SIGKILL=1")
        print("NOT_RUN ahadb contacts, handoff and reverse restoration")
    print("NOT_RUN Mesh runtime, shared grants, production dispatcher, live cutover or clouds")


if __name__ == "__main__":
    main()
