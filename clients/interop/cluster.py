"""Process and transport acceptance against a real ahadb-node binary."""
import asyncio
from contextlib import closing
import json
import os
import signal
import ssl
import sys
import tempfile

from cluster_fixture import Client, Cluster, HERE, TARGET, VOTERS, primary, record


def save(path, data):
    with path.open("xb") as handle:
        handle.write(data)
        handle.flush()
        os.fsync(handle.fileno())
    directory = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(directory)
    finally:
        os.close(directory)


async def issue(cluster, client, n, task, expected=0, tenant=2, timeout=5000):
    name = f"request-{n}" if tenant == 2 else f"tenant-{tenant}-{n}"
    path = cluster.root / name
    raw = record(n, task, expected, tenant)

    async def persist(journal):
        assert journal == raw
        await asyncio.to_thread(save, path, journal)
        return True

    return await client.transaction(raw, cluster.tokens[tenant], persist, timeout_ms=timeout)


async def node_session(c, voter, mode, ids, concurrent=()):
    proc = await asyncio.create_subprocess_exec(
        "node", HERE / "cluster.mjs", c.root, str(c.ports[voter]), mode, *map(str, ids),
        stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE)
    try:
        proc.stdin.write((c.tokens[2] + "\n").encode())
        await proc.stdin.drain()
        assert await proc.stdout.readline() == b"ready\n"
        proc.stdin.write(b"go\n")
        proc.stdin.close()
        out, *results = await asyncio.gather(proc.stdout.read(), *(call() for call in concurrent))
        assert await proc.wait() == 0
        replies = json.loads(out)
        assert [n for n, _, _ in replies] == list(ids)
        assert all(code == "COMMITTED" for _, code, _ in replies), replies
        return {n: bytes.fromhex(raw) for n, _, raw in replies}, results
    finally:
        if proc.returncode is None:
            proc.kill()
            await proc.wait()


async def owner(c, *, tenant=2, task=1, committed=None, after_pause=False):
    """Poll a read only. Never create an attempt in order to discover routing."""
    timeout = asyncio.get_running_loop().time() + 20
    probe = record(1, task, tenant=tenant)
    expected = committed or b'{"code":"UNKNOWN"}'
    while True:
        c.check()
        voters = list(c.children)
        replies = await asyncio.gather(*(c.client(v, tenant).lookup(
            probe, c.tokens[tenant], timeout_ms=1000) for v in voters))
        matches = [v for v, r in zip(voters, replies, strict=True) if r.raw == expected
                   and r.code == ("COMMITTED" if committed else "UNKNOWN")]
        if len(matches) == 1 and all(
            v in matches or r.code == "DENIED" or (after_pause and r.code == "NOT_ADMITTED")
            for v, r in zip(voters, replies, strict=True)
        ):
            return matches[0]
        assert asyncio.get_running_loop().time() < timeout, (voters, replies)
        await asyncio.sleep(0.04)


def changed(raw):
    body = json.loads(raw)
    assert set(body) == {"cut", "ordinal", "result"}
    value = bytes.fromhex(body["result"])
    assert value[0] in (0, 1)
    assert len(value) == (15 if value[0] else 9)
    return int.from_bytes(value[1:3], "big") if value[0] == 1 else 0


async def mixed(c, leader):
    client = c.client(leader)
    node, py = await node_session(c, leader, "issue", [11, 12, 13, 14],
                                  [lambda n=n: issue(c, client, n, n) for n in range(1, 5)])
    assert all(r.code == "COMMITTED" for r in py), py
    results = {**{n: reply.raw for n, reply in enumerate(py, 1)}, **node}
    assert [changed(results[n]) for n in [2, 3, 4, 11, 12, 13]] == [2, 3, 4, 5, 6, 7]
    assert sorted(changed(results[n]) for n in (1, 14)) == [0, 1]
    assert all((c.root / f"request-{n}").read_bytes() == record(n, task)
               for n, task in zip(results, [1, 2, 3, 4, 5, 6, 7, 1], strict=True))
    assert len({(b["cut"], b["ordinal"]) for b in map(json.loads, results.values())}) == 8
    collision = await client.lookup(record(1, 15), c.tokens[2])
    assert collision.code == "IDENTITY_MISMATCH", collision
    denied = await client.lookup(record(1, 1), "bad-token")
    assert denied.code == "DENIED", denied
    return results


async def lose_ack(c, leader):
    """Relay one complete HTTPS request, observe the receipt, drop all reply bytes."""
    tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    tls.minimum_version = ssl.TLSVersion.TLSv1_3
    tls.set_alpn_protocols(["http/1.1"])
    tls.load_cert_chain(c.root / "client.pem", c.root / "client.private")
    peer = ssl.create_default_context(cadata=c.ca)
    peer.minimum_version = ssl.TLSVersion.TLSv1_3
    peer.set_alpn_protocols(["http/1.1"])
    receipt = asyncio.get_running_loop().create_future()
    calls = []

    async def relay(reader, writer):
        calls.append(1)
        try:
            assert writer.get_extra_info("ssl_object").selected_alpn_protocol() == "http/1.1"
            header = await reader.readuntil(b"\r\n\r\n")
            assert header.startswith(b"POST /v1/transaction HTTP/1.1\r\n")
            size, = [int(line.split(b":")[1]) for line in header.splitlines()
                     if line.lower().startswith(b"content-length:")]
            assert 0 < size < 1024
            body = await reader.readexactly(size)
            assert body == b'{"claim":{"task":8,"expected":0,"operation":"21"}}'
            src, dst = await asyncio.open_connection(
                "127.0.0.1", c.ports[leader], ssl=peer, server_hostname="localhost")
            try:
                dst.write(header + body)
                await dst.drain()
                response = await src.read()
            finally:
                dst.close()
            head, raw = response.split(b"\r\n\r\n", 1)
            assert head.startswith(b"HTTP/1.1 200 ") and changed(raw) == 8
            receipt.set_result(raw)
        except Exception as exc:
            receipt.set_exception(exc)
        finally:
            writer.transport.abort()

    async with await asyncio.start_server(relay, "127.0.0.1", 0, ssl=tls) as server:
        proxy = Client("localhost", server.sockets[0].getsockname()[1], primary(2), TARGET, ca=c.ca)
        reply = await issue(c, proxy, 21, 8)
        original = await asyncio.wait_for(receipt, 5)
        assert reply.code == "UNKNOWN" and reply.raw == b"" and calls == [1], reply
        return original


async def confirm(c, voter, results):
    # A fresh Node process resolves Python attempts and vice versa.
    receipts, _ = await node_session(c, voter, "lookup", list(results))
    assert receipts == results
    client = c.client(voter)
    pending = [client.lookup((c.root / f"request-{n}").read_bytes(), c.tokens[2]) for n in results]
    for reply, raw in zip(await asyncio.gather(*pending), results.values(), strict=True):
        assert reply.code == "COMMITTED" and reply.raw == raw, reply


async def same_ids_in_other_tenant(c, results):
    # Same DB, branch, attempt, principal id and operation, different tenant.
    other = await owner(c, tenant=12)
    client = c.client(other, 12)
    probe = await client.lookup(record(1, 1, tenant=12), c.tokens[12])
    assert probe.raw == b'{"code":"UNKNOWN"}', probe
    independent = await issue(c, client, 1, 9, tenant=12)
    assert independent.code == "COMMITTED" and changed(independent.raw) == 9, independent
    assert independent.raw != results[1]
    return independent.raw


async def paused_followers(c, leader, original):
    # Keep TCP queues intact but suspend the only replicas which could vote.
    # Wait for the kernel's STOP observation before starting the one real write.
    others = [p for v, p in c.children.items() if v != leader]
    try:
        for p in others:
            p.send_signal(signal.SIGSTOP)
        for p in others:
            pid, status = await asyncio.to_thread(os.waitpid, p.pid, os.WUNTRACED)
            assert pid == p.pid and os.WIFSTOPPED(status)
        reply = await issue(c, c.client(leader), 27, 12)
        assert reply.code == "UNKNOWN" and reply.raw == b'{"code":"UNKNOWN"}', reply
    finally:
        for p in others:
            p.send_signal(signal.SIGCONT)

    # An old route can still admit the request at the network layer. Only a
    # current quorum can attest a previously committed result after resuming.
    current = await owner(c, committed=original, after_pause=True)
    client = c.client(current)
    raw = (c.root / "request-27").read_bytes()
    final = await client.cancel(raw, c.tokens[2])
    assert final.code == "CANCELLED" or (
        final.code == "COMMITTED" and changed(final.raw) == 12), final
    assert await client.lookup(raw, c.tokens[2]) == final
    print("SUSPEND stopped=2 unknown=1 resolved=1 reissued=0")


async def run(c):
    c.start(*VOTERS)
    first = await owner(c)
    results = await mixed(c, first)
    other = await same_ids_in_other_tenant(c, results)
    results[21] = await lose_ack(c, first)
    print("MIXED originals=8 updated=7 missed=1 tenants=2 withheld=1")
    c.stop(first, crash=True)
    leader = await owner(c, committed=results[1])
    assert leader != first
    await confirm(c, leader, results)
    client = c.client(leader)
    next_write = await issue(c, client, 22, 8, expected=1)
    assert next_write.code == "COMMITTED" and changed(next_write.raw) == 8, next_write
    results[22] = next_write.raw
    cancelled = await client.cancel(record(23, 10), c.tokens[2])
    assert cancelled.code == "CANCELLED", cancelled
    late = await issue(c, client, 23, 10)
    assert late.code == "CANCELLED", late
    print("FAILOVER lookups=9 subsequent_write=1 cancellation=1")
    follower, = set(c.children) - {leader}
    c.stop(follower, crash=True)
    isolated = await issue(c, client, 24, 11, timeout=900)
    lookup = await client.lookup(record(1, 1), c.tokens[2], timeout_ms=900)
    fence = await client.cancel(record(25, 12), c.tokens[2], timeout_ms=900)
    for reply in [isolated, lookup, fence]:
        assert reply.code in ("UNKNOWN", "DENIED", "NOT_ADMITTED"), reply
    assert (await client.lookup(record(1, 1), "bad-token")).code == "DENIED"
    c.check()
    print("ISOLATED acknowledged_writes=0 strong_replies=0 cancellation_acks=0")
    c.stop(leader, crash=True)
    c.start(*VOTERS)
    again = await owner(c, committed=results[1])
    await confirm(c, again, results)
    client = c.client(again)
    assert (await client.lookup(record(23, 10), c.tokens[2])).code == "CANCELLED"
    # A previously isolated proposal may be committed by the next leader.
    # Decide it once via the same identity and require stable subsequent proof.
    raw = (c.root / "request-24").read_bytes()
    decided = await client.cancel(raw, c.tokens[2])
    assert decided.code == "CANCELLED" or (
        decided.code == "COMMITTED" and changed(decided.raw) == 11), decided
    assert await client.lookup(raw, c.tokens[2]) == decided
    second = await owner(c, tenant=12, task=9, committed=other)
    original = await c.client(second, 12).lookup(record(1, 9, tenant=12), c.tokens[12])
    assert original.code == "COMMITTED" and original.raw == other
    next_write = await issue(c, client, 26, 10)
    assert next_write.code == "COMMITTED" and changed(next_write.raw) == 10, next_write
    await paused_followers(c, again, results[1])
    c.stop(*VOTERS)
    print("RESTART voters=3 originals=11 late_cancelled=1 resolved=1 fresh_write=1 graceful=3")


if __name__ == "__main__":
    os.umask(0o077)
    if not __debug__:
        raise SystemExit("assertions required")
    with tempfile.TemporaryDirectory(prefix="ahadb-voters-") as tmp:
        with closing(Cluster(tmp, sys.argv[1])) as cluster:
            asyncio.run(asyncio.wait_for(run(cluster), timeout=92))
