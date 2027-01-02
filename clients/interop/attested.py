"""A stopped voter must catch up while the other checkpoint signer is offline."""
import asyncio
from contextlib import closing
from dataclasses import dataclass
import hashlib
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import tempfile

from cluster import changed, issue, node_session, owner
from cluster_fixture import Cluster, HERE, VOTERS, record

VOLUMES = (101, 102, 103)
CUT = 225
WRITES = 261


def sha(data):
    return hashlib.sha256(data).digest()


def u128(n):
    return n.to_bytes(16, "big")


class Attested(Cluster):
    def __init__(self, directory, binary):
        super().__init__(directory, binary, rotating=True, events=True, content=True)
        self.public = json.loads(subprocess.check_output(
            ["node", HERE / "attested.mjs", "issue"], cwd=self.root, timeout=10))
        assert len(set(self.public)) == 3 and all(len(bytes.fromhex(k)) == 32 for k in self.public)
        bundle = json.loads((self.root / "bundle.json").read_bytes())
        assert bundle["spec"]["databases"][0]["group"] == 102
        self.seed = bytes(bundle["images"][0]["expected"])
        self.approved = self.approval(7)

    def approval(self, revision):
        # Trusted fixture inputs, never copied from a node document or witness.
        body = b"ahadb/snapshot/keys/3\0" + u128(revision) + bytes.fromhex(self.pin) + u128(1)
        for v, volume, key in zip(VOTERS, VOLUMES, self.public, strict=True):
            body += u128(v) + u128(volume) + bytes.fromhex(key)
        return sha(body)

    def config(self, v, install, *, revision=7, wrong_key=False):
        g = self.generation[v - 1]
        cfg = self.root / f"config-{v}-{g}"
        cfg.mkdir()
        for name in ["authority.der", "client.der", "client.key", "bundle.json", "grants.json",
                     *(f"peer-{n}.der" for n in VOTERS)]:
            shutil.copyfile(self.root / name, cfg / name)
        (cfg / "cursor.key").write_bytes(self.cursor)
        shutil.copyfile(self.root / f"peer-{v}.key", cfg / "peer.key")
        signer = v % 3 + 1 if wrong_key else v
        shutil.copyfile(self.root / f"signer-{signer}.key", cfg / "signer.key")
        (cfg / "signer.key").chmod(0o600 if install else 0o400)
        members = [dict(node=n, volume_incarnation=vol, public_key=key)
                   for n, vol, key in zip(VOTERS, VOLUMES, self.public, strict=True)]
        registry = dict(format="ahadb.attestation.3", revision=revision, deployment=1,
                        bundle_sha256=self.pin, members=members)
        (cfg / "attestation.json").write_text(json.dumps(registry))
        peers = [self.edges[tuple(sorted((v, n)))] for n in VOTERS if n != v]
        admission = dict(progress=str(self.root / f"witness-{v}"),
                         approved_sha256=self.approval(revision).hex())
        boot = dict(format="ahadb.boot.3", bundle_sha256=self.pin, node=v,
                    boot=g * 100 + v, volumes=VOLUMES, launches=[max(n, 1) for n in self.generation],
                    mode={"install_attested" if install else "resume_attested": admission},
                    tick_ms=150, client=f"127.0.0.1:{self.ports[v]}",
                    peers=[f"127.0.0.1:{port}" for port in peers])
        (cfg / "boot.json").write_text(json.dumps(boot))
        return cfg

    def start(self, *voters, install=False):
        assert len(set(voters)) == len(voters) and not set(voters) & self.children.keys()
        for v in voters:
            self.generation[v - 1] += 1
        for v in voters:
            cfg = self.config(v, install)
            self.children[v] = subprocess.Popen(
                [self.binary, "serve", cfg, self.root / f"disk-{v}"],
                stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE)

    def reject(self, v, error, *, wrong_approval=False, **options):
        assert v not in self.children
        self.generation[v - 1] += 1
        cfg = self.config(v, **options)
        if wrong_approval:
            path = cfg / "boot.json"
            boot = json.loads(path.read_bytes())
            boot["mode"]["install_attested"]["approved_sha256"] = self.approval(8).hex()
            path.write_text(json.dumps(boot))
        done = subprocess.run([self.binary, "serve", cfg, self.root / f"disk-{v}"],
                              stdin=subprocess.DEVNULL, capture_output=True, timeout=12)
        assert done.returncode == 1 and done.stdout == b""
        assert done.stderr == f"ahadb-node: {error}\n".encode()


class Mixed(Attested):
    """One common bundle and TLS issuer, three incompatible boot policies."""
    def config(self, v, install):
        assert install
        cfg = super().config(v, True, revision=8 if v == 2 else 7)
        path = cfg / "boot.json"
        boot = json.loads(path.read_bytes())
        boot["tick_ms"] = 10
        if v == 3:
            (cfg / "attestation.json").unlink()
            (cfg / "signer.key").unlink()
            boot["format"] = "ahadb.boot.1"
            boot["mode"] = {"install": str(self.root / "witness-3")}
        path.write_text(json.dumps(boot))
        return cfg


def witness(c, v, group, approved):
    raw = (c.root / f"witness-{v}/{group}-8/progress").read_bytes()
    if approved is not None:
        assert len(raw) == 770 and raw[:8] == b"AHADBRT3" and raw[8:40] == approved
        assert sha(raw[:738]) == raw[738:]
        rec = raw[40:354]
    else:
        rec = raw
    assert len(rec) == 314 and rec[:8] == b"AHADBRT1" and sha(rec[:282]) == rec[282:]
    return rec, raw[354:546]


async def mixed(c):
    c.start(*VOTERS, install=True)
    clients = [c.client(v) for v in VOTERS]
    while True:
        c.check()
        replies = await asyncio.gather(*(client.lookup(record(1, 1), c.tokens[2], timeout_ms=1000)
                                         for client in clients))
        if all(r.code == "DENIED" for r in replies):
            break
        await asyncio.sleep(0.04)
    for turn in range(4):
        # Pace attempts. Only actual replies, shutdown counters and all six
        # durable tips count as evidence, never an elapsed timeout.
        await asyncio.sleep(0.25)
        for v, client in enumerate(clients, 1):
            reply = await issue(c, client, 10 * turn + v, 1)
            assert reply.code == "DENIED", (v, reply.code)
    c.check()
    for child in c.children.values():
        child.send_signal(signal.SIGTERM)
    for v in VOTERS:
        child = c.children[v]
        out, err = child.communicate(timeout=12)
        assert child.returncode == 0 and not err
        stats = re.fullmatch(rb"AHADB_STOP ticks=(\d+) received=(\d+) queued=(\d+) skipped=(\d+)\n", out)
        assert stats
        ticks, received, queued, skipped = map(int, stats.groups())
        assert ticks >= 40 and queued + skipped > 0 and received == 0, (v, stats.groups())
        for group in (102, 112):
            rec, _ = witness(c, v, group, {1: c.approved, 2: c.approval(8), 3: None}[v])
            assert rec[64:80] == bytes(16)  # Both commit and last_index.
        del c.children[v]
    print("ATTESTED mixed_voters=3 attempts=12 denied=12 received=0 commits=0")


@dataclass(frozen=True)
class Tip:
    term: int
    commit: int
    last: int
    digest: bytes
    floor: int
    pending: int
    mask: int
    anchor: bytes
    signatures: bytes


def evidence(c, v, *, group=102, voted_for=None):
    rec, signatures = witness(c, v, group, c.approved)
    term, commit, last, floor = (int.from_bytes(rec[i:i + 8], "big") for i in (48, 64, 72, 121))
    if voted_for is not None:
        assert int.from_bytes(rec[56:64], "big") == voted_for
    assert floor <= commit <= last
    return Tip(term, commit, last, rec[88:120], floor, rec[201], rec[120], rec[121:201], signatures)


async def converge(c, floor, minimum):
    def settled(tips, cut, lower):
        return all(t.floor == cut and t.commit == t.last and t.commit >= lower and not t.pending
                   for t in tips) and len({(t.term, t.commit, t.digest, t.anchor) for t in tips}) == 1

    async with asyncio.timeout(30):
        while True:
            c.check()
            tips = [evidence(c, v) for v in c.children]
            # SIGKILL is deliberate at a durable boundary in both groups.
            quiet = [evidence(c, v, group=112) for v in c.children]
            if settled(tips, floor, minimum) and settled(quiet, 1, 1):
                return tips[0]
            await asyncio.sleep(0.04)


def verify(c, v, mask, *, voted_for=None):
    tip = evidence(c, v, voted_for=voted_for)
    assert tip.floor == CUT and tip.mask == mask and not tip.pending
    base = c.root / f"disk-{v}/rolling-v3/attested-102-8-content-3/roll-{CUT:016x}"
    assert sha((base / "image").read_bytes()) == tip.anchor[48:80]
    rows = []
    for n in VOTERS:
        signature = tip.signatures[64 * (n - 1):64 * n]
        if mask & (1 << (n - 1)):
            data = (b"ahadb/snapshot/vote/3\0" + c.approved + u128(102) + u128(8)
                    + u128(n) + c.seed + tip.anchor)
            rows.append([c.public[n - 1], data.hex(), signature.hex()])
        else:
            assert signature == bytes(64)
    count = subprocess.check_output(["node", HERE / "attested.mjs", "verify"],
                                    input=json.dumps(rows).encode(), timeout=10)
    assert int(count) == mask.bit_count()
    return tip


async def update(c, client, originals):
    n = len(originals) + 1
    reply = await issue(c, client, n, 1, expected=n - 1)
    assert reply.code == "COMMITTED" and changed(reply.raw) == 1, (n, reply.code)
    assert int.from_bytes(reply.result[3:7], "big") == n
    originals[n] = reply.raw


async def run(c):
    c.reject(1, "Document", install=True, wrong_approval=True)
    for name in ("disk-1", "witness-1"):
        assert not list((c.root / name).iterdir())
    c.start(*VOTERS, install=True)
    leader = await owner(c)
    lag = leader % 3 + 1
    peer, = set(VOTERS) - {leader, lag}
    originals = {}
    client = c.client(leader)
    await update(c, client, originals)
    old = await converge(c, 1, 2)
    c.stop(lag, crash=True)
    for _ in range(WRITES - 1):
        await update(c, client, originals)
    await converge(c, CUT, old.last + WRITES - 1)
    c.stop(leader, peer, crash=True)
    assert evidence(c, lag).last == old.last
    pair = 7 ^ (1 << (lag - 1))
    donor = verify(c, leader, pair)
    assert verify(c, peer, pair) == donor and donor.commit > old.last + 256

    # A re-approved revision still cannot reopen old progress. Corrupt only
    # an isolated copy, recomputing the outer checksum to exercise signatures.
    c.reject(lag, "Document", install=False, wrong_key=True)
    c.reject(leader, "Startup", install=False, revision=8)
    progress = c.root / f"witness-{leader}"
    protected = progress.rename(c.root / "protected")
    try:
        # Exercise exactly the same approved path as the subsequent resume.
        path = shutil.copytree(protected, progress) / "102-8/progress"
        assert evidence(c, leader) == donor
        bad = bytearray(path.read_bytes())
        bad[354 + 64 * (peer - 1)] ^= 1
        bad[738:] = sha(bad[:738])
        path.write_bytes(bad)
        c.reject(leader, "Startup", install=False)
        assert path.read_bytes() == bad
    finally:
        if progress.exists():
            progress.rename(c.root / "bad-proof")
        protected.rename(progress)
    assert evidence(c, leader) == donor
    print("ATTESTED rejected=4 wrong_approval=1 wrong_signer=1 wrong_revision=1 damaged_proof=1")

    # Only one original signer can answer now. The lagging voter must install
    # the certified cut before the newly elected donor can commit its no-op.
    c.start(leader, lag)
    assert await owner(c, committed=originals[1]) == leader
    current = await converge(c, CUT, donor.commit + 1)
    assert current.term > donor.term and current.anchor == donor.anchor
    assert peer not in c.children
    repaired = verify(c, lag, 7, voted_for=leader)
    assert repaired.anchor == donor.anchor
    await update(c, c.client(leader), originals)
    await converge(c, CUT, current.commit + 1)
    c.stop(leader, lag, crash=True)
    print("ATTESTED voters=3 offline_signer=1 floor=225 donor_signatures=2 installed_signatures=3")

    # Only the repaired disk has the last committed suffix in this pair.
    c.start(lag, peer)
    assert await owner(c, committed=originals[1]) == lag
    for first in range(1, len(originals) + 1, 16):
        ids = range(first, min(len(originals) + 1, first + 16))
        replies, _ = await node_session(c, lag, "lookup", ids)
        assert replies == {n: originals[n] for n in ids}
    await update(c, c.client(lag), originals)
    final = await c.client(lag).lookup(record(263, 1, 262), c.tokens[2])
    assert final.code == "COMMITTED" and final.raw == originals[263]
    c.stop(lag, peer)
    print("ATTESTED repaired_leader=1 originals=262 last_version=263 graceful=2")


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("assertions required")
    os.umask(0o077)
    with tempfile.TemporaryDirectory(prefix="ahadb-mixed-") as tmp:
        with closing(Mixed(tmp, sys.argv[1])) as cluster:
            asyncio.run(asyncio.wait_for(mixed(cluster), timeout=45))
    with tempfile.TemporaryDirectory(prefix="ahadb-attested-") as tmp:
        with closing(Attested(tmp, sys.argv[1])) as cluster:
            asyncio.run(asyncio.wait_for(run(cluster), timeout=480))
