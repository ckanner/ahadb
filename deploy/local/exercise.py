"""Integration test assembly only. Use the same clients and synthetic issuer as bare processes."""
import asyncio
from contextlib import closing
from pathlib import Path
import re
import select
import subprocess
import sys

import resources as k

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "clients/interop"))
from cluster import changed, issue, owner, same_ids_in_other_tenant  # noqa: E402
from cluster_fixture import Cluster, VOTERS, record  # noqa: E402


def port_forward(lab, fixture, i, name):
    cmd = lab.command("port-forward", "--address", "127.0.0.1", f"pod/{name}", ":8422")
    proc = subprocess.Popen(cmd, stdin=subprocess.DEVNULL,
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    fixture.children[i] = proc
    assert select.select([proc.stdout], [], [], 15)[0]
    first = proc.stdout.readline(128)
    match = re.fullmatch(rb"Forwarding from 127\.0\.0\.1:([1-9]\d{0,4}) -> 8422\n", first)
    assert match and proc.poll() is None
    fixture.ports[i] = int(match[1])


def container_id(value):
    match = re.fullmatch("containerd://([0-9a-f]{64})", value)
    assert match
    return match[1]


class Deployment:
    def __init__(self, lab, fixture):
        self.lab = lab
        self.c = fixture
        self.pods = {}
        self.seen = set()
        assert VOTERS == k.VOTERS
        lab.create(k.namespace())
        for i in VOTERS:
            lab.create(k.policy(i))
            for obj in k.storage(i):
                lab.create(obj)
        self.addresses = {}
        for i in (2, 3):
            lab.create(k.service(i))
            self.addresses[i] = lab.get(f"service/peers-{i}")["spec"]["clusterIP"]
        lab.cli("wait", "--for=jsonpath={.status.phase}=Bound", "--timeout=60s",
                "pvc", "--all", timeout=75)
        self.volumes = {i: self.volume(i) for i in VOTERS}
        assert len({uid for pair in self.volumes.values() for uid in pair}) == 6

    def volume(self, i):
        name = f"voter-{i}"
        pvc = self.lab.get(f"pvc/{name}")
        pv = self.lab.get(f"pv/{name}", namespaced=False)
        claim = pvc["metadata"]["uid"]
        assert pvc["spec"]["volumeName"] == name
        assert pv["spec"]["claimRef"]["uid"] == claim
        assert pv["spec"]["local"]["path"] == k.DATA
        assert pvc["status"]["phase"] == pv["status"]["phase"] == "Bound"
        return claim, pv["metadata"]["uid"]

    def start(self, *voters):
        assert len(set(voters)) == len(voters) and set(voters) <= set(VOTERS) - self.pods.keys()
        # Allocate a simultaneous launch vector before serializing ANY boot.
        for i in voters:
            self.c.generation[i - 1] += 1
        pending = {}
        for i in voters:
            assert self.volume(i) == self.volumes[i]
            gen = self.c.generation[i - 1]
            assert self.lab.data_present(i) == (gen > 1)
            config = k.boot(i, self.c.generation, self.addresses, self.c.pin)
            name = f"node-{i}-boot-{gen}"
            self.lab.create(k.secret(self.c.root, name, config))
            self.lab.create(k.pod(i, name, self.lab.tag))
            pending[i] = name
        self.lab.cli("wait", "--for=condition=ContainersReady", "--timeout=90s",
                     *(f"pod/{name}" for name in pending.values()), timeout=110)
        for i, name in pending.items():
            pod = self.lab.get(f"pod/{name}")
            assert pod["spec"]["nodeName"] == self.lab.workers[i]
            assert pod["status"]["phase"] == "Running"
            conditions = {item["type"]: item["status"] for item in pod["status"]["conditions"]}
            assert conditions["Ready"] == "False" and conditions.get(k.GATE) != "True"
            status, = pod["status"]["containerStatuses"]
            assert status["restartCount"] == 0 and "running" in status["state"]
            uid = pod["metadata"]["uid"]
            assert uid not in self.seen
            self.seen.add(uid)
            container = container_id(status["containerID"])
            assert self.lab.running(i, container)
            self.pods[i] = (name, uid, container)
            port_forward(self.lab, self.c, i, name)
        self.c.check()

    def stop(self, *voters):
        self.c.check()
        names = []
        for i in voters:
            name, uid, _ = self.pods[i]
            assert self.lab.get(f"pod/{name}")["metadata"]["uid"] == uid
            names.append(name)
            child = self.c.children[i]
            child.terminate()
            child.communicate(timeout=5)
            del self.c.children[i]
        # No forced deletion. Check the old container on the worker as well
        # as the Pod record before granting another launch on the same PVC.
        self.lab.cli("delete", "pods", *names, "--wait=true", "--timeout=70s", timeout=85)
        for i in voters:
            name, _, container = self.pods.pop(i)
            assert not self.lab.running(i, container)
            assert not self.lab.cli("get", f"pod/{name}", "-o", "name", "--ignore-not-found")
            assert self.volume(i) == self.volumes[i] and self.lab.data_present(i)
        self.lab.cli("delete", "secret", *names, "--wait=true", "--timeout=30s")


async def compare(c, leader, receipts):
    for n, raw in enumerate(receipts, start=1):
        saved = (c.root / f"request-{n}").read_bytes()
        assert saved == record(n, 1, n - 1)
        result = await c.client(leader).lookup(saved, c.tokens[2])
        assert result.code == "COMMITTED" and result.raw == raw


async def advance(c, receipts):
    first = receipts[0] if receipts else None
    leader = await owner(c, committed=first)
    await compare(c, leader, receipts)
    # One POST, including after a leadership change. An UNKNOWN is a failed
    # test; a replacement attempt must never be counted as the original.
    reply = await issue(c, c.client(leader), len(receipts) + 1, 1, len(receipts))
    assert reply.code == "COMMITTED" and changed(reply.raw) == 1
    assert reply.ordinal == 0 and reply.raw not in receipts
    receipts.append(reply.raw)
    await compare(c, leader, receipts)
    return leader


async def run(deployment):
    c = deployment.c
    receipts = []
    deployment.start(*VOTERS)
    first = await advance(c, receipts)
    other = await same_ids_in_other_tenant(c, {1: receipts[0]})
    print("KIND_BOOT voters=3 claims=3 tenants=2 committed=2")

    deployment.stop(first)
    survivor = await advance(c, receipts)
    assert first != survivor
    print("KIND_LOSS online=2 originals=1 fresh=1")
    deployment.start(first)
    await owner(c, committed=receipts[0])
    # Remove a different member. The recovered voter must now participate
    # in the two-vote majority for any new write to be acknowledged.
    deployment.stop(survivor)
    await advance(c, receipts)
    print("KIND_REJOIN online=2 originals=2 fresh=1")
    deployment.start(survivor)
    leader = await owner(c, committed=receipts[0])
    await compare(c, leader, receipts)

    # No live peer can supply an old result across this stop.
    deployment.stop(*VOTERS)
    deployment.start(*VOTERS)
    secondary = await owner(c, tenant=12, task=9, committed=other)
    saved = (c.root / "tenant-12-1").read_bytes()
    assert saved == record(1, 9, tenant=12)
    check = await c.client(secondary, 12).lookup(saved, c.tokens[12])
    assert check.code == "COMMITTED" and check.raw == other
    await advance(c, receipts)
    assert sorted(c.generation) == [2, 3, 3] and len(deployment.seen) == 8
    deployment.stop(*VOTERS)
    assert not c.children and not deployment.pods
    print("KIND_RESTART original_receipts=4 fresh=1 claims_reused=3 distinct_pods=8")


def exercise(lab, binary):
    root = lab.root / "synthetic"
    root.mkdir()
    with closing(Cluster(root, binary)) as fixture:
        asyncio.run(run(Deployment(lab, fixture)))
