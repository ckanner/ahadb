"""Two tenant groups on isolated standalone voters, with synthetic credentials only."""

import asyncio
from contextlib import closing
import itertools
import json
import secrets
import struct
import subprocess

import ahadb_cloud as sdk
from cluster import owner, save
from cluster_fixture import Cluster, TARGET, VOTERS, digest
from journal import MESSAGES, OTHER, Message

PROJECT = "200"


def install(c):
    # Change the synthetic specification before any member boots. Always invoke
    # the real verifier, then pin its output for all members.
    assert not c.children
    source = c.root / "spec"
    spec = json.loads(source.read_text())
    first, second = spec["databases"]
    assert [first["tenant"], second["tenant"]] == [2, 12]
    second["content"] = True
    path = c.root / "grants.json"
    grants = json.loads(path.read_text())
    assert grants[0]["subject"] == 3 and grants[0]["group"] == first["group"]
    tokens = {}
    for who, project in ((4, 200), (5, 200), (9, 201)):
        first["subjects"].append(dict(subject=who, epoch=1, projects=[project],
                                      write=False, query=True, lookup=False, cancel=False))
        key = secrets.token_hex(32)
        tokens[who] = key
        grants.append({**grants[0], "subject": who, "token_sha256": digest(key.encode())})
    path.write_text(json.dumps(grants))
    source.write_text(json.dumps(spec))
    new = c.root / "prepared"
    out = subprocess.check_output([c.binary, "prepare", source, new], timeout=10)
    c.pin = digest(new.read_bytes())
    assert out == f"AHADB_BUNDLE {c.pin}\n".encode() and new.stat().st_mode & 0o777 == 0o600
    new.replace(c.root / "bundle.json")
    return tokens


def rekey(c):
    assert not c.children
    path = c.root / "grants.json"
    grants = json.loads(path.read_text())
    c.tokens[2] = secrets.token_hex(32)
    grants[0]["token_sha256"] = digest(c.tokens[2].encode())
    path.write_text(json.dumps([g for g in grants if g["subject"] != 5]))


def change(message):
    return sdk.put_content(PROJECT, message.content, message.event)


class Actor:
    def __init__(self, cluster, voter, tenant=2, subject=3, token=None):
        self.subject = subject
        self.root = cluster.root
        self.identity = f"1/{tenant}/{subject}"
        self.token = token or cluster.tokens[tenant]
        self.client = sdk.Client("localhost", cluster.ports[voter], self.identity, TARGET, ca=cluster.ca)
        self.ids = itertools.count(9000)

    def journal(self, n, message):
        return sdk.prepare_event(self.identity, TARGET, f"1/{5000 + n}", task=message.task,
                                 expected=message.revision - 1, operation=str(n), change=change(message))

    async def post(self, n, message, code="COMMITTED"):
        raw = self.journal(n, message)
        path = self.root / f"journal-{self.identity.replace('/', '-')}-{n}"

        async def persist(data):
            assert data == raw
            await asyncio.to_thread(save, path, data)
            return True

        answer = await self.client.transaction(raw, self.token, persist)
        assert answer.code == code, (n, answer.code, code)
        if code == "COMMITTED":
            assert answer.result[0] == 1
        return path.read_bytes(), answer.raw

    async def query(self, query, code="READ"):
        reply = await self.client.query(f"1/{next(self.ids)}", query, self.token)
        assert reply.code == code, (self.identity, reply.code, code)
        if code != "READ":
            assert reply.value is None and reply.raw == ('{"code":"' + code + '"}').encode()
        return reply.value

    async def lookup(self, journal, code="COMMITTED"):
        reply = await self.client.lookup(journal, self.token)
        assert reply.code == code, (reply.code, code)
        return reply.raw


async def observe(c, voter, tokens, expected, author, first):
    # The current service intentionally binds all records to their writer. A
    # member must see neither the writer's raw event nor its opaque receipt.
    denied = Actor(c, voter, subject=9, token=tokens[9])
    assert expected["no_inherit"] == (False, "none")
    # A bad token is also denied. Require success on this reader's own scope.
    assert await denied.query(sdk.row("201", 3)) is None
    await denied.query(sdk.row(PROJECT, 1), "DENIED")
    await denied.query(sdk.watch(PROJECT), "DENIED")
    await author.query(sdk.row("201", 1), "DENIED")

    direct = Actor(c, voter, subject=5, token=tokens[5])
    origin = Actor(c, voter, subject=4, token=tokens[4])
    assert expected["legacy"] == (False, "none")
    assert await direct.query(sdk.row(PROJECT, 1)) is None
    page = await direct.query(sdk.watch(PROJECT))
    assert page.end and page.event is None
    await direct.query(sdk.watch(PROJECT, first.cursor), "CURSOR_INVALID")
    # An unbound task rules out a denial caused solely by another writer's private binding.
    await direct.post(77, Message(3, 1, "unbound"), "DENIED")
    await direct.post(1, MESSAGES[0], "DENIED")
    await direct.lookup(direct.journal(1, MESSAGES[0]), "DENIED")
    # Keep both missing behaviors explicit. An unexpected non-empty response
    # requires a fresh review of the policy before this comparison can change.
    for label, actor, task, role in (("team", direct, 2, "viewer"), ("origin", origin, 1, "author")):
        assert expected[label] == (False, role)
        assert await actor.query(sdk.row(PROJECT, task)) is None
        print(f"GAP {label} source={role} service=absent")
    return direct


async def other_tenant(c, cursor, source_pair):
    other = Actor(c, await owner(c, tenant=12), tenant=12)
    # Identical target, principal number, project, operation and request number.
    # Only the authenticated tenant differs. A token always names one tenant.
    assert await other.query(sdk.row(PROJECT, 1)) is None
    await other.query(sdk.watch(PROJECT, cursor), "CURSOR_INVALID")
    try:
        await other.client.lookup(source_pair[0], other.token)
    except ValueError:
        pass
    else:
        raise AssertionError("foreign tenant journal accepted by client")
    not_found = await other.lookup(other.journal(1, MESSAGES[0]), "UNKNOWN")
    assert not_found == b'{"code":"UNKNOWN"}'
    assert not_found != source_pair[1]
    pair = await other.post(1, OTHER)
    assert pair[0] != source_pair[0]
    await other.lookup(other.journal(1, MESSAGES[0]), "IDENTITY_MISMATCH")
    return pair


async def recover(c, author, proofs, foreign, first):
    # A signed page from the original two-row snapshot must finish before the
    # newer suffix. Validate every journal and receipt through the new leader.
    cursor = first.cursor
    suffix = []
    for n, (message, (journal, answer)) in enumerate(zip(MESSAGES[:4], proofs, strict=True), 1):
        assert await author.lookup(journal) == answer
        page = first if n == 1 else await author.query(sdk.watch(PROJECT, cursor))
        assert page.end == (n in (2, 4))
        assert page.event.task == message.task and page.event.revision == message.revision
        assert page.event.change == change(message)
        receipt = json.loads(answer)
        assert page.event.position == sdk.Position(receipt["cut"], receipt["ordinal"], 0)
        flag, task, version, stamp = struct.unpack(">BHIq", bytes.fromhex(receipt["result"]))
        assert (flag, task, version) == (1, message.task, message.revision)
        assert (page.event.operation, page.event.stamp) == (str(n), str(stamp))
        cursor = page.cursor
        if n > 2:
            latest = await author.query(sdk.row(PROJECT, message.task))
            assert latest == page.event
            suffix.append((sdk.decode_change(page.event.change).content,))
    assert (await author.query(sdk.watch(PROJECT, cursor))).event is None
    other = Actor(c, await owner(c, tenant=12), tenant=12)
    assert await other.lookup(foreign[0]) == foreign[1]
    assert (await other.query(sdk.row(PROJECT, 1))).change == change(OTHER)
    page = await other.query(sdk.watch(PROJECT))
    assert page.end and page.event.change == change(OTHER)
    await author.query(sdk.watch(PROJECT, page.cursor), "CURSOR_INVALID")
    return suffix


async def run(directory, binary, prefix, expected):
    site = directory / "voters"
    site.mkdir()
    with closing(Cluster(site, binary, events=True, content=True)) as c:
        tokens = install(c)
        c.start(*VOTERS)
        initial = await owner(c)
        author = Actor(c, initial)
        proofs = []
        assert expected["creator"] == (True, "author")
        for n, (data,) in enumerate(prefix, 1):
            assert data == MESSAGES[n - 1].content
            proofs.append(await author.post(n, MESSAGES[n - 1]))
        first = await author.query(sdk.watch(PROJECT))
        assert not first.end and first.event.change == change(MESSAGES[0])
        direct = await observe(c, initial, tokens, expected, author, first)
        foreign = await other_tenant(c, first.cursor, proofs[0])
        for n in (3, 4):
            proofs.append(await author.post(n, MESSAGES[n - 1]))
        c.stop(*VOTERS, crash=True)
        rekey(c)
        live = tuple(v for v in VOTERS if v != initial)
        c.start(*live)
        second = await owner(c)
        assert second != initial
        # Old tokens are presented to an actually serving node. The denied
        # requests cannot be mistaken for transport errors or an absent row.
        for old in (direct, author):
            stale = Actor(c, second, subject=old.subject, token=old.token)
            await stale.query(sdk.row(PROJECT, 1), "DENIED")
            await stale.query(sdk.watch(PROJECT, first.cursor), "DENIED")
            await stale.lookup(stale.journal(1, MESSAGES[0]), "DENIED")
            raw, _ = await stale.post(99, MESSAGES[4], "DENIED")
            assert (await stale.client.cancel(raw, old.token)).code == "DENIED"
        author = Actor(c, second)
        missing = await author.lookup(author.journal(99, MESSAGES[4]), "UNKNOWN")
        assert missing == b'{"code":"UNKNOWN"}'
        suffix = await recover(c, author, proofs, foreign, first)
        c.stop(*live)
        assert not c.children
        print(f"PRIVATE tenants=2 old={initial} new={second} revoked_tokens=2 cursors=3")
        return suffix, proofs
