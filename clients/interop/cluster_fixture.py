"""Run disposable local voters. No ambient database, keys or external endpoints."""
from contextlib import closing, ExitStack
import hashlib
import itertools
import json
from pathlib import Path
import secrets
import shutil
import signal
import socket
import subprocess
import sys
import time

VOTERS = (1, 2, 3)
TENANTS = (2, 12)
TARGET = "4/5/6/7"
HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "python/src"))
from ahadb_cloud import Client, prepare  # noqa: E402


def primary(tenant):
    return f"1/{tenant}/3"


def record(n, task, expected=0, tenant=2):
    return prepare(primary(tenant), TARGET, f"1/{n}", task=task, expected=expected, operation=str(n))


def digest(data):
    return hashlib.sha256(data).hexdigest()


def allocate():
    # Reserve all ports together to prevent an in-process double assignment.
    with ExitStack() as held:
        def take():
            sock = held.enter_context(closing(socket.socket()))
            sock.bind(("127.0.0.1", 0))
            return sock.getsockname()[1]
        return {i: take() for i in VOTERS}, {pair: take() for pair in itertools.combinations(VOTERS, 2)}


def identities(root, authority, leaves):
    def run(*args):
        subprocess.run(["openssl", *args], check=True, cwd=root, stdout=subprocess.DEVNULL,
                       stderr=subprocess.PIPE, timeout=10)

    ini = root / f"{authority}.cnf"
    ini.write_text("""[req]
prompt = no
distinguished_name = dn
x509_extensions = ca
[dn]
CN = ahadb ephemeral test issuer
[ca]
basicConstraints = critical,CA:TRUE
keyUsage = critical,keyCertSign
subjectKeyIdentifier = hash
""")
    cert, key = f"{authority}.pem", f"{authority}.private"
    run("req", "-new", "-x509", "-config", ini, "-newkey", "ec", "-pkeyopt",
        "ec_paramgen_curve:prime256v1", "-nodes", "-keyout", key, "-out", cert, "-days", "1")
    run("x509", "-in", cert, "-outform", "DER", "-out", f"{authority}.der")
    for serial, (leaf, dns) in enumerate(leaves.items(), start=1):
        usage = "serverAuth" if leaf == "client" else "serverAuth,clientAuth"
        ext = root / f"{leaf}.ext"
        ext.write_text(f"""[leaf]
subjectAltName = DNS:{dns}
basicConstraints = critical,CA:FALSE
keyUsage = critical,digitalSignature
extendedKeyUsage = {usage}
subjectKeyIdentifier = hash
authorityKeyIdentifier = keyid:always
""")
        run("req", "-new", "-subj", f"/CN={leaf}", "-newkey", "ec", "-pkeyopt",
            "ec_paramgen_curve:prime256v1", "-nodes", "-keyout", f"{leaf}.private",
            "-out", f"{leaf}.csr")
        run("x509", "-req", "-in", f"{leaf}.csr", "-CA", cert, "-CAkey", key,
            "-set_serial", str(serial), "-days", "1", "-extfile", ext, "-extensions", "leaf",
            "-outform", "DER", "-out", f"{leaf}.der")
        if leaf == "client":
            run("x509", "-in", "client.der", "-inform", "DER", "-out", "client.pem")
        run("pkcs8", "-topk8", "-nocrypt", "-in", f"{leaf}.private",
            "-outform", "DER", "-out", f"{leaf}.key")


def schema(tenant):
    return dict(group=100 + tenant, group_incarnation=8, tenant=tenant, database=4, branch=5,
                incarnation=6, generation=7, creation=200 + tenant, owner=2, election=True,
                tasks=16, width=8, weight=1, max_entries=512, max_cancellations=64,
                max_retained_bytes=4194304, subjects=[
                    dict(subject=3, epoch=1, write=True, query=True, lookup=True, cancel=True)])


class Cluster:
    def __init__(self, directory, binary, *, rotating=False, events=False, content=False):
        self.rotating = rotating
        self.binary = Path(binary).resolve(strict=True)
        self.root = root = Path(directory).resolve()
        self.generation = [0] * 3
        self.children = {}
        identities(root, "authority", {f"peer-{i}": f"n{i:032x}.d{1:032x}.ahadb.internal" for i in VOTERS})
        identities(root, "public", {"client": "localhost"})
        self.ca = (root / "public.pem").read_text()
        spec = dict(format=1, deployment=1, databases=list(map(schema, TENANTS)))
        self.cursor = secrets.token_bytes(32) if events else None
        if self.cursor is not None:
            spec.update(format=2, cursor_sha256=digest(self.cursor))
            for db in spec["databases"]:
                db["subjects"][0]["projects"] = [200]
        if content:
            assert events and spec["databases"][0]["tenant"] == 2
            spec["format"] = 3
            spec["databases"][0]["content"] = True
        (root / "spec").write_text(json.dumps(spec))
        bundle = root / "bundle.json"
        out = subprocess.check_output([self.binary, "prepare", root / "spec", bundle], timeout=10)
        self.pin = digest(bundle.read_bytes())
        assert out == f"AHADB_BUNDLE {self.pin}\n".encode() and (bundle.stat().st_mode & 0o777) == 0o600
        self.tokens = {t: secrets.token_hex(32) for t in TENANTS}
        grants = [dict(deployment=1, group=100 + t, group_incarnation=8, subject=3,
                       epoch=1, expires_unix=int(time.time()) + 3600,
                       token_sha256=digest(self.tokens[t].encode())) for t in TENANTS]
        (root / "grants.json").write_text(json.dumps(grants))
        self.ports, self.edges = allocate()
        for voter in VOTERS:
            (root / f"disk-{voter}").mkdir()
            if self.rotating:
                (root / f"witness-{voter}").mkdir()

    def client(self, voter, tenant=2):
        return Client("localhost", self.ports[voter], primary(tenant), TARGET, ca=self.ca, capacity=16)

    def start(self, *voters):
        assert len(set(voters)) == len(voters) and not set(voters) & self.children.keys()
        for voter in voters:
            self.generation[voter - 1] += 1
        for voter in voters:
            generation = self.generation[voter - 1]
            cfg = self.root / f"config-{voter}-{generation}"
            cfg.mkdir()
            for item in ["authority.der", "client.der", "client.key", "bundle.json", "grants.json",
                         *(f"peer-{n}.der" for n in VOTERS)]:
                shutil.copyfile(self.root / item, cfg / item)
            if self.cursor is not None:
                with (cfg / "cursor.key").open("xb") as out:
                    (cfg / "cursor.key").chmod(0o600)
                    out.write(self.cursor)
            shutil.copyfile(self.root / f"peer-{voter}.key", cfg / "peer.key")
            peers = [self.edges[tuple(sorted((voter, n)))] for n in VOTERS if n != voter]
            mode = "create" if generation == 1 else "fenced"
            if self.rotating:
                mode = {"install" if generation == 1 else "resume": str(self.root / f"witness-{voter}")}
            boot = dict(format="ahadb.boot.1", bundle_sha256=self.pin, node=voter,
                        boot=generation * 100 + voter, volumes=[101, 102, 103],
                        launches=[max(g, 1) for g in self.generation], mode=mode,
                        # Ten ticks must tolerate local group flushes under mixed disk load.
                        tick_ms=150, client=f"127.0.0.1:{self.ports[voter]}",
                        peers=[f"127.0.0.1:{port}" for port in peers])
            (cfg / "boot.json").write_text(json.dumps(boot))
            self.children[voter] = subprocess.Popen(
                [self.binary, "serve", cfg, self.root / f"disk-{voter}"],
                stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE)

    def check(self):
        for voter, child in self.children.items():
            if child.poll() is not None:
                raise RuntimeError((voter, child.returncode, child.communicate()[1][-300:]))

    def stop(self, *voters, crash=False):
        self.check()
        for voter in voters:
            self.children[voter].send_signal(signal.SIGKILL if crash else signal.SIGTERM)
        for voter in voters:
            child = self.children[voter]
            out, error = child.communicate(timeout=12)
            assert child.returncode == (-signal.SIGKILL if crash else 0), (voter, error[-300:])
            assert crash or out.startswith(b"AHADB_STOP ticks="), out
            del self.children[voter]

    def close(self):
        for child in self.children.values():
            if child.poll() is None:
                child.kill()
            child.communicate(timeout=4)
