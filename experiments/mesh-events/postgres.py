"""One disposable Postgres postmaster. No DSN, inherited PG settings or persistent database."""

from contextlib import contextmanager
from dataclasses import replace
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import signal
import struct
import subprocess
import tempfile
import time

from facts import FRAMES, SEARCHES, STYLES, Frame, encoded, verify_order, visible

HERE = Path(__file__).resolve().parent


def raw(data):
    return f"decode('{data.hex()}','hex')"


def literal(embedding):
    return "'[" + ",".join(map(str, struct.unpack("<1536f", embedding))) + "]'::vector(1536)"


def read_vector(hex_string):
    wire = bytes.fromhex(hex_string)
    assert wire[:4] == struct.pack(">HH", 1536, 0)
    return struct.pack("<1536f", *struct.unpack(">1536f", wire[4:]))


def insert_proof(n, proof):
    return f"INSERT INTO recovered VALUES ({n}," + ",".join(map(raw, proof)) + ");"


class Postgres:
    def __init__(self, run, connection):
        self.run = run
        self.connection = connection

    def sql(self, script, reject=None):
        result = self.run("psql", *self.connection, "-XqAtw", "-v", "ON_ERROR_STOP=1",
                          input=script, check=False)
        if reject:
            assert result.returncode == 3 and reject in result.stderr, (reject, result.stderr[:256])
            return
        assert result.returncode == 0, result.stderr[:256]
        return result.stdout.strip()

    def json(self, query):
        return json.loads(self.sql(query))

    def gate(self):
        return self.json("SELECT json_build_array(phase, high, (SELECT count(*) FROM recovered)) FROM gate;")

    def append(self, item, phase, *, proof=None, reject=None):
        assert (phase == 2) == (proof is not None)
        values = "NULL,NULL" if item.content is None else (
            f"convert_from({raw(item.content)},'UTF8')::jsonb,{literal(item.embedding)}")
        trail = insert_proof(item.n, proof) if proof is not None else ""
        self.sql(f"""BEGIN;
            SELECT apply_fixture({phase},{item.n},{item.task},{item.version},{values});
            {trail}
            COMMIT;""", reject=reject)

    def history(self):
        lines = self.json("""SELECT json_agg(json_build_array(
            n,task,version,fields,encode(vector_send(embedding),'hex')) ORDER BY n) FROM changes;""")
        return tuple(Frame(n, task, version, encoded(fields) if fields else None,
                           read_vector(wire) if wire else None) for n, task, version, fields, wire in lines)

    def rank(self, style, embedding):
        assert style in STYLES
        genre = "" if style is None else f"AND (fields->'annotation')::json->>'genre' IN ('{style}')"
        # The single-style native branch in Mesh search.ts uses this materialized filter.
        # The unfiltered case here is exact too. We deliberately install no HNSW index.
        query = literal(embedding)
        rows = self.sql(f"""WITH matching AS MATERIALIZED (
                SELECT task,embedding FROM tracks WHERE status='active' {genre})
            SELECT json_build_array(task,1 - (embedding <=> {query}))
            FROM matching ORDER BY embedding <=> {query} LIMIT 200;""")
        return [tuple(json.loads(line)) for line in rows.splitlines()]

    def inspect(self, n):
        assert self.history() == FRAMES[:n]
        rows = self.json("""SELECT json_agg(json_build_array(
            task,version,status,fields,encode(vector_send(embedding),'hex')) ORDER BY task) FROM tracks;""")
        latest = {i.task: i for i in FRAMES[:n]}
        active = visible(n)
        retained = {i.task: i for i in FRAMES[:n] if i.content}
        assert [row[0] for row in rows] == sorted(latest)
        for task, revision, status, data, wire in rows:
            assert latest[task].version == revision
            assert status == ("active" if task in active else "retired")
            assert encoded(data) == retained[task].content
            assert read_vector(wire) == retained[task].embedding
        scores = [self.rank(style, query) for style, query in SEARCHES]
        for i, pairs in enumerate(scores):
            verify_order(n, i, pairs)
        return scores

    def seed(self):
        for item in FRAMES[:5]:
            self.append(item, 1)
        self.append(FRAMES[6], 1, reject="gate or prefix")
        self.append(replace(FRAMES[5], version=1), 1, reject="task revision or retirement")
        assert self.gate() == [1, 5, 0]
        self.inspect(5)
        return self.history()

    def freeze(self):
        assert self.sql("UPDATE gate SET phase=2 WHERE phase=1 AND high=7 RETURNING high;") == "7"
        self.append(FRAMES[7], 1, reject="gate or prefix")
        assert self.gate() == [2, 7, 0]
        self.inspect(7)

    def recover_first(self, proofs):
        assert len(proofs) == 7 and self.gate() == [2, 7, 0]
        self.sql("BEGIN;" + "".join(insert_proof(i, p) for i, p in enumerate(proofs, 1)) + "COMMIT;")
        assert self.gate() == [2, 7, 7]

    def proofs(self):
        rows = self.json("""SELECT json_agg(json_build_array(n, encode(journal,'hex'),
            encode(response,'hex'), encode(event,'hex'), encode(token,'hex')) ORDER BY n) FROM recovered;""")
        assert [r[0] for r in rows] == list(range(1, len(rows) + 1))
        return [tuple(map(bytes.fromhex, row[1:])) for row in rows]

    def promote(self, expected=()):
        # Compare the ordered original evidence inside the conditional update as well
        # as reading every byte back. A count alone cannot detect content drift.
        digests = []
        for proof in expected:
            blocks = b"".join(hashlib.sha256(field).digest() for field in proof)
            digests.append("'" + hashlib.sha256(blocks).hexdigest() + "'")
        return self.sql(f"""UPDATE gate SET phase=3 WHERE phase=2 AND high=9
            AND (SELECT count(*) FROM recovered)=9
            AND (SELECT array_agg(encode(sha256(sha256(journal) || sha256(response)
                || sha256(event) || sha256(token)),'hex') ORDER BY n) FROM recovered)
                = ARRAY[{','.join(digests)}]::text[] RETURNING high;""")


@contextmanager
def private_pg(bin_dir):
    assert os.geteuid() != 0 and bin_dir.is_absolute()
    binary = bin_dir.resolve(strict=True)
    root = Path(tempfile.mkdtemp(prefix="ahadb-metapg-", dir="/tmp")).resolve()
    data = root / "data"
    env = dict(HOME=str(root), TMPDIR=str(root), PATH="/usr/bin:/bin", LC_ALL="C", PGCLIENTENCODING="UTF8")
    user = "fixture"
    connection = ["-U", user, "-d", "postgres", "-h", str(root), "-p", "55432"]

    def run(tool, *args, **kwargs):
        return subprocess.run([binary / tool, *args], cwd=root, env=env, capture_output=True,
                              encoding="utf-8", timeout=20, **kwargs)

    process = None
    try:
        version = run("postgres", "--version", check=True).stdout.strip()
        match = re.match(r"postgres \(PostgreSQL\) (18|19)\.(\d+)\b", version)
        assert match, version
        run("initdb", "-D", data, "-E", "UTF8", "-U", user, "--no-locale",
            "--auth-local=trust", "--auth-host=reject", check=True)
        with (data / "postgresql.conf").open("a") as conf:
            conf.write(f"""
listen_addresses = ''
unix_socket_directories = '{root}'
unix_socket_permissions = 0700
port = 55432
max_connections = 12
shared_buffers = '16MB'
statement_timeout = '8s'
lock_timeout = '5s'
idle_in_transaction_session_timeout = '15s'
""")
        with (root / "postmaster.log").open("wb") as log:
            process = subprocess.Popen([binary / "postgres", "-D", data], cwd=root, env=env,
                                       stdin=subprocess.DEVNULL, stdout=log, stderr=log, start_new_session=True)
        deadline = time.monotonic() + 15
        while run("pg_isready", *connection, "-t", "1").returncode:
            assert process.poll() is None and time.monotonic() < deadline, "private Postgres startup failed"
            time.sleep(0.05)
        pg = Postgres(run, connection)
        settings = pg.json("""SELECT json_build_array(current_setting('data_directory'),inet_server_addr(),
            current_setting('listen_addresses'),current_setting('server_version_num')::int,
            current_setting('fsync'),current_setting('synchronous_commit'));""")
        assert settings == [str(data), None, "", int(match[1]) * 10000 + int(match[2]), "on", "on"]
        pg.sql((HERE / "schema.sql").read_text())
        assert pg.sql("SELECT extversion FROM pg_extension WHERE extname='vector';") == "1.0.0"
        print(version, "pgvector 1.0.0 private Unix socket", flush=True)
        yield pg
    finally:
        try:
            if process is not None and process.poll() is None:
                process.send_signal(signal.SIGINT)
                try:
                    code = process.wait(timeout=12)
                except subprocess.TimeoutExpired:
                    process.send_signal(signal.SIGQUIT)
                    process.wait(timeout=12)
                    raise
                assert code == 0, f"private Postgres exited {code}"
        finally:
            assert process is None or process.poll() is not None
            assert not (data / "postmaster.pid").exists(), "refusing to remove an active data directory"
            shutil.rmtree(root)
