"""A private PG journal, cutover fence and lifecycle delivery experiment."""

from contextlib import contextmanager
import hashlib
from pathlib import Path
import select
import subprocess

from scenario import command, encode
from postgres import raw


# Synthetic delivery inputs. An operation can have progress notifications before settlement.
NOTICES = {"a1": encode(["progress"]), "a2": command(3), "b1": command(2), "c1": command(7)}
SOURCE, OFFLINE, RESTORE, RETURNED = (1, "source"), (2, "none"), (3, "reverse"), (4, "returned")


def setup(pg):
    pg.sql("""
        CREATE TABLE writer (
          singleton boolean PRIMARY KEY CHECK (singleton), epoch int NOT NULL,
          actor text NOT NULL, valid_until timestamptz NOT NULL
        );
        INSERT INTO writer VALUES (true, 1, 'source', now()+interval '1 hour');
        CREATE TABLE shipped (
          n int PRIMARY KEY, epoch int NOT NULL, actor text NOT NULL, operation bytea NOT NULL
        );
        CREATE TABLE pending (
          id text PRIMARY KEY, job text NOT NULL, ordinal int NOT NULL, data bytea NOT NULL,
          holder text, until_at timestamptz, ack timestamptz, UNIQUE(job, ordinal)
        );
        CREATE TABLE prior_requests (
          serial int PRIMARY KEY, request bytea NOT NULL UNIQUE, answer bytea NOT NULL UNIQUE
        );
    """)


def emit(pg, *names):
    entries = [f"('{key}', '{key[0]}', {int(key[1])}, {raw(NOTICES[key])})" for key in names]
    pg.sql(f"""
        WITH inserted AS (
           INSERT INTO pending(id,job,ordinal,data) VALUES {','.join(entries)}
           ON CONFLICT DO NOTHING RETURNING id
        )
        SELECT pg_notify('local_fixture', id) FROM inserted;""")


@contextmanager
def locked_first(pg, binary):
    # Hold a real transaction in another private connection. A returned row is
    # the synchronisation point. No timing assumption about acquiring the lock.
    root = Path(pg.connection[-3])
    assert root == Path(pg.sql("SHOW unix_socket_directories;"))
    with subprocess.Popen([binary / "psql", *pg.connection, "-XqAtw", "-v", "ON_ERROR_STOP=1"],
                          cwd=root, env=dict(LC_ALL="C", HOME=str(root), PATH="/usr/bin:/bin"),
                          stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE) as lock:
        try:
            lock.stdin.write(b"BEGIN; SELECT id FROM pending WHERE id='a1' FOR UPDATE;\n")
            lock.stdin.flush()
            assert select.select([lock.stdout], [], [], 5)[0] and lock.stdout.readline() == b"a1\n"
            yield
            lock.communicate(input=b"ROLLBACK;\n", timeout=5)
            assert lock.returncode == 0
        finally:
            if lock.poll() is None:
                lock.kill()
                lock.communicate(timeout=5)


def claim(pg, holder):
    assert holder in ("first", "next")
    lines = pg.sql(f"""
        WITH eligible AS (
          SELECT id FROM pending AS e
          WHERE ack IS NULL AND (until_at IS NULL OR until_at<=now())
            AND NOT EXISTS (
              SELECT 1 FROM pending AS earlier
              WHERE earlier.job=e.job AND earlier.ordinal<e.ordinal AND earlier.ack IS NULL
            )
          ORDER BY job, ordinal LIMIT 1 FOR UPDATE SKIP LOCKED
        )
        UPDATE pending SET holder='{holder}', until_at=now()+interval '1 hour'
        WHERE id IN (SELECT id FROM eligible) RETURNING id || ':' || encode(data,'hex');""")
    if not lines:
        return None
    key, body = lines.split(":")
    packet = bytes.fromhex(body)
    assert packet == NOTICES[key]
    return key, packet


def claimed(pg, holder, key):
    # Pass the observed payload all the way to the consumer.
    selected = claim(pg, holder)
    assert selected is not None and selected[0] == key, key
    return selected[1]


def expire(pg, key):
    assert key in NOTICES
    assert pg.sql(f"""UPDATE pending SET until_at=now()-interval '1 second'
        WHERE id='{key}' AND holder='first' AND ack IS NULL RETURNING id;""") == key


def ack(pg, key):
    assert key in NOTICES
    query = f"UPDATE pending SET ack=coalesce(ack,now()) WHERE id='{key}' RETURNING ack;"
    stamp = pg.sql(query)
    assert stamp and pg.sql(query) == stamp


def history(pg):
    lines = pg.sql("SELECT n || ':' || encode(operation,'hex') FROM shipped ORDER BY n;")
    rows = [(int(n), bytes.fromhex(data)) for n, data in (line.split(":") for line in lines.splitlines())]
    assert [n for n, _ in rows] == list(range(1, len(rows) + 1))
    return rows


def ship(pg, rows, permit):
    """Keep the lease check and insertion together. Verify bytes even on SQL conflict."""
    epoch, actor = permit
    assert rows and actor in ("source", "none", "reverse", "returned")
    values = ",".join(f"({n},{raw(operation)})" for n, operation in rows)
    valid, count = pg.json(f"""
        WITH allowed AS (
          SELECT 1 FROM writer WHERE actor='{actor}' AND epoch={epoch}
          AND epoch<>2 AND valid_until>now()
        ), inserted AS (
          INSERT INTO shipped(n,epoch,actor,operation)
          SELECT n,{epoch},'{actor}',data FROM (VALUES {values}) AS batch(n,data)
          WHERE EXISTS (SELECT 1 FROM allowed)
          ON CONFLICT (n) DO NOTHING RETURNING n
        )
        SELECT json_build_array(EXISTS(SELECT 1 FROM allowed),(SELECT count(*) FROM inserted));""")
    if valid:
        committed = dict(history(pg))
        assert all(committed[n] == data for n, data in rows), "journal collision"
    else:
        assert count == 0
    return valid, count


def preserve(pg, records):
    values = ",".join(f"({number},{raw(req)},{raw(reply)})" for number, req, reply in records)
    pg.sql(f"INSERT INTO prior_requests VALUES {values};")


def preserved(pg):
    rows = pg.sql("""SELECT serial || ':' || encode(request,'hex') || ':' || encode(answer,'hex')
                      FROM prior_requests ORDER BY serial;""")
    return [(int(n), bytes.fromhex(req), bytes.fromhex(reply))
            for n, req, reply in (line.split(":") for line in rows.splitlines())]


def handoff(pg, old, new, through, proofs=()):
    """Extra gates for THIS test. This is not an existing Mesh cutover procedure."""
    assert (old, new) in ((SOURCE, OFFLINE), (OFFLINE, RESTORE), (RESTORE, RETURNED))
    proof_gate = ""
    if new == RETURNED:
        assert len(proofs) == 9
        digests = []
        for number, req, reply in proofs:
            prefix = str(number) + ":"
            digests.append("'" + prefix + hashlib.sha256(req).hexdigest()
                           + hashlib.sha256(reply).hexdigest() + "'")
        proof_gate = f"""AND (SELECT array_agg(serial || ':' || encode(sha256(request),'hex')
                           || encode(sha256(answer),'hex') ORDER BY serial)
                           FROM prior_requests) = ARRAY[{','.join(digests)}]"""
    return bool(pg.sql(f"""
        UPDATE writer SET epoch={new[0]}, actor='{new[1]}', valid_until=now()+interval '1 hour'
        WHERE actor='{old[1]}' AND epoch={old[0]} AND valid_until>now()
          AND (SELECT count(*) FROM shipped)={through}
          AND (SELECT max(n) FROM shipped)={through}
          AND NOT EXISTS (SELECT 1 FROM pending WHERE ack IS NULL)
          {proof_gate} RETURNING actor;"""))
