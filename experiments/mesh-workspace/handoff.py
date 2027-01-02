"""Statement interleavings against an isolated Postgres, using observed lock edges."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import os
from pathlib import Path
import select
import subprocess
import time

from journal import MESSAGES, root, replay
from postgres import raw

SOURCE, SEALED, IMPORT, RETURNED = (11, 1), (0, 2), (12, 3), (11, 4)


@contextmanager
def hold(pg, binary, statement, *, commit):
    directory = Path(pg.connection[-3])
    assert str(directory) == pg.sql("SHOW unix_socket_directories;")
    with subprocess.Popen([binary / "psql", *pg.connection, "-XqAtw", "-v", "ON_ERROR_STOP=1"],
                          cwd=directory, env=dict(LC_ALL="C", HOME=str(directory), PATH="/usr/bin:/bin"),
                          stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE) as lock:
        try:
            sql = f"BEGIN; SELECT pg_backend_pid();\n{statement}\n\\echo ready\n"
            lock.stdin.write(sql.encode())
            lock.stdin.flush()
            limit = time.monotonic() + 5
            data = b""
            while not data.endswith(b"ready\n"):
                assert select.select([lock.stdout], [], [], max(0, limit - time.monotonic()))[0]
                block = os.read(lock.stdout.fileno(), 1024)
                assert block and len(data) < 2048
                data += block
            pid, result, end = data.splitlines()
            assert end == b"ready" and result == b"1"
            yield int(pid)
            out, error = lock.communicate(input=b"COMMIT;\n" if commit else b"ROLLBACK;\n", timeout=5)
            assert not out and lock.returncode == 0, error[:160]
        finally:
            if lock.poll() is None:
                lock.kill()
                lock.communicate(timeout=5)


def contend(pg, binary, held, waiting, *, commit=True, during=None):
    with ThreadPoolExecutor(max_workers=1) as pool:
        with hold(pg, binary, held, commit=commit) as blocker:
            pending = pool.submit(pg.sql, "SET application_name='cut_contender';" + waiting)
            limit = time.monotonic() + 3
            while True:
                edge = pg.sql(f"""SELECT count(*) FROM pg_stat_activity
                    WHERE application_name='cut_contender' AND wait_event_type='Lock'
                      AND {blocker}=ANY(pg_blocking_pids(pid));""")
                if edge == "1":
                    break
                assert not pending.done() and time.monotonic() < limit, "wait edge absent"
            if during:
                during()
        return pending.result(timeout=8)


def counterexample(pg, binary):
    blocker = "INSERT INTO counter_log VALUES(1,0) RETURNING 1;"
    old = """INSERT INTO counter_log SELECT 1,1 WHERE EXISTS (
        SELECT FROM counter_lease WHERE epoch=1 AND expires>now())
        ON CONFLICT DO NOTHING RETURNING 1;"""

    def stop():
        assert pg.sql("""UPDATE counter_lease SET epoch=2 WHERE epoch=1
            AND NOT EXISTS(SELECT FROM counter_log) RETURNING 1;""") == "1"

    # The speculative blocker rolls back. The pending statement still observed
    # the old lease, even though the independent stop has *already committed*.
    assert contend(pg, binary, blocker, old, commit=False, during=stop) == "1"
    assert pg.sql("SELECT l.epoch,j.epoch FROM counter_lease l,counter_log j;") == "2|1"


def where(permit):
    holder, epoch = permit
    return f"holder={holder} AND epoch={epoch} AND expires>clock_timestamp()"


def step(permit, n, fields, *, proof=False):
    # Each accepted insert mutates and holds the same row until commit. A second
    # UPDATE must re-evaluate its expected holder, epoch and prefix on this row.
    vals = [raw(v) for v in fields]
    if proof:
        assert len(vals) == 2
        table, high, digest = "originals", "proofs", "evidence"
        extra = f"AND high>={n} AND holder=12"
    else:
        assert len(vals) == 1
        table, high, digest, extra = "timeline", "high", "content", "AND holder<>0"
    hashes = "".join(f" || sha256({v})" for v in vals)
    return f"""WITH slot AS (
        UPDATE switch SET {high}={n},{digest}=sha256({digest} || int4send({n}){hashes})
        WHERE {where(permit)} AND {high}={n - 1} {extra} RETURNING 1)
        INSERT INTO {table} SELECT {n},{','.join(vals)} FROM slot RETURNING 1;"""


def messages(n):
    return [(m.content,) for m in MESSAGES[:n]]


def append(permit, n):
    return step(permit, n, (MESSAGES[n - 1].content,))


def switch(old, new, n, proofs=()):
    assert (old, new) in ((SOURCE, SEALED), (SEALED, IMPORT), (IMPORT, RETURNED))
    return f"""UPDATE switch SET holder={new[0]},epoch={new[1]},expires=now()+interval '1 hour'
        WHERE {where(old)} AND high={n} AND content={raw(root(messages(n)))}
        AND proofs={n if new == RETURNED else 0} AND evidence={raw(root(proofs))} RETURNING 1;"""


def read(pg, permit, n, proofs=()):
    expected = [*permit, n, root(messages(n)).hex(), len(proofs), root(proofs).hex()]
    value = pg.json("""SELECT json_build_array(holder,epoch,high,encode(content,'hex'),
                       proofs,encode(evidence,'hex')) FROM switch;""")
    assert value == expected
    raw_rows = pg.sql("SELECT n,encode(body,'hex') FROM timeline ORDER BY n;")
    assert raw_rows.splitlines() == [f"{i}|{v.hex()}" for i, (v,) in enumerate(messages(n), 1)]
    receipts = pg.sql("SELECT n,encode(request,'hex'),encode(answer,'hex') FROM originals ORDER BY n;")
    assert receipts.splitlines() == [f"{i}|{q.hex()}|{a.hex()}" for i, (q, a) in enumerate(proofs, 1)]
    return [(bytes.fromhex(v.split('|')[1]),) for v in raw_rows.splitlines()]


def freeze(pg, binary):
    pg.sql(Path(__file__).with_name("fence.sql").read_text())
    counterexample(pg, binary)
    assert pg.sql(append((12, 1), 1)) == ""
    expired = "BEGIN; UPDATE switch SET expires=now();" + append(SOURCE, 1) + "ROLLBACK;"
    assert pg.sql(expired) == ""
    # A queued stop with an obsolete expected prefix must fail after the
    # pending write commits. A rolled-back stop lets that source keep writing.
    assert contend(pg, binary, append(SOURCE, 1), switch(SOURCE, SEALED, 0)) == ""
    read(pg, SOURCE, 1)
    assert contend(pg, binary, switch(SOURCE, SEALED, 1), append(SOURCE, 2), commit=False) == "1"
    read(pg, SOURCE, 2)
    drift = "BEGIN; UPDATE switch SET content=sha256(content);" + switch(SOURCE, SEALED, 2)
    assert pg.sql(drift + "ROLLBACK;") == ""
    assert pg.sql(append(SOURCE, 4)) == ""
    assert contend(pg, binary, switch(SOURCE, SEALED, 2), append(SOURCE, 3)) == ""
    assert pg.sql(append(SEALED, 3)) == ""
    return read(pg, SEALED, 2)


def restore(pg, binary, directory, prefix, suffix, proofs):
    assert prefix + suffix == messages(4) and len(proofs) == 4
    assert pg.sql(switch(SEALED, IMPORT, 2)) == "1"
    for n, row in enumerate(suffix, 3):
        assert pg.sql(step(IMPORT, n, row)) == "1"
    # A duplicate cannot extend the contiguous prefix, even with different bytes.
    assert pg.sql(step(IMPORT, 4, (b"collision",))) == ""
    for n, item in enumerate(proofs, 1):
        if n == 4:
            assert pg.sql(switch(IMPORT, RETURNED, 4, proofs[:3])) == ""
            assert pg.sql(switch(IMPORT, RETURNED, 4, proofs)) == ""
        assert pg.sql(step(IMPORT, n, item, proof=True)) == "1"
    read(pg, IMPORT, 4, proofs)
    bad = [(proofs[0][0], proofs[0][1] + b"!"), *proofs[1:]]
    assert pg.sql(switch(IMPORT, RETURNED, 4, bad)) == ""
    promote = switch(IMPORT, RETURNED, 4, proofs)
    assert contend(pg, binary, promote, append(IMPORT, 5)) == ""
    assert pg.sql(promote) == ""
    # Same actor as SOURCE, fresh fence. The old writer may neither append nor renew.
    assert pg.sql(append(SOURCE, 5)) == ""
    stale = f"UPDATE switch SET expires=now()+interval '1 hour' WHERE {where(SOURCE)} RETURNING 1;"
    assert pg.sql(stale) == ""
    assert pg.sql(append(RETURNED, 5)) == "1"
    rows = read(pg, RETURNED, 5, proofs)
    assert replay(directory / "restored", rows)[-1] == (MESSAGES[4].event, MESSAGES[4].content)
