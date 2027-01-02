"""Actual PG delivery and session barriers, local consumer and independent SQLite reference."""

from pathlib import Path
import select
import signal
import sqlite3
import subprocess
import sys

from scenario import TURNS, command, encode
import session
import source

WORKER = Path(__file__).with_name("worker.py")


def consume(path, key, content, answer, *, drop=False):
    # No external effect. The receipt is itself the only local effect.
    child = subprocess.run([sys.executable, "-B", WORKER, "drop" if drop else "receipt", path, key],
                           input=encode([content.hex(), answer.hex()]), capture_output=True, timeout=10)
    assert child.returncode == (-signal.SIGKILL if drop else 0), child.stderr[-240:]
    return child.stdout.decode().strip()


def effects(path):
    with session.opened(path) as db:
        return {key: (body, answer) for key, body, answer in db.execute("SELECT * FROM effects")}


def announce(pg, local, permit, op):
    assert session.apply(local, op)
    pending = session.journal(local, unshipped=True)
    assert source.ship(pg, pending, permit) == (True, len(pending))
    assert source.history(pg) == session.journal(local)
    session.mark(local, pending[-1][0])


def crash_between(pg, local, operation):
    # The child commits the SQLite transaction and waits for permission to
    # mark it shipped. Kill the child only after observing the real PG commit.
    with subprocess.Popen([sys.executable, "-B", WORKER, "posting", local],
                          stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE) as child:
        try:
            child.stdin.write(operation + b"\n")
            child.stdin.flush()
            assert select.select([child.stdout], [], [], 10)[0]
            assert child.stdout.readline() == b"local\n"
            batch = session.journal(local, unshipped=True)
            assert batch == [(2, command(2))]
            assert source.history(pg) == [(1, command(1))]
            assert source.ship(pg, batch, source.SOURCE) == (True, 1)
        finally:
            if child.poll() is None:
                child.kill()
            child.communicate(timeout=5)
        assert child.returncode == -signal.SIGKILL
    assert session.journal(local, unshipped=True) == batch
    assert source.ship(pg, batch, source.SOURCE) == (True, 0)
    # ON CONFLICT by sequence alone cannot prove a replay carries the same bytes.
    try:
        source.ship(pg, [(2, command(3))], source.SOURCE)
    except AssertionError as error:
        assert str(error) == "journal collision"
    else:
        raise AssertionError("an unequal operation reused an existing sequence")
    assert source.history(pg) == session.journal(local)
    session.mark(local, 2)
    assert not session.apply(local, command(2))
    assert len(session.journal(local)) == 2


def source_side(pg, local, sink, binary):
    session.install(local)
    with session.opened(sink, create=True) as db:
        db.execute("CREATE TABLE effects(id TEXT PRIMARY KEY,content BLOB NOT NULL,answer BLOB NOT NULL) STRICT")
    source.setup(pg)
    announce(pg, local, source.SOURCE, command(1))
    session.inspect(local, 1)
    prior = session.journal(local)
    for bad in [(1, "reverse"), (2, "source")]:
        assert source.ship(pg, prior, bad) == (False, 0)
    pg.sql("UPDATE writer SET valid_until=now()-interval '1 second';")
    assert source.ship(pg, prior, source.SOURCE) == (False, 0)
    pg.sql("UPDATE writer SET valid_until=now()+interval '1 hour';")

    source.emit(pg, "a2", "a1", "b1")
    source.emit(pg, "b1")
    with source.locked_first(pg, binary):
        # The first job's initial notification is locked. Its later completion
        # must not overtake it, but a second job may proceed.
        packet = source.claimed(pg, "first", "b1")
        assert source.claim(pg, "next") is None
    crash_between(pg, local, packet)
    session.inspect(local, 2)
    assert consume(sink, "b1", packet, source.history(pg)[1][1]) == "accepted"
    source.ack(pg, "b1")
    packet = source.claimed(pg, "first", "a1")
    assert source.claim(pg, "next") is None
    assert consume(sink, "a1", packet, b"") == "accepted"
    source.ack(pg, "a1")
    packet = source.claimed(pg, "next", "a2")
    announce(pg, local, source.SOURCE, packet)
    session.inspect(local, 3)
    assert not source.handoff(pg, source.SOURCE, source.OFFLINE, 3)
    assert consume(sink, "a2", packet, source.history(pg)[2][1]) == "accepted"
    source.ack(pg, "a2")
    assert source.claim(pg, "first") is None
    assert sorted(effects(sink)) == ["a1", "a2", "b1"]
    return source.history(pg)


def oracle(root, records):
    """Execute both possible continuations before the service chooses a winner."""
    observed = {}
    for turn in TURNS:
        path = root / (turn + ".sqlite")
        session.rebuild(path, records)
        assert session.inspect(path, 3)
        # Roll back the entire step if its final project-state insert fails.
        with session.opened(path) as db:
            db.executescript("""CREATE TRIGGER stop_step BEFORE INSERT ON inbox WHEN NEW.kind='state'
                BEGIN SELECT raise(ABORT,'stop step'); END;""")
        try:
            session.apply(path, command(4, turn))
        except sqlite3.IntegrityError as failure:
            assert str(failure) == "stop step"
        else:
            raise AssertionError("partial step")
        assert session.journal(path) == records
        session.inspect(path, 3)
        with session.opened(path) as db:
            db.execute("DROP TRIGGER stop_step")
        for n in range(4, 10):
            if n == 5:
                for refused in ([5, "return", turn, "state"], [5, "return", "another", "b"]):
                    try:
                        session.apply(path, encode(refused))
                    except AssertionError as error:
                        assert str(error) == "ineligible release"
                        session.inspect(path, 4, turn)
                    else:
                        raise AssertionError("ineligible release")
            assert session.apply(path, command(n, turn))
            observed[turn, n] = session.inspect(path, n, turn)
    return observed
