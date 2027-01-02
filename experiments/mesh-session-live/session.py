"""SQLite session observations for the bounded synthetic operations."""

from contextlib import contextmanager
import json
import sqlite3

from scenario import PENDING, encode, expected


@contextmanager
def opened(path, *, create=False):
    if create:
        path.touch(mode=0o600, exist_ok=False)
    db = sqlite3.connect(path.resolve(strict=True).as_uri() + "?mode=rw", timeout=3, uri=True)
    try:
        db.execute("PRAGMA synchronous=FULL")
        with db:
            yield db
    finally:
        db.close()


def install(path):
    with opened(path, create=True) as db:
        assert db.execute("PRAGMA journal_mode=WAL").fetchone() == ("wal",)
        db.executescript("""
            CREATE TABLE inbox (
              id TEXT PRIMARY KEY, thread TEXT NOT NULL, kind TEXT NOT NULL,
              pos INTEGER NOT NULL, created INTEGER NOT NULL, body TEXT NOT NULL, version INTEGER NOT NULL
            ) STRICT;
            CREATE INDEX pending_order ON inbox(thread,pos,created,id)
              WHERE kind <> 'text' AND json_extract(CASE WHEN kind <> 'text' THEN body END,'$.taken') IS NULL;
            CREATE TABLE journal (
              seq INTEGER PRIMARY KEY AUTOINCREMENT, operation BLOB NOT NULL, shipped INTEGER NOT NULL
            ) STRICT;
        """)


def add(db, row, turn=None):
    key, thread, kind, pos, created, bound, user, text = row
    body = text if kind == "text" else encode(
        dict(bound=bound, user=user, text=text, taken=turn, returned=None)).decode()
    return db.execute("INSERT INTO inbox VALUES (?,?,?,?,?,?,1) ON CONFLICT(id) DO NOTHING",
                      (key, thread, kind, pos, created, body)).rowcount


def apply(path, operation):
    n, verb, *args = json.loads(operation)
    with opened(path) as db:
        db.execute("BEGIN IMMEDIATE")
        if verb == "post":
            added = sum(add(db, row) for row in args[0])
            if added == 0:
                return False
            assert added == len(args[0])
        elif verb == "return":
            turn, key = args
            changed = db.execute("""UPDATE inbox SET version=version+1,
                body=json_set(body,'$.taken',NULL,'$.returned',?)
                WHERE id=? AND kind IN ('direct','notice','context')
                  AND json_extract(CASE WHEN kind <> 'text' THEN body END,'$.taken')=?""",
                                 (turn, key, turn)).rowcount
            assert changed == 1, "ineligible release"
        else:
            assert verb in ("step", "user-start")
            turn = args[0]
            # Main thread: a step cannot take another turn's record or one reserved
            # for a new user turn. New starts in this fixture are always user turns.
            changed = db.execute("""UPDATE inbox SET version=version+1,
                  body=json_set(body,'$.taken',?)
                WHERE thread='main' AND kind IN ('direct','notice','context')
                  AND json_extract(CASE WHEN kind <> 'text' THEN body END,'$.taken') IS NULL
                  AND (? OR (NOT json_extract(CASE WHEN kind <> 'text' THEN body END,'$.user')
                     AND coalesce(json_extract(CASE WHEN kind <> 'text' THEN body END,'$.bound'),?)=?))""",
                                 (turn, verb == "user-start", turn, turn)).rowcount
            assert changed == (2 if verb == "step" else 6)
            if verb == "step":
                assert add(db, args[1], turn) == 1
        seq = db.execute("INSERT INTO journal(operation,shipped) VALUES (?,0) RETURNING seq",
                         (operation,)).fetchone()[0]
        assert seq == n
    return True


def inspect(path, n, winner=None):
    with opened(path) as db:
        assert db.execute("PRAGMA quick_check").fetchall() == [("ok",)]
        rows = []
        for key, thread, kind, pos, created, value, revision in db.execute("SELECT * FROM inbox ORDER BY id"):
            record = (dict(bound=None, user=False, text=value, taken=None, returned=None)
                      if kind == "text" else json.loads(value))
            rows.append([key, thread, kind, pos, created, record["bound"], record["user"],
                         record["text"], revision, record["taken"], record["returned"]])
        assert encode(rows) == expected(n, winner), n
        # Also force a table scan: the index alone could mask a missing tie-break.
        db.execute("PRAGMA reverse_unordered_selects=ON")
        for thread, pending in (("main", PENDING[n]), ("child", ("side",))):
            for plan in ("INDEXED BY pending_order", "NOT INDEXED"):
                got = db.execute(f"""SELECT id FROM inbox {plan} WHERE thread=? AND kind <> 'text'
                    AND json_extract(CASE WHEN kind <> 'text' THEN body END,'$.taken') IS NULL
                    ORDER BY pos,created,id""", (thread,))
                assert tuple(key for key, in got) == pending, (n, thread, plan)
        return encode(rows)


def journal(path, *, unshipped=False):
    with opened(path) as db:
        return db.execute("SELECT seq,operation FROM journal WHERE shipped=0 OR ? ORDER BY seq",
                          (not unshipped,)).fetchall()


def mark(path, through):
    with opened(path) as db:
        db.execute("UPDATE journal SET shipped=1 WHERE seq<=?", (through,))
    assert not journal(path, unshipped=True)


def rebuild(path, records):
    install(path)
    for seq, op in records:
        assert seq == json.loads(op)[0] and apply(path, op)
    assert journal(path) == records
    mark(path, len(records))
