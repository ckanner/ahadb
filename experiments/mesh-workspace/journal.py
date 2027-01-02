"""Canonical test messages. The two independent databases retain the unmodified bytes."""

from dataclasses import dataclass
import hashlib
import json
import sqlite3


def encode(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode()


@dataclass(frozen=True)
class Message:
    task: int
    revision: int
    text: str
    tenant: int = 2

    @property
    def content(self):
        return encode([self.tenant, 20, 200, self.task, self.revision, self.text])

    @property
    def event(self):
        return encode({"message": self.text, "version": self.revision})


MESSAGES = (
    Message(1, 1, "私有初稿"), Message(2, 1, "协作初稿"),
    Message(1, 2, "私有修订"), Message(2, 2, "协作修订"), Message(1, 3, "回切完成"),
)
OTHER = Message(1, 1, "另一工作区", tenant=12)


def root(records):
    """Length-independent ordered commitment over the exact fields of each row."""
    head = bytes(32)
    for n, fields in enumerate(records, 1):
        item = n.to_bytes(4, "big") + b"".join(hashlib.sha256(v).digest() for v in fields)
        head = hashlib.sha256(head + item).digest()
    return head


def replay(path, records):
    """Apply a committed prefix to a new SQLite file and return its own stored pairs."""
    assert not path.exists()
    db = sqlite3.connect(path)
    try:
        db.executescript("""
            CREATE TABLE inbox(task int PRIMARY KEY, revision int, body blob);
            CREATE TABLE seen(n int PRIMARY KEY, request blob, answer blob);
        """)
        for n, (data,) in enumerate(records, 1):
            row = MESSAGES[n - 1]
            assert data == row.content
            with db:
                if row.revision == 1:
                    db.execute("INSERT INTO inbox VALUES(?,1,?)", (row.task, data))
                else:
                    changed = db.execute("""UPDATE inbox SET body=?, revision=revision+1
                        WHERE task=? AND revision=?""", (data, row.task, row.revision - 1))
                    assert changed.rowcount == 1
                stored, = db.execute("SELECT body FROM inbox WHERE task=?", (row.task,)).fetchone()
                db.execute("INSERT INTO seen VALUES(?,?,?)", (n, row.event, stored))
    finally:
        db.close()
    reopened = sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)
    try:
        return list(reopened.execute("SELECT request,answer FROM seen ORDER BY n"))
    finally:
        reopened.close()
