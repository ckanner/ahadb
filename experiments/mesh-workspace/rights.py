"""Reference for two separate entrances. A project binding is not runtime access."""

import json
from pathlib import Path

HERE = Path(__file__).resolve().parent

# name, tenant, workspace, project, task, caller, ticket, can_bind, history_reader
CASES = [
    ("creator", 2, 20, 200, 1, 3, 0, True, "author"),
    ("origin", 2, 20, 200, 1, 4, 0, False, "author"),
    ("private", 2, 20, 200, 3, 5, 0, False, "none"),
    ("legacy", 2, 20, 200, 1, 5, 0, False, "none"),
    ("team", 2, 20, 200, 2, 5, 0, False, "viewer"),
    ("owner", 2, 20, 200, 1, 6, 0, True, "none"),
    ("roots", 2, 20, 200, 2, 7, 0, True, "viewer"),
    ("derived", 2, 20, 200, 2, 8, 0, False, "none"),
    ("view", 2, 20, 200, 2, 8, 31, False, "viewer"),
    ("view_private", 2, 20, 200, 1, 8, 31, False, "none"),
    ("expiry", 2, 20, 200, 2, 8, 32, False, "none"),
    ("inactive", 2, 20, 200, 2, 8, 33, False, "none"),
    ("no_chats", 2, 20, 200, 2, 8, 34, False, "none"),
    ("excluded", 2, 20, 200, 2, 8, 35, False, "none"),
    ("selected", 2, 20, 200, 2, 8, 37, False, "viewer"),
    ("ticket_scope", 2, 20, 200, 2, 8, 36, False, "none"),
    ("ticket_caller", 2, 20, 200, 2, 5, 31, False, "none"),
    ("personal", 2, 21, 201, 4, 8, 36, False, "viewer"),
    ("personal_direct", 2, 21, 201, 4, 5, 0, False, "none"),
    ("author_no_grant", 2, 21, 201, 4, 3, 0, False, "none"),
    ("root_conflict", 2, 20, 202, 5, 6, 0, False, "none"),
    ("suspended", 2, 22, 203, 6, 6, 0, False, "none"),
    ("retired", 2, 20, 204, 7, 6, 0, False, "none"),
    ("wrong_space", 2, 21, 200, 1, 3, 0, False, "none"),
    ("wrong_project", 2, 20, 200, 4, 3, 0, True, "none"),
    ("other_tenant", 12, 20, 200, 2, 9, 0, True, "viewer"),
    ("no_inherit", 2, 20, 200, 2, 9, 0, False, "none"),
    ("tenant_root", 12, 20, 200, 2, 7, 0, False, "none"),
    ("ticket_tenant", 12, 20, 200, 2, 8, 31, False, "none"),
    ("tenant_creator", 12, 20, 200, 1, 3, 0, True, "author"),
]


def decide(db, t, w, p, task, caller, ticket):
    """Independent SQLite fact reads. No access to the PG result or literal outcome."""
    space = db.execute("SELECT team FROM spaces WHERE t=? AND w=? AND live=1", (t, w)).fetchone()
    scope = db.execute("SELECT w FROM projects WHERE t=? AND p=? AND live=1", (t, p)).fetchone()
    roots = dict(db.execute("SELECT r,w FROM roots WHERE t=? AND p=?", (t, p)))
    if not space or scope != (w,) or set(roots.values()) - {w}:
        return False, "none"
    resources = {("space", w), ("project", p)} | {("root", r) for r in roots}
    granted = {right for kind, key, right in db.execute("""
        SELECT kind,resource,permission FROM members
        WHERE t=? AND w=? AND u=? AND active=1 AND derived=0""", (t, w, caller))
        if (kind, key) in resources}
    if db.execute("SELECT 1 FROM owners WHERE t=? AND w=? AND u=?", (t, w, caller)).fetchone():
        granted.add("write")
    bind = "write" in granted
    row = db.execute("SELECT creator,origin,audience FROM chats WHERE t=? AND w=? AND p=? AND task=?",
                     (t, w, p, task)).fetchone()
    if ticket:
        permits = db.execute("""SELECT selected FROM tickets WHERE t=? AND k=? AND p=? AND u=?
                                AND live=1 AND chats=1 AND expires>100""", (t, ticket, p, caller))
        allowed = permits.fetchone() in ((0,), (task,))
    else:
        allowed = bool(granted & {"write", "read"})
    if not row or not allowed:
        return bind, "none"
    if caller in row[:2]:
        return bind, "author"
    visible = row[2] == "organization" or (ticket and space == (0,))
    return bind, "viewer" if visible else "none"


def compare(pg, db, expected):
    result = pg.sql((HERE / "permissions.sql").read_text())
    rows = [json.loads(line) for line in result.splitlines()]
    assert len(rows) == len(expected)
    found = {name: (binding, role) for name, binding, role in rows}
    local = {name: decide(db, *args[:-2]) for name, *args in CASES}
    for key, value in expected.items():
        assert found[key] == value == local[key], (key, found[key], value, local[key])


def install(pg, db):
    facts = (HERE / "facts.sql").read_text()
    db.executescript(facts)
    # Every value is a fixed synthetic literal supplied by this script.
    values = ",".join(str(tuple(row[:-2])) for row in CASES)
    pg.sql(facts + "INSERT INTO probes VALUES " + values + ";")
    expected = {name: (bind, role) for name, *_, bind, role in CASES}
    compare(pg, db, expected)
    return expected


def revoke(pg, db, baseline):
    updates = """
        UPDATE members SET active=0 WHERE t=2 AND u IN (3,5);
        UPDATE members SET active=0 WHERE kind='root' AND resource=2;
        UPDATE tickets SET u=10 WHERE t=2 AND k=31;
    """
    expected = dict(baseline)
    expected.update(creator=(False, "none"), team=(False, "none"), roots=(False, "viewer"),
                    view=(False, "none"), wrong_project=(False, "none"))
    pg.sql("BEGIN;" + updates + "COMMIT;")
    db.executescript("BEGIN;" + updates + "COMMIT;")
    compare(pg, db, expected)
    return expected
