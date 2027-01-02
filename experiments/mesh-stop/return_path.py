"""The test coordinator pins its observations before allowing PG writes to resume."""

from dataclasses import replace
import json

from ahadb_cloud import decode_change
from handoff import (IMPORT, RETURNED, SEALED, SOURCE, contend, freeze, messages,
                     read, step, where)
from journal import Message, encode, replay, root
from observe import CANCELLED
from postgres import raw


def sealed():
    return f"{where(SEALED)} AND high=2 AND content={raw(root(messages(2)))}"


def begin(witness, inventory):
    return f"""UPDATE switch SET holder=12,epoch=3 WHERE {sealed()}
        AND witness={raw(witness)} AND inventory={raw(inventory)} RETURNING 1;"""


def prepare(pg, binary, directory):
    prefix = freeze(pg, binary)
    pg.sql("ALTER TABLE switch ADD COLUMN witness bytea, ADD COLUMN inventory bytea;")
    # The source remains stopped even when its own prefix is complete.
    assert pg.sql(begin(b"", b"")) == ""
    assert read(pg, SEALED, 2) == prefix
    # Both possible successful write prefixes are computed independently of
    # the service outcome. Only the verified export can choose one of them.
    expected = {}
    for n in (4, 5):
        expected[n] = replay(directory / f"reference-{n}", prefix + messages(n)[2:])
    return prefix, expected


def promote(proofs, witness, inventory):
    n = len(proofs)
    return f"""UPDATE switch SET holder=11,epoch=4,expires=now()+interval '1 hour'
        WHERE {where(IMPORT)} AND high={n} AND content={raw(root(messages(n)))}
        AND proofs={n} AND evidence={raw(root(proofs))}
        AND witness={raw(witness)} AND inventory={raw(inventory)} RETURNING 1;"""


def restore(pg, binary, directory, expected, observed, stop, during):
    n = len(observed.rows)
    assert n in expected and stop["cut"] == observed.cut
    assert observed.rows == tuple((data,) for _, data in expected[n])
    events = [decode_change(change).payload for change, _ in observed.pages]
    assert events == [event for event, _ in expected[n]]
    proofs = [observed.terminal[k] for k in range(1, n + 1)]
    witness, inventory = encode(stop), observed.image()
    # This is a trusted, single-coordinator trial. Preserve the exact terminal
    # inventory as well as the cut: the ledger head does not count cancellations.
    assert pg.sql(f"""UPDATE switch SET witness={raw(witness)},inventory={raw(inventory)}
                   WHERE {sealed()} AND witness IS NULL AND inventory IS NULL RETURNING 1;""") == "1"
    altered = encode({**stop, "freeze_id": stop["freeze_id"] + 1})
    assert pg.sql(begin(altered, inventory)) == ""
    assert pg.sql(begin(witness, inventory)) == "1"
    for number, row in enumerate(observed.rows[2:], 3):
        assert pg.sql(step(IMPORT, number, row)) == "1"
    for number, pair in enumerate(proofs, 1):
        assert pg.sql(step(IMPORT, number, pair, proof=True)) == "1"
    read(pg, IMPORT, n, proofs)

    missing = dict(observed.terminal)
    missing.pop(CANCELLED)
    assert pg.sql(promote(proofs, witness, replace(observed, terminal=missing).image())) == ""
    assert pg.sql(promote(proofs, encode({**stop, "index": stop["index"] + 1}), inventory)) == ""
    wrong_root = ("1" if stop["root"][0] == "0" else "0") + stop["root"][1:]
    assert pg.sql(promote(proofs, encode({**stop, "root": wrong_root}), inventory)) == ""
    altered = bytearray(proofs[0][1])
    altered[-1] ^= 1
    damaged = [(proofs[0][0], bytes(altered)), *proofs[1:]]
    assert pg.sql(promote(damaged, witness, inventory)) == ""
    next_row = (Message(1, n - 1, "原库恢复写入").content,)
    release = promote(proofs, witness, inventory)
    assert contend(pg, binary, release, step(IMPORT, n + 1, next_row), during=during) == ""
    assert pg.sql(step(SOURCE, n + 1, next_row)) == ""
    stored = read(pg, RETURNED, n, proofs)
    assert replay(directory / "restored", stored) == expected[n]
    assert pg.sql(step(RETURNED, n + 1, next_row)) == "1"
    result = pg.json("""SELECT json_build_array(holder,epoch,high,encode(content,'hex'),
        encode(witness,'hex'),encode(inventory,'hex'),
        (SELECT encode(body,'hex') FROM timeline WHERE n=high)) FROM switch;""")
    assert result == [*RETURNED, n + 1, root(stored + [next_row]).hex(), witness.hex(),
                      inventory.hex(), next_row[0].hex()]
    assert json.loads(bytes.fromhex(result[4])) == stop
