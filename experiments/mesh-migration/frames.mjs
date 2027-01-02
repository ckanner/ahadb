// Test-only committed after-images for the exact columns in fixture.mjs.
// This deliberately makes no production CDC, durability or routing claims.
import assert from 'node:assert/strict';
import {
  begin,
  columns,
  decode,
  digest,
  image,
  insert,
  progress,
  readFrame,
  rollbackOnFailure,
  snapshot,
  tables,
} from './fixture.mjs';
import { verifyLedger } from './oracle.mjs';

export async function status(db) {
  const rows = await db.all('SELECT phase,epoch,ticket FROM gate WHERE singleton=1');
  assert.equal(rows.length, 1);
  return rows[0];
}

export async function onlyWriter(pg, turso, expected) {
  const writers = [];
  for (const db of [pg, turso]) {
    const { phase, epoch } = await status(db);
    if (phase === 'writer') writers.push([db.engine, epoch]);
  }
  assert.deepEqual(writers, expected === null ? [] : [expected], 'single writer');
}

function changed(data, cut) {
  return Object.fromEntries(tables.map((name) => [name, data[name].filter((row) => row.at(-1) === cut)]));
}

async function store(db, frame) {
  const { cut, parent, root, body } = frame;
  const rows = await db.all(
    'UPDATE progress SET cut=?,root=? WHERE singleton=1 AND cut=? AND root=? RETURNING cut',
    cut,
    root,
    cut - 1,
    parent,
  );
  assert.deepEqual(rows, [{ cut }], 'lost progress CAS');
  assert.deepEqual(
    await db.all(
      'INSERT INTO changes VALUES (?,?,?,?) RETURNING cut',
      cut,
      parent,
      root,
      JSON.stringify(body),
    ),
    [{ cut }],
  );
}

// Invoke inside the same transaction as the fixture's business writes.
export async function publish(db, cut) {
  const prior = await progress(db);
  assert.equal(prior.cut + 1, cut);
  const data = await image(db);
  const frame = { cut, parent: prior.root, root: digest(cut, data), body: changed(data, cut) };
  assert.ok(Object.values(frame.body).some((rows) => rows.length !== 0));
  await store(db, frame);
  return frame;
}

function validate(frame, anchor) {
  assert.deepEqual(Object.keys(frame).sort(), ['body', 'cut', 'parent', 'root'], 'unexpected fields');
  assert.ok(Number.isSafeInteger(frame.cut) && frame.cut > 0, 'invalid cut');
  assert.equal(frame.cut, anchor.cut, 'wrong trusted cut');
  assert.equal(frame.root, anchor.root, 'wrong trusted digest');
  assert.deepEqual(Object.keys(frame.body), tables, 'unexpected tables');
  for (const table of tables) {
    const keys = new Set();
    assert.ok(Array.isArray(frame.body[table]), 'expected row list');
    for (const row of frame.body[table]) {
      assert.ok(Array.isArray(row), 'expected row');
      assert.equal(row.length, columns(table).length, 'column count');
      assert.equal(typeof row[0], 'string');
      assert.ok(!keys.has(row[0]), 'repeated primary key');
      keys.add(row[0]);
      assert.equal(row[1], 'alpha', 'foreign workspace');
      assert.equal(row.at(-1), frame.cut, 'wrong row revision');
    }
  }
}

async function update(db, table, row) {
  const keys = columns(table);
  const [old] = await db.all('SELECT workspace,rev FROM ' + table + ' WHERE id=?', row[0]);
  if (!old) return insert(db, table, ...row);
  assert.equal(old.workspace, 'alpha', 'primary key owned by another workspace');
  assert.ok(old.rev < row.at(-1), 'stale replacement');
  const fields = keys.slice(2);
  const setters = fields.map((k) => k + '=?').join(',');
  const values = fields.map((k, i) => decode(k, row[i + 2], db.engine));
  const sql =
    'UPDATE ' + table + ' SET ' + setters + " WHERE id=? AND workspace='alpha' AND rev=? RETURNING id";
  assert.deepEqual(await db.all(sql, ...values, row[0], old.rev), [{ id: row[0] }]);
}

export async function replay(db, frame, anchor, failpoint = () => {}) {
  validate(frame, anchor);
  await begin(db);
  let committed = false;
  try {
    const gate = await status(db);
    assert.deepEqual(
      gate,
      {
        phase: db.engine === 'pg' ? 'frozen' : 'shadow',
        epoch: 1,
        ticket: 'forward',
      },
      'cannot replay into a business writer',
    );
    await failpoint('before-gate');
    // A snapshot read alone cannot fence a late replay. Whichever side
    // changes the shared gate first orders promotion against the copy.
    const held = await db.all(
      'UPDATE gate SET copies=copies+1 WHERE singleton=1 AND phase=? AND epoch=? AND ticket=? RETURNING epoch',
      gate.phase,
      gate.epoch,
      gate.ticket,
    );
    assert.deepEqual(held, [{ epoch: 1 }], 'lost replay gate');
    const current = await snapshot(db);
    if (frame.cut === current.cut) {
      assert.equal(frame.root, current.root);
      assert.deepEqual(frame, await readFrame(db, frame.cut), 'duplicate frame differs');
      await db.exec('ROLLBACK');
      return 'duplicate';
    }
    assert.equal(frame.cut, current.cut + 1, 'gap or regression');
    assert.equal(frame.parent, current.root, 'wrong predecessor');
    for (const table of tables) {
      for (const row of frame.body[table]) await update(db, table, row);
    }
    failpoint('after-data');
    const data = await image(db);
    assert.equal(digest(frame.cut, data), anchor.root, 'after-image root differs');
    assert.deepEqual(changed(data, frame.cut), frame.body, 'noncanonical changes');
    await store(db, frame);
    failpoint('before-commit');
    await db.exec('COMMIT');
    committed = true;
    failpoint('after-commit');
    return 'applied';
  } catch (error) {
    if (!committed) await rollbackOnFailure(db, error);
    throw error;
  }
}

// A close command is committed separately from admitting the next writer.
// These steps exercise ordered handoff with a real no-writer interval.
export async function closeGate(db, epoch) {
  const ticket = epoch === 1 ? 'forward' : 'reverse';
  const rows = await db.all(
    "UPDATE gate SET phase='draining' WHERE singleton=1 AND phase='writer' AND epoch=? AND ticket=? RETURNING epoch",
    epoch,
    ticket,
  );
  assert.deepEqual(rows, [{ epoch }], 'stale close');
}

async function drained(db) {
  const [row] = await db.all(`SELECT
    (SELECT COUNT(*) FROM task WHERE workspace='alpha' AND
      (status NOT IN ('runnable','done') OR lease_owner IS NOT NULL OR lease_until IS NOT NULL)) AS active,
    (SELECT COUNT(*) FROM slot WHERE workspace='alpha' AND holder IS NOT NULL) AS held,
    (SELECT COUNT(*) FROM outbox o WHERE o.workspace='alpha' AND
      (o.delivery<>'sent' OR NOT EXISTS (SELECT 1 FROM consumed c WHERE
        c.event_id=o.event_id AND c.workspace=o.workspace AND c.consumer='sink'))) AS pending`);
  assert.deepEqual(Object.values(row).map(Number), [0, 0, 0], 'undrained work');
}

export async function freeze(db, epoch) {
  const ticket = epoch === 1 ? 'forward' : 'reverse';
  await begin(db);
  try {
    const rows = await db.all(
      `UPDATE gate SET phase='frozen' WHERE singleton=1
      AND phase='draining' AND epoch=? AND ticket=? RETURNING epoch`,
      epoch,
      ticket,
    );
    assert.deepEqual(rows, [{ epoch }], 'not draining');
    await drained(db);
    await snapshot(db);
    await db.exec('COMMIT');
  } catch (error) {
    await rollbackOnFailure(db, error);
    throw error;
  }
}

export async function switchWriter(from, to, epoch, receipt, witnesses) {
  assert.notEqual(from.engine, to.engine);
  assert.ok(epoch === 1 || epoch === 2);
  const activeTicket = epoch === 1 ? 'forward' : 'reverse';
  assert.deepEqual(
    await status(from),
    { phase: 'frozen', epoch, ticket: activeTicket },
    'source is not fenced',
  );
  const left = await snapshot(from);
  assert.deepEqual({ cut: left.cut, root: left.root }, receipt, 'unverified source');
  await drained(from);
  await verifyLedger(from, left, witnesses);
  await begin(to);
  try {
    // Acquire the same row as a copier before reading target data.
    // The new role stays private until every check below passes.
    const phase = epoch === 1 ? 'shadow' : 'frozen';
    const ticket = epoch === 1 ? 'reverse' : 'returned';
    const rows = await to.all(
      "UPDATE gate SET phase='writer',epoch=?,ticket=? WHERE singleton=1 AND phase=? AND epoch=1 AND ticket='forward' RETURNING epoch",
      epoch + 1,
      ticket,
      phase,
    );
    assert.deepEqual(rows, [{ epoch: epoch + 1 }], 'lost target gate');
    const right = await snapshot(to);
    assert.equal(right.cut, left.cut, 'shadow is behind');
    assert.equal(right.root, left.root, 'shadow differs');
    assert.deepEqual(right.data, left.data);
    await drained(to);
    await verifyLedger(to, right, witnesses);
    for (let cut = 1; cut <= left.cut; cut++) {
      assert.deepEqual(await readFrame(from, cut), await readFrame(to, cut), 'different committed history');
    }
    await to.exec('COMMIT');
  } catch (error) {
    await rollbackOnFailure(to, error);
    throw error;
  }
}

export const anchor = ({ cut, root }) => ({ cut, root });
