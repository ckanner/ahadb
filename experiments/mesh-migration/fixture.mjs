// Fixed synthetic inputs only. There is no connection-string or schema option.
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { open, rows } from '@ahadb/mesh-acceptance/fixture.mjs';

export const width = 1536;
export const spec = Object.freeze({
  session: 'id workspace project fence policy rev',
  membership: 'id workspace project actor capability enabled rev',
  task: 'id workspace session_id status attempt lease_owner lease_until visible_at serial_key pool rev',
  slot: 'id workspace pool holder rev',
  message: 'id workspace session_id role message_type position created_at metadata content rev',
  evt: 'id workspace session_id operation_id seq published_cut member_no ordinal payload rev',
  consumed: 'id workspace event_id consumer rev',
  receipt: 'id workspace operation_id step_id actor request result amount rev',
  outbox: 'id workspace event_id dedupe delivery attempts rev',
  memory: 'id workspace model status embedding rev',
});
export const tables = Object.keys(spec);
const constraints = {
  membership: ', UNIQUE(workspace,project,actor)',
  slot: ', UNIQUE(workspace,pool)',
  evt: ', UNIQUE(workspace,operation_id,seq), UNIQUE(workspace,published_cut,member_no,ordinal)',
  consumed: ', UNIQUE(workspace,event_id,consumer)',
  receipt: ', UNIQUE(workspace,operation_id,step_id)',
  outbox: ', UNIQUE(workspace,event_id), UNIQUE(workspace,dedupe)',
};
const numbers = new Set(
  'rev fence policy enabled attempt lease_until visible_at position created_at seq published_cut member_no ordinal amount attempts'.split(
    ' ',
  ),
);
const nullable = new Set(['lease_owner', 'lease_until', 'holder']);
const json = new Set(['metadata', 'payload']);

export function pg(client) {
  return {
    engine: 'pg',
    exec: (sql) => client.query(sql),
    async all(sql, ...params) {
      let i = 0;
      const query = sql.replaceAll('?', () => '$' + ++i);
      assert.equal(i, params.length);
      return (await client.query(query, params)).rows;
    },
  };
}

export async function turso(path) {
  const db = await open('turso', path);
  return {
    engine: 'turso',
    exec: (sql) => db.exec(sql),
    all: (sql, ...params) => rows(db, sql, ...params),
    close: () => db.close(),
  };
}

export function begin(db) {
  return db.exec(db.engine === 'pg' ? 'BEGIN' : 'BEGIN CONCURRENT');
}

// Turso 0.8.4 has already aborted BEGIN CONCURRENT on this exact error.
// A second ROLLBACK would hide the original conflict as "no transaction".
export async function rollbackOnFailure(db, error) {
  if (
    db.engine === 'turso' &&
    error.code === 'GenericFailure' &&
    error.message === 'step failed: Write-write conflict'
  )
    return;
  await db.exec('ROLLBACK');
}

export function columns(table) {
  assert.ok(Object.hasOwn(spec, table));
  return spec[table].split(' ');
}

export function digest(cut, image) {
  return createHash('sha256')
    .update(JSON.stringify(['fixture-v1', 'alpha', cut, image]))
    .digest('hex');
}

export async function initialize(db) {
  const postgres = db.engine === 'pg';
  for (const table of tables) {
    const fields = columns(table).map((name) => {
      let type = numbers.has(name) ? 'INTEGER' : 'TEXT';
      if (name === 'result') type = postgres ? 'BYTEA' : 'BLOB';
      if (name === 'embedding') type = postgres ? 'REAL[]' : 'BLOB';
      if (json.has(name) && postgres) type = 'JSONB';
      return (
        name + ' ' + type + (nullable.has(name) ? '' : ' NOT NULL') + (name === 'id' ? ' PRIMARY KEY' : '')
      );
    });
    await db.exec('CREATE TABLE ' + table + ' (' + fields.join(',') + (constraints[table] ?? '') + ')');
  }
  await db.exec("CREATE UNIQUE INDEX running_serial ON task(workspace,serial_key) WHERE status='running'");
  await db.exec('CREATE INDEX thread_position ON message(session_id,position,created_at,id)');
  await db.exec(
    'CREATE TABLE gate (singleton INTEGER PRIMARY KEY, phase TEXT NOT NULL, epoch INTEGER NOT NULL, ticket TEXT NOT NULL, admitted INTEGER NOT NULL, copies INTEGER NOT NULL)',
  );
  await db.exec(
    'CREATE TABLE progress (singleton INTEGER PRIMARY KEY, cut INTEGER NOT NULL, root TEXT NOT NULL)',
  );
  await db.exec(
    'CREATE TABLE changes (cut INTEGER PRIMARY KEY, parent TEXT NOT NULL, root TEXT NOT NULL, body TEXT NOT NULL)',
  );
  const empty = Object.fromEntries(tables.map((t) => [t, []]));
  await db.all('INSERT INTO progress VALUES (1,0,?)', digest(0, empty));
  await db.all("INSERT INTO gate VALUES (1,?,1,'forward',0,0)", postgres ? 'writer' : 'shadow');
}

export function canonicalJSON(value) {
  if (Array.isArray(value)) return value.map(canonicalJSON);
  if (value !== null && typeof value === 'object') {
    return Object.fromEntries(
      Object.keys(value)
        .sort()
        .map((k) => [k, canonicalJSON(value[k])]),
    );
  }
  return value;
}

function vector(values) {
  assert.equal(values.length, width, 'dimension mismatch');
  const bytes = Buffer.alloc(width * 4);
  let nonzero = false;
  for (const [i, v] of values.entries()) {
    assert.ok(Number.isFinite(v) && Number.isFinite(Math.fround(v)), 'nonfinite component');
    bytes.writeFloatLE(v, i * 4);
    nonzero ||= Math.fround(v) !== 0;
  }
  assert.ok(nonzero, 'zero magnitude');
  return bytes;
}

export function sparse(x, y) {
  return vector([x, y, ...Array(width - 2).fill(0)]).toString('hex');
}

// Preserve raw receipt bytes and little-endian IEEE binary32 vectors. JSON
// value equality is structural. Message content remains exact text.
function normalized(db, field, value) {
  if (json.has(field)) {
    const data = db.engine === 'pg' ? value : JSON.parse(value);
    assert.ok(data !== null && typeof data === 'object' && !Array.isArray(data));
    return canonicalJSON(data);
  }
  if (field === 'embedding' && db.engine === 'pg') return vector(value).toString('hex');
  if (field === 'result' || field === 'embedding') {
    assert.ok(Buffer.isBuffer(value), 'expected binary value');
    const hex = value.toString('hex');
    decode(field, hex, db.engine);
    return hex;
  }
  if (value === null) assert.ok(nullable.has(field));
  else if (numbers.has(field)) assert.ok(Number.isSafeInteger(value));
  else assert.equal(typeof value, 'string');
  return value;
}

export function decode(field, value, engine) {
  if (json.has(field)) return JSON.stringify(value);
  if (field !== 'result' && field !== 'embedding') return value;
  assert.ok(typeof value === 'string' && /^(?:[0-9a-f]{2})+$/.test(value), 'noncanonical hex');
  const bytes = Buffer.from(value, 'hex');
  if (field === 'result') return bytes;
  assert.equal(bytes.length, width * 4, 'dimension mismatch');
  const values = Array.from({ length: width }, (_, i) => bytes.readFloatLE(i * 4));
  assert.deepEqual(vector(values), bytes);
  return engine === 'pg' ? values : bytes;
}

export async function image(db) {
  const snapshot = {};
  for (const table of tables) {
    // Do not filter the single-workspace target. An extra row there is an error.
    const filter = db.engine === 'pg' ? " WHERE workspace='alpha'" : '';
    const data = await db.all('SELECT * FROM ' + table + filter + ' ORDER BY id');
    const keys = columns(table);
    snapshot[table] = data.map((row) => {
      assert.deepEqual(Object.keys(row), keys);
      return keys.map((k) => normalized(db, k, row[k]));
    });
  }
  return snapshot;
}

export async function progress(db) {
  const rows = await db.all('SELECT cut,root FROM progress WHERE singleton=1');
  assert.equal(rows.length, 1);
  return rows[0];
}

export async function snapshot(db) {
  const tip = await progress(db);
  const data = await image(db);
  assert.equal(digest(tip.cut, data), tip.root, 'snapshot differs from committed root');
  return { ...tip, data };
}

export async function readFrame(db, cut) {
  const rows = await db.all('SELECT cut,parent,root,body FROM changes WHERE cut=?', cut);
  assert.equal(rows.length, 1, 'missing committed frame');
  return { ...rows[0], body: JSON.parse(rows[0].body) };
}

export async function insert(db, table, ...values) {
  const keys = columns(table);
  assert.equal(keys.length, values.length);
  const params = values.map((v, i) => decode(keys[i], v, db.engine));
  const sql = 'INSERT INTO ' + table + ' VALUES (' + keys.map(() => '?') + ') RETURNING id';
  assert.deepEqual(await db.all(sql, ...params), [{ id: values[0] }]);
}

export const metadata = Object.freeze({ threadId: 'thread-A', opaque: '9007199254740993' });
export const text = (turn) =>
  JSON.stringify({ metadata: { mesh: { origin: 'agent-message', consumedByTurnId: turn } } });

export async function seed(db) {
  assert.equal(db.engine, 'pg');
  await insert(db, 'session', 's', 'alpha', 'p', 11, 1, 1);
  await insert(db, 'membership', 'a', 'alpha', 'p', 'alice', 'write', 1, 1);
  await insert(db, 'membership', 'b', 'alpha', 'p', 'bob', 'write', 1, 1);
  await insert(db, 'membership', 'r', 'alpha', 'p', 'reader', 'read', 1, 1);
  for (const n of [1, 2, 3, 4]) {
    await insert(
      db,
      'task',
      't' + n,
      'alpha',
      's',
      'runnable',
      0,
      null,
      null,
      n === 4 ? 999 : n,
      'serial-' + n,
      'render',
      1,
    );
  }
  await insert(db, 'slot', 'cap', 'alpha', 'render', null, 1);
  await insert(db, 'message', 'm0', 'alpha', 's', 'assistant', 'text', 5, 8, metadata, '收到 {plain', 1);
  await insert(db, 'message', 'm1', 'alpha', 's', 'user', 'record', 5, 8, metadata, text(), 1);
  await insert(db, 'memory', 'v0', 'alpha', 'm', 'active', sparse(1, 1), 1);
  await insert(db, 'memory', 'v1', 'alpha', 'm', 'active', sparse(1, 0), 1);
  const marker = vector([1, -0.25, ...Array(width - 3).fill(0), 0.1]).toString('hex');
  await insert(db, 'memory', 'v2', 'alpha', 'other', 'active', marker, 1);
  // Foreign rows are not in the migration domain and must survive reverse replay.
  await insert(db, 'membership', 'other', 'beta', 'p', 'bob', 'write', 1, 1);
  await insert(db, 'membership', 'outsider', 'beta', 'p', 'outsider', 'write', 1, 1);
  await insert(db, 'memory', 'decoy', 'beta', 'm', 'active', sparse(1, 0), 1);
}
