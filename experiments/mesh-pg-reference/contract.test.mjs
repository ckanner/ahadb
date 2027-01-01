import assert from 'node:assert/strict';
import { on } from 'node:events';
import { readFileSync } from 'node:fs';
import { after, before, test } from 'node:test';
import { cluster } from './cluster.mjs';
import { compareTurso } from './compare.mjs';
import { blocked, candidate, claim, expected, first, gate, inspect, publish, rows, second, stage } from './fixture.mjs';

const schema = readFileSync(new URL('schema.sql', import.meta.url), 'utf8');
let server;
let sequence = 0;
before(async () => { server = await cluster(); });
after(() => server?.close());

async function connections(t) {
  const clients = await Promise.all([0, 1, 2].map(() => server.connect(t)));
  assert.equal(new Set(clients.map(db => db.processID)).size, 3);
  const name = 'fixture_' + ++sequence;
  await clients[0].query('CREATE SCHEMA ' + name);
  await Promise.all(clients.map(db => db.query('SET search_path TO ' + name)));
  await clients[0].query(schema);
  assert.deepEqual(await inspect(clients[2]), expected());
  return clients;
}

async function selectPair(a, b, begin = 'BEGIN') {
  await Promise.all([a.query(begin), b.query(begin)]);
  await Promise.all([gate(a), gate(b)]);
  assert.deepEqual(await candidate(a), [[1]]);
  assert.deepEqual(await candidate(b), [[2]]);
}

for (const reverse of [false, true]) {
  test('disjoint SKIP LOCKED, first commit by ' + (reverse ? 'bob' : 'alice'), async t => {
    const [a, b, reader] = await connections(t);
    await selectPair(a, b);
    assert.deepEqual(await candidate(reader), []); // The unlocked third task is not yet due.
    const [x, y] = reverse ? [2, 1] : [1, 2];
    await Promise.all([stage(a, first, x), stage(b, second, y)]);
    assert.deepEqual(await inspect(a), expected(x));
    assert.deepEqual(await inspect(b), expected(null, y));
    const empty = await inspect(reader);
    assert.deepEqual(empty, expected());
    const [early, late] = reverse ? [b, a] : [a, b];
    await early.query('COMMIT');
    const partial = await inspect(reader);
    assert.deepEqual(partial, reverse ? expected(null, 1) : expected(1));
    // PG READ COMMITTED refreshes the snapshot between statements.
    assert.deepEqual(await inspect(late), expected(x, y));
    await late.query('COMMIT');
    const complete = await inspect(reader);
    assert.deepEqual(complete, expected(x, y));
    if (process.env.MESH_ACCEPTANCE_DIR !== undefined) {
      await compareTurso(t, server.root, reverse, [empty, partial, complete]);
    }
  });
}

test('one task, no candidate while locked, rollback releases it', async t => {
  const [a, b, reader] = await connections(t);
  await a.query('BEGIN');
  await b.query('BEGIN');
  assert.deepEqual(await candidate(a), [[1]]);
  await stage(a, first, 1);
  assert.deepEqual(await candidate(b, [2]), []);
  assert.deepEqual(await inspect(reader), expected());
  await a.query('ROLLBACK');
  assert.deepEqual(await candidate(b, [2]), [[1]]);
  await stage(b, { ...first, owner: 'bob' }, 1);
  await b.query('COMMIT');
  assert.deepEqual(await candidate(a, [2]), []);
  const winner = expected(1);
  winner.task[0][4] = 'bob';
  winner.journal[0][2] = 'bob';
  assert.deepEqual(await inspect(reader), winner);
});

const advisory = 'SELECT pg_advisory_xact_lock(0x6d657368, hashtext($1))';
async function count(db, column, id) {
  return rows(db, `SELECT count(*)::int FROM task WHERE ${column}='team'
    AND status='running' AND lease_until>now() AND operation_id<>$1`, [id]);
}

for (const mode of ['serialize', 'concurrency', 'repeatable-read counterexample']) {
  test(mode + ' key with two open transactions', async t => {
    const [a, b, reader] = await connections(t);
    const serial = mode === 'serialize';
    const stale = mode === 'repeatable-read counterexample';
    const column = serial ? 'serialize_key' : 'concurrency_key';
    await reader.query(`UPDATE task SET ${column}='team', concurrency_max=1`);
    await selectPair(a, b, stale ? 'BEGIN ISOLATION LEVEL REPEATABLE READ' : 'BEGIN');
    const [[name, max]] = await rows(a, `SELECT ${column},concurrency_max FROM task WHERE operation_id=1`);
    assert.deepEqual(await rows(b, `SELECT ${column},concurrency_max FROM task WHERE operation_id=2`), [[name, max]]);
    assert.deepEqual([name, max], ['team', 1]);
    const key = (serial ? 'ser:' : 'con:') + name;
    await a.query(advisory, [key]);
    assert.deepEqual(await rows(reader, `SELECT pg_try_advisory_xact_lock(0x6d657368, hashtext('ser:team')),
      pg_try_advisory_xact_lock(0x6d657368, hashtext('con:team'))`), [[!serial, serial]]);
    assert.deepEqual(await count(a, column, 1), [[0]]);
    await claim(a, first);
    const resume = await blocked(reader, b, a, 'advisory', () => b.query(advisory, [key]));
    await a.query('COMMIT');
    await resume();
    const [[occupied]] = await count(b, column, 2);
    assert.equal(occupied, stale ? 0 : 1);
    assert.equal(occupied >= max, !stale);
    if (occupied < max) {
      await claim(b, second);
    } else {
      assert.deepEqual(await candidate(b, [2]), []);
    }
    await b.query('COMMIT');
    assert.deepEqual(await rows(reader, "SELECT operation_id,lease_owner FROM task WHERE status='running' ORDER BY 1"),
      stale ? [[1, 'alice'], [2, 'bob']] : [[1, 'alice']]);
    if (serial) {
      await b.query('BEGIN');
      await assert.rejects(claim(b, second), { code: '23505', constraint: 'mesh_op_serialize_uniq' });
      await b.query('ROLLBACK');
    }
  });
}

test('capacity two admits exactly two of three eligible candidates', async t => {
  const clients = await connections(t);
  await clients[0].query("UPDATE task SET visible_at=now(),concurrency_key='team',concurrency_max=2");
  for (const [i, db] of clients.entries()) {
    await db.query('BEGIN');
    assert.deepEqual(await candidate(db), [[i + 1]]);
    const [[key, max]] = await rows(db, 'SELECT concurrency_key,concurrency_max FROM task WHERE operation_id=$1', [i + 1]);
    await db.query(advisory, ['con:' + key]);
    const [[n]] = await count(db, 'concurrency_key', i + 1);
    assert.deepEqual([n, max], [i, 2]);
    if (n < max) await claim(db, [first, second][i]);
    else assert.deepEqual(await candidate(db, [3]), []);
    await db.query('COMMIT');
  }
  assert.deepEqual(await rows(clients[0], 'SELECT operation_id,attempt,lease_owner FROM task ORDER BY 1'),
    [[1,1,'alice'], [2,1,'bob'], [3,0,null]]);
});

test('gate closure waits for prior claim, next guard sees closed despite due work', async t => {
  const [a, admin, reader] = await connections(t);
  await a.query('BEGIN');
  await gate(a);
  const finish = await blocked(reader, admin, a, 'transactionid',
    () => rows(admin, "UPDATE gate SET gate_state='closed' WHERE gate_key='chat' RETURNING gate_state"));
  assert.deepEqual(await candidate(a), [[1]]);
  await stage(a, first, 1);
  assert.deepEqual(await inspect(reader), expected());
  await a.query('COMMIT');
  assert.deepEqual(await finish(), [['closed']]);
  await a.query('BEGIN');
  await gate(a, 'closed');
  await a.query('COMMIT');
  assert.deepEqual(await candidate(reader), [[2]]); // Work remains due despite the application gate.
  assert.deepEqual(await inspect(reader), expected(1));
});

test('claim fence requires the current owner, live lease and exact attempt', async t => {
  const [worker, admin] = await connections(t);
  await claim(worker, first);
  const fence = (owner, attempt) => rows(worker, `SELECT 1 FROM task
    WHERE operation_id=1 AND status='running' AND lease_owner=$1 AND attempt=$2
      AND lease_until>now() FOR UPDATE`, [owner, attempt]);
  assert.deepEqual(await fence('alice', 1), [[1]]);
  assert.deepEqual(await fence('bob', 1), []);
  assert.deepEqual(await fence('alice', 2), []);
  await admin.query("UPDATE task SET lease_owner='bob',attempt=2 WHERE operation_id=1");
  assert.deepEqual(await fence('alice', 1), []);
  assert.deepEqual(await fence('bob', 1), []);
  assert.deepEqual(await fence('bob', 2), [[1]]);
  await admin.query("UPDATE task SET lease_until=now() - interval '1 second' WHERE operation_id=1");
  assert.deepEqual(await fence('bob', 2), []);
});

// The marker is a later committed notification. Never infer absence from a quiet interval.
async function hints(reader, sender, schedule) {
  await reader.query('LISTEN fixture_outbox');
  const stream = on(reader, 'notification', { signal: AbortSignal.timeout(10000) });
  try {
    await schedule();
    await sender.query("SELECT pg_notify('fixture_outbox','barrier')");
    const seen = [];
    for await (const [msg] of stream) {
      assert.equal(msg.channel, 'fixture_outbox');
      if (msg.payload === 'barrier') return seen;
      seen.push(msg.payload);
    }
    assert.fail('missing notification barrier');
  } finally {
    await stream.return();
  }
}

test('late unique violation aborts all five tables and the pending notification', async t => {
  const [a, b, reader] = await connections(t);
  const events = await hints(reader, b, async () => {
    await a.query('BEGIN');
    await stage(a, first, 1);
    assert.deepEqual(await inspect(a), expected(1));
    await assert.rejects(a.query("INSERT INTO journal VALUES (1,'claim','bob','{}')"),
      { code: '23505', constraint: 'journal_pkey' });
    await assert.rejects(a.query('SELECT 1'), { code: '25P02' });
    await a.query('ROLLBACK');
  });
  assert.deepEqual(events, []);
  assert.deepEqual(await inspect(reader), expected());
  assert.deepEqual(await inspect(a), expected());
});

test('replayed event hints are distinct from durable producer and consumer deduplication', async t => {
  const [a, b, reader] = await connections(t);
  const events = await hints(reader, a, async () => {
    await a.query('BEGIN');
    await stage(a, first, 1);
    await a.query('COMMIT');
    await b.query('BEGIN');
    assert.deepEqual(await publish(b, 1, 99, 77), []);
    assert.deepEqual(await rows(b, `INSERT INTO journal VALUES (1,'claim','bob','{"hex":"bad"}')
      ON CONFLICT DO NOTHING RETURNING step_id`), []);
    await b.query('COMMIT');
  });
  assert.deepEqual(events, ['1:0','1:0']);
  assert.deepEqual(await inspect(reader), expected(1));
  assert.deepEqual(await rows(reader, 'SELECT event_id,seq,payload FROM event'), [['1:0',0,{ attempt: 1 }]]);
  const lookup = "SELECT result FROM journal WHERE operation_id=1 AND step_id='claim' AND request=$1";
  assert.deepEqual(await rows(b, lookup, ['bob']), []);
  assert.deepEqual(await rows(b, lookup, ['alice']), [[{ hex: '00ff8001' }]]);
  const consume = "INSERT INTO consumed VALUES ('1:0') ON CONFLICT DO NOTHING RETURNING event_id";
  await a.query('BEGIN');
  assert.deepEqual(await rows(a, consume), [['1:0']]);
  const finish = await blocked(reader, b, a, 'transactionid', () => rows(b, consume));
  await a.query('COMMIT');
  assert.deepEqual(await finish(), []);
  assert.deepEqual(await rows(reader, 'SELECT * FROM consumed'), [['1:0']]);
});

test('an existing connection cannot resume a cursor after SELECT is revoked', async t => {
  const [admin, worker, reader] = await connections(t);
  await admin.query('BEGIN');
  await stage(admin, first, 1);
  await stage(admin, second, 2);
  await admin.query('COMMIT');
  const [[name]] = await rows(admin, 'SELECT current_schema()');
  await admin.query(`CREATE ROLE fixture_reader NOLOGIN;
    GRANT USAGE ON SCHEMA ${name} TO fixture_reader;
    GRANT SELECT ON event TO fixture_reader`);
  await reader.query('SET ROLE fixture_reader');
  const page = (db, pos) => db.query({ name: 'resume',
    text: 'SELECT event_id FROM event WHERE position>$1 ORDER BY position LIMIT 1', values: [pos] });
  assert.deepEqual((await page(reader, 0)).rows, [{ event_id: '1:0' }]);
  await admin.query('REVOKE SELECT ON event FROM fixture_reader');
  assert.deepEqual((await page(worker, 1)).rows, [{ event_id: '2:0' }]);
  await assert.rejects(page(reader, 1), { code: '42501', message: 'permission denied for table event' });
});

// Same snapshot anomaly as above, now with a shared write after both
// transactions have staged all five tables. The losing attempt must vanish.
for (const reverse of [false, true]) {
  test('shared quota row resolves old snapshots, winner ' + (reverse ? 'bob' : 'alice'), async t => {
    const [a, b, reader] = await connections(t);
    await reader.query("CREATE TABLE quota (name text PRIMARY KEY, holder int); INSERT INTO quota VALUES ('team',NULL)");
    await selectPair(a, b, 'BEGIN ISOLATION LEVEL REPEATABLE READ');
    const [x, y] = reverse ? [2, 1] : [1, 2];
    await Promise.all([stage(a, first, x), stage(b, second, y)]);
    assert.deepEqual(await inspect(a), expected(x));
    assert.deepEqual(await inspect(b), expected(null, y));
    assert.deepEqual(await inspect(reader), expected());
    const [winner, loser, holder] = reverse ? [b, a, 2] : [a, b, 1];
    const guard = "UPDATE quota SET holder=$1 WHERE name='team' AND holder IS NULL RETURNING holder";
    assert.deepEqual(await rows(winner, guard, [holder]), [[holder]]);
    const finish = await blocked(reader, loser, winner, 'transactionid',
      () => rows(loser, guard, [3 - holder]));
    await winner.query('COMMIT');
    await assert.rejects(finish(), { code: '40001' });
    await assert.rejects(loser.query('SELECT 1'), { code: '25P02' });
    await loser.query('ROLLBACK');
    const committed = reverse ? expected(null, 1) : expected(1);
    assert.deepEqual(await inspect(reader), committed);
    assert.deepEqual(await inspect(loser), committed);
    assert.deepEqual(await rows(reader, 'SELECT name,holder FROM quota'), [['team', holder]]);
    assert.deepEqual(await rows(loser, guard, [3 - holder]), []);
  });
}
