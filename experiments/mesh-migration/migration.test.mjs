import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { join } from 'node:path';
import { after, before, test } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';
import { cluster } from '@ahadb/mesh-pg-reference/cluster.mjs';
import { blocked } from '@ahadb/mesh-pg-reference/fixture.mjs';
import {
  begin,
  decode,
  digest,
  image,
  initialize,
  pg,
  readFrame,
  seed,
  snapshot,
  sparse,
  turso,
  width,
} from './fixture.mjs';
import { anchor, closeGate, freeze, onlyWriter, publish, replay, status, switchWriter } from './frames.mjs';
import { check, verifyRows } from './oracle.mjs';
import { ledger, pending } from './sink.mjs';
import {
  completeClaim,
  confirm,
  conflict,
  drain,
  eligible,
  gate,
  pgCandidate,
  quotaLock,
  receipt,
  returnWrite,
  take,
} from './schedule.mjs';

let server;
let sequence = 0;
before(async () => {
  server = await cluster();
});
after(() => server?.close());

async function fixture(t, count, file = 'case-' + (sequence + 1) + '.db') {
  const clients = await Promise.all(Array.from({ length: count }, () => server.connect(t)));
  assert.equal(new Set(clients.map((c) => c.processID)).size, count);
  const schema = 'rehearsal_' + ++sequence;
  await clients[0].query('CREATE SCHEMA ' + schema);
  await Promise.all(clients.map((c) => c.query('SET search_path TO ' + schema)));
  const databases = clients.map(pg);
  const [source] = databases;
  const path = join(server.root, file);
  const handles = new Set();
  t.after(async () => {
    for (const db of handles) await db.close();
  });
  async function connect() {
    const db = await turso(path);
    handles.add(db);
    return db;
  }
  async function disconnect(db) {
    await db.close();
    assert.ok(handles.delete(db));
  }
  const shadow = await connect();
  await initialize(source);
  await initialize(shadow);
  await begin(source);
  await seed(source);
  const first = await publish(source, 1);
  await source.exec('COMMIT');
  await onlyWriter(source, shadow, ['pg', 1]);
  // A valid writer on the same project ID in a different workspace must
  // not gain access while PG admission is open and the fence is current.
  assert.deepEqual(await eligible(source, 't1', { epoch: 1, fence: 11, actor: 'outsider' }), []);
  await check(source, 1, {});
  return { clients, databases, shadow, connect, disconnect, first };
}

function crash(point, frame, evidence) {
  const script = fileURLToPath(new URL('crash.mjs', import.meta.url));
  const child = spawnSync(process.execPath, [script], {
    cwd: server.root,
    encoding: 'utf8',
    timeout: 10000,
    killSignal: 'SIGKILL',
    input: JSON.stringify({ point, frame, anchor: evidence }),
    env: { HOME: server.root, TMPDIR: server.root, PATH: '/usr/bin:/bin', LC_ALL: 'C' },
  });
  assert.ifError(child.error);
  assert.equal(child.status, null, child.stderr);
  assert.equal(child.signal, 'SIGKILL', child.stderr);
  assert.equal(child.stdout, 'reached ' + point + '\n');
}

async function closingBehindWorker(observer, closer, holders, start) {
  const outcome = start().then(
    () => null,
    (e) => e,
  );
  const deadline = performance.now() + 3000;
  while (performance.now() < deadline) {
    const { rows } = await observer.query(
      `SELECT locktype FROM pg_locks
      WHERE pid=$1 AND NOT granted AND locktype='transactionid'
      AND pg_blocking_pids($1) && $2::int[]`,
      [closer.processID, holders.map((c) => c.processID)],
    );
    if (rows.length) {
      return async () => assert.ifError(await outcome);
    }
    await delay(5);
  }
  assert.fail('gate close failed to wait on an admitted transaction');
}

async function pgRace(f, witnesses) {
  const [a, b, reader, closing] = f.databases;
  assert.equal(await pgCandidate(a), 't1');
  assert.equal(await pgCandidate(b), 't2');
  await quotaLock(a);
  const waited = await blocked(f.clients[2], f.clients[1], f.clients[0], 'advisory', () => quotaLock(b));
  const closed = await closingBehindWorker(f.clients[2], f.clients[3], f.clients.slice(0, 2), () =>
    closeGate(closing, 1),
  );
  assert.deepEqual(await eligible(a, 't1', { epoch: 1, fence: 11 }), [{ id: 't1', attempt: 1 }]);
  assert.deepEqual(await take(a, 't1', 2), [{ holder: 't1' }]);
  const published = await completeClaim(a, 2, witnesses);
  await check(reader, 1, witnesses);
  await a.exec('COMMIT');
  await waited();
  assert.deepEqual(
    await b.all("SELECT id FROM task WHERE pool='render' AND status='running' AND lease_until>10"),
    [{ id: 't1' }],
  );
  assert.deepEqual(await take(b, 't2', 2), []);
  await b.exec('ROLLBACK');
  await closed();
  assert.deepEqual(await status(reader), { phase: 'draining', epoch: 1, ticket: 'forward' });
  await check(reader, 2, witnesses);
  return published;
}

async function tursoRace(a, b, reader, witnesses) {
  for (const db of [a, b]) {
    await begin(db);
    await gate(db, 2);
  }
  assert.deepEqual(await eligible(a, 't2'), [{ id: 't2', attempt: 1 }]);
  assert.deepEqual(await eligible(b, 't3'), [{ id: 't3', attempt: 1 }]);
  assert.deepEqual(await take(a, 't2', 4), [{ holder: 't2' }]);
  await conflict(take(b, 't3', 4));
  const published = await completeClaim(a, 4, witnesses);
  await check(reader, 3, witnesses);
  await a.exec('COMMIT');
  await check(reader, 4, witnesses);
  // The loser was aborted by Turso. A late attempt can stage private data,
  // but it cannot pass the shared write to the already closed gate.
  await begin(b);
  await gate(b, 2);
  assert.deepEqual(await eligible(b, 't3'), [{ id: 't3', attempt: 1 }]);
  await closeGate(a, 2);
  await conflict(confirm(b, 2));
  await check(reader, 4, witnesses);
  return published;
}

function effect(n, witnesses) {
  return {
    workspace: 'alpha',
    dedupe: 'effect-t' + n,
    event_id: 'e' + n * 2 + '0',
    task: 't' + n,
    result: witnesses['t' + n],
    amount: 7,
  };
}

// The sink commits. The sender loses its acknowledgement and cannot yet be
// marked drained. Reopen a separate database and redeliver the original.
async function dispatch(source, other, epoch, witnesses, path) {
  const ticket = epoch === 1 ? 'forward' : 'reverse';
  await assert.rejects(pending(other, epoch, ticket), /no delivery/);
  let sink = ledger(path);
  try {
    const record = await pending(source, epoch, ticket);
    assert.deepEqual(record, effect(epoch, witnesses));
    await assert.rejects(drain(source, epoch, 'stale', sink), /wrong maintenance ticket/);
    await assert.rejects(drain(source, epoch, ticket, sink), /missing or conflicting sink record/);
    assert.equal(sink.record(record), 'recorded');
  } finally {
    sink.close();
  }
  await assert.rejects(freeze(source, epoch), /undrained work/);
  await check(source, epoch * 2, witnesses);
  sink = ledger(path);
  try {
    const record = await pending(source, epoch, ticket);
    assert.equal(sink.record(record), 'duplicate');
    assert.throws(() => sink.record({ ...record, amount: 8 }), /conflicting sink record/);
    const frame = await drain(source, epoch, ticket, sink);
    assert.deepEqual(
      sink.rows(),
      Array.from({ length: epoch }, (_, i) => effect(i + 1, witnesses)),
    );
    await assert.rejects(pending(source, epoch, ticket), /one undelivered effect/);
    return frame;
  } finally {
    sink.close();
  }
}

async function verifyReceipt(db, id, witnesses) {
  const task = 't' + id;
  const request = 'request-' + id;
  assert.deepEqual(await receipt(db, task, request, 'alice'), [witnesses[task]]);
  assert.deepEqual(await receipt(db, task, request, 'bob'), []);
  assert.deepEqual(await receipt(db, task, 'changed', 'alice'), []);
}

test('held PG snapshot, drained switch, crash recovery and reverse transfer after new writes', async (t) => {
  const f = await fixture(t, 5, 'rehearsal.db');
  const [source, , , , pin] = f.databases;
  const effects = join(server.root, 'sink.db');
  const witnesses = {};
  await pin.exec('BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY');
  assert.deepEqual(await pin.all('SELECT cut FROM progress'), [{ cut: 1 }]);
  const second = await pgRace(f, witnesses);
  // Export only after the source has advanced. The old snapshot must still
  // be complete, with no half-visible task, grant, receipt or event.
  const full = await check(pin, 1, witnesses);
  assert.deepEqual(await pin.all('SELECT cut FROM changes ORDER BY cut'), [{ cut: 1 }]);
  await pin.exec('COMMIT');
  assert.deepEqual(full.data, f.first.body);
  await onlyWriter(source, f.shadow, null);
  await assert.rejects(freeze(source, 1), /undrained work/);
  await assert.rejects(switchWriter(source, f.shadow, 1, anchor(second), witnesses), /source is not fenced/);
  assert.deepEqual(await eligible(source, 't2', { epoch: 1, fence: 11 }), []);
  assert.equal(await replay(f.shadow, { ...f.first, body: full.data }, anchor(full)), 'applied');
  await check(f.shadow, 1, witnesses);
  await f.disconnect(f.shadow);
  const committed = await readFrame(source, 2);
  assert.deepEqual(committed, second);
  crash('before-commit', committed, anchor(second));
  const before = await f.connect();
  await check(before, 1, witnesses);
  assert.deepEqual(await before.all('SELECT copies FROM gate'), [{ copies: 1 }]);
  assert.deepEqual(await before.all('SELECT cut FROM changes ORDER BY cut'), [{ cut: 1 }]);
  await f.disconnect(before);
  crash('after-commit', committed, anchor(second));
  const target = await f.connect();
  await check(target, 2, witnesses);
  assert.equal(await replay(target, committed, anchor(second)), 'duplicate');
  assert.deepEqual(await target.all('SELECT copies FROM gate'), [{ copies: 2 }]);
  await verifyReceipt(target, 1, witnesses);
  const third = await dispatch(source, target, 1, witnesses, effects);
  await freeze(source, 1);
  await check(source, 3, witnesses);
  await assert.rejects(switchWriter(source, target, 1, anchor(third), witnesses), /shadow is behind/);
  await onlyWriter(source, target, null);
  assert.equal(await replay(target, await readFrame(source, 3), anchor(third)), 'applied');
  await check(target, 3, witnesses);
  await switchWriter(source, target, 1, anchor(third), witnesses);
  await onlyWriter(source, target, ['turso', 2]);
  await assert.rejects(replay(target, third, anchor(third)), /cannot replay into a business writer/);
  assert.deepEqual(await eligible(source, 't2', { epoch: 1, fence: 12 }), []);
  for (const wrong of [
    { epoch: 1, policy: 2, ticket: 'reverse' },
    { ticket: 'stale' },
    { fence: 11 },
    { policy: 1 },
    { actor: 'bob' },
    { actor: 'reader' },
    { project: 'other' },
    { attempt: 1 },
  ]) {
    assert.deepEqual(await eligible(target, 't2', wrong), []);
  }
  assert.deepEqual(await eligible(target, 't4'), []);
  await check(target, 3, witnesses);
  const fourth = await tursoRace(target, await f.connect(), await f.connect(), witnesses);
  assert.notEqual(witnesses.t1, witnesses.t2);
  await onlyWriter(source, target, null);
  await assert.rejects(freeze(target, 2), /undrained work/);
  await verifyReceipt(target, 2, witnesses);
  assert.deepEqual(await receipt(source, 't2', 'request-2', 'alice'), []);
  const fifth = await dispatch(target, source, 2, witnesses, effects);
  await freeze(target, 2);
  await check(target, 5, witnesses);
  await assert.rejects(switchWriter(target, source, 2, anchor(fifth), witnesses), /shadow is behind/);
  await assert.rejects(replay(source, fifth, anchor(fifth)), /gap or regression/);
  const wrongOwner = structuredClone(fourth);
  wrongOwner.body.memory[0][0] = 'decoy';
  await assert.rejects(replay(source, wrongOwner, anchor(fourth)), /primary key owned by another workspace/);
  await check(source, 3, witnesses);
  await assert.rejects(
    replay(source, fourth, anchor(fourth), (point) => {
      if (point === 'after-data') throw new Error('reverse failure before watermark');
    }),
    /reverse failure before watermark/,
  );
  await check(source, 3, witnesses);
  assert.equal(await replay(source, await readFrame(target, 4), anchor(fourth)), 'applied');
  await check(source, 4, witnesses);
  assert.equal(await replay(source, fourth, anchor(fourth)), 'duplicate');
  assert.equal(await replay(source, await readFrame(target, 5), anchor(fifth)), 'applied');
  assert.deepEqual(await source.all('SELECT copies FROM gate'), [{ copies: 2 }]);
  assert.deepEqual(await target.all('SELECT copies FROM gate'), [{ copies: 3 }]);
  const reversed = await check(source, 5, witnesses);
  assert.deepEqual(reversed, await check(target, 5, witnesses));
  await switchWriter(target, source, 2, anchor(fifth), witnesses);
  await onlyWriter(source, target, ['pg', 3]);
  assert.deepEqual(await eligible(target, 't3', { epoch: 2, fence: 13 }), []);
  for (const epoch of [1, 2]) assert.deepEqual(await eligible(source, 't3', { epoch, fence: 13 }), []);
  await verifyReceipt(source, 1, witnesses);
  await verifyReceipt(source, 2, witnesses);
  const final = ledger(effects);
  try {
    assert.deepEqual(final.rows(), [effect(1, witnesses), effect(2, witnesses)]);
  } finally {
    final.close();
  }
  await returnWrite(source);
  await check(source, 6, witnesses);
  await check(target, 5, witnesses);
  await onlyWriter(source, target, ['pg', 3]);
  console.log('MESH_REHEARSAL full=1 forward=2,3 reverse=4,5 returned=6 kills=2 effects=2');
});

test('rollback before any target write requires new ownership and exact evidence', async (t) => {
  const {
    databases: [source, peer],
    shadow,
    connect,
    first,
  } = await fixture(t, 2);
  const proof = anchor(first);
  await replay(shadow, first, proof);
  await assert.rejects(closeGate(source, 2), /stale close/);
  await closeGate(source, 1);
  await assert.rejects(closeGate(source, 1), /stale close/);
  await freeze(source, 1);
  await assert.rejects(freeze(source, 1), /not draining/);
  await onlyWriter(source, shadow, null);
  await assert.rejects(switchWriter(source, shadow, 1, { ...proof, root: 'stale' }, {}), /unverified source/);
  await onlyWriter(source, shadow, null);
  // Let a copy observe the previous role, then promote it on a second
  // connection before the copier can claim the shared gate.
  const winner = await connect();
  await conflict(
    replay(shadow, first, proof, async (point) => {
      if (point === 'before-gate') await switchWriter(source, winner, 1, proof, {});
    }),
  );
  await assert.rejects(switchWriter(source, shadow, 1, proof, {}), /lost target gate/);
  await onlyWriter(source, shadow, ['turso', 2]);
  await assert.rejects(closeGate(shadow, 1), /stale close/);
  await closeGate(shadow, 2);
  await freeze(shadow, 2);
  await onlyWriter(source, shadow, null);
  assert.deepEqual(await shadow.all('SELECT admitted FROM gate'), [{ admitted: 0 }]);
  await assert.rejects(switchWriter(shadow, source, 1, proof, {}), /source is not fenced/);
  await assert.rejects(
    replay(source, first, proof, async (point) => {
      if (point === 'before-gate') await switchWriter(shadow, peer, 2, proof, {});
    }),
    /lost replay gate/,
  );
  await onlyWriter(source, shadow, ['pg', 3]);
  await assert.rejects(confirm(source, 1), /stale writer/);
  await assert.rejects(confirm(shadow, 2), /stale writer/);
  await begin(source);
  await confirm(source, 3);
  assert.deepEqual(await eligible(source, 't1', { epoch: 3, fence: 11, policy: 1 }), [
    { id: 't1', attempt: 1 },
  ]);
  await source.exec('ROLLBACK');
  assert.deepEqual(await check(source, 1, {}), await check(shadow, 1, {}));
});

async function claimFixture(t) {
  const {
    databases: [source],
    shadow,
    first,
  } = await fixture(t, 1);
  const witnesses = {};
  assert.equal(await pgCandidate(source), 't1');
  await quotaLock(source);
  assert.deepEqual(await eligible(source, 't1', { epoch: 1, fence: 11 }), [{ id: 't1', attempt: 1 }]);
  assert.deepEqual(await take(source, 't1', 2), [{ holder: 't1' }]);
  const second = await completeClaim(source, 2, witnesses);
  await source.exec('COMMIT');
  await check(source, 2, witnesses);
  return { source, shadow, first, second, witnesses };
}

test('full and incremental tampering cannot advance rows, history or replay progress', async (t) => {
  const { source, shadow, first, second, witnesses } = await claimFixture(t);
  await assert.rejects(replay(source, first, anchor(first)), /cannot replay into a business writer/);
  await assert.rejects(replay(shadow, second, anchor(second)), /gap or regression/);
  await assert.rejects(replay(shadow, first, anchor(second)), /wrong trusted cut/);
  for (const [damage, why] of [
    [(x) => (x.extra = 'untracked'), /unexpected fields/],
    [(x) => (x.root = 'fork'), /wrong trusted digest/],
    [(x) => delete x.body.evt, /unexpected tables/],
    [(x) => (x.body.evt = 'bad'), /expected row list/],
    [(x) => (x.body.membership[0] = {}), /expected row/],
    [(x) => x.body.membership[0].pop(), /column count/],
    [(x) => x.body.membership.push(x.body.membership[0]), /repeated primary key/],
    [(x) => (x.body.task[0][1] = 'beta'), /foreign workspace/],
    [(x) => (x.body.task[0][10] = 0), /wrong row revision/],
    [(x) => (x.body.memory[0][4] = 'ff'), /dimension mismatch/],
    [(x) => (x.body.memory[0][4] = '00'.repeat(width * 4)), /zero magnitude/],
    [(x) => (x.body.memory[0][4] = '0000807f' + '00'.repeat(width * 4 - 4)), /nonfinite component/],
    [(x) => x.body.membership.pop(), /after-image root differs/],
    [(x) => (x.body.message[0][0] = 'alias'), /after-image root differs/],
    [(x) => x.body.task.reverse(), /noncanonical changes/],
  ]) {
    const bad = structuredClone(first);
    damage(bad);
    await assert.rejects(replay(shadow, bad, anchor(first)), why);
    assert.equal((await snapshot(shadow)).cut, 0);
    assert.deepEqual(await shadow.all('SELECT cut FROM changes'), []);
  }
  assert.equal(await replay(shadow, first, anchor(first)), 'applied');
  for (const [damage, why] of [
    [(x) => (x.parent = 'stale'), /wrong predecessor/],
    [(x) => x.body.evt.reverse(), /noncanonical changes/],
    [(x) => x.body.receipt.pop(), /after-image root differs/],
    [(x) => (x.body.receipt[0][6] = '0x00'), /noncanonical hex/],
    [(x) => (x.body.receipt[0][6] = '01' + x.body.receipt[0][6].slice(2)), /after-image root differs/],
    [(x) => x.body.evt[1][8].revision++, /after-image root differs/],
    [(x) => (x.body.outbox[0][3] = 'effect-t2'), /after-image root differs/],
    [(x) => (x.body.memory[0][4] = sparse(1, 1)), /after-image root differs/],
  ]) {
    const bad = structuredClone(second);
    damage(bad);
    await assert.rejects(replay(shadow, bad, anchor(second)), why);
    await check(shadow, 1, witnesses);
  }
  assert.equal(await replay(shadow, second, anchor(second)), 'applied');
  const duplicate = structuredClone(second);
  duplicate.body.outbox[0][5]++;
  await assert.rejects(replay(shadow, duplicate, anchor(second)), /duplicate frame differs/);
  await assert.rejects(replay(shadow, first, anchor(first)), /gap or regression/);
  assert.deepEqual(await check(shadow, 2, witnesses), await check(source, 2, witnesses));
  await shadow.exec("UPDATE membership SET enabled=0 WHERE id='a'");
  await assert.rejects(replay(shadow, second, anchor(second)), /snapshot differs from committed root/);
  await onlyWriter(source, shadow, ['pg', 1]);
});

test('denominators include every projected value, independent of both self-consistent roots', async (t) => {
  const { source, shadow, first, second, witnesses } = await claimFixture(t);
  await replay(shadow, first, anchor(first));
  await replay(shadow, second, anchor(second));
  await closeGate(source, 1);
  const third = await dispatch(source, shadow, 1, witnesses, join(server.root, 'audit-sink.db'));
  for (const [poison, restore] of [
    ["UPDATE task SET status='unknown' WHERE id='t1'", "UPDATE task SET status='done' WHERE id='t1'"],
    ["UPDATE slot SET holder='t1'", 'UPDATE slot SET holder=NULL'],
    ["UPDATE consumed SET consumer='stale'", "UPDATE consumed SET consumer='sink'"],
    ["UPDATE outbox SET delivery='unknown'", "UPDATE outbox SET delivery='sent'"],
  ]) {
    await source.exec(poison);
    await assert.rejects(freeze(source, 1), /undrained work/);
    assert.equal((await status(source)).phase, 'draining');
    await source.exec(restore);
  }
  await freeze(source, 1);
  await replay(shadow, third, anchor(third));
  const reference = await check(source, 3, witnesses);
  assert.deepEqual(reference, await check(shadow, 3, witnesses));
  let fields = 0;
  for (const [table, rows] of Object.entries(reference.data)) {
    assert.ok(rows.length > 0);
    for (const [r, row] of rows.entries()) {
      for (const [c, value] of row.entries()) {
        const damaged = structuredClone(reference.data);
        damaged[table][r][c] = typeof value === 'number' ? value + 1 : value === null ? 'fake' : null;
        assert.throws(
          () => verifyRows(damaged, 3, witnesses),
          new RegExp('^AssertionError.*' + table + ' differs'),
        );
        fields++;
      }
    }
  }
  assert.equal(fields, 181);
  const forged = structuredClone(second);
  forged.body.task[0][3] = 'done'; // overwritten by cut 3, invisible in the final image
  for (const db of [source, shadow]) {
    await db.all('UPDATE changes SET body=? WHERE cut=2', JSON.stringify(forged.body));
    await assert.rejects(check(db, 3, witnesses), /wrong history at cut 2/);
  }
  assert.deepEqual(await snapshot(source), await snapshot(shadow));
  await assert.rejects(switchWriter(source, shadow, 1, anchor(third), witnesses), /wrong history at cut 2/);
  for (const db of [source, shadow]) {
    await db.all('UPDATE changes SET body=? WHERE cut=2', JSON.stringify(second.body));
    await check(db, 3, witnesses);
    await db.exec("UPDATE membership SET enabled=1 WHERE id='b'");
    const data = await image(db);
    const root = digest(3, data);
    const body = structuredClone(third.body);
    body.membership[0][5] = 1;
    await db.all('UPDATE changes SET body=?,root=? WHERE cut=3', JSON.stringify(body), root);
    await db.all('UPDATE progress SET root=? WHERE cut=3', root);
    await assert.rejects(check(db, 3, witnesses), /membership differs at b/);
  }
  const wrong = await snapshot(source);
  assert.deepEqual(wrong, await snapshot(shadow));
  await assert.rejects(switchWriter(source, shadow, 1, anchor(wrong), witnesses), /membership differs at b/);
  await onlyWriter(source, shadow, null);
});

test('receipt, outbox and event identities survive transfer as enforced constraints', async (t) => {
  const { source, shadow, first, second, witnesses } = await claimFixture(t);
  await replay(shadow, first, anchor(first));
  await replay(shadow, second, anchor(second));
  for (const db of [source, shadow]) {
    await check(db, 2, witnesses);
    // Raw schema probes are rolled back. They do not exercise an application
    // entry point and never issue a real request on the shadow.
    await begin(db);
    const serial = (id, state, key) =>
      db.all(
        `INSERT INTO task VALUES
      (?,'alpha','s',?,1,'worker',31,0,?,'other',2) ON CONFLICT DO NOTHING RETURNING id`,
        id,
        state,
        key,
      );
    assert.deepEqual(await serial('fresh', 'running', 'serial-other'), [{ id: 'fresh' }]);
    assert.deepEqual(await serial('alias', 'running', 'serial-1'), []);
    assert.deepEqual(await serial('alias', 'runnable', 'serial-1'), [{ id: 'alias' }]);
    const op = (id, task, request) =>
      db.all(
        `INSERT INTO receipt VALUES
      (?,'alpha',?,'claim','alice',?,?,8,2)
      ON CONFLICT(workspace,operation_id,step_id) DO NOTHING RETURNING id`,
        id,
        task,
        request,
        Buffer.from([0, 255, 128, 1]),
      );
    assert.deepEqual(await op('fresh', 't3', 'new'), [{ id: 'fresh' }]);
    assert.deepEqual(await op('alias', 't1', 'request-1'), []);
    assert.deepEqual(await op('alias', 't1', 'different'), []);
    await verifyReceipt(db, 1, witnesses);
    const event = (id, task, seq, ordinal) =>
      db.all(
        `INSERT INTO evt VALUES
      (?,'alpha','s',?,?,2,0,?,'{}',2) ON CONFLICT DO NOTHING RETURNING id`,
        id,
        task,
        seq,
        ordinal,
      );
    assert.deepEqual(await event('fresh', 't3', 0, 2), [{ id: 'fresh' }]);
    assert.deepEqual(await event('alias', 't1', 1, 3), []);
    assert.deepEqual(await event('alias', 't2', 0, 1), []);
    const outbox = (id, event, key) =>
      db.all(
        `INSERT INTO outbox VALUES
      (?,'alpha',?,?,'pending',0,2) ON CONFLICT DO NOTHING RETURNING id`,
        id,
        event,
        key,
      );
    assert.deepEqual(await outbox('fresh', 'fresh', 'effect-t3'), [{ id: 'fresh' }]);
    assert.deepEqual(await outbox('alias', 'e20', 'other'), []);
    assert.deepEqual(await outbox('alias', 'other', 'effect-t1'), []);
    await db.exec("UPDATE membership SET capability='read' WHERE id='a'");
    assert.deepEqual(await receipt(db, 't1', 'request-1', 'alice'), []);
    await db.exec("UPDATE membership SET enabled=0,capability='write' WHERE id='a'");
    assert.deepEqual(await receipt(db, 't1', 'request-1', 'alice'), []);
    await db.exec('ROLLBACK');
    await verifyReceipt(db, 1, witnesses);
    await check(db, 2, witnesses);
  }
  for (const value of [NaN, Infinity, Number.MAX_VALUE]) {
    assert.throws(() => sparse(value, 1), /nonfinite component/);
  }
  assert.throws(() => decode('embedding', '00ff', 'pg'), /dimension mismatch/);
  assert.throws(() => decode('result', 'F0', 'turso'), /noncanonical hex/);
});
