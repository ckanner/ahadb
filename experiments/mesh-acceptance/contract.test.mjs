import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';
import { begin, first, open, rows, second, stage, takeSlot, update } from './fixture.mjs';

const expectedBytes = Object.freeze({ 1: '00FF8001', 2: '00FF8002' });

function expectTursoError(operation, message) {
  return assert.rejects(operation, error => {
    assert.ok(error instanceof Error);
    assert.equal(error.code, 'GenericFailure');
    assert.equal(error.message, 'step failed: ' + message);
    return true;
  });
}

function expectDuplicate(engine, operation, table, ...columns) {
  const prefix = 'UNIQUE constraint failed: ';
  if (engine === 'turso') {
    const key = columns.length === 1 ? columns[0] : '(' + columns.join(', ') + ')';
    return expectTursoError(operation, prefix + table + '.' + key);
  }
  return assert.rejects(operation, error => {
    assert.ok(error instanceof Error);
    assert.equal(error.code, 'ERR_SQLITE_ERROR');
    // SQLITE_CONSTRAINT_PRIMARYKEY and SQLITE_CONSTRAINT_UNIQUE.
    assert.equal(error.errcode, columns.length === 1 ? 1555 : 2067);
    assert.equal(error.message, prefix + columns.map(key => table + '.' + key).join(', '));
    return true;
  });
}

function fixture(t) {
  const dir = mkdtempSync(join(tmpdir(), 'ahadb-mesh-'));
  const connections = [];
  t.after(async () => {
    try {
      for (const db of connections.reverse()) await db.close();
    } finally {
      rmSync(dir, { recursive: true });
    }
  });
  return {
    path: engine => join(dir, engine + '.db'),
    async connect(engine, init = false) {
      const db = await open(engine, this.path(engine), init);
      connections.push(db);
      return db;
    },
  };
}

// Inspect all base tables, including absent rows. Never hide orphans behind an inner join.
async function inspect(db) {
  return {
    task: await rows(db, 'SELECT * FROM task ORDER BY operation_id'),
    slot: await rows(db, 'SELECT * FROM slot ORDER BY id'),
    message: await rows(db, 'SELECT * FROM message ORDER BY id'),
    event: await rows(db, 'SELECT * FROM event ORDER BY seq'),
    journal: await rows(db, `SELECT id,operation_id,step_id,request,typeof(result) AS storage,
      hex(result) AS bytes FROM journal ORDER BY id`),
  };
}

function expected(...claims) {
  const sorted = [...claims].sort((a, b) => a.task - b.task);
  return {
    task: [1, 2, 3].map(operation_id => {
      const claim = claims.find(c => c.task === operation_id);
      return { operation_id, status: claim ? 'running' : 'runnable',
        visible_at: operation_id === 3 ? 11 : 10, attempt: claim ? 1 : 0,
        lease_owner: claim?.worker ?? null, lease_until: claim ? 20 : null };
    }),
    slot: [1, 2].map(id => ({ id, holder: claims.find(c => c.slot === id)?.task ?? null })),
    message: sorted.map(c => ({ id: c.task, content: c.text, created_at: 10, position: c.seq })),
    event: [...claims].sort((a, b) => a.seq - b.seq)
      .map(c => ({ seq: c.seq, operation_id: c.task, attempt: 1 })),
    journal: sorted.map(c => ({ id: c.task, operation_id: c.task, step_id: 'claim',
      request: c.worker, storage: 'blob', bytes: expectedBytes[c.task] })),
  };
}

function verifyProjection(actual, ...claims) {
  assert.deepEqual(actual, expected(...claims));
}

async function verify(db, ...claims) {
  for (const { task, result } of [first, second]) {
    assert.deepEqual(result, Buffer.from(expectedBytes[task], 'hex'), 'fixture bytes changed');
  }
  verifyProjection(await inspect(db), ...claims);
}

for (const reverse of [false, true]) {
  const [early, late] = reverse ? [{ ...second, seq: 1 }, { ...first, seq: 2 }] : [first, second];
  test(`disjoint claims: two private DML sets before first commit, first=${early.worker}`, async t => {
    const f = fixture(t);
    const alice = await f.connect('turso', true);
    const bob = await f.connect('turso');
    const [a, b] = reverse ? [bob, alice] : [alice, bob];
    const reader = await f.connect('turso');
    const sqlite = await f.connect('sqlite', true);
    await Promise.all([begin(a, 'turso'), begin(b, 'turso')]);
    for (const db of [a, b]) await verify(db);
    await Promise.all([stage(a, early), stage(b, late)]);
    await verify(a, early);
    await verify(b, late);
    await verify(reader);

    // SQLite executes the same SQL serially in the selected publication order.
    for (const [writer, claim, prefix] of [[a, early, [early]], [b, late, [early, late]]]) {
      await writer.exec('COMMIT');
      await begin(sqlite, 'sqlite');
      await stage(sqlite, claim);
      await sqlite.exec('COMMIT');
      await verify(sqlite, ...prefix);
      assert.deepEqual(await inspect(reader), await inspect(sqlite));
      if (writer === a) await verify(b, late);
    }
    const events = 'SELECT * FROM event WHERE seq > ? ORDER BY seq LIMIT 1';
    const [firstEvent, secondEvent] = expected(early, late).event;
    const head = await rows(reader, events, 0);
    assert.deepEqual(head, [firstEvent]);
    const tail = await rows(reader, events, head[0].seq);
    assert.deepEqual(tail, [secondEvent]);
    assert.deepEqual(await rows(reader, events, tail[0].seq), []);
  });
}

for (const resource of ['task', 'slot']) {
  test(`two contenders, one ${resource}, no partial losing claim`, async t => {
    const f = fixture(t);
    const a = await f.connect('turso', true);
    const b = await f.connect('turso');
    const reader = await f.connect('turso');
    for (const db of [a, b]) {
      await begin(db, 'turso');
      await verify(db);
    }
    await stage(a, first);
    if (resource === 'slot') {
      assert.deepEqual(await update(b, 2, 'bob'), [{ attempt: 1 }]);
      await expectTursoError(takeSlot(b, 2, first.slot), 'Write-write conflict');
    } else {
      await expectTursoError(update(b, 1, 'bob'), 'Write-write conflict');
    }
    // 0.8.4 automatically aborts the conflicting writer. Re-enter to check isolation.
    await begin(b, 'turso');
    await verify(b);
    await b.exec('ROLLBACK');
    await verify(reader);
    await a.exec('COMMIT');
    await verify(reader, first);
  });
}

for (const engine of ['turso', 'sqlite']) {
  test(`${engine}: re-open after missing reply, match identity, never replace saved bytes`, async t => {
    const f = fixture(t);
    const worker = fileURLToPath(new URL('./lost-reply.mjs', import.meta.url));
    const child = spawnSync(process.execPath, [worker, engine, f.path(engine)], {
      timeout: 10000, killSignal: 'SIGKILL', maxBuffer: 65536, encoding: 'utf8',
    });
    assert.ifError(child.error);
    assert.equal(child.status, 73, child.stderr);
    assert.equal(child.stdout, '');
    const db = await f.connect(engine);
    await verify(db, first);
    const lookup = `SELECT result FROM journal
      WHERE operation_id=? AND step_id=? AND request=?`;
    assert.deepEqual(await rows(db, lookup, 1, 'claim', 'bob'), []);
    assert.deepEqual(await rows(db, lookup, 1, 'other', 'alice'), []);
    assert.deepEqual(await rows(db, lookup, 2, 'claim', 'alice'), []);
    const read = async () => {
      const matches = await rows(db, lookup, 1, 'claim', 'alice');
      assert.equal(matches.length, 1);
      assert.deepEqual(Buffer.from(matches[0].result), Buffer.from(expectedBytes[1], 'hex'));
    };
    await read();
    assert.deepEqual(await update(db, 1, 'bob', 1), []);
    // A duplicate step insert loses the unique-key race and must re-read the winner.
    assert.deepEqual(await rows(db, `INSERT INTO journal VALUES (99,1,'claim','alice',?)
      ON CONFLICT(operation_id,step_id) DO NOTHING RETURNING id`, Buffer.from('recomputed')), []);
    await read();
    await verify(db, first);
  });

  test(`${engine}: stale and future attempts, invisible task and late uniqueness fault`, async t => {
    const db = await fixture(t).connect(engine, true);
    await begin(db, engine);
    // Retry against a newer, still runnable task so the status/visibility gates cannot hide it.
    await db.exec("UPDATE task SET attempt=4 WHERE operation_id=1");
    assert.deepEqual(await update(db, 1, 'alice', 3), []);
    assert.deepEqual(await update(db, 1, 'alice', 4), [{ attempt: 5 }]);
    await db.exec('ROLLBACK');
    await verify(db);
    await begin(db, engine);
    assert.deepEqual(await update(db, 1, 'alice', 7), []);
    assert.deepEqual(await update(db, 3, 'alice'), []);
    await verify(db);
    await stage(db, first);
    await verify(db, first);
    await expectDuplicate(engine, rows(db, `INSERT INTO journal VALUES (99,1,'claim','bob',x'01')`),
      'journal', 'operation_id', 'step_id');
    await db.exec('ROLLBACK');
    await verify(db);
  });

  test(`${engine}: committed slot holder cannot be replaced by a later claimant`, async t => {
    const db = await fixture(t).connect(engine, true);
    await begin(db, engine);
    await stage(db, first);
    await db.exec('COMMIT');
    await begin(db, engine);
    assert.deepEqual(await update(db, second.task, second.worker), [{ attempt: 1 }]);
    assert.deepEqual(await takeSlot(db, second.task, first.slot), []);
    assert.deepEqual(await rows(db, 'SELECT * FROM slot ORDER BY id'), expected(first).slot);
    await db.exec('ROLLBACK');
    await verify(db, first);
  });

  test(`${engine}: primary keys and business keys are enforced independently`, async t => {
    const db = await fixture(t).connect(engine, true);
    await begin(db, engine);
    await stage(db, first);
    await db.exec('COMMIT');
    // Each rejection can be explained by exactly one key.
    for (const [sql, table, ...columns] of [
      ["INSERT INTO task VALUES (1,'retry',30,2,NULL,NULL)", 'task', 'operation_id'],
      ['INSERT INTO slot VALUES (2,2)', 'slot', 'id'],
      ["INSERT INTO message VALUES (1,'other',20,7)", 'message', 'id'],
      ['INSERT INTO event VALUES (1,2,2)', 'event', 'seq'],
      ['INSERT INTO event VALUES (99,1,1)', 'event', 'operation_id', 'attempt'],
      ["INSERT INTO journal VALUES (1,2,'other','bob',x'01')", 'journal', 'id'],
      ["INSERT INTO journal VALUES (99,1,'claim','bob',x'01')", 'journal', 'operation_id', 'step_id'],
    ]) {
      await expectDuplicate(engine, rows(db, sql), table, ...columns);
      await verify(db, first);
    }
    // A unique constraint on operation_id alone would incorrectly reject both new rows.
    await begin(db, engine);
    await db.exec("INSERT INTO event VALUES (99,1,2)");
    await db.exec("INSERT INTO journal VALUES (99,1,'other','bob',x'01')");
    await db.exec('COMMIT');
    const next = expected(first);
    next.event.push({ seq: 99, operation_id: 1, attempt: 2 });
    next.journal.push({ id: 99, operation_id: 1, step_id: 'other', request: 'bob',
      storage: 'blob', bytes: '01' });
    assert.deepEqual(await inspect(db), next);
  });

  test(`${engine}: record replay preserves order except explicit moves`, async t => {
    const db = await fixture(t).connect(engine, true);
    await begin(db, engine);
    await stage(db, first);
    await db.exec('COMMIT');
    // Only record rows are represented in this fixture.
    const replay = `INSERT INTO message VALUES (1,?,30,7)
      ON CONFLICT(id) DO UPDATE SET content=excluded.content,
        created_at=CASE WHEN ?=0 THEN message.created_at ELSE excluded.created_at END,
        position=CASE WHEN ?=1 THEN excluded.position ELSE COALESCE(message.position, excluded.position) END`;
    await db.prepare(replay).run('replayed', 0, 0);
    assert.deepEqual(await rows(db, 'SELECT * FROM message'),
      [{ id: 1, content: 'replayed', created_at: 10, position: 1 }]);
    await db.prepare(replay).run('moved', 1, 1);
    assert.deepEqual(await rows(db, 'SELECT * FROM message'),
      [{ id: 1, content: 'moved', created_at: 30, position: 7 }]);
  });
}

test('observer rejects five independently corrupted projections', async t => {
  const db = await fixture(t).connect('turso', true);
  await begin(db, 'turso');
  await stage(db, first);
  await db.exec('COMMIT');
  await verify(db, first);
  for (const sql of [
    "UPDATE task SET lease_owner='bob' WHERE operation_id=1",
    'UPDATE slot SET holder=2 WHERE id=1',
    'DELETE FROM message WHERE id=1',
    'INSERT INTO event VALUES (2,2,1)',
    "UPDATE journal SET result=x'00ff8000' WHERE id=1",
  ]) {
    await begin(db, 'turso');
    assert.equal((await db.prepare(sql).run()).changes, 1);
    const actual = await inspect(db);
    assert.throws(() => verifyProjection(actual, first), { code: 'ERR_ASSERTION' });
    await db.exec('ROLLBACK');
    await verify(db, first);
  }
});
