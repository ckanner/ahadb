// Test-only SQL schedules over synthetic rows. No Mesh imports or live connections.
import assert from 'node:assert/strict';
import { DatabaseSync } from 'node:sqlite';
import { connect } from '@tursodatabase/database';

const schema = `
  CREATE TABLE task (
    operation_id INTEGER PRIMARY KEY, status TEXT NOT NULL, visible_at INTEGER NOT NULL,
    attempt INTEGER NOT NULL, lease_owner TEXT, lease_until INTEGER
  );
  INSERT INTO task VALUES
    (1,'runnable',10,0,NULL,NULL), (2,'runnable',10,0,NULL,NULL), (3,'runnable',11,0,NULL,NULL);
  CREATE TABLE slot (id INTEGER PRIMARY KEY, holder INTEGER);
  INSERT INTO slot VALUES (1,NULL),(2,NULL);
  CREATE TABLE message (
    id INTEGER PRIMARY KEY, content TEXT NOT NULL, created_at INTEGER NOT NULL, position INTEGER NOT NULL
  );
  CREATE TABLE event (
    seq INTEGER PRIMARY KEY, operation_id INTEGER NOT NULL, attempt INTEGER NOT NULL,
    UNIQUE(operation_id, attempt)
  );
  CREATE TABLE journal (
    id INTEGER PRIMARY KEY, operation_id INTEGER NOT NULL, step_id TEXT NOT NULL,
    request TEXT NOT NULL, result BLOB NOT NULL, UNIQUE(operation_id, step_id)
  );
`;

export async function open(engine, file, initialize = false) {
  assert.ok(['turso', 'sqlite'].includes(engine));
  const db = engine === 'turso' ? await connect(file) : new DatabaseSync(file);
  try {
    const mode = engine === 'turso' ? 'mvcc' : 'wal';
    await db.exec(`PRAGMA journal_mode=${mode}; PRAGMA synchronous=FULL;`);
    assert.equal((await db.prepare('PRAGMA journal_mode').get()).journal_mode.toLowerCase(), mode);
    assert.equal((await db.prepare('PRAGMA synchronous').get()).synchronous, 2);
    if (initialize) await db.exec(schema);
    return db;
  } catch (error) {
    await db.close();
    throw error;
  }
}

// node:sqlite returns null-prototype objects, the Turso binding returns plain objects.
export async function rows(db, sql, ...params) {
  return (await db.prepare(sql).all(...params)).map(row => ({ ...row }));
}

// Task and slot identifiers deliberately differ. The observer fixes the expected
// bytes independently because freezing an object does not freeze a Buffer.
export const first = Object.freeze({
  task: 1, worker: 'alice', slot: 2, seq: 1, text: '收到', result: Buffer.from([0, 255, 128, 1]),
});
export const second = Object.freeze({
  task: 2, worker: 'bob', slot: 1, seq: 2, text: 'ready', result: Buffer.from([0, 255, 128, 2]),
});

export async function begin(db, engine) {
  await db.exec(engine === 'turso' ? 'BEGIN CONCURRENT' : 'BEGIN IMMEDIATE');
}

export async function update(db, task, worker, attempt = 0) {
  return rows(db, `UPDATE task
    SET status='running', lease_owner=?, lease_until=20, attempt=attempt+1
    WHERE operation_id=? AND attempt=? AND status='runnable' AND visible_at<=10
    RETURNING attempt`, worker, task, attempt);
}

export async function takeSlot(db, task, slot) {
  return rows(db, `UPDATE slot SET holder=? WHERE id=? AND holder IS NULL
    RETURNING holder`, task, slot);
}

export async function stage(db, { task, worker, slot, seq, text, result }) {
  assert.deepEqual(await update(db, task, worker), [{ attempt: 1 }]);
  assert.deepEqual(await takeSlot(db, task, slot), [{ holder: task }]);
  await db.prepare('INSERT INTO message VALUES (?,?,10,?)').run(task, text, seq);
  await db.prepare('INSERT INTO event VALUES (?,?,1)').run(seq, task);
  await db.prepare("INSERT INTO journal VALUES (?,?,'claim',?,?)").run(task, task, worker, result);
}
