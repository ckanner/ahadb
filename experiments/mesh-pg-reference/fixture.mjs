// SQL fragments for a fixed test schedule. No worker loop or real event dispatch.
import assert from 'node:assert/strict';
import { setTimeout as delay } from 'node:timers/promises';

export const first = Object.freeze({ id: 1, owner: 'alice', slot: 2, text: '收到' });
export const second = Object.freeze({ id: 2, owner: 'bob', slot: 1, text: 'ready' });

export async function rows(db, text, values = []) {
  return (await db.query({ text, values, rowMode: 'array' })).rows;
}

export async function gate(db, expected = 'open') {
  assert.deepEqual(await rows(db, "SELECT gate_state FROM gate WHERE gate_key='chat' FOR SHARE"), [[expected]]);
}

export async function candidate(db, skip = []) {
  return rows(db, `SELECT op.operation_id FROM task op
    WHERE op.status IN ('runnable','sleeping','blocked') AND op.visible_at <= now()
      AND NOT (op.operation_id = ANY($1::int[]))
    ORDER BY op.visible_at, op.operation_id FOR UPDATE OF op SKIP LOCKED LIMIT 1`, [skip]);
}

export async function claim(db, { id, owner }) {
  assert.deepEqual(await rows(db, `UPDATE task SET status='running', lease_owner=$1,
      lease_until=now() + interval '10 minutes', attempt=attempt+1
    WHERE operation_id=$2 AND visible_at<=now() AND status IN ('runnable','sleeping','blocked')
    RETURNING operation_id, attempt`, [owner, id]), [[id, 1]]);
}

export async function publish(db, id, position, attempt = 1) {
  const event = id + ':0';
  const inserted = await rows(db, `INSERT INTO event VALUES ($1,$2,0,$3::jsonb,$4)
    ON CONFLICT DO NOTHING RETURNING event_id`, [event, id, { attempt }, position]);
  // Mesh also sends a hint when the event ID already exists.
  await db.query("SELECT pg_notify('fixture_outbox', $1)", [event]);
  return inserted;
}

export async function stage(db, item, position) {
  const { id, owner, slot, text } = item;
  await claim(db, item);
  assert.deepEqual(await rows(db, 'UPDATE slot SET holder=$1 WHERE id=$2 AND holder IS NULL RETURNING holder',
    [id, slot]), [[id]]);
  await db.query('INSERT INTO message VALUES ($1,$2,10,$3)', [id, text, position]);
  assert.deepEqual(await publish(db, id, position), [[id + ':0']]);
  await db.query("INSERT INTO journal VALUES ($1,'claim',$2,$3::jsonb)",
    [id, owner, { hex: Buffer.from([0, 255, 128, id]).toString('hex') }]);
}

// Normalize only representation differences. Never join tables and hide an orphan.
export async function inspect(db) {
  return {
    task: await rows(db, `SELECT operation_id,status,CASE WHEN visible_at<=now() THEN 10 ELSE 11 END,
      attempt,lease_owner,CASE WHEN lease_until>now() THEN 20 WHEN lease_until IS NOT NULL THEN -1 END
      FROM task ORDER BY operation_id`),
    slot: await rows(db, 'SELECT * FROM slot ORDER BY id'),
    message: await rows(db, 'SELECT * FROM message ORDER BY id'),
    event: await rows(db, `SELECT position,operation_id,(payload->>'attempt')::int FROM event ORDER BY position`),
    journal: await rows(db, `SELECT operation_id,step_id,request,upper(result->>'hex') FROM journal ORDER BY operation_id`),
  };
}

// Fixed observations shared with the local SQLite/Turso fixture, independent of stage().
export function expected(alice = null, bob = null) {
  return {
    task: [
      alice ? [1,'running',10,1,'alice',20] : [1,'runnable',10,0,null,null],
      bob ? [2,'running',10,1,'bob',20] : [2,'runnable',10,0,null,null],
      [3,'runnable',11,0,null,null],
    ],
    slot: [[1, bob ? 2 : null], [2, alice ? 1 : null]],
    message: [alice && [1,'收到',10,alice], bob && [2,'ready',10,bob]].filter(Boolean),
    event: [alice && [alice,1,1], bob && [bob,2,1]].filter(Boolean).sort((a, b) => a[0] - b[0]),
    journal: [alice && [1,'claim','alice','00FF8001'], bob && [2,'claim','bob','00FF8002']].filter(Boolean),
  };
}

// Require a real server-side wait edge. Neither elapsed time nor a pending Promise is proof.
export async function blocked(observer, waiter, holder, kind, start) {
  let settled = false;
  const result = start().then(value => ({ value }), error => ({ error }))
    .finally(() => { settled = true; });
  const deadline = performance.now() + 3000;
  while (performance.now() < deadline && !settled) {
    const locks = await rows(observer, `SELECT locktype FROM pg_locks
      WHERE pid=$1 AND NOT granted AND $2=ANY(pg_blocking_pids($1))`, [waiter.processID, holder.processID]);
    if (locks.length) {
      assert.deepEqual(locks, [[kind]]);
      return async () => {
        const outcome = await result;
        if (outcome.error) throw outcome.error;
        return outcome.value;
      };
    }
    await delay(5);
  }
  if (settled && (await result).error) throw (await result).error;
  assert.fail('missing PostgreSQL wait edge for ' + kind);
}
