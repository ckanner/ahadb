// Finite business schedules. Only fixture tables are addressable.
import assert from 'node:assert/strict';
import { begin, insert, metadata, rollbackOnFailure, sparse, text } from './fixture.mjs';
import { publish, status } from './frames.mjs';
import { pending } from './sink.mjs';

const ticketFor = (epoch) => [null, 'forward', 'reverse', 'returned'][epoch];
const gateSQL = 'SELECT phase,epoch,ticket FROM gate WHERE singleton=1';
export async function gate(db, epoch) {
  const lock = db.engine === 'pg' ? ' FOR SHARE' : '';
  const rows = await db.all(gateSQL + lock);
  assert.deepEqual(rows, [{ phase: 'writer', epoch, ticket: ticketFor(epoch) }]);
}

// This common write forces a late Turso claimant to conflict with a gate close.
export async function confirm(db, epoch) {
  const rows = await db.all(
    "UPDATE gate SET admitted=admitted+1 WHERE singleton=1 AND phase='writer' AND epoch=? AND ticket=? RETURNING epoch",
    epoch,
    ticketFor(epoch),
  );
  assert.deepEqual(rows, [{ epoch }], 'stale writer');
}

export async function eligible(
  db,
  id,
  {
    epoch = 2,
    fence = 12,
    policy = epoch === 1 ? 1 : 2,
    ticket = ticketFor(epoch),
    actor = 'alice',
    project = 'p',
    attempt = 0,
  } = {},
) {
  const cut = epoch === 1 ? 2 : 4;
  return db.all(
    `UPDATE task SET status='running',attempt=attempt+1,lease_owner=?,lease_until=30,rev=?
    WHERE id=? AND workspace='alpha' AND session_id='s' AND status='runnable' AND visible_at<=10 AND attempt=?
      AND EXISTS (SELECT 1 FROM gate WHERE singleton=1 AND phase='writer' AND epoch=? AND ticket=?)
      AND EXISTS (SELECT 1 FROM session s JOIN membership m ON s.workspace=m.workspace AND s.project=m.project
        WHERE s.workspace='alpha' AND s.id='s' AND s.project=? AND s.fence=? AND s.policy=?
        AND m.actor=? AND m.enabled=1 AND m.capability='write') RETURNING id,attempt`,
    actor,
    cut,
    id,
    attempt,
    epoch,
    ticket,
    project,
    fence,
    policy,
    actor,
  );
}

export async function pgCandidate(db) {
  await db.exec('BEGIN');
  await gate(db, 1);
  const candidates = await db.all(`SELECT id FROM task WHERE workspace='alpha' AND session_id='s'
    AND status='runnable' AND visible_at<=10 ORDER BY visible_at,id FOR UPDATE SKIP LOCKED LIMIT 1`);
  assert.equal(candidates.length, 1);
  await db.all(
    'SELECT pg_advisory_xact_lock(0x6d657368,hashtext(?))',
    'ser:serial-' + candidates[0].id.slice(1),
  );
  return candidates[0].id;
}

export const quotaLock = (db) => db.all("SELECT pg_advisory_xact_lock(0x6d657368,hashtext('con:render'))");
export const take = (db, task, cut) =>
  db.all(
    "UPDATE slot SET holder=?,rev=? WHERE id='cap' AND workspace='alpha' AND pool='render' AND holder IS NULL RETURNING holder",
    task,
    cut,
  );

export function conflict(operation) {
  return assert.rejects(operation, (error) => {
    assert.equal(error.code, 'GenericFailure');
    assert.equal(error.message, 'step failed: Write-write conflict');
    return true;
  });
}

// Record the actual random response once, independently of the replay source.
export async function completeClaim(db, cut, witnesses) {
  assert.ok(cut === 2 || cut === 4);
  const task = cut === 2 ? 't1' : 't2';
  const n = cut / 2;
  const sql =
    db.engine === 'pg' ? 'SELECT uuid_send(gen_random_uuid()) AS nonce' : 'SELECT randomblob(16) AS nonce';
  const [{ nonce }] = await db.all(sql);
  assert.ok(Buffer.isBuffer(nonce) && nonce.length === 16);
  assert.equal(witnesses[task], undefined);
  const result = Buffer.concat([Buffer.from([0, 255, 128]), nonce]).toString('hex');
  witnesses[task] = result;
  await insert(db, 'receipt', 'r' + n, 'alpha', task, 'claim', 'alice', 'request-' + n, result, 7, cut);
  await insert(db, 'message', 'm' + (n + 1), 'alpha', 's', 'user', 'record', 5, 8, metadata, text(), cut);
  await insert(
    db,
    'evt',
    'e' + cut + '0',
    'alpha',
    's',
    task,
    0,
    cut,
    0,
    0,
    { kind: 'claim', worker: 'alice' },
    cut,
  );
  await insert(
    db,
    'evt',
    'e' + cut + '1',
    'alpha',
    's',
    task,
    1,
    cut,
    0,
    1,
    { kind: 'project.plan', project: 'p', actor_type: 'user', revision: 3 + cut, file: 'plan' },
    cut,
  );
  await insert(db, 'outbox', 'o' + n, 'alpha', 'e' + cut + '0', 'effect-' + task, 'pending', 0, cut);
  await insert(
    db,
    'memory',
    'v' + (n + 2),
    'alpha',
    'm',
    'active',
    cut === 2 ? sparse(0.5, 0.5) : sparse(1, 0),
    cut,
  );
  if (db.engine === 'turso') await confirm(db, 2);
  return publish(db, cut);
}

export async function receipt(db, task, request, actor) {
  const rows = await db.all(
    `SELECT r.result FROM receipt r
    JOIN membership m ON m.workspace=r.workspace AND m.actor=r.actor
    WHERE r.workspace='alpha' AND r.actor=? AND m.project='p' AND m.enabled=1 AND m.capability='write'
      AND r.operation_id=? AND r.step_id='claim' AND r.request=?`,
    actor,
    task,
    request,
  );
  return rows.map(({ result }) => result.toString('hex'));
}

export async function drain(db, epoch, ticket, sink) {
  await begin(db);
  try {
    sink.has(await pending(db, epoch, ticket));
    const gate = await db.all(
      "UPDATE gate SET admitted=admitted+1 WHERE singleton=1 AND phase='draining' AND epoch=? AND ticket=? RETURNING epoch",
      epoch,
      ticket,
    );
    assert.deepEqual(gate, [{ epoch }]);
    const cut = epoch === 1 ? 3 : 5;
    const task = epoch === 1 ? 't1' : 't2';
    const n = epoch;
    const event = 'e' + (cut - 1) + '0';
    const key = 'effect-' + task;
    const finished = await db.all(
      `UPDATE task SET status='done',lease_owner=NULL,lease_until=NULL,rev=?
      WHERE id=? AND workspace='alpha' AND lease_owner='alice' AND status='running' AND attempt=1 RETURNING id`,
      cut,
      task,
    );
    assert.deepEqual(finished, [{ id: task }]);
    assert.deepEqual(
      await db.all("UPDATE slot SET holder=NULL,rev=? WHERE id='cap' AND holder=? RETURNING id", cut, task),
      [{ id: 'cap' }],
    );
    assert.deepEqual(
      await db.all(
        `UPDATE outbox SET delivery='sent', attempts=attempts+1, rev=?
      WHERE event_id=? AND dedupe=? AND delivery='pending' RETURNING id`,
        cut,
        event,
        key,
      ),
      [{ id: 'o' + n }],
    );
    await insert(db, 'consumed', 'c' + n, 'alpha', event, 'sink', cut);
    await insert(db, 'evt', 'e' + cut + '0', 'alpha', 's', task, 2, cut, 0, 0, { kind: 'done' }, cut);
    await db.all('UPDATE message SET content=?,rev=? WHERE id=?', text('turn-' + n), cut, 'm' + n);
    await db.all("UPDATE session SET fence=fence+1,policy=2,rev=? WHERE id='s'", cut);
    if (cut === 3) {
      await db.exec("UPDATE membership SET enabled=0,rev=3 WHERE actor='bob' AND workspace='alpha'");
      await db.exec("UPDATE memory SET status='deleted',rev=3 WHERE id='v1'");
    }
    const frame = await publish(db, cut);
    await db.exec('COMMIT');
    return frame;
  } catch (error) {
    await rollbackOnFailure(db, error);
    throw error;
  }
}

export async function returnWrite(db) {
  await db.exec('BEGIN');
  assert.deepEqual(await status(db), { phase: 'writer', epoch: 3, ticket: 'returned' });
  await db.all("UPDATE session SET fence=14,rev=6 WHERE id='s' AND fence=13");
  await insert(db, 'evt', 'e60', 'alpha', 's', 'return', 0, 6, 0, 0, { kind: 'resumed' }, 6);
  const frame = await publish(db, 6);
  await db.exec('COMMIT');
  return frame;
}
