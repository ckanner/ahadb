// A private SQLite file acts as an independent, idempotent consumer. Its
// commits are deliberately outside the source transaction. No network sink.
import assert from 'node:assert/strict';
import { DatabaseSync } from 'node:sqlite';
import { status } from './frames.mjs';

export function ledger(path) {
  const db = new DatabaseSync(path);
  db.exec(`PRAGMA synchronous=FULL;
    CREATE TABLE IF NOT EXISTS effects(
      workspace TEXT NOT NULL, dedupe TEXT NOT NULL, event_id TEXT NOT NULL,
      task TEXT NOT NULL, result BLOB NOT NULL, amount INTEGER NOT NULL,
      PRIMARY KEY(workspace,dedupe), UNIQUE(workspace,event_id)) STRICT`);
  return {
    close: () => db.close(),
    rows: () =>
      db
        .prepare(
          `SELECT workspace,dedupe,event_id,task,lower(hex(result)) AS result,amount
      FROM effects ORDER BY workspace,dedupe`,
        )
        .all()
        .map((row) => ({ ...row })),
    record(effect) {
      const { workspace, dedupe, event_id, task, result, amount } = effect;
      const { changes } = db
        .prepare(
          `INSERT INTO effects VALUES (?,?,?,?,?,?)
        ON CONFLICT(workspace,dedupe) DO NOTHING`,
        )
        .run(workspace, dedupe, event_id, task, Buffer.from(result, 'hex'), amount);
      this.has(effect);
      return changes === 1 ? 'recorded' : 'duplicate';
    },
    has(effect) {
      const same = this.rows().filter((r) => r.workspace === effect.workspace && r.dedupe === effect.dedupe);
      assert.deepEqual(same, [effect], 'missing or conflicting sink record');
    },
  };
}

export async function pending(db, epoch, ticket) {
  const expected = epoch === 1 ? 'forward' : 'reverse';
  assert.deepEqual(
    await status(db),
    { phase: 'draining', epoch, ticket: expected },
    'no delivery from shadow or writer',
  );
  assert.equal(ticket, expected, 'wrong maintenance ticket');
  const rows = await db.all(`SELECT o.workspace,o.dedupe,o.event_id,e.operation_id AS task,r.result,r.amount
    FROM outbox o
      JOIN evt e ON o.event_id=e.id AND o.workspace=e.workspace
      JOIN receipt r ON r.workspace=e.workspace AND r.operation_id=e.operation_id
    WHERE o.workspace='alpha' AND o.delivery='pending' AND r.step_id='claim'
      AND e.seq=0 AND NOT EXISTS (SELECT 1 FROM consumed c WHERE c.workspace=o.workspace
        AND c.event_id=o.event_id AND c.consumer='sink')`);
  assert.equal(rows.length, 1, 'one undelivered effect');
  const effect = rows[0];
  assert.equal(effect.dedupe, 'effect-t' + epoch);
  assert.ok(Buffer.isBuffer(effect.result));
  return { ...effect, result: effect.result.toString('hex') };
}
