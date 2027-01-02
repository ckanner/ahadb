// Independent expected rows. No mutation, export or encoding helper is used
// here. In particular the vector and byte answers are literal wire values.
import assert from 'node:assert/strict';
import { isDeepStrictEqual } from 'node:util';
import { digest, readFrame, snapshot } from './fixture.mjs';

const tail = '00000000'.repeat(1534);
const diagonal = '0000803f0000803f' + tail;
const axis = '0000803f00000000' + tail;
const halves = '0000003f0000003f' + tail;
const marker = '0000803f000080be' + '00000000'.repeat(1533) + 'cdcccc3d';
const meta = { opaque: '9007199254740993', threadId: 'thread-A' };
const waiting = '{"metadata":{"mesh":{"origin":"agent-message"}}}';

export function expected(cut, witnesses) {
  assert.ok(Number.isInteger(cut) && cut >= 1 && cut <= 6);
  const revision = cut === 6 ? 6 : cut >= 5 ? 5 : cut >= 3 ? 3 : 1;
  const rows = {
    session: [['s', 'alpha', 'p', [0, 11, 11, 12, 12, 13, 14][cut], cut >= 3 ? 2 : 1, revision]],
    membership: [
      ['a', 'alpha', 'p', 'alice', 'write', 1, 1],
      ['b', 'alpha', 'p', 'bob', 'write', cut >= 3 ? 0 : 1, cut >= 3 ? 3 : 1],
      ['r', 'alpha', 'p', 'reader', 'read', 1, 1],
    ],
    task: [1, 2, 3, 4].map((n) => [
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
    ]),
    slot: [['cap', 'alpha', 'render', null, 1]],
    message: [
      ['m0', 'alpha', 's', 'assistant', 'text', 5, 8, meta, '收到 {plain', 1],
      ['m1', 'alpha', 's', 'user', 'record', 5, 8, meta, waiting, 1],
    ],
    evt: [],
    consumed: [],
    receipt: [],
    outbox: [],
    memory: [
      ['v0', 'alpha', 'm', 'active', diagonal, 1],
      ['v1', 'alpha', 'm', cut >= 3 ? 'deleted' : 'active', axis, cut >= 3 ? 3 : 1],
      ['v2', 'alpha', 'other', 'active', marker, 1],
    ],
  };
  for (const [n, start, done] of [
    [1, 2, 3],
    [2, 4, 5],
  ]) {
    if (cut < start) continue;
    const task = 't' + n;
    const ended = cut >= done;
    const rev = ended ? done : start;
    const reply = witnesses[task];
    assert.match(reply, /^00ff80[0-9a-f]{32}$/);
    rows.task[n - 1] = [
      task,
      'alpha',
      's',
      ended ? 'done' : 'running',
      1,
      ended ? null : 'alice',
      ended ? null : 30,
      n,
      'serial-' + n,
      'render',
      rev,
    ];
    rows.slot = [['cap', 'alpha', 'render', ended ? null : task, rev]];
    rows.message.push(['m' + (n + 1), 'alpha', 's', 'user', 'record', 5, 8, meta, waiting, start]);
    const event = 'e' + start + '0';
    rows.evt.push(
      [event, 'alpha', 's', task, 0, start, 0, 0, { kind: 'claim', worker: 'alice' }, start],
      [
        'e' + start + '1',
        'alpha',
        's',
        task,
        1,
        start,
        0,
        1,
        { actor_type: 'user', file: 'plan', kind: 'project.plan', project: 'p', revision: n === 1 ? 5 : 7 },
        start,
      ],
    );
    rows.receipt.push(['r' + n, 'alpha', task, 'claim', 'alice', 'request-' + n, reply, 7, start]);
    rows.outbox.push([
      'o' + n,
      'alpha',
      event,
      'effect-' + task,
      ended ? 'sent' : 'pending',
      ended ? 1 : 0,
      rev,
    ]);
    rows.memory.push(['v' + (n + 2), 'alpha', 'm', 'active', n === 1 ? halves : axis, start]);
    if (ended) {
      rows.evt.push(['e' + done + '0', 'alpha', 's', task, 2, done, 0, 0, { kind: 'done' }, done]);
      rows.consumed.push(['c' + n, 'alpha', event, 'sink', done]);
      rows.message[n][8] =
        '{"metadata":{"mesh":{"origin":"agent-message","consumedByTurnId":"turn-' + n + '"}}}';
      rows.message[n][9] = done;
    }
  }
  if (cut === 6) rows.evt.push(['e60', 'alpha', 's', 'return', 0, 6, 0, 0, { kind: 'resumed' }, 6]);
  return rows;
}

export function verifyRows(actual, cut, witnesses) {
  const answer = expected(cut, witnesses);
  assert.deepEqual(Object.keys(actual), Object.keys(answer));
  for (const [table, rows] of Object.entries(answer)) {
    assert.equal(actual[table].length, rows.length, table + ' row count');
    for (const [n, row] of rows.entries()) {
      assert.ok(isDeepStrictEqual(actual[table][n], row), table + ' differs at ' + row[0]);
    }
  }
}

// Compare every historical prefix to the schedule, including entries later
// superseded by a different after-image. Matching final roots are insufficient.
export async function verifyLedger(db, current, witnesses) {
  verifyRows(current.data, current.cut, witnesses);
  const keys = await db.all('SELECT cut FROM changes ORDER BY cut');
  assert.deepEqual(
    keys.map((r) => r.cut),
    Array.from({ length: current.cut }, (_, i) => i + 1),
    'unexpected history',
  );
  let parent = digest(0, Object.fromEntries(Object.keys(current.data).map((name) => [name, []])));
  for (let cut = 1; cut <= current.cut; cut++) {
    const rows = expected(cut, witnesses);
    const body = Object.fromEntries(
      Object.entries(rows).map(([table, entries]) => [table, entries.filter((row) => row.at(-1) === cut)]),
    );
    const frame = await readFrame(db, cut);
    const root = digest(cut, rows);
    assert.ok(isDeepStrictEqual(frame, { cut, parent, root, body }), 'wrong history at cut ' + cut);
    parent = root;
  }
}

async function inbox(db, actor) {
  const postgres = db.engine === 'pg';
  const isRecord = "m.message_type='record' AND m.role='user'";
  const guarded = 'CASE WHEN ' + isRecord + ' THEN ' + (postgres ? 'm.content::jsonb' : 'm.content') + ' END';
  const thread = postgres ? "m.metadata->>'threadId'" : "json_extract(m.metadata,'$.threadId')";
  const field = (key) =>
    postgres
      ? '(' + guarded + ") #>> '{metadata,mesh," + key + "}'"
      : 'json_extract(' + guarded + ",'$.metadata.mesh." + key + "')";
  const sql = `SELECT m.id FROM message m JOIN session s ON s.id=m.session_id AND s.workspace=m.workspace
    JOIN membership a ON a.workspace=s.workspace AND a.project=s.project
    WHERE s.workspace='alpha' AND s.id='s' AND a.actor=? AND a.enabled=1
      AND ${isRecord} AND ${thread}='thread-A'
      AND ${field('origin')} IN ('task-notification','agent-message')
      AND ${field('consumedByTurnId')} IS NULL ORDER BY m.position,m.created_at,m.id`;
  return (await db.all(sql, actor)).map((r) => r.id);
}

// The exact query axis is [1,0,...]. PG has no pgvector extension in this
// private build. Compute the mathematical cosine with an array and a norm.
async function ranking(db, actor) {
  const filter = `WHERE workspace='alpha' AND status='active' AND model='m'
    AND EXISTS (SELECT 1 FROM membership WHERE workspace='alpha' AND project='p' AND actor=? AND enabled=1)
    ORDER BY score DESC,id`;
  if (db.engine === 'pg') {
    return db.all(
      `SELECT id, embedding[1]::float8 /
      sqrt((SELECT sum(x::float8*x::float8) FROM unnest(embedding) x)) AS score FROM memory ${filter}`,
      actor,
    );
  }
  const query = JSON.stringify([1, ...Array(1535).fill(0)]);
  return db.all(
    'SELECT id,1-vector_distance_cos(embedding,vector32(?)) AS score FROM memory ' + filter,
    query,
    actor,
  );
}

async function eventSuffix(db, actor, through) {
  const rows = await db.all(
    `SELECT e.id FROM evt e
    JOIN session s ON e.workspace=s.workspace AND e.session_id=s.id
    JOIN membership m ON m.workspace=s.workspace AND m.project=s.project
    WHERE e.workspace='alpha' AND m.actor=? AND m.enabled=1 AND published_cut<=?
      AND (published_cut>2 OR (published_cut=2 AND (member_no>0 OR (member_no=0 AND ordinal>0))))
      ORDER BY published_cut,member_no,ordinal`,
    actor,
    through,
  );
  return rows.map((row) => row.id);
}

export async function check(db, cut, witnesses) {
  const actual = await snapshot(db);
  assert.equal(actual.cut, cut);
  await verifyLedger(db, actual, witnesses);
  const pending = [[], ['m1'], ['m1', 'm2'], ['m2'], ['m2', 'm3'], ['m3'], ['m3']][cut];
  assert.deepEqual(await inbox(db, 'alice'), pending);
  assert.deepEqual(await inbox(db, 'reader'), pending);
  assert.deepEqual(await inbox(db, 'bob'), cut < 3 ? pending : []);
  assert.deepEqual(await inbox(db, 'outsider'), []);
  assert.deepEqual(await ranking(db, 'outsider'), []);
  const ordered = await ranking(db, 'alice');
  const ids =
    cut === 1 ? ['v1', 'v0'] : cut === 2 ? ['v1', 'v0', 'v3'] : cut === 3 ? ['v0', 'v3'] : ['v4', 'v0', 'v3'];
  assert.deepEqual(
    ordered.map((r) => r.id),
    ids,
    'filtered ranking',
  );
  assert.deepEqual(
    (await ranking(db, 'bob')).map((r) => r.id),
    cut < 3 ? ids : [],
  );
  for (const { id, score } of ordered) {
    assert.ok(Math.abs(score - (['v1', 'v4'].includes(id) ? 1 : Math.SQRT1_2)) < 1e-6);
  }
  const [{ total }] = await db.all(
    "SELECT COALESCE(SUM(amount),0) AS total FROM receipt WHERE workspace='alpha'",
  );
  assert.equal(Number(total), cut >= 4 ? 14 : cut >= 2 ? 7 : 0);
  if (cut >= 2) {
    const ids = await eventSuffix(db, 'alice', cut);
    assert.deepEqual(
      ids,
      actual.data.evt.slice(1).map((row) => row[0]),
    );
    assert.equal(ids[0], 'e21', 'cursor must retain same-group suffix');
    assert.deepEqual(await eventSuffix(db, 'outsider', cut), []);
    assert.deepEqual(await eventSuffix(db, 'reader', 2), ['e21'], 'honor the old high-water mark');
    assert.deepEqual(await eventSuffix(db, 'bob', 2), cut < 3 ? ['e21'] : [], 'recheck current grants');
  }
  if (db.engine === 'pg') {
    assert.deepEqual(await db.all("SELECT * FROM membership WHERE workspace='beta' ORDER BY id"), [
      { id: 'other', workspace: 'beta', project: 'p', actor: 'bob', capability: 'write', enabled: 1, rev: 1 },
      {
        id: 'outsider',
        workspace: 'beta',
        project: 'p',
        actor: 'outsider',
        capability: 'write',
        enabled: 1,
        rev: 1,
      },
    ]);
    assert.deepEqual(await db.all("SELECT * FROM memory WHERE workspace='beta'"), [
      {
        id: 'decoy',
        workspace: 'beta',
        model: 'm',
        status: 'active',
        embedding: [1, ...Array(1535).fill(0)],
        rev: 1,
      },
    ]);
  }
  return actual;
}
