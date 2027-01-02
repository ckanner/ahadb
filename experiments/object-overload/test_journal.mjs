/** Probe regressions only. Loopback exchange is not a database acceptance run. */
import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { createHash, randomBytes } from 'node:crypto';
import { existsSync, mkdirSync, mkdtempSync, readFileSync, readdirSync, rmdirSync,
  rmSync, writeFileSync } from 'node:fs';
import { createServer } from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { promisify } from 'node:util';
import { resultHash } from '../../sdk/node/src/wire.js';
import { until } from './arrival_clock.mjs';
import { overloadJournal } from './overload_journal.mjs';
import { runArrivals } from './schedule.mjs';

const bounds = { body_bytes: 4096, raw_bytes: 65536, trace_bytes: 65536, trace_rows: 1024 };
const sdk = 'sdk.jsonl';
const rows = (root) => readFileSync(join(root, sdk), 'utf8').trimEnd().split('\n').map(JSON.parse);
const sha = (bytes) => createHash('sha256').update(bytes).digest('hex');

function scratch(t) {
  const root = mkdtempSync(join(tmpdir(), 'ahadb-overload-'));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  mkdirSync(join(root, 'raw'));
  writeFileSync(join(root, 'raw-budget'), '0\n');
  return root;
}

test('a held cross-process lock blocks dispatch, never scheduling or the 64-slot refusal', { timeout: 5000 }, async (t) => {
  const root = scratch(t), journal = overloadJournal(root, bounds);
  const lock = join(root, 'raw-lock');
  mkdirSync(lock);
  const calls = Array.from({ length: 71 }, (_, id) => ({ id, offset_ns: id * 100 }));
  const sent = [], refused = [];
  const origin = process.hrtime.bigint() - 20_000_000n;
  await runArrivals(calls, origin, { client_inflight_limit: 64, duration_ms: 1 }, {
    until,
    offered({ id }, scheduled, active) {
      journal.append(sdk, { event: 'call_offered', id, scheduled_ns: String(scheduled), active });
    },
    rejected({ id }) { refused.push(id); },
    async invoke({ id }) {
      journal.append(sdk, { event: 'http_request', id }, 'request', Buffer.from([id % 2]));
      await journal.flush();
      sent.push(id);
    },
    arrivalsFinished(active) {
      try {
        assert.equal(active, 64);
        assert.deepEqual(refused, [64, 65, 66, 67, 68, 69, 70]);
        assert.deepEqual(sent, []);
        assert.ok(!existsSync(join(root, sdk)));
      } finally { rmdirSync(lock); }
    },
  });
  await journal.flush();
  assert.deepEqual(sent, calls.slice(0, 64).map((c) => c.id));
  const records = rows(root);
  assert.equal(records.length, 135);
  assert.deepEqual(records.filter((r) => r.event === 'call_offered').map((r) => r.scheduled_ns),
    calls.map((c) => String(origin + BigInt(c.offset_ns))));
  assert.equal(readFileSync(join(root, 'raw-budget'), 'utf8'), '2\n');
  assert.equal(readdirSync(join(root, 'raw')).length, 2);
  assert.ok(!existsSync(lock));
});

test('reservation, existing-object and ledger failures poison subsequent barriers', async (t) => {
  const raw = Buffer.from('reply');
  for (const fault of ['budget', 'body', 'ledger']) {
    const root = scratch(t), journal = overloadJournal(root, bounds);
    if (fault === 'budget') writeFileSync(join(root, 'raw-budget'), bounds.raw_bytes + '\n');
    if (fault === 'body') writeFileSync(join(root, 'raw', sha(raw)), 'other');
    if (fault === 'ledger') mkdirSync(join(root, sdk));
    journal.append(sdk, { event: 'http_response' }, 'response', raw);
    const failed = journal.flush();
    await Promise.resolve(); // Let the first batch seal and enter filesystem I/O.
    journal.append(sdk, { event: 'call_finished' });
    const later = journal.flush();
    assert.notEqual(failed, later);
    const expected = fault === 'budget' ? /raw evidence budget/ : fault === 'body' ? /raw body identity/ : /EISDIR/;
    await assert.rejects(failed, expected);
    await assert.rejects(later, expected);
    await assert.rejects(journal.flush(), expected);
    assert.ok(!existsSync(join(root, 'raw-lock')));
    if (fault !== 'ledger') assert.ok(!existsSync(join(root, sdk)));
  }
});

test('staging is bounded before writes and failures cannot be ignored', (t) => {
  for (const [name, expected] of [['trace_rows', /trace evidence budget/],
    ['trace_bytes', /staged raw bound/], ['body_bytes', /body evidence bound/]]) {
    const root = scratch(t), journal = overloadJournal(root, { ...bounds, [name]: 0 });
    assert.throws(() => journal.append(sdk, {}, 'request', Buffer.from([1])), expected);
    assert.throws(() => journal.flush(), expected);
    assert.ok(!existsSync(join(root, sdk)));
  }
});

test('real SDK loopback observes durable original requests before one fetch per identity',
  { timeout: 10_000 }, async (t) => {
    const root = scratch(t), incoming = [], errors = [];
    const results = new Map([['committed', Buffer.from('534341505245533100000000', 'hex')],
      ['undecodable', Buffer.from('malformed')]]);
    const server = createServer(async (request, response) => {
      try {
        const chunks = [];
        for await (const chunk of request) chunks.push(chunk);
        const body = Buffer.concat(chunks), digest = sha(body);
        const observed = rows(root).filter((row) => row.request?.sha256 === digest);
        assert.equal(observed.length, 1);
        const [record] = observed;
        assert.deepEqual(readFileSync(join(root, record.request.file)), body);
        assert.equal(request.method, 'POST');
        assert.equal(request.url, '/v1');
        incoming.push(record.id);
        if (record.id === 'disconnect') return request.socket.destroy();
        if (results.has(record.id)) {
          const { scope, request: identity } = JSON.parse(body);
          const result = results.get(record.id);
          const receipt = { scope, request: identity, sequence: identity.id, data_root: 'a'.repeat(64),
            transition: { revision: identity.id, nonce: identity.id } };
          receipt.result_hash = resultHash(receipt, result);
          response.writeHead(200, { 'content-type': 'application/json' });
          response.end(JSON.stringify({ ok: true, value: { state: 'committed', receipt,
            result: result.toString('base64') } }));
          return;
        }
        response.writeHead(429, { 'content-type': 'application/json' });
        response.end('{"ok":false,"error":{"code":"BACKPRESSURE","message":"BACKPRESSURE"}}');
      } catch (error) { errors.push(error); request.socket.destroy(); }
    });
    await new Promise((resolve, reject) => server.once('error', reject).listen(0, '127.0.0.1', resolve));
    t.after(() => new Promise((resolve) => server.close(resolve)));
    const config = join(root, 'client.json');
    writeFileSync(config, JSON.stringify({ source_root: join(import.meta.dirname, '../..'),
      endpoint: 'http://127.0.0.1:' + server.address().port, tokens: { 7: randomBytes(32).toString('hex') } }));
    const plan = { bounds, client_inflight_limit: 64, duration_ms: 1,
      scopes: { hot: { deployment: '1', tenant: '7', database: '1103', incarnation: '1', generation: '1' } },
      deadlines: { client_ms: 3000, client_recovery_ms: 4000 } };
    const calls = ['refused', 'disconnect', ...results.keys()].map((id, i) => ({ id, scope: 'hot', phase: 'overload',
      operation: 'execute', offset_ns: i * 100, request_id: String(i + 1),
      statements: [{ sql: 'CREATE TABLE witness(id INTEGER PRIMARY KEY)', params: [] }] }));
    writeFileSync(join(root, 'workload.json'), JSON.stringify({ plan, calls }));
    await promisify(execFile)(process.execPath, [join(import.meta.dirname, 'probe.mjs'), 'overload', config, root],
      { timeout: 7000 });
    assert.deepEqual(errors, []);
    assert.deepEqual(incoming.sort(), calls.map((call) => call.id).sort());
    const records = rows(root);
    const acks = readFileSync(join(root, 'acks.jsonl'), 'utf8').trimEnd().split('\n').map(JSON.parse);
    assert.equal(acks.length, results.size);
    for (const { id } of calls) {
      const ledger = records.filter((r) => r.id === id);
      assert.deepEqual(ledger.map((r) => r.event), ['call_offered', 'call_started', 'http_request',
        id === 'disconnect' ? 'http_error' : 'http_response', 'call_finished']);
      assert.ok(BigInt(ledger[2].monotonic_ns) < BigInt(ledger[3].dispatched_ns));
      assert.ok(BigInt(ledger[3].dispatched_ns) < BigInt(ledger[3].monotonic_ns));
      assert.equal(ledger[4].posts, 1);
      if (id === 'disconnect') assert.equal(ledger[4].error.outcome, 'unknown');
      else if (id === 'refused') assert.equal(ledger[4].error.code, 'BACKPRESSURE');
      else {
        const ack = acks.find((row) => row.id === id);
        assert.deepEqual(readFileSync(join(root, ack.result.file)), results.get(id));
        assert.equal(ack.result.sha256, sha(results.get(id)));
        assert.ok(BigInt(ledger[3].monotonic_ns) < BigInt(ack.monotonic_ns));
        assert.ok(BigInt(ack.monotonic_ns) < BigInt(ledger[4].monotonic_ns));
        if (id === 'committed') assert.equal(ledger[4].state, 'committed');
        else assert.equal(ledger[4].error.outcome, 'committed');
      }
    }
  });
