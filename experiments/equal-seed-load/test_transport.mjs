/** Controlled loopback failures only. No product server, database or cloud. */
import assert from 'node:assert/strict';
import { AsyncLocalStorage } from 'node:async_hooks';
import { randomBytes } from 'node:crypto';
import { channel, subscribe, unsubscribe } from 'node:diagnostics_channel';
import { once } from 'node:events';
import { createServer } from 'node:http';
import test from 'node:test';
import { setImmediate } from 'node:timers/promises';
import { Client } from '../../sdk/node/src/client.js';
import { until } from '../object-overload/arrival_clock.mjs';
import { runArrivals } from '../object-overload/schedule.mjs';
import { observePosts } from './transport.mjs';

function fixture(t, fetcher, save = (bytes) => ({ bytes: bytes.length })) {
  const context = new AsyncLocalStorage(), rows = [];
  const observer = observePosts(context, (_name, row) => rows.push(row), save, fetcher);
  t.after(() => { observer.close(); context.disable(); });
  const invoke = (id, url, options) => context.run({ id }, () => observer.capture(url, options));
  return { rows, invoke };
}

async function listen(t, handle) {
  const server = createServer(handle);
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => { server.closeAllConnections(); server.close(); });
  return 'http://127.0.0.1:' + server.address().port + '/v1';
}

async function unknown(url, invoke) {
  // A fresh synthetic identity. The test listener never evaluates SQL.
  const client = new Client({ endpoint: url, allowInsecureHttp: true,
    token: randomBytes(32).toString('hex'), principal: '1', timeoutMs: 3000,
    scope: { deployment: '1', tenant: '1', database: '1', incarnation: '1', generation: '1' },
    fetch: (...args) => invoke('trial', ...args) });
  const intent = client.prepare([{ sql: 'SELECT 1', parameters: [] }], { epoch: '1', id: '1' });
  await assert.rejects(client.execute(intent), (error) => error.code === 'UNKNOWN' &&
    error.outcome === 'unknown' && error.cause.code === 'TRANSPORT');
}

test('closing an idle peer as its socket is selected loses the next original before the listener', async (t) => {
  const { rows, invoke } = fixture(t);
  let old, peer, seen = 0;
  const url = await listen(t, (request, response) => {
    seen++;
    peer = request.socket;
    request.resume();
    response.end('ok');
  });
  const closeOnReuse = ({ socket }) => {
    if (old === socket) peer.destroy();
    old = socket;
  };
  subscribe('undici:client:sendHeaders', closeOnReuse);
  t.after(() => unsubscribe('undici:client:sendHeaders', closeOnReuse));
  const first = await invoke('first', url, { method: 'POST', body: '{}', signal: AbortSignal.timeout(3000) });
  assert.equal(await first.text(), 'ok');
  assert.deepEqual(rows[0], { event: 'http_response', id: 'first', status: 200, response: { bytes: 2 },
    content_type: null, rejection_header: null, rejection_header_bytes: null, complete: true });
  await setImmediate();
  await unknown(url, invoke);
  assert.equal(seen, 1);
  assert.equal(rows.length, 2);
  assert.equal(rows[1].error_name, 'TypeError');
  const detail = rows[1].transport;
  assert.equal(detail.ordinal, 2);
  assert.equal(detail.previous, 1);
  assert.ok(BigInt(detail.previous_end_ns) > 0n);
  assert.ok(BigInt(detail.previous_end_ns) < BigInt(detail.send_ns));
  assert.equal(detail.stage, 'fetch');
  assert.equal(detail.headers, false);
  assert.equal(detail.incomplete, false);
});

test('a deliberately closed first connection cannot be reused at the next send', async (t) => {
  const { rows, invoke } = fixture(t);
  const sockets = [];
  const url = await listen(t, (request, response) => {
    sockets.push(request.socket);
    request.resume();
    response.end('ok');
  });
  for (const id of ['first', 'second']) {
    const result = await invoke(id, url, { method: 'POST', body: '{}', signal: AbortSignal.timeout(3000),
      headers: { connection: 'close' } });
    assert.equal(await result.text(), 'ok');
    await setImmediate();
  }
  assert.equal(rows.length, 2);
  assert.equal(sockets.length, 2);
  assert.notEqual(sockets[0], sockets[1]);
});

test('a server that received all bytes before disconnect also yields UNKNOWN', async (t) => {
  const { rows, invoke } = fixture(t);
  let received = 0;
  const url = await listen(t, (request) => {
    request.on('end', () => { received++; request.socket.destroy(); });
    request.resume();
  });
  await unknown(url, invoke);
  assert.equal(received, 1);
  assert.equal(rows.length, 1);
  assert.equal(rows[0].error_name, 'TypeError');
  const detail = rows[0].transport;
  assert.equal(detail.ordinal, 1);
  assert.equal(detail.previous, null);
  assert.equal(detail.previous_end_ns, null);
  assert.ok(BigInt(detail.send_ns) > 0n);
  assert.equal(detail.stage, 'fetch');
  assert.equal(detail.headers, false);
  assert.equal(detail.incomplete, false);
});

test('a truncated response preserves the original failure after headers', async (t) => {
  let peer;
  const url = await listen(t, (request, response) => {
    peer = request.socket;
    request.resume();
    response.writeHead(200, { 'content-length': 2 });
    response.write('{');
  });
  const { rows, invoke } = fixture(t, async (...args) => {
    const response = await fetch(...args);
    peer.destroy();
    return response;
  });
  await unknown(url, invoke);
  assert.equal(rows.length, 1);
  assert.equal(rows[0].transport.stage, 'body');
  assert.equal(rows[0].transport.headers, true);
  assert.equal(rows[0].transport.body_complete, false);
});

test('capture does not log arbitrary errors, headers, keys, URLs, messages or payloads', async (t) => {
  const secret = 'sentinel-never-recorded';
  const failure = { name: secret, code: secret, get cause() { throw new Error(secret); } };
  const options = { method: 'POST', body: secret, signal: AbortSignal.timeout(3000) };
  let attempts = 0;
  const { rows, invoke } = fixture(t, async (url, init) => {
    assert.equal(url, secret);
    assert.equal(init, options);
    attempts++;
    throw failure;
  });
  await assert.rejects(invoke('one', secret, options), (error) => error === failure);
  assert.equal(attempts, 1);
  assert.equal(rows.length, 1);
  assert.equal(rows[0].transport.incomplete, true);
  assert.equal(rows[0].error_name, 'UNKNOWN');
  assert.ok(!JSON.stringify(rows).includes(secret));
});

test('a storage error is distinct from a failed fetch and retains its bounded code', async (t) => {
  const failure = Object.assign(new Error('observer IO'), { code: 'EMFILE' });
  const { rows, invoke } = fixture(t, async () => new Response('ok'), () => { throw failure; });
  await assert.rejects(invoke('one', 'unused', {}), (error) => error === failure);
  assert.equal(rows.length, 1);
  assert.equal(rows[0].transport.stage, 'record');
  assert.equal(rows[0].error_code, 'EMFILE');
  assert.ok(!JSON.stringify(rows).includes('observer IO'));
});

test('concurrent failures join by request identity outside the originating async context', async (t) => {
  const pending = [];
  const { rows, invoke } = fixture(t, (_url, request) => new Promise((_resolve, reject) => {
    channel('undici:request:create').publish({ request });
    pending.push({ request, reject });
  }));
  const both = Promise.allSettled([invoke('a', 'unused', {}), invoke('b', 'unused', {})]);
  for (const { request, reject } of pending.toReversed()) {
    channel('undici:client:sendHeaders').publish({ request, socket: {} });
    const code = request === pending[0].request ? 'ECONNRESET' : 'EPIPE';
    const error = Object.assign(new Error(), { code });
    channel('undici:request:error').publish({ request, error });
    reject(error);
  }
  await both;
  assert.deepEqual(rows.map(({ id, transport }) => [id, transport.ordinal, transport.request_code]),
    [['b', 2, 'EPIPE'], ['a', 1, 'ECONNRESET']]);
});

// Relative offer times, in ns, from the failed rate-32-cap4-1 ledger,
// load-803..852 (Actions 53127308134). Only times are replayed. We do not
// know whether any original network callback was ready in this interval.
const observed = [
  25437553867n, 26045778094n, 26151396879n, 26159884349n, 26162066818n,
  26164366544n, 26166389772n, 26168238979n, 26170210139n, 26173056559n,
  26175259348n, 26180955211n, 26182902725n, 26185203573n, 26187970953n,
  26190531902n, 26303227882n, 26389280254n, 26392179012n, 26402900789n,
  26405052541n, 26408209858n, 26410185485n, 26411947371n, 26414915433n,
  26416896018n, 26418803722n, 26422309665n, 26426076932n, 26428349417n,
  26430515431n, 26433622292n, 26435853515n, 26438524650n, 26441199601n,
  26443385935n, 26445819372n, 26447935401n, 26450728169n, 26453055747n,
  26455408101n, 26464673513n, 26620136458n, 26628341142n, 26630467035n,
  26632670595n, 26635592709n, 26638500350n, 26640850301n, 26642906289n,
];

async function overdue(wait, runnable) {
  // Forty outstanding synthetic promises model occupancy before this burst.
  // They do not represent any specific original identities or outcomes.
  const calls = Array.from({ length: 40 + observed.length }, (_, i) =>
    ({ index: i - 40, offset_ns: (803 + i - 40) * 31_250_000 }));
  let now = 25_435_946_495n; // preceding ledger terminal relative to phase start
  const blocked = [], occupancy = [], offered = [];
  const end = 32_000_000_000n;
  const clock = { now: () => now, delay: () => assert.fail('target was already due'), turn: setImmediate };
  await runArrivals(calls, 0n, { client_inflight_limit: 192, duration_ms: 32_000 }, {
    until(target) {
      if (target === end) now = end;
      return wait(target, clock);
    },
    offered(call, target, active) {
      offered.push(target);
      assert.ok(now > target);
      if (call.index >= 0) {
        now = observed[call.index];
        assert.ok(now - target < 1_000_000_000n);
        occupancy.push(active);
      }
    },
    rejected() { assert.fail('unexpected admission change'); },
    invoke(call) {
      if (runnable && call.index >= 0) return setImmediate();
      return new Promise((resolve) => blocked.push(resolve));
    },
    arrivalsFinished() {
      assert.deepEqual(offered, calls.map((call) => BigInt(call.offset_ns)));
      blocked.forEach((release) => release());
    },
  });
  return occupancy;
}

test('overdue 32/s offers keep absolute targets and yield without waiting for capacity', { timeout: 3000 }, async () => {
  async function previous(target, clock) {
    while (clock.now() < target) await clock.delay(Math.max(1, Number(target - clock.now()) / 1e6));
  }
  const backlog = Array.from({ length: 50 }, (_, i) => i + 40);
  assert.deepEqual(await overdue(previous, true), backlog);
  assert.deepEqual(await overdue(until, true), Array(50).fill(40));
  assert.deepEqual(await overdue(until, false), backlog);
});
