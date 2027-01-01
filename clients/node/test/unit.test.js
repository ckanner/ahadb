// Pure unit tests. The HTTP/2 request factory never opens a socket here.
import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import { readFileSync } from 'node:fs';
import http2 from 'node:http2';
import { test } from 'node:test';
import { connect, prepare } from '../src/client.js';
import { decode, responseHeaders, restore, unknown } from '../src/wire.js';

const vectors = JSON.parse(readFileSync(new URL('../../vectors.json', import.meta.url)));
const one = vectors.attempts[0], record = prepare(one);
const options = { host: 'localhost', port: 443, principal: one.principal, target: one.target };
const answer = Buffer.from(vectors.updated);
const pairs = [':status', '200', 'content-type', 'application/json', 'cache-control', 'no-store'];

test('canonical journal, u64 and u128 boundaries', () => {
  for (const a of vectors.attempts) {
    const bytes = prepare(a);
    assert.equal(JSON.parse(bytes).checksum, a.checksum);
    const r = restore(bytes, one.principal, one.target);
    assert.deepEqual(r, { snapshot: bytes, request: a.request, body: Buffer.from(a.body),
      digest: a.fingerprint, task: a.task, expected: a.expected });
  }
  for (const [key, values] of Object.entries({
    principal: ['1/2', 123, '0/2/3'], target: ['1/2/3/', '1/2/3/4/5'],
    request: ['18446744073709551616/1', '1/' + (1n << 128n), '1/00'],
    task: [true, 1.2, 0, 257], expected: [false, 0x100000000, -1, -0],
    operation: ['', '1'.repeat(161), '0', '01', '-1', '+1', '1\n', '１', String(1n << 128n)],
  })) {
    for (const value of values) assert.throws(() => prepare({ ...one, [key]: value }), TypeError);
  }
  const text = record.toString();
  for (const bytes of [null, 'x', Buffer.alloc(1025), Buffer.from(text + '\n'),
    Buffer.from(text.replace('1/2/3', '2/2/3')), Buffer.from(text.replace('4/5/6/7', '4/5/6/8')),
    Buffer.from(text.replace('"request":"1/2"', '"request":"1/3"')),
    prepare({ ...one, principal: '2/2/3' }), prepare({ ...one, target: '4/5/6/8' }),
    Buffer.from(text.replace('123', '124')), Buffer.from(text.replace('"task":1', '"task":01')),
    Buffer.from(text.replace('"task":1', '"task":0,"task":1'))]) {
    assert.throws(() => restore(bytes, one.principal, one.target), TypeError);
  }
});

test('strict status and reply bytes', () => {
  for (const text of [vectors.updated, vectors.miss]) {
    const raw = Buffer.from(text), item = JSON.parse(text);
    assert.deepEqual(decode(200, raw, one), { code: 'COMMITTED', raw, cut: item.cut,
      ordinal: item.ordinal, result: Buffer.from(item.result, 'hex') });
  }
  for (const text of vectors.badResults) {
    const raw = Buffer.from(text);
    assert.deepEqual(decode(200, raw, one), unknown(raw));
  }
  for (const [status, code] of vectors.errors) {
    const raw = Buffer.from(JSON.stringify({ code }));
    assert.deepEqual(decode(status, raw, one), { code, raw });
    assert.deepEqual(decode(302, raw, one), unknown(raw));
  }
  for (const raw of [Buffer.from('{"code":"DENIED"}'), Buffer.from('{"code":"CANCELLED","code":"CANCELLED"}'), Buffer.from([255])]) {
    assert.deepEqual(decode(409, raw, one), unknown(raw));
  }
});

test('ambiguous, duplicated, encoded and oversized headers are refused', () => {
  assert.deepEqual(responseHeaders(pairs), { status: 200, length: undefined });
  for (const bad of [
    null, new Array(132), [], pairs.slice(0, 3), [':status', '20', ...pairs.slice(2)],
    [...pairs, 'a', 'x'.repeat(16384)], [...pairs, 'wrong name', 'x'], [...pairs, 'a', '\n'],
    [...pairs, 'content-length', '01'], [...pairs, 'content-length', '16385'],
    ...['content-type', 'cache-control', 'content-encoding', 'trailer', 'transfer-encoding'].map(k => [...pairs, k, 'no']),
    pairs.with(5, 'public'), pairs.with(3, 'application/xml'),
  ]) assert.throws(() => responseHeaders(bad), TypeError);
});

function fixture(t, initialize = s => s.emit('remoteSettings')) {
  const s = new EventEmitter();
  s.socket = { authorized: true, getProtocol: () => 'TLSv1.3' };
  s.alpnProtocol = 'h2';
  s.remoteSettings = { maxConcurrentStreams: 32 };
  s.close = () => s.emit('close');
  s.destroy = t.mock.fn(s.close);
  s.requests = [];
  s.request = (headers, { signal }) => {
    const stream = new EventEmitter();
    stream.rstCode = 0;
    stream.close = t.mock.fn(() => stream.emit('close'));
    signal.addEventListener('abort', () => stream.emit('error', new Error('aborted')));
    stream.end = body => {
      s.requests.push({ headers, body, stream });
      s.handler(stream);
    };
    return stream;
  };
  s.handler = stream => {
    stream.emit('response', {}, 0, [...pairs, 'content-length', String(answer.length)]);
    stream.emit('data', answer);
    stream.emit('end');
    stream.emit('close');
  };
  const connector = t.mock.method(http2, 'connect', () => {
    queueMicrotask(() => initialize(s));
    return s;
  });
  return { s, connector };
}

test('only trusted TLS 1.3, ALPN h2 and validated DNS endpoints', async t => {
  for (const host of [false, 'a'.repeat(254), 'https://example.com', 'a..b', 'abc.9', '-a.com']) {
    await assert.rejects(connect({ ...options, host }), TypeError);
  }
  for (const limit of [0, 33, false]) await assert.rejects(connect({ ...options, capacity: limit }), TypeError);
  for (const alteration of [
    s => { s.socket.authorized = false; }, s => { s.alpnProtocol = 'http/1.1'; },
    s => { s.socket.getProtocol = () => 'TLSv1.2'; }, s => s.emit('goaway'), s => s.emit('error'),
  ]) {
    const { s, connector } = fixture(t, session => { alteration(session); session.emit('remoteSettings'); });
    await assert.rejects(connect(options), /connection failed/);
    assert.equal(s.requests.length, 0);
    assert.ok(s.destroy.mock.callCount() > 0);
    connector.mock.restore();
  }
  fixture(t, () => {});
  await assert.rejects(connect({ ...options, timeoutMs: 5 }), /connection failed/);
});

test('one transaction after persistence, controls retain identity, no admission after GOAWAY', async t => {
  const { s, connector } = fixture(t);
  const c = await connect(options);
  assert.equal(connector.mock.callCount(), 1);
  const [origin, settings] = connector.mock.calls[0].arguments;
  assert.equal(origin, 'https://localhost:443');
  assert.equal(settings.rejectUnauthorized, true);
  assert.equal(settings.minVersion, 'TLSv1.3');
  assert.equal(settings.maxVersion, 'TLSv1.3');
  assert.deepEqual(settings.ALPNProtocols, ['h2']);
  const input = Buffer.from(record);
  for (const action of ['transaction', 'lookup', 'cancel']) {
    const got = action === 'transaction' ? await c.transaction(input, 'a', async bytes => {
      assert.deepEqual(bytes, record);
      assert.equal(s.requests.length, 0);
      input.fill(0);
      return true;
    }) : await c[action](record, 'b');
    assert.equal(got.code, 'COMMITTED');
    assert.deepEqual(got.raw, answer);
    const { headers, body } = s.requests.at(-1);
    assert.equal(headers[':path'], '/v1/' + action);
    assert.equal(headers[':method'], 'POST');
    assert.equal(headers.authorization, action === 'transaction' ? 'Bearer a' : 'Bearer b');
    assert.equal(headers['ahadb-request'], one.request);
    assert.equal(headers['ahadb-target'], one.target);
    assert.equal(headers['ahadb-fingerprint'], one.fingerprint);
    assert.match(headers['ahadb-timeout-ms'], /^[1-9][0-9]{0,3}$/);
    assert.equal(body.toString(), action === 'transaction' ? one.body : '');
  }
  s.emit('goaway');
  await assert.rejects(c.lookup(record, 'b'), /unavailable/);
  assert.equal(s.requests.length, 3);
  c.close();
});

test('journal refusal, token checks and unavailable sessions produce no writes', async t => {
  const { s } = fixture(t);
  const c = await connect(options);
  for (const token of [null, '', 'x y', 'x,y', 'x\n', 'x\t', 'x'.repeat(4097)]) {
    await assert.rejects(c.lookup(record, token), TypeError);
  }
  for (const persist of [undefined, () => false, () => 1, async () => { throw new Error('disk'); }]) {
    await assert.rejects(c.transaction(record, 'x', persist));
  }
  await assert.rejects(c.transaction(record, 'x', b => { b.fill(0); return true; }), TypeError);
  s.remoteSettings = undefined;
  await assert.rejects(c.cancel(record, 'x'), /unavailable/);
  s.remoteSettings = { maxConcurrentStreams: 1 };
  assert.deepEqual(await c.transaction(record, 'x', () => {
    s.remoteSettings.maxConcurrentStreams = 0;
    return true;
  }), unknown());
  await assert.rejects(c.cancel(record, 'x'), /unavailable/);
  s.remoteSettings.maxConcurrentStreams = 16;
  const result = await c.transaction(record, 'x', async () => { s.emit('goaway'); return true; });
  assert.deepEqual(result, unknown());
  assert.equal(s.requests.length, 0);
  c.close();
});

test('timeout while persisting retains capacity and never issues a late command', async t => {
  const { s } = fixture(t);
  const c = await connect({ ...options, capacity: 1 });
  const saved = Promise.withResolvers();
  const pending = c.transaction(record, 'x', () => saved.promise, 5);
  assert.deepEqual(await pending, unknown());
  await assert.rejects(c.lookup(record, 'x'), /full/);
  saved.resolve(true);
  await new Promise(resolve => setImmediate(resolve));
  assert.equal(s.requests.length, 0);
  assert.equal((await c.lookup(record, 'x')).code, 'COMMITTED');
  c.close();
});

test('a timeout resets only the affected stream', async t => {
  const { s } = fixture(t);
  const c = await connect(options);
  const respond = s.handler;
  const entered = Promise.withResolvers();
  s.handler = stream => {
    stream.emit('response', {}, 0, pairs);
    stream.emit('data', Buffer.from('part'));
    entered.resolve();
  };
  const stalled = c.transaction(record, 'x', () => true, 50);
  await entered.promise;
  s.handler = respond;
  assert.equal((await c.lookup(record, 'x')).code, 'COMMITTED');
  assert.deepEqual(await stalled, unknown(Buffer.from("part")));
  assert.equal(s.requests.length, 2);
  assert.equal(s.requests[0].stream.close.mock.callCount(), 1);
  c.close();
});

test('bad framing, truncation, resets and throw at dispatch are unknown, one attempt', async t => {
  const { s } = fixture(t);
  const c = await connect(options);
  const bad = [
    stream => stream.emit('trailers'), stream => stream.emit('aborted'), stream => stream.emit('close'),
    stream => stream.emit('headers'), stream => stream.emit('end'), stream => stream.emit('error'),
    stream => stream.emit('response', {}, 0, []),
    stream => { stream.emit('response', {}, 0, pairs); stream.emit('response', {}, 0, pairs); },
    stream => stream.emit('data', Buffer.alloc(16385)),
    stream => { for (let i = 0; i < 1025; i++) stream.emit('data', Buffer.alloc(0)); },
    stream => { stream.emit('response', {}, 0, pairs); stream.rstCode = 1; stream.emit('end'); },
    stream => { stream.emit('response', {}, 0, [...pairs, 'content-length', '9']); stream.emit('end'); },
    stream => { stream.emit('response', {}, 0, pairs); stream.emit('end'); },
    stream => { stream.emit('aborted'); stream.emit('end'); },
  ];
  for (const handler of bad) {
    s.handler = handler;
    assert.equal((await c.lookup(record, 'x')).code, 'UNKNOWN');
  }
  assert.equal(s.requests.length, bad.length);
  s.request = () => { throw new Error('disconnected'); };
  assert.deepEqual(await c.cancel(record, 'x'), unknown());
  c.close();
});

test('late dispatch and late response checks use the absolute deadline', async t => {
  const { s } = fixture(t);
  const c = await connect(options);
  const times = [0, 5000, 0, 1, 5000];
  t.mock.method(performance, 'now', () => times.shift());
  for (let i = 0; i < 2; i++) assert.equal((await c.lookup(record, 'x')).code, 'UNKNOWN');
  assert.equal(s.requests.length, 1);
  c.close();
});
