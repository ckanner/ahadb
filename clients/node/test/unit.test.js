// Pure unit tests. The HTTP/2 request factory never opens a socket here.
import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import { readFileSync } from 'node:fs';
import http2 from 'node:http2';
import { test } from 'node:test';
import { createHash } from 'node:crypto';
import { decodeRead, readRequest, restoreWrite } from '../src/events.js';
import { connect, prepare, prepareEvent, put, putContent, remove, decodeChange, row, search, watch } from '../src/client.js';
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

const payload = Buffer.from('x');
const v = Buffer.alloc(6144);
v.writeFloatLE(1);
const eventParams = { principal: '1/2/9', target: '3/4/5/6', request: '1/11',
  task: 1, expected: 0, operation: '100', change: remove('200', payload) };
const eventRecord = prepareEvent(eventParams);
const change = put('200', '201', '202', Buffer.from('c'), v, Buffer.from('p'));
const rowBytes = row('200', 1);
const searchBytes = search('200', '201', v, 2);
const pageBytes = watch('200');
const hash = data => createHash('sha256').update(data).digest('hex');
const u = (n, width) => Buffer.from(BigInt(n).toString(16).padStart(width * 2, '0'), 'hex');
const cat = (...parts) => Buffer.concat(parts.map(x => typeof x === 'number' ? Buffer.from([x]) : x));
const bad = (data, i, value) => { const copy = Buffer.from(data); copy[i] = value; return copy; };
const END = 0xffffffff;
const pos = (cut, member = 0, event = 0) => cat(u(cut, 8), u(member, 4), u(event, 4));
const terminal = cut => pos(cut, END, END);
const reply = (data = change, position = pos(3), task = 1, revision = 2, operation = 100) =>
  cat(position, u(task, 2), u(revision, 4), u(0xfffffffffffffffbn, 8), u(operation, 16), data);
const cursor = (cut, covered) => cat(u(cut, 8), covered, Buffer.alloc(64, 8));
const page = (upper, covered, entry = Buffer.alloc(0)) =>
  cat(3, u(upper, 8), covered, cursor(upper, covered), entry);
const binary = (cut, data) => Buffer.from('{"cut":"' + cut + '","event_result":"' + data.toString('hex') + '"}');
const read = (query, cut, data) => decodeRead(200, binary(cut, data), readRequest('1/3', query).read);
const hit = (task, score, revision = 2) => {
  const value = Buffer.alloc(8);
  value.writeDoubleBE(score);
  return cat(u(task, 2), u(revision, 4), u(0x8000000000000000n, 8), value);
};

test('independent event journal and query vectors agree across runtimes', () => {
  assert.equal(eventRecord.length, 377);
  assert.equal(hash(eventRecord), 'e357963cd68cddde3caf33ea09b9f84fe2c9fac108f87f967605bab0e9115f88');
  const journal = JSON.parse(eventRecord);
  assert.equal(journal.data.fingerprint, 'e801be86b7ea2134f6e3ae9bef0ab05aa0112ddec08a4dcf67857884c79da75c');
  assert.equal(journal.checksum, '303e46e592b5a9dd9cc82ea64f70defc4daf3d8c9d5b608d506413fa03e5e331');
  assert.equal(hash(change), '009e5132e4921d3636e184ce33d82d72e62749b225956191028727e383c022d4');
  const fields = [[rowBytes, 19, 'bb4cc6f1ebb812e716c191bf1a23a5fd10686c39c876859499714f9c0ed12a68'],
    [searchBytes, 6195, 'd9083ae386a9f656c10398b2f06f89701f50678104b433baed98373d04ffc3d6'],
    [pageBytes, 17, '4bb78a827950413d3ddf61f7596a80a006c98b413430d41621c8a4f036fcd7a8']];
  for (const [input, length, digest] of fields) {
    const q = readRequest('1/12', input);
    assert.equal(input.length, length);
    assert.equal(q.digest, digest);
    assert.equal(q.body.toString(), '{"event_query":"' + input.toString('hex') + '"}');
  }
  assert.deepEqual(decodeChange(eventParams.change), { project: '200', model: null, tag: null,
    content: null, embedding: null, payload });
  assert.deepEqual(decodeChange(change), { project: '200', model: '201', tag: '202',
    content: Buffer.from('c'), embedding: v, payload: Buffer.from('p') });
});

test('nonvector content stays a live row and keeps the exact original journal and watch record', () => {
  const content = Buffer.from([65, 0, 255]), data = Buffer.from([1, 112]);
  const note = putContent('200', content, data);
  assert.equal(note.toString('hex'),
    '61686164622f6368616e67652f310003000000000000000000000000000000c800034100ff00020170');
  assert.deepEqual(decodeChange(note), { project: '200', model: null, tag: null,
    content, embedding: null, payload: data });
  const journal = prepareEvent({ ...eventParams, task: 3, expected: 2, operation: '123', change: note });
  assert.equal(hash(journal), '6b7ccafd030f691a1892992be8f698590ebd6b934a62352fbba796162a81f799');
  const restored = restoreWrite(journal, eventParams.principal, eventParams.target);
  assert.deepEqual(restored.snapshot, journal);
  assert.equal(restored.digest, '08b03311e2744eade3cf0ea63c820a0837a6ffa6ee0a60d6ed137557ec637351');
  assert.deepEqual(Buffer.from(JSON.parse(restored.body).event_claim, 'hex').subarray(22), note);
  assert.deepEqual(read(rowBytes, 3, cat(1, reply(note))).value.change, note);
  assert.deepEqual(read(pageBytes, 3, page(3, terminal(3), reply(note))).value.event.change, note);
  const other = reply(putContent('201', content, data));
  assert.equal(read(rowBytes, 3, cat(1, other)).code, 'UNKNOWN');
  assert.equal(read(pageBytes, 3, page(3, terminal(3), other)).code, 'UNKNOWN');
});

test('content accepts opaque bounded bytes and refuses unknown formats', () => {
  const large = Buffer.alloc(768);
  const data = putContent('200', large, large);
  assert.equal(data.length, 1572);
  assert.deepEqual(decodeChange(data).content, large);
  for (const invalid of [null, new Uint8Array(1), Buffer.alloc(0), Buffer.alloc(769)]) {
    assert.throws(() => putContent('1', invalid, payload), TypeError);
    assert.throws(() => putContent('1', payload, invalid), TypeError);
  }
  for (const invalid of [bad(data, 15, 4), bad(data, 32, 0), data.subarray(0, -1), cat(data, 0)]) {
    assert.throws(() => decodeChange(invalid), TypeError);
  }
});

test('opaque attachment lengths, float32 and id boundaries', () => {
  const top = String((1n << 128n) - 1n), large = Buffer.alloc(768, 0xff), vec = v.subarray(0, 2048);
  const data = put(top, top, top, large, vec, large);
  assert.equal(decodeChange(data).project, top);
  assert.deepEqual(decodeChange(data).embedding, vec);
  assert.equal(search(top, top, vec, 256, top).length, 2099);
  for (const value of [0, -0, Infinity, -Infinity, NaN]) {
    const other = Buffer.alloc(2048);
    other.writeFloatLE(value);
    assert.throws(() => search('1', '2', other, 1), TypeError);
  }
  const invalid = [() => remove('1', Buffer.alloc(769)), () => remove('1', Buffer.alloc(0)),
    () => put('1', '2', '3', payload, v.subarray(1), payload), () => remove('0', payload),
    () => search('1', '2', v, 0), () => search('1', '2', v, 257), () => watch('1', new Uint8Array(88)),
    () => watch('1', Buffer.alloc(87)), () => row('1', 257), () => watch('1', Buffer.alloc(89))];
  for (const make of invalid) assert.throws(make, TypeError);
  for (const input of [null, Buffer.alloc(8193), bad(data, 0, 0), bad(change, 15, 3),
    bad(change, 64, 0xff), cat(change, 0), data.subarray(0, 44), change.subarray(0, -1),
    bad(eventParams.change, 31, 0), bad(eventParams.change, 33, 0)]) {
    assert.throws(() => decodeChange(input), TypeError);
  }
});

test('invalid event proof or query fails before network admission', () => {
  const large = prepareEvent({ ...eventParams, change, task: 256, expected: END });
  const verify = input => restoreWrite(input, eventParams.principal, eventParams.target);
  assert.equal(verify(large).expected, END);
  const original = eventRecord.toString();
  for (const input of [cat(eventRecord, 10), large.subarray(0, -1), Buffer.alloc(17409),
    Buffer.from(original.replace('"1/2/9"', '"1/2/8"')), Buffer.from(original.replace('":2,', '":02,')),
    Buffer.from(original.replace('00010000','0001000')), Buffer.from(original.replace('e801be86','E801be86')),
    Buffer.from(original.replace('303e46e5','403e46e5'))]) {
    assert.throws(() => verify(input), TypeError);
  }
  for (const attrs of [{ task: -0 }, { task: 0 }, { expected: END + 1 }, { operation: '0' },
    { request: '01/2' }, { change: payload }]) {
    assert.throws(() => prepareEvent({ ...eventParams, ...attrs }), TypeError);
  }
  for (const input of [Buffer.alloc(0), bad(rowBytes, 0, 0), cat(rowBytes, 0), bad(rowBytes, 16, 0),
    bad(rowBytes, 18, 0), bad(searchBytes, 32, 0), bad(searchBytes, 50, 0),
    searchBytes.subarray(0, -1), cat(searchBytes, 0), cat(pageBytes, 1)]) {
    assert.throws(() => readRequest('1/1', input), TypeError);
  }
});

test('row replies are bound to the requested task, project and read barrier', () => {
  const found = cat(1, reply());
  const result = read(rowBytes, 3, found);
  assert.deepEqual(result, { code: 'READ', raw: binary(3, found), cut: '3', result: found,
    value: { position: { cut: '3', member: 0, event: 0 }, task: 1, revision: 2, stamp: '-5',
      operation: '100', change } });
  assert.equal(read(rowBytes, 0, Buffer.from([1])).value, null);
  for (const invalid of [cat(1, reply(eventParams.change)), cat(1, reply(change, pos(0))),
    cat(1, reply(change, pos(3, 16))), cat(1, reply(change, pos(3, 0, 1))),
    cat(1, reply(change, terminal(3))), cat(1, reply(change, pos(3), 2)),
    cat(1, reply(change, pos(3), 0)), cat(1, reply(change, pos(3), 257)),
    cat(1, reply(change, pos(3), 1, 0)), cat(1, reply(change, pos(3), 1, 1, 0)),
    cat(1, reply(change, pos(4))), found.subarray(0, -1), cat(found, 0), Buffer.from([2])]) {
    assert.equal(read(rowBytes, 3, invalid).code, 'UNKNOWN');
  }
  assert.equal(read(row('8', 1), 3, found).code, 'UNKNOWN');
});

test('exact search checks sorted unique finite hits including signed zeros', () => {
  const q = search('200', '201', v, 6, '202');
  const result = read(q, 2, cat(2, hit(3, 1), hit(4, 1), hit(2, 0), hit(1, -0), hit(5, -1)));
  assert.deepEqual(result.value.map(item => item.task), [3, 4, 2, 1, 5]);
  assert.deepEqual(result.value[3], { task: 1, revision: 2, stamp: '-9223372036854775808', score: -0 });
  assert.deepEqual(read(q, 0, Buffer.from([2])).value, []);
  for (const input of [hit(1, NaN), hit(1, Infinity), hit(1, 1, 0), hit(0, 0), hit(257, 1),
    cat(hit(1, 1), hit(1, 0)), cat(hit(1, -0), hit(2, 0)), cat(hit(2, 0), hit(1, 0)),
    cat(hit(2, 0), hit(1, 1)), cat(hit(1, 1), hit(2, 0), hit(3, -1)), payload]) {
    assert.equal(read(searchBytes, 3, cat(2, input)).code, 'UNKNOWN');
  }
  assert.equal(read(searchBytes, 0, cat(2, hit(1, 1))).code, 'UNKNOWN');
});

test('pages pin the original upper bound and advance the exact event position', () => {
  const first = read(pageBytes, 3, page(3, pos(2), reply(change, pos(2))));
  assert.equal(first.value.end, false);
  assert.equal(first.value.snapshotCut, '3');
  assert.equal(first.value.event.operation, '100');
  const next = watch('200', first.value.cursor);
  const last = read(next, 4, page(3, terminal(3), reply(eventParams.change)));
  assert.equal(last.value.end, true);
  assert.deepEqual(last.value.event.change, eventParams.change);
  const follow = watch('200', last.value.cursor);
  const empty = read(follow, 4, page(4, terminal(4)));
  assert.equal(empty.value.event, null);
  assert.equal(empty.value.end, true);
  assert.equal(read(pageBytes, 0, page(0, terminal(0))).code, 'READ');
  assert.equal(read(follow, 4, page(4, pos(4), reply(change, pos(4)))).code, 'READ');
  for (const [query, cut, data] of [
    [pageBytes, 2, page(3, terminal(3))], [pageBytes, 4, page(3, terminal(3))],
    [pageBytes, 3, page(3, pos(2))], [pageBytes, 3, page(3, pos(2), reply())],
    [pageBytes, 3, bad(page(3, terminal(3)), 25, 1)], [pageBytes, 3, page(3, terminal(2))],
    [next, 3, page(3, terminal(3))], [next, 4, page(4, terminal(4), reply())],
    [next, 4, page(3, pos(2), reply(change, pos(2)))], [follow, 4, page(3, terminal(3))],
    [follow, 2, page(2, terminal(2))], [follow, 4, page(4, terminal(4), reply())],
  ]) assert.equal(read(query, cut, data).code, 'UNKNOWN');
});

test('read status and body are exact and cannot be mistaken for write outcomes', () => {
  const parsed = readRequest('1/7', pageBytes).read;
  for (const [status, code] of [[409, 'CURSOR_INVALID'], [409, 'IDENTITY_MISMATCH'], [422, 'QUERY_INVALID'],
    [403, 'DENIED'], [429, 'NOT_ADMITTED'], [504, 'UNKNOWN']]) {
    const raw = Buffer.from(JSON.stringify({ code }));
    assert.deepEqual(decodeRead(status, raw, parsed), { code, raw });
  }
  for (const [status, code] of [[410, 'RETIRED'], [409, 'CANCELLED'], [400, 'DENIED']]) {
    const raw = Buffer.from(JSON.stringify({ code }));
    assert.deepEqual(decodeRead(status, raw, parsed), unknown(raw));
  }
  for (const text of ['{}', '{"cut":"3","event_result":"010"}', '{"cut":"03","event_result":"01"}',
    '{"cut":"18446744073709551616","event_result":"01"}', '{"cut":"2","event_result":"AF"}']) {
    const raw = Buffer.from(text);
    assert.deepEqual(decodeRead(200, raw, parsed), unknown(raw));
  }
});

test('event controls always replay the exact body while legacy evidence is opt-in', async t => {
  const { s } = fixture(t);
  const c = await connect({ ...options, principal: eventParams.principal, target: eventParams.target });
  const record = prepareEvent({ ...eventParams, change });
  const saved = Buffer.from(record);
  const tx = c.transaction(record, 'key', async data => {
    assert.deepEqual(data, saved);
    record.fill(0);
    return true;
  });
  assert.equal((await tx).code, 'COMMITTED');
  await c.lookup(saved, 'key');
  await c.cancel(saved, 'key');
  const data = JSON.parse(saved).data;
  assert.deepEqual(s.requests.map(r => r.headers[':path']), ['/v1/transaction', '/v1/lookup', '/v1/cancel']);
  for (const { headers, body } of s.requests) {
    assert.equal(body.toString(), JSON.stringify(data.body));
    assert.equal(headers['ahadb-fingerprint'], data.fingerprint);
  }
  await assert.rejects(c.lookup(saved, 'key', 1000, 1), TypeError);
  await assert.rejects(c.query('1/3', payload, 'key'), TypeError);
  assert.equal(s.requests.length, 3);
  const v1 = prepare(eventParams);
  await c.lookup(v1, 'key', 5000, true);
  assert.equal(s.requests[3].body.toString(), JSON.stringify(JSON.parse(v1).data.body));
  c.close();
});

test('query uses a single stream, separate read bounds and no journal callback', async t => {
  const { s } = fixture(t);
  const c = await connect(options);
  const raw = binary(1, cat(1, reply(change, pos(1))));
  let size = raw.length;
  s.handler = stream => {
    stream.emit('response', {}, 0, [...pairs, 'content-length', String(size)]);
    stream.emit('data', raw.subarray(0, 55));
    stream.emit('data', raw.subarray(55));
    stream.emit('end');
  };
  const result = await c.query('1/12', rowBytes, 'key');
  assert.equal(result.code, 'READ');
  assert.deepEqual(result.value.change, change);
  assert.equal(s.requests[0].headers[':path'], '/v1/query');
  assert.equal(s.requests[0].headers['ahadb-request'], '1/12');
  assert.equal(s.requests[0].body.toString(), readRequest('1/12', rowBytes).body.toString());
  size = 17409;
  assert.equal((await c.query('1/13', rowBytes, 'key', 2000)).code, 'UNKNOWN');
  size = 17408;
  assert.equal((await c.query('1/14', rowBytes, 'key')).code, 'UNKNOWN');
  s.handler = stream => stream.emit('data', Buffer.alloc(17409));
  assert.equal((await c.query('1/15', rowBytes, 'key')).code, 'UNKNOWN');
  assert.equal(s.requests.length, 4);
  c.close();
});
