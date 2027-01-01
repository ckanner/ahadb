// TLS wire oracle. All response bytes are fixtures, with no commit authority.
import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { createHash } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { constants, createSecureServer } from 'node:http2';
import { join } from 'node:path';
import { promisify } from 'node:util';

const [python, root] = process.argv.slice(2);
const vectors = JSON.parse(readFileSync(new URL('../vectors.json', import.meta.url)));
const server = createSecureServer({
  key: readFileSync(join(root, 'key.pem')), cert: readFileSync(join(root, 'cert.pem')),
  allowHTTP1: true, minVersion: 'TLSv1.3', maxVersion: 'TLSv1.3',
  settings: { maxConcurrentStreams: 32 }, maxHeaderListPairs: 65,
});
server.maxConnections = 32;
const sockets = new Set(), pending = [], arrivals = new Map(), outcomes = new Map();
const faults = [], pids = new Set();
let phase, refused = 0;
server.on('tlsClientError', () => {
  if (phase === 'untrusted') refused++;
});
server.on('connection', socket => {
  sockets.add(socket);
  socket.on('close', () => sockets.delete(socket));
});

function reply(response, status, bytes) {
  const headers = { 'content-type': 'application/json', 'cache-control': 'no-store',
    'content-length': String(Buffer.byteLength(bytes)) };
  if (status === 302) headers.location = '/v1/transaction';
  response.writeHead(status, headers);
  response.end(bytes);
}

function answer({ id, action, response }) {
  const suffix = id % 100;
  if (action === 'cancel') return reply(response, 409, '{"code":"CANCELLED"}');
  if (action === 'lookup') {
    if (suffix === 4) return reply(response, 504, '{"code":"UNKNOWN"}');
    return reply(response, 200, suffix === 3 ? vectors.miss : vectors.updated);
  }
  if (phase === 'timeout') return; // The client must enforce its own deadline.
  switch (suffix) {
    case 1: // The complete original reached the server, but no result returns.
      if (response.stream) response.stream.close(constants.NGHTTP2_CANCEL);
      else response.socket.destroy();
      return;
    case 2: return reply(response, 200, vectors.updated);
    case 3: return reply(response, 200, vectors.miss);
    case 4: return reply(response, 302, '{"code":"NOT_ADMITTED"}');
    case 5: return reply(response, 429, '{"code":"NOT_ADMITTED"}');
    case 6: return reply(response, 409, '{"code":"IDENTITY_MISMATCH"}');
    case 7: return reply(response, 403, '{"code":"DENIED"}');
    case 8: return reply(response, 200, vectors.badResults[2]);
    default: assert.fail('unplanned transaction');
  }
}

function observe(req, response, body) {
  assert.equal(req.socket.remoteAddress, '127.0.0.1');
  assert.equal(req.socket.getProtocol(), 'TLSv1.3');
  assert.equal(req.method, 'POST');
  assert.equal(phase === 'untrusted', false);
  const action = /^\/v1\/(transaction|lookup|cancel)$/.exec(req.url)[1];
  const fields = req.headers;
  assert.ok(fields.authorization === 'Bearer synthetic');
  assert.equal(fields['content-type'], 'application/json');
  assert.equal(fields['content-length'], String(body.length));
  assert.equal(fields['ahadb-target'], '4/5/6/7');
  assert.match(fields['ahadb-request'], /^1\/[1-4]0[1-8]$/);
  assert.match(fields['ahadb-timeout-ms'], /^[1-9][0-9]{0,4}$/);
  const timeout = phase === 'timeout' && action === 'transaction' ? 1500 : phase === 'issue' ? 10000 : 5000;
  assert.ok(Number(fields['ahadb-timeout-ms']) <= timeout);
  const id = Number(fields['ahadb-request'].split('/')[1]);
  const group = Math.floor(id / 100);
  const node = phase === 'resolve' ? group === 1 : group % 2 === 0;
  assert.equal(req.socket.alpnProtocol, node ? 'h2' : 'http/1.1');
  assert.equal(req.httpVersion, node ? '2.0' : '1.1');
  const original = '{"claim":{"task":1,"expected":0,"operation":"' + id + '"}}';
  const digest = createHash('sha256').update('ahadb/claim/1\0').update(original).digest('hex');
  assert.equal(fields['ahadb-fingerprint'], digest);
  assert.deepEqual(body, Buffer.from(action === 'transaction' ? original : ''));
  const saved = readFileSync(join(root, 'attempt-' + id), 'utf8');
  const data = { principal: '1/2/3', target: '4/5/6/7', request: '1/' + id,
    body: JSON.parse(original), fingerprint: digest };
  const checksum = createHash('sha256').update('ahadb/journal/1\0').update(JSON.stringify(data)).digest('hex');
  assert.equal(saved, JSON.stringify({ journal: 1, data, checksum }));
  const key = id + '/' + action;
  assert.ok(!arrivals.has(key), 'duplicate wire attempt ' + key);
  if (action === 'cancel') assert.ok(arrivals.has(id + '/lookup'));
  if (action === 'lookup') assert.ok(arrivals.has(id + '/transaction'));
  arrivals.set(key, { phase, node, connection: req.socket.remotePort, stream: req.stream?.id });
  const item = { id, action, response };
  if (phase === 'issue') {
    assert.equal(action, 'transaction');
    pending.push(item);
    // Hold all 12 original calls across two processes, release in reverse.
    if (pending.length === 12) for (const row of pending.toReversed()) answer(row);
  } else {
    answer(item);
  }
}

server.on('request', (request, response) => {
  const parts = [];
  let size = 0;
  request.on('data', bytes => {
    size += bytes.length;
    if (size > 1024) request.destroy();
    else parts.push(bytes);
  });
  request.on('end', () => {
    try { observe(request, response, Buffer.concat(parts)); } catch (error) {
      faults.push(error);
      request.destroy();
    }
  });
});

async function worker(node, group) {
  const { stdout } = await promisify(execFile)(node ? process.execPath : python,
    [node ? 'worker.mjs' : 'worker.py', root, String(server.address().port), phase, String(group)],
    { timeout: 16000, maxBuffer: 65536, killSignal: 'SIGKILL' });
  const { pid, rows } = JSON.parse(stdout);
  assert.equal(pids.has(pid), false);
  pids.add(pid);
  for (const row of rows) {
    const key = row.id + '/' + row.action;
    assert.equal(outcomes.has(key), false);
    assert.equal(arrivals.get(key).node, node);
    outcomes.set(key, row);
  }
}

async function run(name, pythonGroup, nodeGroup) {
  phase = name;
  const done = await Promise.allSettled([worker(false, pythonGroup), worker(true, nodeGroup)]);
  if (faults.length) throw faults[0];
  for (const item of done) if (item.status === 'rejected') throw item.reason;
}

function expect(id, action, code, raw = '') {
  const key = id + '/' + action;
  const success = code === 'COMMITTED' ? JSON.parse(raw) : {};
  assert.deepEqual(outcomes.get(key), {
    id, action, code, raw: Buffer.from(raw).toString('hex'), cut: success.cut ?? null,
    ordinal: success.ordinal ?? null, result: success.result ?? null,
  });
}

await new Promise(resolve => server.listen(0, '127.0.0.1', resolve));
try {
  await run('issue', 100, 200);
  await run('resolve', 200, 100);
  await run('timeout', 300, 400);
  await run('untrusted', 100, 200);
  assert.equal(pids.size, 8);
  assert.equal(refused, 2);
  assert.equal(arrivals.size, 26);
  assert.equal(outcomes.size, 26);
  for (const base of [100, 200]) {
    expect(base + 1, 'transaction', 'UNKNOWN');
    expect(base + 2, 'transaction', 'COMMITTED', vectors.updated);
    expect(base + 3, 'transaction', 'COMMITTED', vectors.miss);
    expect(base + 4, 'transaction', 'UNKNOWN', '{"code":"NOT_ADMITTED"}');
    expect(base + 1, 'lookup', 'COMMITTED', vectors.updated);
    expect(base + 2, 'lookup', 'COMMITTED', vectors.updated);
    expect(base + 3, 'lookup', 'COMMITTED', vectors.miss);
    expect(base + 4, 'lookup', 'UNKNOWN', '{"code":"UNKNOWN"}');
    expect(base + 4, 'cancel', 'CANCELLED', '{"code":"CANCELLED"}');
  }
  expect(205, 'transaction', 'NOT_ADMITTED', '{"code":"NOT_ADMITTED"}');
  expect(206, 'transaction', 'IDENTITY_MISMATCH', '{"code":"IDENTITY_MISMATCH"}');
  expect(207, 'transaction', 'DENIED', '{"code":"DENIED"}');
  expect(208, 'transaction', 'UNKNOWN', vectors.badResults[2]);
  for (const id of [301, 401]) {
    expect(id, 'transaction', 'UNKNOWN');
    expect(id, 'lookup', 'COMMITTED', vectors.updated);
  }
  for (const [name, h1, h2] of [['issue', 4, 8], ['resolve', 5, 5], ['timeout', 2, 2]]) {
    const rows = [...arrivals.values()].filter(row => row.phase === name);
    const streams = rows.filter(row => row.node), sockets = rows.filter(row => !row.node);
    assert.equal(new Set(sockets.map(row => row.connection)).size, h1);
    assert.equal(new Set(streams.map(row => row.connection)).size, 1);
    assert.equal(new Set(streams.map(row => row.stream)).size, h2);
  }
  console.log('TLS 1.3 verified. 8 client processes, 11 HTTPS/1.1 attempts, 15 HTTP/2 streams on 3 sessions.');
  console.log('12 simultaneous originals, two cross-language restarts, two deadlines, no duplicate POST.');
} finally {
  for (const socket of sockets) socket.destroy();
  server.close();
}
