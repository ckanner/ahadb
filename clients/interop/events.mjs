// Real HTTP/2 consumer. Only synthetic data and returned cursors cross the journal.
import assert from 'node:assert/strict';
import { closeSync, fsyncSync, openSync, readFileSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { createInterface } from 'node:readline';
import { connect, decodeChange, prepareEvent, put, putContent, row, search, watch } from '../node/src/client.js';

const [dir, port, mode] = process.argv.slice(2);
const lines = createInterface({ input: process.stdin })[Symbol.asyncIterator]();
const token = (await lines.next()).value;
const principal = '1/2/3', target = '4/5/6/7';
const client = await connect({ host: 'localhost', port: Number(port), principal, target,
  ca: readFileSync(join(dir, 'public.pem')) });

function save(name, bytes) {
  const file = openSync(join(dir, name), 'wx', 0o600);
  try { writeFileSync(file, bytes); fsyncSync(file); } finally { closeSync(file); }
  const parent = openSync(dir, 'r');
  try { fsyncSync(parent); } finally { closeSync(parent); }
  return true;
}

function vector(task) {
  const bytes = Buffer.alloc(task < 3 ? 6144 : 2048);
  bytes.writeFloatLE(task % 2 ? 1 : -1);
  return bytes;
}

function change(task) {
  return put('200', task < 3 ? '201' : '203', '202', Buffer.from([0, task, 255]),
    vector(task), Buffer.from([task, 0, 254]));
}

function journal(task) {
  const operation = String(task + 100);
  return prepareEvent({ principal, target, request: '1/' + operation, task, expected: 0,
    operation, change: change(task) });
}

async function issue(task) {
  const bytes = journal(task);
  const answer = await client.transaction(bytes, token, raw => {
    assert.deepEqual(raw, bytes);
    return save('tx-' + task, raw);
  });
  assert.equal(answer.code, 'COMMITTED');
  assert.equal(answer.result[0], 1);
  return [task, answer.raw.toString('hex')];
}

async function read(id, query) {
  const r = await client.query('1/' + id, query, token);
  assert.equal(r.code, 'READ');
  return r.value;
}

async function content() {
  const text = putContent('200', Buffer.concat([Buffer.from('第一版'), Buffer.from([0, 255])]),
    Buffer.from('changed'));
  const original = prepareEvent({ principal, target, request: '1/306', task: 3, expected: 1,
    operation: '306', change: text });
  assert.deepEqual(original, readFileSync(join(dir, 'tx-306')));
  const resolved = await client.lookup(original, token);
  assert.equal(resolved.code, 'COMMITTED');
  assert.deepEqual(resolved.raw, readFileSync(join(dir, 'ack-306')));
  const live = await read(801, row('200', 3));
  assert.equal(live.revision, 2);
  assert.deepEqual(live.change, text);
  const { model, tag, embedding } = decodeChange(live.change);
  assert.deepEqual([model, tag, embedding], [null, null, null]);
  assert.deepEqual(await read(802, search('200', '203', vector(3), 2, '202')), []);
  const bytes = prepareEvent({ principal, target, request: '1/308', task: 3, expected: 2,
    operation: '308', change: putContent('200', Buffer.from([255, 0]), Buffer.from('第二版')) });
  const ack = await client.transaction(bytes, token, raw => {
    assert.deepEqual(raw, bytes);
    return save('tx-308', raw);
  });
  assert.equal(ack.code, 'COMMITTED');
  assert.equal(ack.result[0], 1);
  return ack.raw.toString('hex');
}

async function recover() {
  for (const task of [1, 2, 3, 4]) {
    const original = readFileSync(join(dir, 'tx-' + task));
    assert.deepEqual(original, journal(task));
    const resolved = await client.lookup(original, token);
    assert.equal(resolved.code, 'COMMITTED');
    assert.deepEqual(resolved.raw, readFileSync(join(dir, 'ack-' + task)));
  }
  assert.equal((await client.lookup(readFileSync(join(dir, 'tx-6')), token)).code, 'CANCELLED');
  const deleted = await read(701, row('200', 1));
  assert.equal(deleted, null);
  const live = await read(702, row('200', 3));
  assert.equal(live.revision, 1);
  assert.deepEqual(live.change, change(3));
  const hits = await read(703, search('200', '203', vector(3), 2, '202'));
  assert.deepEqual(hits.map(h => [h.task, h.score]), [[3, 1], [4, -1]]);
  const page = await read(704, watch('200', readFileSync(join(dir, 'resume'))));
  assert.equal(page.end, false);
  assert.deepEqual(page.event.change, change(page.event.task));
  return { task: page.event.task, cut: page.snapshotCut, cursor: page.cursor.toString('hex') };
}

try {
  console.log('ready');
  assert.equal((await lines.next()).value, 'go');
  assert.ok(['issue', 'recover', 'content'].includes(mode));
  console.log(JSON.stringify(mode === 'issue' ? await Promise.all([2, 4].map(issue)) :
    mode === 'content' ? await content() : await recover()));
} finally {
  client.close();
}
