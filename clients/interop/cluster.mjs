// One fresh HTTP/2 session per child. No credentials in command lines or receipts.
import { createInterface } from 'node:readline';
import { closeSync, fsyncSync, openSync, readFileSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { connect, prepare } from '../node/src/client.js';

const [dir, port, action, ...ids] = process.argv.slice(2);
const lines = createInterface({ input: process.stdin })[Symbol.asyncIterator]();
const token = (await lines.next()).value;
const principal = '1/2/3', target = '4/5/6/7';
const client = await connect({ host: 'localhost', port: Number(port), principal, target,
  ca: readFileSync(join(dir, 'public.pem')) });

function insert(name, raw) {
  const fd = openSync(name, 'wx', 0o600);
  try {
    writeFileSync(fd, raw);
    fsyncSync(fd);
  } finally {
    closeSync(fd);
  }
  const root = openSync(dir, 'r');
  try { fsyncSync(root); } finally { closeSync(root); }
  return true;
}

async function call(id) {
  const filename = join(dir, 'request-' + id);
  let reply;
  if (action === 'lookup') {
    reply = await client.lookup(readFileSync(filename), token);
  } else if (action === 'issue') {
    const raw = prepare({ principal, target, request: '1/' + id, expected: 0,
      task: id === '14' ? 1 : Number(id) - 6, operation: id });
    reply = await client.transaction(raw, token, bytes => insert(filename, bytes));
  } else {
    throw new Error('unexpected client mode');
  }
  return [Number(id), reply.code, reply.raw.toString('hex')];
}

try {
  console.log('ready');
  if ((await lines.next()).value !== 'go') throw new Error('barrier closed');
  console.log(JSON.stringify(await Promise.all(ids.map(call))));
} finally {
  client.close();
}
