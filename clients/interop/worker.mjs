// A new process for each phase. Only journal bytes survive between writers and readers.
import { closeSync, fsyncSync, openSync, readFileSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { connect, prepare } from '../node/src/client.js';

const [directory, port, mode, group] = process.argv.slice(2);
const base = Number(group), principal = '1/2/3', target = '4/5/6/7', token = 'synthetic';
const path = id => join(directory, 'attempt-' + id);
const config = { host: 'localhost', port: Number(port), principal, target };

function save(id, bytes) {
  const fd = openSync(path(id), 'wx', 0o600);
  try {
    writeFileSync(fd, bytes);
    fsyncSync(fd);
  } finally {
    closeSync(fd);
  }
  const root = openSync(directory, 'r');
  try { fsyncSync(root); } finally { closeSync(root); }
  return true;
}

function report(id, action, reply) {
  return { id, action, code: reply.code, raw: reply.raw.toString('hex'), cut: reply.cut ?? null,
    ordinal: reply.ordinal ?? null, result: reply.result?.toString('hex') ?? null };
}

async function run() {
  if (mode === 'untrusted') {
    try { (await connect(config)).close(); } catch (error) {
      if (error.message !== 'ahadb connection failed') throw error;
      return [];
    }
    throw new Error('untrusted endpoint accepted');
  }
  const client = await connect({ ...config, ca: readFileSync(join(directory, 'cert.pem')) });
  async function issue(id, timeout) {
    const record = prepare({ principal, target, request: '1/' + id, task: 1, expected: 0, operation: String(id) });
    const reply = await client.transaction(record, token, bytes => save(id, bytes), timeout);
    return report(id, 'transaction', reply);
  }
  async function control(id, action = 'lookup') {
    const reply = await client[action](readFileSync(path(id)), token);
    return report(id, action, reply);
  }
  try {
    if (mode === 'issue') {
      const rows = await Promise.all(Array.from({ length: 8 }, (_, i) => issue(base + i + 1, 10000)));
      // Negative control. A second exclusive insert must fail before any POST.
      try { await issue(base + 1, 10000); } catch (error) {
        if (error.code !== 'EEXIST') throw error;
        return rows;
      }
      throw new Error('duplicate journal accepted');
    }
    if (mode === 'resolve') {
      const rows = await Promise.all(Array.from({ length: 4 }, (_, i) => control(base + i + 1)));
      if (rows.at(-1).code !== 'UNKNOWN') throw new Error('cancel requires an unresolved attempt');
      rows.push(await control(base + 4, 'cancel'));
      return rows;
    }
    if (mode === 'timeout') return [await issue(base + 1, 1500), await control(base + 1)];
    throw new Error('unexpected phase');
  } finally {
    client.close();
  }
}

console.log(JSON.stringify({ pid: process.pid, rows: await run() }));
