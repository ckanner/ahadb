/** Durable overload observations. Only the probe writes sdk/acks. The S3 proxy
 * shares raw/ and raw-budget under the original cross-process directory lock. */
import { createHash } from 'node:crypto';
import { mkdir, open, readFile, rmdir, stat } from 'node:fs/promises';
import { setTimeout as delay } from 'node:timers/promises';

const now = () => process.hrtime.bigint();

async function write(path, flags, bytes) {
  const handle = await open(path, flags, 0o600);
  try {
    await handle.writeFile(bytes);
    await handle.sync();
  } finally { await handle.close(); }
}

// Do not release the raw lock (or declare a failed batch done) while any
// sibling still has an outstanding file write.
async function complete(writes) {
  const results = await Promise.allSettled(writes);
  const failure = results.find((result) => result.status === 'rejected');
  if (failure) throw failure.reason;
}

async function store(directory, blobs, limit) {
  if (!blobs.size) return;
  const lock = directory + '/raw-lock', budget = directory + '/raw-budget';
  const deadline = now() + 10_000_000_000n;
  for (;;) {
    try { await mkdir(lock, { mode: 0o700 }); break; }
    catch (error) {
      if (error.code !== 'EEXIST' || now() >= deadline) throw error;
      await delay(5);
    }
  }
  try {
    if (now() >= deadline) throw new Error('raw evidence lock deadline');
    const fresh = [];
    let charge = 0;
    for (const [name, bytes] of blobs) {
      const path = directory + '/' + name;
      try {
        if ((await stat(path)).size !== bytes.length || !(await readFile(path)).equals(bytes))
          throw new Error('raw body identity');
      } catch (error) {
        if (error.code !== 'ENOENT') throw error;
        fresh.push([path, bytes]);
        charge += bytes.length;
      }
    }
    if (fresh.length) {
      const text = await readFile(budget, 'utf8'), used = Number(text);
      if (!/^(0|[1-9][0-9]*)\n$/.test(text) || !Number.isSafeInteger(used) || used + charge > limit)
        throw new Error('raw evidence budget');
      await write(budget, 'w', String(used + charge) + '\n');
      await complete(fresh.map(async ([path, bytes]) => {
        await write(path, 'wx', bytes);
        if ((await stat(path)).size !== bytes.length) throw new Error('raw body identity');
      }));
    }
  } finally { await rmdir(lock); }
}

function empty() { return { blobs: new Map(), lines: new Map(), bytes: 0 }; }

export function overloadJournal(directory, bounds) {
  let batch = empty(), previous = Promise.resolve(), waiting;
  let staged = 0, rows = 0, trace = 0, failure;
  function append(file, fields, key, raw) {
    if (failure) throw failure;
    try {
      if (file !== 'sdk.jsonl' && file !== 'acks.jsonl') throw new Error('unplanned ledger');
      const row = { phase: 'overload', monotonic_ns: now().toString(), ...fields };
      if (key) {
        if (raw.length > bounds.body_bytes) throw new Error('body evidence bound');
        const digest = createHash('sha256').update(raw).digest('hex'), name = 'raw/' + digest;
        row[key] = { file: name, bytes: raw.length, sha256: digest };
        if (!batch.blobs.has(name)) {
          staged += raw.length;
          if (staged > bounds.trace_bytes) throw new Error('staged raw bound');
          batch.bytes += raw.length;
          batch.blobs.set(name, raw);
        }
      }
      const line = JSON.stringify(row) + '\n';
      trace += Buffer.byteLength(line);
      if (++rows > bounds.trace_rows || trace > bounds.trace_bytes) throw new Error('trace evidence budget');
      if (!batch.lines.has(file)) batch.lines.set(file, []);
      batch.lines.get(file).push(line);
    } catch (error) { failure = error; throw error; }
  }

  // There is one immutable batch in flight and at most one collecting behind it.
  // No timer, capacity check or SDK completion determines when a batch starts.
  // Callers await their own durability barrier, never a later unbounded drain.
  function flush() {
    if (failure) throw failure;
    if (waiting) return waiting;
    if (!batch.lines.size) return previous;
    waiting = previous.then(async () => {
      const sealed = batch;
      batch = empty();
      waiting = undefined;
      await store(directory, sealed.blobs, bounds.raw_bytes);
      await complete([...sealed.lines].map(([file, lines]) => write(directory + '/' + file, 'a', lines.join(''))));
      staged -= sealed.bytes;
    });
    previous = waiting; // Rejections also poison every later barrier.
    return waiting;
  }
  return { append, flush };
}
