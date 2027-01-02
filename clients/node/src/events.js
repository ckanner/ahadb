import { createHash } from 'node:crypto';
import { failure, identity, integer, journal, requireValid, restore, unknown } from './wire.js';

const CHANGE = Buffer.from('ahadb/change/1\0');
const EVENT = /^\{"journal":2,"data":\{"principal":"[0-9/]{1,160}","target":"[0-9/]{1,160}","request":"([0-9/]{1,60})","body":(\{"event_claim":"([0-9a-f]{46,16428})"\}),"fingerprint":"([0-9a-f]{64})"\},"checksum":"[0-9a-f]{64}"\}$/;
const READ = /^\{"cut":"(0|[1-9][0-9]{0,19})","event_result":"([0-9a-f]{2,16702})"\}$/;
const END = 0xffffffff;
export const READ_LIMIT = 17 * 1024;

function u16(n) {
  const bytes = Buffer.alloc(2);
  bytes.writeUInt16BE(n);
  return bytes;
}

function id(text) {
  identity(text, 128);
  return Buffer.from(BigInt(text).toString(16).padStart(32, '0'), 'hex');
}

function bytes(value, max) {
  requireValid(Buffer.isBuffer(value) && value.length > 0 && value.length <= max);
  return Buffer.from(value);
}

function field(value) {
  const part = bytes(value, 768);
  return Buffer.concat([u16(part.length), part]);
}

function vector(value) {
  const data = bytes(value, 6144);
  requireValid(data.length === 2048 || data.length === 6144);
  let nonzero = false;
  for (let i = 0; i < data.length; i += 4) {
    const v = data.readFloatLE(i);
    requireValid(Number.isFinite(v));
    if (v !== 0) nonzero = true;
  }
  requireValid(nonzero);
  return data;
}

class Reader {
  constructor(data) { this.rest = data; }
  take(width) {
    requireValid(this.rest.length >= width);
    const part = this.rest.subarray(0, width);
    this.rest = this.rest.subarray(width);
    return part;
  }
  identifier() {
    const value = BigInt('0x' + this.take(16).toString('hex'));
    requireValid(value > 0n);
    return String(value);
  }
  field(max) { return bytes(this.take(this.take(2).readUInt16BE()), max); }
}

export function put(project, model, tag, content, embedding, payload) {
  const data = vector(embedding);
  return Buffer.concat([CHANGE, Buffer.from([1]), id(project), id(model), id(tag), field(content),
    u16(data.length), data, field(payload)]);
}

export function putContent(project, content, payload) {
  return Buffer.concat([CHANGE, Buffer.from([3]), id(project), field(content), field(payload)]);
}

export function remove(project, payload) {
  return Buffer.concat([CHANGE, Buffer.from([2]), id(project), field(payload)]);
}

export function decodeChange(change) {
  const r = new Reader(bytes(change, 8192));
  requireValid(r.take(CHANGE.length).equals(CHANGE));
  const kind = r.take(1)[0], project = r.identifier();
  let model = null, tag = null, content = null, embedding = null;
  if (kind === 1) {
    model = r.identifier();
    tag = r.identifier();
    content = r.field(768);
    embedding = vector(r.field(6144));
  } else if (kind === 3) {
    content = r.field(768);
  } else {
    requireValid(kind === 2);
  }
  const payload = r.field(768);
  requireValid(r.rest.length === 0);
  return { project, model, tag, content, embedding, payload };
}

export function prepareEvent({ principal, target, request, task, expected, operation, change }) {
  integer(task, 1, 256);
  integer(expected, 0, END);
  const revision = Buffer.alloc(4);
  revision.writeUInt32BE(expected);
  const data = bytes(change, 8192);
  decodeChange(data);
  const binary = Buffer.concat([u16(task), revision, id(operation), data]);
  const digest = createHash('sha256').update('ahadb/claim/2\0').update(binary).digest('hex');
  return journal(2, principal, target, request, '{"event_claim":"' + binary.toString('hex') + '"}', digest);
}

/** Rebuild the exact journal before dispatch, including the original result identity. */
export function restoreWrite(record, principal, target) {
  const snapshot = bytes(record, 17 * 1024);
  const text = snapshot.toString('latin1');
  if (!text.startsWith('{"journal":2,')) return restore(snapshot, principal, target);
  const match = EVENT.exec(text);
  requireValid(match);
  const [, request, body, encoded, digest] = match;
  const r = new Reader(Buffer.from(encoded, 'hex'));
  const task = r.take(2).readUInt16BE(), expected = r.take(4).readUInt32BE();
  const operation = r.identifier();
  requireValid(snapshot.equals(prepareEvent({ principal, target, request, task, expected, operation, change: r.rest })));
  return { snapshot, request, body: Buffer.from(body), digest, task, expected, event: true };
}

export function row(project, task) {
  integer(task, 1, 256);
  return Buffer.concat([Buffer.from([1]), id(project), u16(task)]);
}

export function search(project, model, embedding, k, tag = null) {
  integer(k, 1, 256);
  return Buffer.concat([Buffer.from([2]), id(project), id(model), tag === null ? Buffer.alloc(16) : id(tag),
    u16(k), vector(embedding)]);
}

export function watch(project, cursor = null) {
  requireValid(cursor === null || (Buffer.isBuffer(cursor) && cursor.length === 88));
  return Buffer.concat([Buffer.from([3]), id(project), cursor ?? Buffer.alloc(0)]);
}

export function readRequest(request, query) {
  identity(request, 64, 128);
  const data = bytes(query, 6195);
  const r = new Reader(data);
  const op = r.take(1)[0], project = r.identifier();
  const read = { op, project };
  if (op === 1) {
    read.task = r.take(2).readUInt16BE();
    requireValid(row(project, read.task).equals(data));
  } else if (op === 2) {
    r.identifier();
    r.take(16); // Every u128 is valid here. Zero denotes all tags.
    read.k = r.take(2).readUInt16BE();
    integer(read.k, 1, 256);
    vector(r.rest);
  } else {
    requireValid(op === 3);
    read.cursor = r.rest.length ? r.rest : null;
    requireValid(watch(project, read.cursor).equals(data));
  }
  const digest = createHash('sha256').update('ahadb/query/1\0').update(data).digest('hex');
  return { request, read, digest, body: Buffer.from('{"event_query":"' + data.toString('hex') + '"}') };
}

function position(r, upper) {
  const cut = r.take(8).readBigUInt64BE();
  const member = r.take(4).readUInt32BE(), event = r.take(4).readUInt32BE();
  requireValid((cut >= 1n && cut <= upper && member < 16 && event === 0) ||
    (cut === upper && member === END && event === END));
  return { cut: String(cut), member, event };
}

function record(data, upper, read) {
  const r = new Reader(data);
  const pos = position(r, upper);
  const task = r.take(2).readUInt16BE(), revision = r.take(4).readUInt32BE();
  const stamp = String(r.take(8).readBigInt64BE()), operation = r.identifier();
  requireValid(pos.event === 0 && task > 0 && task <= 256 && revision > 0);
  const change = decodeChange(r.rest);
  requireValid(change.project === read.project);
  if (read.op === 1) requireValid(task === read.task && change.content !== null);
  return { position: pos, task, revision, stamp, operation, change: r.rest };
}

function hits(data, cut, k) {
  requireValid(!data.length || (cut > 0n && data.length % 22 === 0 && data.length <= k * 22));
  const out = [], seen = new Set();
  for (let i = 0; i < data.length; i += 22) {
    const task = data.readUInt16BE(i), revision = data.readUInt32BE(i + 2);
    const stamp = String(data.readBigInt64BE(i + 6)), score = data.readDoubleBE(i + 14);
    requireValid(task > 0 && task <= 256 && revision > 0 && Number.isFinite(score) && !seen.has(task));
    const prior = out.at(-1);
    // Match Rust's total_cmp, where +0 sorts ahead of -0 in descending order.
    if (prior) requireValid(prior.score > score || (Object.is(prior.score, score) && prior.task < task) ||
      (Object.is(prior.score, 0) && Object.is(score, -0)));
    seen.add(task);
    out.push({ task, revision, stamp, score });
  }
  return out;
}

function page(data, cut, read) {
  const r = new Reader(data);
  const upper = r.take(8).readBigUInt64BE();
  const covered = position(r, upper), cursor = r.take(88);
  requireValid(upper <= cut && cursor.subarray(0, 24).equals(data.subarray(0, 24)));
  const event = r.rest.length ? record(r.rest, upper, read) : null;
  const end = covered.member === END;
  requireValid(end || (event && r.rest.subarray(0, 16).equals(data.subarray(8, 24))));
  // The service authenticates the cursor. Locally verify bounds and progress.
  if (read.cursor === null) {
    requireValid(upper === cut);
  } else {
    const old = new Reader(read.cursor);
    const snapshot = old.take(8).readBigUInt64BE();
    const prior = position(old, snapshot);
    if (prior.member === END) requireValid(snapshot <= upper && upper === cut);
    else requireValid(snapshot === upper && event);
    if (event) requireValid(r.rest.subarray(0, 16).compare(read.cursor.subarray(8, 24)) > 0);
  }
  return { snapshotCut: String(upper), covered, cursor, event, end };
}

export function decodeRead(status, raw, read) {
  const text = raw.toString('latin1');
  if (status !== 200) return failure(status, text, raw, true);
  try {
    const match = READ.exec(text);
    requireValid(match && match[2].length % 2 === 0 && BigInt(match[1]) < (1n << 64n));
    const result = Buffer.from(match[2], 'hex'), cut = BigInt(match[1]);
    requireValid(result[0] === read.op);
    const data = result.subarray(1);
    let value;
    if (read.op === 1) value = data.length ? record(data, cut, read) : null;
    else if (read.op === 2) value = hits(data, cut, read.k);
    else value = page(data, cut, read);
    return { code: 'READ', raw, cut: match[1], result, value };
  } catch {
    return unknown(raw);
  }
}
