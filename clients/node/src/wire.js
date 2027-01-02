import { createHash } from 'node:crypto';

export const LIMIT = 16 * 1024;
const RECORD = /^\{"journal":1,"data":\{"principal":"[0-9/]+","target":"[0-9/]+","request":"([0-9/]+)","body":(\{"claim":\{"task":([0-9]{1,3}),"expected":([0-9]{1,10}),"operation":"([0-9]{1,39})"\}\}),"fingerprint":"([0-9a-f]{64})"\},"checksum":"[0-9a-f]{64}"\}$/;
const SUCCESS = /^\{"cut":"([1-9][0-9]{0,19})","ordinal":([0-9]|1[0-5]),"result":"([0-9a-f]{18}|[0-9a-f]{30})"\}$/;
const ERRORS = new Map([
  [400, ['NOT_ADMITTED']], [404, ['NOT_ADMITTED']], [405, ['NOT_ADMITTED']],
  [408, ['NOT_ADMITTED']], [413, ['NOT_ADMITTED']], [429, ['NOT_ADMITTED']],
  [431, ['NOT_ADMITTED']], [403, ['DENIED']], [409, ['CANCELLED', 'IDENTITY_MISMATCH']],
  [410, ['RETIRED']], [504, ['UNKNOWN']],
]);

const READ_ERRORS = new Map(ERRORS);
READ_ERRORS.delete(410);
READ_ERRORS.set(409, ['IDENTITY_MISMATCH', 'CURSOR_INVALID']);
READ_ERRORS.set(422, ['QUERY_INVALID']);

export function requireValid(valid) {
  if (!valid) throw new TypeError('invalid ahadb input or response');
}

export function integer(n, low, high) {
  requireValid(Number.isSafeInteger(n) && !Object.is(n, -0) && n >= low && n <= high);
}

export function identity(text, ...bits) {
  requireValid(typeof text === 'string' && text.length <= 160);
  const fields = text.split('/');
  requireValid(fields.length === bits.length);
  for (let i = 0; i < fields.length; i++) {
    requireValid(/^[1-9][0-9]{0,38}$/.test(fields[i]) && BigInt(fields[i]) < (1n << BigInt(bits[i])));
  }
}

/** Stable journal bytes. The token and endpoint are never included. */
export function prepare({ principal, target, request, task, expected, operation }) {
  identity(operation, 128);
  integer(task, 1, 256);
  integer(expected, 0, 0xffffffff);
  const body = '{"claim":{"task":' + task + ',"expected":' + expected + ',"operation":"' + operation + '"}}';
  const digest = createHash('sha256').update('ahadb/claim/1\0').update(body).digest('hex');
  return journal(1, principal, target, request, body, digest);
}

export function journal(version, principal, target, request, body, digest) {
  identity(principal, 128, 128, 128);
  identity(target, 128, 128, 128, 128);
  identity(request, 64, 128);
  const data = '{"principal":"' + principal + '","target":"' + target + '","request":"' +
    request + '","body":' + body + ',"fingerprint":"' + digest + '"}';
  const checksum = createHash('sha256').update('ahadb/journal/' + version + '\0').update(data).digest('hex');
  return Buffer.from('{"journal":' + version + ',"data":' + data + ',"checksum":"' + checksum + '"}');
}

export function restore(record, principal, target) {
  requireValid(Buffer.isBuffer(record) && record.length <= 1024);
  const snapshot = Buffer.from(record);
  const match = RECORD.exec(snapshot.toString('latin1'));
  requireValid(match);
  const [, request, original, t, v, operation, digest] = match;
  const task = Number(t), expected = Number(v);
  requireValid(snapshot.equals(prepare({ principal, target, request, task, expected, operation })));
  return { snapshot, request, body: Buffer.from(original), digest, task, expected };
}

export function responseHeaders(pairs, bodyLimit = LIMIT) {
  requireValid(Array.isArray(pairs) && pairs.length <= 130);
  const h = new Map();
  let size = 0;
  for (let i = 0; i < pairs.length; i += 2) {
    const k = pairs[i], value = pairs[i + 1];
    requireValid(!h.has(k) && /^(?::status|[a-z0-9-]+)$/.test(k) &&
      typeof value === 'string' && /^[ -~]+$/.test(value));
    size += 32 + k.length + value.length;
    h.set(k, value);
  }
  requireValid(size <= LIMIT && /^[1-5][0-9]{2}$/.test(h.get(':status')));
  requireValid(!h.has('transfer-encoding') && !h.has('content-encoding') && !h.has('trailer'));
  requireValid(h.get('content-type') === 'application/json' && h.get('cache-control') === 'no-store');
  const length = h.get('content-length');
  requireValid(length === undefined || (/^[1-9][0-9]{0,4}$/.test(length) && Number(length) <= bodyLimit));
  return { status: Number(h.get(':status')), length };
}

export function unknown(raw = Buffer.alloc(0)) {
  return { code: 'UNKNOWN', raw };
}

export function decode(status, raw, { task, expected }) {
  const text = raw.toString('latin1');
  if (status === 200) {
    const match = SUCCESS.exec(text);
    if (match && BigInt(match[1]) < (1n << 64n)) {
      const result = Buffer.from(match[3], 'hex');
      const miss = result.length === 9 && result[0] === 0;
      const updated = result.length === 15 && result[0] === 1 &&
        result.readUInt16BE(1) === task && result.readUInt32BE(3) === expected + 1;
      if (miss || updated) {
        return { code: 'COMMITTED', raw, cut: match[1], ordinal: Number(match[2]), result };
      }
    }
  }
  return failure(status, text, raw, false);
}

export function failure(status, text, raw, query) {
  const errors = query ? READ_ERRORS : ERRORS;
  for (const code of errors.get(status) ?? []) {
    if (text === '{"code":"' + code + '"}') return { code, raw };
  }
  return unknown(raw);
}
