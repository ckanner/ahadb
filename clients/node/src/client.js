import http2 from 'node:http2';
import { decode, identity, integer, LIMIT, requireValid, responseHeaders, unknown } from './wire.js';
import { decodeRead, readRequest, READ_LIMIT, restoreWrite } from './events.js';

export { prepareEvent, put, putContent, remove, decodeChange, row, search, watch } from './events.js';
export { prepare } from './wire.js';

// Wait for authenticated TLS and peer settings before accepting any command.
export async function connect({ host, port, principal, target, ca, capacity = 32, timeoutMs = 5000 }) {
  requireValid(typeof host === 'string' && host.length <= 253);
  const labels = host.split('.');
  for (const label of labels) requireValid(/^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$/.test(label));
  requireValid(/^[a-z]/.test(labels.at(-1)) && new URL('https://' + host).hostname === host);
  integer(port, 1, 65535);
  identity(principal, 128, 128, 128);
  identity(target, 128, 128, 128, 128);
  integer(capacity, 1, 32);
  integer(timeoutMs, 1, 0x7fffffff);
  const session = http2.connect('https://' + host + ':' + port, {
    ca, rejectUnauthorized: true, minVersion: 'TLSv1.3', maxVersion: 'TLSv1.3',
    ALPNProtocols: ['h2'], maxHeaderListPairs: 65, settings: { enablePush: false, maxHeaderListSize: LIMIT },
  });
  let closed = false;
  await new Promise((resolve, reject) => {
    const fail = () => {
      closed = true;
      clearTimeout(timer);
      session.destroy();
      reject(new Error('ahadb connection failed'));
    };
    const timer = setTimeout(fail, timeoutMs);
    session.on('error', fail);
    session.on('close', () => {
      closed = true;
      clearTimeout(timer);
      reject(new Error('ahadb connection failed'));
    });
    session.on('goaway', () => { closed = true; });
    session.once('remoteSettings', () => {
      if (closed || !session.socket.authorized || session.alpnProtocol !== 'h2' ||
          session.socket.getProtocol() !== 'TLSv1.3') {
        fail();
        return;
      }
      clearTimeout(timer);
      resolve();
    });
  });

  let active = 0;
  const limit = () => Math.min(capacity, session.remoteSettings?.maxConcurrentStreams ?? 0);
  async function call(action, record, token, timeout, persist, evidence = false, request) {
    integer(timeout, 1, 0x7fffffff);
    const deadline = performance.now() + timeout;
    requireValid(typeof token === 'string' && /^[!-+\--~]{1,4096}$/.test(token));
    requireValid(typeof evidence === 'boolean');
    const original = action === 'query' ? readRequest(request, record) : restoreWrite(record, principal, target);
    if (closed || active >= limit()) {
      throw new Error('ahadb session unavailable or full');
    }
    const parts = [];
    const controller = new AbortController();
    let timer;
    const expired = new Promise((resolve) => {
      timer = setTimeout(() => {
        controller.abort();
        resolve(unknown(Buffer.concat(parts)));
      }, timeout);
    });
    async function run() {
      active++;
      try {
        const body = action === 'transaction' || original.event || original.read || evidence
          ? original.body : Buffer.alloc(0);
        if (action === 'transaction') {
          const journal = Buffer.from(original.snapshot);
          requireValid(typeof persist === 'function' && await persist(journal) === true &&
            journal.equals(original.snapshot));
        }
        const remaining = Math.floor(deadline - performance.now());
        if (closed || controller.signal.aborted || remaining <= 0 || active > limit()) return unknown();
        const headers = {
          ':method': 'POST', ':path': '/v1/' + action,
          authorization: 'Bearer ' + token, 'content-type': 'application/json',
          'content-length': String(body.length), 'ahadb-target': target,
          'ahadb-request': original.request, 'ahadb-fingerprint': original.digest,
          'ahadb-timeout-ms': String(remaining),
          [http2.sensitiveHeaders]: ['authorization', 'ahadb-request', 'ahadb-fingerprint'],
        };
        return await exchange(session, headers, body, original, controller.signal, deadline, parts);
      } finally {
        active--;
      }
    }
    try {
      return await Promise.race([run(), expired]);
    } finally {
      clearTimeout(timer);
    }
  }

  return Object.freeze({
    transaction: (record, token, persist, timeout = 5000) => call('transaction', record, token, timeout, persist),
    lookup: (record, token, timeout = 5000, evidence) => call('lookup', record, token, timeout, undefined, evidence),
    cancel: (record, token, timeout = 5000, evidence) => call('cancel', record, token, timeout, undefined, evidence),
    query: (request, query, token, timeout = 5000) =>
      call('query', query, token, timeout, undefined, false, request),
    close() {
      closed = true;
      session.close();
    },
  });
}

function exchange(session, headers, body, original, signal, deadline, parts) {
  return new Promise((resolve) => {
    const bodyLimit = original.read ? READ_LIMIT : LIMIT;
    let stream, head, size = 0, done = false;
    const fail = () => {
      if (done) return;
      done = true;
      resolve(unknown(Buffer.concat(parts)));
      stream?.close(http2.constants.NGHTTP2_CANCEL);
    };
    try {
      stream = session.request(headers, { signal });
      for (const event of ['headers', 'trailers', 'error', 'aborted', 'close']) stream.on(event, fail);
      stream.on('response', (_headers, _flags, pairs) => {
        try {
          requireValid(!head);
          head = responseHeaders(pairs, bodyLimit);
        } catch {
          fail();
        }
      });
      stream.on('data', (chunk) => {
        size += chunk.length;
        if (size > bodyLimit || parts.length >= 1024) return fail();
        parts.push(chunk);
      });
      stream.on('end', () => {
        if (done || !head || stream.rstCode !== 0 || performance.now() >= deadline ||
            (head.length !== undefined && String(size) !== head.length)) return fail();
        done = true;
        const raw = Buffer.concat(parts);
        resolve(original.read ? decodeRead(head.status, raw, original.read) : decode(head.status, raw, original));
      });
      stream.end(body);
    } catch {
      fail();
    }
  });
}
