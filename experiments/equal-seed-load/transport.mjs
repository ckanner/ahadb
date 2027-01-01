/** Fixture-only observation. No dispatch, retry or socket mutation in a subscriber. */
import { subscribe, unsubscribe } from 'node:diagnostics_channel';
import { safeError } from '../object-service/client_transport.mjs';

// One observer per phase. Only bounded codes, flags, ordinals and clocks are recorded.
// A callback may run outside the initiating async context. Join on the actual
// request object, never on whichever other invocation happens to be current.
export function observePosts(context, append, save, fetcher = globalThis.fetch) {
  const requests = new WeakMap(), sockets = new WeakMap(), subscriptions = [];
  let ordinal = 0, failed = false;
  function watch(event, handle) {
    const name = 'undici:' + event;
    const listener = (data) => {
      try { handle(data); } catch { failed = true; }
    };
    subscribe(name, listener);
    subscriptions.push([name, listener]);
  }
  watch('request:create', ({ request }) => {
    const pending = context.getStore()?.pendingPost;
    if (!pending) return;
    if (pending.created || requests.has(request)) { failed = true; return; }
    pending.created = true;
    requests.set(request, pending);
  });
  watch('client:sendHeaders', ({ request, socket }) => {
    const post = requests.get(request);
    if (!post) return;
    if (post.sent) { failed = true; return; }
    post.sent = true;
    post.send_ns = process.hrtime.bigint().toString();
    const previous = sockets.get(socket);
    post.previous = previous?.ordinal ?? null;
    post.previous_end_ns = previous?.end_ns ?? null;
    sockets.set(socket, post);
  });
  watch('request:headers', ({ request }) => {
    const post = requests.get(request);
    if (post) post.headers = true;
  });
  watch('request:trailers', ({ request }) => {
    const post = requests.get(request);
    if (post) {
      post.body_complete = true;
      post.end_ns = process.hrtime.bigint().toString();
    }
  });
  watch('request:error', ({ request, error }) => {
    const post = requests.get(request);
    if (post) post.request_code = safeError(error).error_code;
  });

  async function capture(url, options) {
    const current = context.getStore();
    const post = { ordinal: ++ordinal, created: false, sent: false, send_ns: null,
      previous: null, previous_end_ns: null, headers: false, body_complete: false,
      end_ns: null, request_code: null };
    current.pendingPost = post;
    let stage = 'fetch';
    try {
      const response = await fetcher(url, options);
      stage = 'body';
      const raw = Buffer.from(await response.arrayBuffer());
      stage = 'record';
      const rejection = response.headers.get('x-scap-rejection');
      append('sdk.jsonl', { event: 'http_response', id: current.id, status: response.status,
        response: save(raw), content_type: response.headers.get('content-type'),
        rejection_header: rejection,
        rejection_header_bytes: rejection === null ? null : save(Buffer.from(rejection, 'utf8')), complete: true });
      stage = 'rebuild';
      return new Response(raw, { status: response.status, headers: response.headers });
    } catch (error) {
      append('sdk.jsonl', { event: 'http_error', id: current.id, ...safeError(error),
        transport: { version: 1, stage, ...post, incomplete: failed || !post.sent } });
      throw error;
    } finally {
      delete current.pendingPost;
    }
  }
  function close() {
    for (const [name, listener] of subscriptions) unsubscribe(name, listener);
  }
  return { capture, close };
}
