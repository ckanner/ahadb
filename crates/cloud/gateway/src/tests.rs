#![cfg(test)]

use super::*;
use http::header::HeaderValue;
use http_body_util::BodyExt;
use hyper::body::Frame;
use rustls::{ClientConfig, RootCertStore, pki_types::PrivatePkcs8KeyDer};
use std::sync::Mutex;
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream, duplex};
use tokio::sync::Notify;
use tokio::time::{advance, timeout};
use tokio_rustls::{TlsConnector, client::TlsStream};

const TX: Action = Action::Transaction;
const BAD: Failure = Failure::Malformed;
const UNKNOWN: Failure = Failure::Backend(Outcome::Unknown);

fn id(n: u128) -> Id {
    Id::new(n).unwrap()
}

fn cap(node: u16, tenant: u16, database: u16) -> Capacity {
    Capacity {
        node: node.try_into().unwrap(),
        tenant: tenant.try_into().unwrap(),
        database: database.try_into().unwrap(),
    }
}

fn limits() -> Limits {
    Limits {
        connections: 1.try_into().unwrap(),
        authentication: 1.try_into().unwrap(),
        transactions: cap(3, 2, 1),
        resolution: cap(1, 1, 1),
        request_ms: 1000.try_into().unwrap(),
        idle_ms: 2000.try_into().unwrap(),
        lifetime_ms: 5000.try_into().unwrap(),
        drain_ms: 200.try_into().unwrap(),
    }
}

#[derive(Default)]
struct Recorder {
    seen: Mutex<Vec<Command>>,
    hold: Notify,
    waiting: Notify,
}

impl Backend for Recorder {
    type Proof = (Id, Action);

    async fn authorize(
        &self,
        bearer: &str,
        target: Target,
        action: Action,
        deadline: Instant,
    ) -> Option<Grant<Self::Proof>> {
        assert!(deadline <= Instant::now() + Duration::from_secs(1));
        assert_eq!(target.generation, id(6));
        let tenant = match bearer {
            "alpha" => 1,
            "beta" => 2,
            "stalled" => {
                self.waiting.notify_one();
                return std::future::pending().await;
            }
            "blocking" => {
                // A faulty adapter returning synchronously after the deadline.
                std::thread::sleep(Duration::from_millis(8));
                1
            }
            _ => return None,
        };
        Some(Grant {
            deployment: id(99),
            tenant: id(tenant),
            subject: id(tenant + 10),
            proof: (target.database, action),
        })
    }

    async fn dispatch(&self, command: Command, proof: Self::Proof) -> Result<Box<[u8]>, Outcome> {
        assert_eq!(proof, (command.scope.database, command.action));
        let body = command.body.clone();
        self.seen.lock().unwrap().push(command);
        match &*body {
            b"hold" => {
                self.waiting.notify_one();
                self.hold.notified().await;
                Ok(Box::from(&b"done"[..]))
            }
            b"late" => {
                advance(Duration::from_secs(2)).await;
                Ok(Box::from(&b"late"[..]))
            }
            b"panic" => panic!("callback lost"),
            b"denied" => Err(Outcome::Denied),
            b"empty" => Ok(Box::default()),
            b"query-limit" => Ok(vec![2; QUERY_RESULT_BYTES].into()),
            b"query-extra" => Ok(vec![2; QUERY_RESULT_BYTES + 1].into()),
            b"oversize" => Ok(vec![1; RESULT_BYTES + 1].into()),
            b"exact" => Ok(vec![1; RESULT_BYTES].into()),
            b"smaller" => Ok(vec![1; RESULT_BYTES - 1].into()),
            _ => Ok(Box::from(&b"{\"result\":1}"[..])),
        }
    }
}

fn fixture(alpn: &[u8]) -> (Arc<Gateway<Recorder>>, TlsConnector) {
    let identity = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let cert = identity.cert.der().clone();
    let key = PrivatePkcs8KeyDer::from(identity.signing_key.serialize_der());
    let mut roots = RootCertStore::empty();
    roots.add(cert.clone()).unwrap();
    let mut server = ServerConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_protocol_versions(&[&rustls::version::TLS13])
    .unwrap()
    .with_no_client_auth()
    .with_single_cert(vec![cert], key.into())
    .unwrap();
    server.max_early_data_size = 16384;
    let mut client = ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_protocol_versions(&[&rustls::version::TLS13])
    .unwrap()
    .with_root_certificates(roots)
    .with_no_client_auth();
    if !alpn.is_empty() {
        client.alpn_protocols = vec![alpn.into()];
    }
    let gateway = Gateway::new(Arc::new(Recorder::default()), server, limits());
    assert_eq!(gateway.tls.config().max_early_data_size, 0);
    (gateway, TlsConnector::from(Arc::new(client)))
}

fn request(body: impl Into<Body>) -> http::Request<Body> {
    http::Request::post("/v1/transaction")
        .header("authorization", "Bearer alpha")
        .header("content-type", "application/json")
        .header("ahadb-target", "3/4/5/6")
        .header("ahadb-request", "7/8")
        .header("ahadb-fingerprint", "ef".repeat(32))
        .header("ahadb-timeout-ms", "3000")
        .body(body.into())
        .unwrap()
}

fn set(req: &mut http::Request<Body>, name: &'static str, value: &str) {
    req.headers_mut().insert(name, value.parse().unwrap());
}

fn edited(name: &'static str, value: &str) -> http::Request<Body> {
    let mut req = request("{}");
    set(&mut req, name, value);
    req
}

#[tokio::test]
async fn metadata_is_exact_and_every_bad_header_stops_before_dispatch() {
    let (gateway, _) = fixture(b"h2");
    for (name, value) in [
        ("ahadb-target", "1/2/3/4/5"),
        ("ahadb-target", "1/2/3"),
        ("ahadb-target", "0/2/3/4"),
        ("ahadb-target", "1/+2/3/4"),
        ("ahadb-target", "1/2/03/4"),
        ("ahadb-target", "1/2/3/a"),
        ("ahadb-request", "1"),
        ("ahadb-request", "0/3"),
        ("ahadb-request", "1/2/3"),
        ("ahadb-request", "18446744073709551616/2"),
        ("ahadb-request", "1/340282366920938463463374607431768211456"),
        ("ahadb-timeout-ms", "0"),
        ("ahadb-timeout-ms", "4294967296"),
        ("ahadb-tenant", "2"),
        ("content-length", "invalid"),
        ("content-length", "18446744073709551616"),
        ("content-length", "1"),
        ("content-length", "3"),
        ("content-type", "text/plain"),
        ("content-encoding", "gzip"),
        ("trailer", "ahadb-request"),
        ("transfer-encoding", "gzip"),
        ("authorization", "Basic x"),
        ("authorization", "Bearer "),
        ("authorization", "Bearer alpha,beta"),
        ("authorization", "Bearer alpha beta"),
        ("ahadb-fingerprint", "0"),
        ("ahadb-fingerprint", &"AB".repeat(32)),
        ("ahadb-fingerprint", &"+f".repeat(32)),
        ("ahadb-fingerprint", &"gg".repeat(32)),
    ] {
        assert_eq!(
            gateway.handle(TX, edited(name, value)).await,
            Err(BAD),
            "{name}"
        );
    }
    for (name, value) in [("content-length", "2"), ("transfer-encoding", "chunked")] {
        let mut repeated = edited(name, value);
        repeated.headers_mut().append(name, value.parse().unwrap());
        assert_eq!(gateway.handle(TX, repeated).await, Err(BAD));
    }
    let mut ambiguous = edited("transfer-encoding", "chunked");
    set(&mut ambiguous, "content-length", "2");
    assert_eq!(gateway.handle(TX, ambiguous).await, Err(BAD));
    let mut wrong = request("x");
    *wrong.method_mut() = http::Method::GET;
    assert_eq!(gateway.handle(TX, wrong).await, Err(Failure::Method));
    let mut old = request("x");
    *old.version_mut() = http::Version::HTTP_10;
    assert_eq!(gateway.handle(TX, old).await, Err(BAD));
    let mut query = request("x");
    *query.uri_mut() = "/v1/transaction?tenant=1".parse().unwrap();
    assert_eq!(gateway.handle(TX, query).await, Err(BAD));
    for key in [
        "authorization",
        "content-type",
        "ahadb-request",
        "ahadb-target",
        "ahadb-fingerprint",
        "ahadb-timeout-ms",
    ] {
        let mut missing = request("x");
        missing.headers_mut().remove(key);
        assert_eq!(gateway.handle(TX, missing).await, Err(BAD));
        let mut duplicate = request("x");
        duplicate
            .headers_mut()
            .append(key, HeaderValue::from_static("shadow"));
        assert_eq!(gateway.handle(TX, duplicate).await, Err(BAD));
    }
    let mut nonascii = request("x");
    nonascii.headers_mut().insert(
        "ahadb-fingerprint",
        HeaderValue::from_bytes(&[0xff]).unwrap(),
    );
    assert_eq!(gateway.handle(TX, nonascii).await, Err(BAD));
    let rejected = gateway
        .handle(TX, edited("authorization", "Bearer bogus"))
        .await;
    assert_eq!(rejected, Err(Failure::Backend(Outcome::Denied)));
    assert_eq!(gateway.in_flight(), (0, 0));
    assert!(gateway.backend.seen.lock().unwrap().is_empty());
}

#[tokio::test]
async fn boundaries_apply_to_decoded_headers_actual_bytes_and_original_output() {
    let (gateway, _) = fixture(b"h2");
    let sample = edited("x-pad", "");
    let fixed = 128
        + ":method:scheme:path:authority".len()
        + 4
        + "/v1/transaction".len()
        + sample
            .headers()
            .iter()
            .map(|(k, v)| 32 + k.as_str().len() + v.len())
            .sum::<usize>();
    for n in [HEADER_BYTES - 1, HEADER_BYTES, HEADER_BYTES + 1] {
        let out = gateway
            .handle(TX, edited("x-pad", &"a".repeat(n - fixed)))
            .await;
        assert_eq!(out.err(), (n > HEADER_BYTES).then_some(Failure::Headers));
    }
    let mut many = request("x");
    for _ in 0..65 {
        many.headers_mut()
            .append("x", HeaderValue::from_static("a"));
    }
    assert_eq!(gateway.handle(TX, many).await, Err(Failure::Headers));
    for n in [BODY_BYTES - 1, BODY_BYTES, BODY_BYTES + 1] {
        for declared in [false, true] {
            let mut req = request(vec![0; n]);
            if declared {
                set(&mut req, "content-length", &n.to_string());
            } else {
                set(&mut req, "transfer-encoding", "chunked");
            }
            let result = gateway.handle(TX, req).await;
            assert_eq!(result.err(), (n > BODY_BYTES).then_some(Failure::BodyLimit));
        }
    }
    for (value, n) in [("exact", RESULT_BYTES), ("smaller", RESULT_BYTES - 1)] {
        assert_eq!(gateway.handle(TX, request(value)).await.unwrap().len(), n);
    }
    for value in ["oversize", "empty", "panic"] {
        assert_eq!(gateway.handle(TX, request(value)).await, Err(UNKNOWN));
    }
    assert_eq!(
        gateway.handle(TX, request("denied")).await,
        Err(Failure::Backend(Outcome::Denied))
    );
    assert_eq!(gateway.in_flight(), (0, 0));
}

struct Frames(Vec<Result<Frame<Bytes>, std::io::Error>>);

impl hyper::body::Body for Frames {
    type Data = Bytes;
    type Error = std::io::Error;
    fn poll_frame(
        mut self: std::pin::Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        std::task::Poll::Ready(self.0.pop())
    }
}

#[tokio::test]
async fn invalid_frames_empty_requests_and_false_lengths_never_reach_backend() {
    let (gateway, _) = fixture(b"h2");
    for frame in [
        Err(std::io::Error::other("stream lost")),
        Ok(Frame::trailers(http::HeaderMap::new())),
    ] {
        assert_eq!(
            gateway
                .handle(TX, request(Body::new(Frames(vec![frame]))))
                .await,
            Err(BAD)
        );
    }
    let frames = (0..1025)
        .map(|_| Ok(Frame::data(Bytes::from_static(b"a"))))
        .collect();
    assert_eq!(
        gateway.handle(TX, request(Body::new(Frames(frames)))).await,
        Err(Failure::BodyLimit)
    );
    assert_eq!(gateway.handle(TX, request("")).await, Err(BAD));
    assert_eq!(gateway.handle(Action::Cancel, request("x")).await, Err(BAD));
    assert_eq!(gateway.in_flight(), (0, 0));
    assert!(gateway.backend.seen.lock().unwrap().is_empty());
}

#[tokio::test(start_paused = true)]
async fn original_bytes_pin_budget_across_clones_and_checks_use_reserved_slots() {
    let (gateway, _) = fixture(b"h2");
    let start = Instant::now();
    let first = gateway.handle(TX, request("input")).await.unwrap();
    assert_eq!(&first[..], br#"{"result":1}"#);
    let held = first.slice(..2);
    drop(first);
    assert_eq!(
        gateway.handle(TX, edited("ahadb-target", "3/5/6/6")).await,
        Err(Failure::Busy)
    );
    let second = gateway
        .handle(TX, edited("ahadb-target", "4/4/5/6"))
        .await
        .unwrap();
    assert_eq!(
        gateway.handle(TX, edited("ahadb-target", "5/4/5/6")).await,
        Err(Failure::Busy)
    );
    let third = gateway
        .handle(TX, edited("authorization", "Bearer beta"))
        .await
        .unwrap();
    assert_eq!(gateway.handle(TX, request("{}")).await, Err(Failure::Busy));
    let reserved = gateway.handle(Action::Lookup, request("")).await.unwrap();
    assert_eq!(gateway.in_flight(), (3, 1));
    assert_eq!(
        gateway.handle(Action::Cancel, request("")).await,
        Err(Failure::Busy)
    );
    drop((held, second, third, reserved));
    assert_eq!(gateway.in_flight(), (0, 0));
    gateway.handle(Action::Cancel, request("")).await.unwrap();
    let entries = gateway.backend.seen.lock().unwrap();
    assert_eq!(entries.len(), 5);
    let first = &entries[0];
    assert_eq!(first.deadline, start + Duration::from_secs(1));
    assert_eq!(
        first.scope,
        Scope {
            deployment: id(99),
            tenant: id(1),
            database: id(3),
            branch: id(4),
            incarnation: id(5),
            generation: id(6)
        }
    );
    assert_eq!(
        first.request,
        Request {
            key: Key {
                subject: id(11),
                epoch: 7,
                request: id(8)
            },
            fingerprint: [0xef; 32]
        }
    );
    assert_eq!(&*first.body, b"input");
    assert_eq!(entries[2].scope.tenant, id(2));
    assert_eq!(entries[2].request.key.subject, id(12));
    assert_eq!(entries[3].action, Action::Lookup);
    assert_eq!(entries[4].action, Action::Cancel);
}

#[tokio::test(start_paused = true)]
async fn authentication_timeout_reclaims_slot_and_never_dispatches() {
    let (gateway, _) = fixture(b"h2");
    let adapter = gateway.clone();
    let first = tokio::spawn(async move {
        adapter
            .handle(TX, edited("authorization", "Bearer stalled"))
            .await
    });
    gateway.backend.waiting.notified().await;
    assert_eq!(gateway.handle(TX, request("x")).await, Err(Failure::Busy));
    assert_eq!(gateway.in_flight(), (0, 0));
    advance(Duration::from_secs(2)).await;
    assert_eq!(first.await.unwrap(), Err(Failure::Expired));
    gateway.begin_drain();
    assert!(gateway.reserve().is_none());
    assert_eq!(
        gateway.handle(TX, request("x")).await,
        Err(Failure::Expired)
    );
    assert!(gateway.backend.seen.lock().unwrap().is_empty());
}

#[tokio::test]
async fn late_authorization_is_not_an_admission() {
    let (gateway, _) = fixture(b"http/1.1");
    let mut req = edited("authorization", "Bearer blocking");
    set(&mut req, "ahadb-timeout-ms", "1");
    assert_eq!(gateway.handle(TX, req).await, Err(Failure::Expired));
    assert!(gateway.backend.seen.lock().unwrap().is_empty());
}

#[tokio::test(start_paused = true)]
async fn dropping_or_expiring_the_waiter_does_not_undo_or_repeat_the_command() {
    for abort in [false, true] {
        let (gateway, _) = fixture(b"h2");
        let adapter = gateway.clone();
        let mut req = request("hold");
        set(&mut req, "ahadb-timeout-ms", "25");
        let caller = tokio::spawn(async move { adapter.handle(TX, req).await });
        gateway.backend.waiting.notified().await;
        if abort {
            caller.abort();
            assert!(caller.await.unwrap_err().is_cancelled());
        } else {
            advance(Duration::from_millis(26)).await;
            assert_eq!(caller.await.unwrap(), Err(UNKNOWN));
        }
        assert_eq!(gateway.in_flight(), (1, 0));
        assert_eq!(gateway.handle(TX, request("{}")).await, Err(Failure::Busy));
        gateway.backend.hold.notify_one();
        tokio::task::yield_now().await;
        assert_eq!(gateway.in_flight(), (0, 0));
        assert_eq!(gateway.backend.seen.lock().unwrap().len(), 1);
    }
}

#[tokio::test]
async fn failure_responses_carry_explicit_non_cacheable_outcomes() {
    for (failure, status, code) in [
        (Failure::Path, 404, "NOT_ADMITTED"),
        (Failure::Method, 405, "NOT_ADMITTED"),
        (Failure::Headers, 431, "NOT_ADMITTED"),
        (BAD, 400, "NOT_ADMITTED"),
        (Failure::BodyLimit, 413, "NOT_ADMITTED"),
        (Failure::Busy, 429, "NOT_ADMITTED"),
        (Failure::Expired, 408, "NOT_ADMITTED"),
        (Failure::Backend(Outcome::NotAdmitted), 429, "NOT_ADMITTED"),
        (Failure::Backend(Outcome::Denied), 403, "DENIED"),
        (UNKNOWN, 504, "UNKNOWN"),
        (Failure::Backend(Outcome::Cancelled), 409, "CANCELLED"),
        (
            Failure::Backend(Outcome::IdentityMismatch),
            409,
            "IDENTITY_MISMATCH",
        ),
        (Failure::Backend(Outcome::Retired), 410, "RETIRED"),
        (
            Failure::Backend(Outcome::CursorInvalid),
            409,
            "CURSOR_INVALID",
        ),
        (
            Failure::Backend(Outcome::QueryInvalid),
            422,
            "QUERY_INVALID",
        ),
    ] {
        let res = wire::respond(Err(failure));
        assert_eq!(res.status().as_u16(), status);
        assert_eq!(
            res.headers().get("allow").map(HeaderValue::as_bytes),
            (status == 405).then_some(b"POST".as_slice())
        );
        assert_eq!(res.headers()["cache-control"], "no-store");
        assert_eq!(res.headers()["content-type"], "application/json");
        let body = res.into_body().collect().await.unwrap().to_bytes();
        assert_eq!(body, format!(r#"{{"code":"{code}"}}"#));
    }
}

type Server = tokio::task::JoinHandle<Result<(), TransportError>>;

async fn tls(alpn: &[u8]) -> (Arc<Gateway<Recorder>>, TlsStream<DuplexStream>, Server) {
    let (gateway, connector) = fixture(alpn);
    let (left, right) = duplex(65536);
    let slot = gateway.reserve().unwrap();
    assert!(gateway.reserve().is_none());
    let server = tokio::spawn(slot.serve(right));
    let client = connector
        .connect("localhost".try_into().unwrap(), left)
        .await
        .unwrap();
    (gateway, client, server)
}

async fn post(client: &mut TlsStream<DuplexStream>, path: &str, body: &str) {
    let text = format!(
        "POST {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nAuthorization: Bearer alpha\r\nAhadb-Target: 3/4/5/6\r\nAhadb-Request: 7/8\r\nAhadb-Fingerprint: {}\r\nAhadb-Timeout-Ms: 1000\r\nContent-Length: {}\r\n\r\n{body}",
        "ef".repeat(32),
        body.len()
    );
    client.write_all(text.as_bytes()).await.unwrap();
    client.flush().await.unwrap();
}

async fn read_response(client: &mut TlsStream<DuplexStream>) -> String {
    let mut data = Vec::new();
    timeout(Duration::from_secs(1), async {
        while !data.ends_with(b"}") {
            let mut buf = [0; 1024];
            let n = client.read(&mut buf).await.unwrap();
            assert!(n > 0 && data.len() < 4096);
            data.extend_from_slice(&buf[..n]);
        }
    })
    .await
    .unwrap();
    String::from_utf8(data).unwrap()
}

#[tokio::test(start_paused = true)]
async fn handshake_and_protocol_failures_return_connection_permits() {
    let (gateway, _) = fixture(b"h2");
    let (idle, server) = duplex(1024);
    let slot = gateway.reserve().unwrap();
    assert_eq!(slot.serve(server).await, Err(TransportError::Handshake));
    drop(idle);
    let (closed, server) = duplex(1024);
    drop(closed);
    assert_eq!(
        gateway.reserve().unwrap().serve(server).await,
        Err(TransportError::Handshake)
    );
    let (gateway, _unused, server) = tls(b"").await;
    assert_eq!(server.await.unwrap(), Err(TransportError::Protocol));
    assert!(gateway.reserve().is_some());
    let (gateway, mut client, server) = tls(b"h2").await;
    client
        .write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .await
        .unwrap();
    client.flush().await.unwrap();
    assert_eq!(server.await.unwrap(), Err(TransportError::Http));
    assert!(gateway.reserve().is_some());
}

#[tokio::test(start_paused = true)]
async fn http1_routes_refresh_idle_deadline_and_then_close() {
    let (gateway, mut client, server) = tls(b"http/1.1").await;
    post(&mut client, "/bogus", "").await;
    assert!(read_response(&mut client).await.starts_with("HTTP/1.1 404"));
    advance(Duration::from_millis(1400)).await;
    post(&mut client, "/v1/transaction", "input").await;
    let response = read_response(&mut client).await;
    assert!(response.starts_with("HTTP/1.1 200"));
    assert!(response.ends_with(r#"{"result":1}"#));
    advance(Duration::from_millis(800)).await;
    tokio::task::yield_now().await;
    assert!(!server.is_finished());
    advance(Duration::from_secs(2)).await;
    assert_eq!(server.await.unwrap(), Ok(()));
    assert!(gateway.reserve().is_some());
}

#[tokio::test(start_paused = true)]
async fn http2_alpn_does_not_sniff_or_upgrade_the_protocol() {
    let (gateway, mut client, server) = tls(b"h2").await;
    // Borrow the TLS transport. Dropping the entire client socket on the
    // first GOAWAY would race the final GOAWAY and TLS close_notify.
    let (mut caller, driver) = h2::client::handshake(&mut client).await.unwrap();
    let (result, ()) = tokio::join!(driver, async {
        for path in ["lookup", "cancel"] {
            let mut req = request("").map(|_| ());
            *req.uri_mut() = format!("https://localhost/v1/{path}").parse().unwrap();
            let (response, _) = caller.send_request(req, true).unwrap();
            let res = response.await.unwrap();
            assert_eq!(res.version(), http::Version::HTTP_2);
            assert_eq!(res.status(), 200);
            let mut data = res.into_body();
            assert_eq!(data.data().await.unwrap().unwrap(), br#"{"result":1}"#[..]);
            assert!(data.data().await.is_none());
        }
        gateway.begin_drain();
        assert_eq!(server.await.unwrap(), Ok(()));
    });
    result.unwrap();
    assert!(gateway.reserve().is_none());
}

#[tokio::test(start_paused = true)]
async fn graceful_shutdown_has_a_hard_deadline_and_preserves_dispatched_work() {
    for disconnect in [false, true] {
        let (gateway, mut client, server) = tls(b"http/1.1").await;
        post(&mut client, "/v1/transaction", "hold").await;
        gateway.backend.waiting.notified().await;
        gateway.begin_drain();
        tokio::task::yield_now().await;
        if disconnect {
            drop(client);
            gateway.backend.hold.notify_one();
            assert_eq!(server.await.unwrap(), Err(TransportError::Http));
        } else {
            advance(Duration::from_millis(201)).await;
            assert_eq!(server.await.unwrap(), Err(TransportError::DrainTimeout));
            assert_eq!(gateway.in_flight(), (1, 0));
            gateway.backend.hold.notify_one();
        }
        tokio::task::yield_now().await;
        assert_eq!(gateway.in_flight(), (0, 0));
    }
}

#[test]
fn releasing_one_admission_never_forgets_a_live_sibling() {
    let scope = Scope {
        deployment: id(1),
        tenant: id(2),
        database: id(3),
        branch: id(4),
        incarnation: id(5),
        generation: id(6),
    };
    let pool = Pool::new(cap(4, 3, 2));
    let left = pool.reserve(scope).unwrap();
    let right = pool.reserve(scope).unwrap();
    assert!(pool.reserve(scope).is_none());
    drop(left);
    let reclaimed = pool.reserve(scope).unwrap();
    assert!(pool.reserve(scope).is_none());
    drop((reclaimed, right));
    assert_eq!(pool.used(), 0);
}

#[tokio::test(start_paused = true)]
async fn drain_before_worker_first_poll_fences_the_queued_command() {
    let (gateway, _) = fixture(b"h2");
    let mut call = std::pin::pin!(gateway.handle(TX, request("input")));
    std::future::poll_fn(|cx| {
        assert!(call.as_mut().poll(cx).is_pending());
        std::task::Poll::Ready(())
    })
    .await;
    assert_eq!(gateway.in_flight(), (1, 0));
    gateway.begin_drain();
    assert_eq!(call.await, Err(Failure::Expired));
    assert!(gateway.backend.seen.lock().unwrap().is_empty());
    assert_eq!(gateway.in_flight(), (0, 0));
}

#[tokio::test(start_paused = true)]
async fn late_backend_success_is_unknown_to_the_waiter() {
    let (gateway, _) = fixture(b"h2");
    assert_eq!(gateway.handle(TX, request("late")).await, Err(UNKNOWN));
    tokio::task::yield_now().await;
    assert_eq!(gateway.in_flight(), (0, 0));
    assert_eq!(gateway.backend.seen.lock().unwrap().len(), 1);
}

#[tokio::test(start_paused = true)]
async fn steady_activity_cannot_hold_the_connection_past_rotation() {
    let (gateway, mut client, server) = tls(b"http/1.1").await;
    // Completing one request establishes that server-side TLS and timers are
    // active before advancing the synthetic clock.
    post(&mut client, "/v1/lookup", "").await;
    assert!(read_response(&mut client).await.starts_with("HTTP/1.1 200"));
    for _ in 0..4 {
        advance(Duration::from_millis(1200)).await;
        post(&mut client, "/v1/lookup", "").await;
        assert!(read_response(&mut client).await.starts_with("HTTP/1.1 200"));
    }
    advance(Duration::from_millis(201)).await;
    assert_eq!(
        timeout(Duration::from_millis(10), server)
            .await
            .unwrap()
            .unwrap(),
        Ok(())
    );
    assert!(gateway.reserve().is_some());
}

#[tokio::test(start_paused = true)]
async fn a_completed_worker_cannot_turn_an_expired_wait_into_success() {
    let (gateway, _) = fixture(b"h2");
    let mut call = std::pin::pin!(gateway.handle(TX, request("input")));
    std::future::poll_fn(|cx| {
        assert!(call.as_mut().poll(cx).is_pending());
        std::task::Poll::Ready(())
    })
    .await;
    tokio::task::yield_now().await;
    assert_eq!(gateway.backend.seen.lock().unwrap().len(), 1);
    assert_eq!(gateway.in_flight(), (1, 0));
    // The JoinHandle is ready. Deliberately do not poll the waiter until the
    // timeout is also ready: Tokio polls the inner future before the timer.
    advance(Duration::from_secs(2)).await;
    assert_eq!(call.await, Err(UNKNOWN));
    assert_eq!(gateway.in_flight(), (0, 0));
}

#[tokio::test]
async fn resolution_accepts_only_an_explicitly_framed_original_document_or_empty_body() {
    let (gateway, _) = fixture(b"h2");
    let proof = br#"{"event_claim":"00"}"#;
    for action in [Action::Lookup, Action::Cancel] {
        let mut empty = request("");
        empty.headers_mut().remove("content-type");
        gateway.handle(action, empty).await.unwrap();
        for content_type in [None, Some("text/plain"), Some("application/json")] {
            let mut req = request(proof.as_slice());
            req.headers_mut().remove("content-type");
            set(&mut req, "content-length", &proof.len().to_string());
            if let Some(mime) = content_type {
                set(&mut req, "content-type", mime);
            }
            let result = gateway.handle(action, req).await;
            if content_type == Some("application/json") {
                assert!(result.is_ok());
                let seen = gateway.backend.seen.lock().unwrap();
                assert_eq!(seen.last().unwrap().body.as_ref(), proof);
            } else {
                assert_eq!(result, Err(BAD));
            }
        }
        for length in [1, proof.len() + 1] {
            let mut wrong = request(proof.as_slice());
            set(&mut wrong, "content-length", &length.to_string());
            assert_eq!(gateway.handle(action, wrong).await, Err(BAD));
        }
    }
    assert_eq!(gateway.backend.seen.lock().unwrap().len(), 4);
}

#[tokio::test]
async fn query_envelopes_and_retained_results_have_their_own_pool_and_exact_ceiling() {
    let (gateway, _) = fixture(b"h2");
    let q = Action::Query;
    assert_eq!(QUERY_BODY_BYTES, 12408);
    assert_eq!(QUERY_RESULT_BYTES, 17408);
    assert_eq!(gateway.handle(q, request("")).await, Err(BAD));
    let mut wrong = request("foo");
    wrong.headers_mut().remove("content-type");
    assert_eq!(gateway.handle(q, wrong).await, Err(BAD));
    for length in [false, true] {
        let mut call = request(vec![1_u8; QUERY_BODY_BYTES + 1]);
        if length {
            set(
                &mut call,
                "content-length",
                &(QUERY_BODY_BYTES + 1).to_string(),
            );
        }
        assert_eq!(gateway.handle(q, call).await, Err(Failure::BodyLimit));
    }
    gateway
        .handle(q, request(vec![1_u8; QUERY_BODY_BYTES]))
        .await
        .unwrap();
    assert_eq!(
        gateway.handle(q, request("query-extra")).await,
        Err(UNKNOWN)
    );
    assert_eq!(
        gateway.handle(TX, request("query-limit")).await,
        Err(UNKNOWN)
    );
    let qbuf = gateway.handle(q, request("query-limit")).await.unwrap();
    assert_eq!(qbuf.len(), QUERY_RESULT_BYTES);
    assert_eq!(gateway.queries_in_flight(), 1);
    assert_eq!(gateway.handle(q, request("row")).await, Err(Failure::Busy));
    let tx = gateway.handle(TX, request("row")).await.unwrap();
    let receipt = gateway.handle(Action::Lookup, request("")).await.unwrap();
    assert_eq!(gateway.in_flight(), (1, 1));
    drop(qbuf);
    assert_eq!(gateway.queries_in_flight(), 0);
    gateway.handle(q, request("row")).await.unwrap();
    drop((receipt, tx));
    assert_eq!(gateway.in_flight(), (0, 0));
}
