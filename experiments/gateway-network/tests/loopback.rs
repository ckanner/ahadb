//! Real TLS over one loopback TCP socket. The recorder is neither a database
//! nor an authority for success. It can only attest which calls reached it.
#[path = "support/close.rs"]
mod close;

use std::collections::BTreeSet;
use std::net::Ipv4Addr;
use std::sync::Arc;
use std::time::Duration;

use ahadb_gateway::{
    Action, BODY_BYTES, Backend, Capacity, Command, Gateway, Grant, Limits, MAX_STREAMS, Outcome,
    Target, TransportError,
};
use bytes::Bytes;
use h2::client::{ResponseFuture, SendRequest};
use http_body_util::{BodyExt, Full};
use hyper::http::{Request, Version};
use hyper_util::rt::TokioIo;
use rustls::{ClientConfig, RootCertStore, ServerConfig, pki_types::PrivatePkcs8KeyDer};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Semaphore, mpsc};
use tokio::time::{Instant, timeout};
use tokio_rustls::{TlsConnector, client::TlsStream};

const WALL: Duration = Duration::from_secs(15);
const ALPHA: &str = "Bearer alpha";
const BETA: &str = "Bearer beta";
const INPUT: &[u8] = br#"{"sample":"42"}"#;

struct Recorder {
    arrivals: mpsc::Sender<(Action, u128, u128)>,
    release: Semaphore,
}

impl Backend for Recorder {
    type Proof = (Action, u128);

    async fn authorize(
        &self,
        token: &str,
        target: Target,
        action: Action,
        _: Instant,
    ) -> Option<Grant<Self::Proof>> {
        assert_eq!(target.database.get(), 3);
        let tenant: u128 = match token {
            "alpha" => 1,
            "beta" => 2,
            _ => return None,
        };
        Some(Grant {
            deployment: 9.try_into().unwrap(),
            tenant: tenant.try_into().unwrap(),
            subject: (tenant + 10).try_into().unwrap(),
            proof: (action, tenant),
        })
    }

    async fn dispatch(&self, command: Command, proof: Self::Proof) -> Result<Box<[u8]>, Outcome> {
        let tenant = command.scope.tenant.get();
        let id = command.request.key.request.get();
        assert_eq!(command.scope.deployment.get(), 9);
        assert_eq!(command.scope.database.get(), 3);
        assert_eq!(command.scope.branch.get(), 4);
        assert_eq!(command.scope.incarnation.get(), 5);
        assert_eq!(command.scope.generation.get(), 6);
        assert_eq!(command.request.key.subject.get(), tenant + 10);
        assert_eq!(command.request.key.epoch, 7);
        assert_eq!(command.request.fingerprint, [id as u8; 32]);
        assert_eq!(proof, (command.action, tenant));
        self.arrivals
            .try_send((command.action, tenant, id))
            .unwrap();
        if command.action != Action::Transaction {
            assert!(command.body.is_empty());
            return Err(Outcome::Unknown);
        }
        assert_eq!(&*command.body, INPUT);
        self.release.acquire().await.unwrap().forget();
        Ok(format!(r#"{{"observed":[{tenant},{id}]}}"#)
            .into_bytes()
            .into())
    }
}

struct Pair {
    gateway: Arc<Gateway<Recorder>>,
    backend: Arc<Recorder>,
    observed: mpsc::Receiver<(Action, u128, u128)>,
    client: TlsStream<close::Socket>,
    retired: close::Retired,
    server: tokio::task::JoinHandle<Result<(), TransportError>>,
}

fn capacity(n: u16) -> Capacity {
    Capacity {
        node: n.try_into().unwrap(),
        tenant: n.try_into().unwrap(),
        database: n.try_into().unwrap(),
    }
}

async fn connect(h2: bool, slots: u16) -> Pair {
    let identity = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let cert = identity.cert.der().clone();
    let key = PrivatePkcs8KeyDer::from(identity.signing_key.serialize_der());
    let mut roots = RootCertStore::empty();
    roots.add(cert.clone()).unwrap();
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let server_tls = ServerConfig::builder_with_provider(provider.clone())
        .with_protocol_versions(&[&rustls::version::TLS13])
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![cert], key.into())
        .unwrap();
    let mut client_tls = ClientConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&rustls::version::TLS13])
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    // Client puts HTTP/1 first. Server must still prefer h2 when offered.
    client_tls.alpn_protocols = vec![b"http/1.1".to_vec()];
    if h2 {
        client_tls.alpn_protocols.push(b"h2".to_vec());
    }
    let (arrivals, observed) = mpsc::channel(64);
    let backend = Arc::new(Recorder {
        arrivals,
        release: Semaphore::new(0),
    });
    let limits = Limits {
        connections: 1.try_into().unwrap(),
        authentication: 32.try_into().unwrap(),
        transactions: capacity(slots),
        resolution: capacity(2),
        request_ms: 8000.try_into().unwrap(),
        idle_ms: 10000.try_into().unwrap(),
        lifetime_ms: 30000.try_into().unwrap(),
        drain_ms: 3000.try_into().unwrap(),
    };
    let gateway = Gateway::new(backend.clone(), server_tls, limits);
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let (socket, (peer, addr)) = tokio::try_join!(
        TcpStream::connect(listener.local_addr().unwrap()),
        listener.accept()
    )
    .unwrap();
    assert_eq!(addr, socket.local_addr().unwrap());
    assert_eq!(peer.local_addr().unwrap(), socket.peer_addr().unwrap());
    drop(listener);
    socket.set_nodelay(true).unwrap();
    peer.set_nodelay(true).unwrap();
    let (socket, peer, retired) = close::pair(socket, peer);
    let server = tokio::spawn(gateway.reserve().unwrap().serve(peer));
    let connector = TlsConnector::from(Arc::new(client_tls));
    let client = connector
        .connect("localhost".try_into().unwrap(), socket)
        .await
        .unwrap();
    assert_eq!(
        client.get_ref().1.protocol_version(),
        Some(rustls::ProtocolVersion::TLSv1_3)
    );
    assert_eq!(
        client.get_ref().1.alpn_protocol().unwrap(),
        if h2 { b"h2".as_slice() } else { b"http/1.1" }
    );
    assert!(gateway.reserve().is_none());
    Pair {
        gateway,
        backend,
        observed,
        client,
        retired,
        server,
    }
}

fn request(path: &str, id: u8, token: &str, ms: u32) -> Request<()> {
    Request::post(format!("https://localhost/v1/{path}"))
        .header("authorization", token)
        .header("content-type", "application/json")
        .header("ahadb-target", "3/4/5/6")
        .header("ahadb-request", format!("7/{id}"))
        .header("ahadb-fingerprint", format!("{id:02x}").repeat(32))
        .header("ahadb-timeout-ms", ms)
        .body(())
        .unwrap()
}

async fn start(
    sender: &SendRequest<Bytes>,
    req: Request<()>,
    body: Option<Bytes>,
) -> (ResponseFuture, h2::SendStream<Bytes>) {
    let mut channel = sender.clone().ready().await.unwrap();
    let (response, mut stream) = channel.send_request(req, body.is_none()).unwrap();
    if let Some(bytes) = body {
        stream.send_data(bytes, true).unwrap();
    }
    (response, stream)
}

async fn received(response: ResponseFuture, status: u16) -> String {
    let res = response.await.unwrap();
    assert_eq!(res.status(), status);
    assert_eq!(res.version(), Version::HTTP_2);
    assert_eq!(res.headers()["cache-control"], "no-store");
    let mut stream = res.into_body();
    let mut bytes = Vec::new();
    while let Some(data) = stream.data().await {
        let data = data.unwrap();
        bytes.extend_from_slice(&data);
        stream.flow_control().release_capacity(data.len()).unwrap();
    }
    String::from_utf8(bytes).unwrap()
}

async fn empty(gateway: &Gateway<Recorder>) {
    timeout(Duration::from_secs(2), async {
        while gateway.in_flight() != (0, 0) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn multiplex_one_eight_thirty_two_mixed_principals_on_one_socket() {
    timeout(WALL, async {
        let Pair {
            gateway,
            backend,
            mut observed,
            mut client,
            retired,
            server,
        } = connect(true, 32).await;
        let (caller, driver) = h2::client::handshake(&mut client).await.unwrap();
        let (done, ()) = tokio::join!(driver, async {
            let mut stream_ids = BTreeSet::new();
            let mut sequence = 0u8;
            for n in [1, 8, MAX_STREAMS] {
                let mut sent = Vec::new();
                let mut expected = BTreeSet::new();
                for _ in 0..n {
                    sequence += 1;
                    let (token, tenant) = if sequence % 2 == 1 {
                        (ALPHA, 1)
                    } else {
                        (BETA, 2)
                    };
                    let (reply, stream) = start(
                        &caller,
                        request("transaction", sequence, token, 8000),
                        Some(Bytes::from_static(INPUT)),
                    )
                    .await;
                    assert!(stream_ids.insert(stream.stream_id().as_u32()));
                    assert!(expected.insert((tenant, u128::from(sequence))));
                    sent.push((tenant, sequence, reply, stream));
                }
                for _ in 0..n {
                    let (action, tenant, id) = observed.recv().await.unwrap();
                    assert_eq!(action, Action::Transaction);
                    assert!(expected.remove(&(tenant, id)));
                }
                assert!(expected.is_empty());
                assert_eq!(gateway.in_flight(), (n as u16, 0));
                backend.release.add_permits(n as usize);
                for (tenant, seq, reply, _stream) in sent.into_iter().rev() {
                    assert_eq!(
                        received(reply, 200).await,
                        format!(r#"{{"observed":[{tenant},{seq}]}}"#)
                    );
                }
                empty(&gateway).await;
            }
            assert_eq!(stream_ids.len(), 41);
            assert!(observed.try_recv().is_err());
            gateway.begin_drain();
            assert_eq!(server.await.unwrap(), Ok(()));
            assert!(caller.ready().await.is_err());
        });
        done.unwrap();
        drop(client);
        assert!(retired.complete(), "both TCP write halves must close");
    })
    .await
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stream_reset_keeps_budget_and_resolution_is_a_separate_backend_command() {
    timeout(WALL, async {
        let Pair {
            gateway,
            backend,
            mut observed,
            mut client,
            retired,
            server,
        } = connect(true, 1).await;
        let (caller, driver) = h2::client::handshake(&mut client).await.unwrap();
        let (done, ()) = tokio::join!(driver, async {
            let (first, mut reset) = start(
                &caller,
                request("transaction", 1, ALPHA, 8000),
                Some(Bytes::from_static(INPUT)),
            )
            .await;
            assert_eq!(observed.recv().await.unwrap(), (Action::Transaction, 1, 1));
            reset.send_reset(h2::Reason::CANCEL);
            drop(first);
            let (busy, _) = start(
                &caller,
                request("transaction", 2, BETA, 8000),
                Some(Bytes::from_static(INPUT)),
            )
            .await;
            assert_eq!(received(busy, 429).await, r#"{"code":"NOT_ADMITTED"}"#);
            for (path, action) in [("lookup", Action::Lookup), ("cancel", Action::Cancel)] {
                let (reply, _) = start(&caller, request(path, 1, ALPHA, 8000), None).await;
                assert_eq!(received(reply, 504).await, r#"{"code":"UNKNOWN"}"#);
                assert_eq!(observed.recv().await.unwrap(), (action, 1, 1));
                assert_eq!(gateway.in_flight(), (1, 0));
            }
            backend.release.add_permits(1);
            empty(&gateway).await;
            assert!(observed.try_recv().is_err());
            gateway.begin_drain();
            assert_eq!(server.await.unwrap(), Ok(()));
        });
        done.unwrap();
        drop(client);
        assert!(retired.complete(), "both TCP write halves must close");
    })
    .await
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn deadlines_before_and_after_dispatch_are_distinct() {
    timeout(WALL, async {
        let Pair {
            gateway,
            backend,
            mut observed,
            mut client,
            retired,
            server,
        } = connect(true, 1).await;
        let (mut caller, driver) = h2::client::handshake(&mut client).await.unwrap();
        let (done, ()) = tokio::join!(driver, async {
            let (waiting, mut open) = caller
                .send_request(request("transaction", 1, ALPHA, 300), false)
                .unwrap();
            assert_eq!(received(waiting, 408).await, r#"{"code":"NOT_ADMITTED"}"#);
            open.send_reset(h2::Reason::CANCEL);
            assert!(observed.try_recv().is_err());
            let (large, _) = start(
                &caller,
                request("transaction", 2, ALPHA, 8000),
                Some(Bytes::from(vec![b'x'; BODY_BYTES + 1])),
            )
            .await;
            assert_eq!(received(large, 413).await, r#"{"code":"NOT_ADMITTED"}"#);
            let (sent, _) = start(
                &caller,
                request("transaction", 3, ALPHA, 500),
                Some(Bytes::from_static(INPUT)),
            )
            .await;
            assert_eq!(observed.recv().await.unwrap(), (Action::Transaction, 1, 3));
            assert_eq!(received(sent, 504).await, r#"{"code":"UNKNOWN"}"#);
            assert_eq!(gateway.in_flight(), (1, 0));
            backend.release.add_permits(1);
            empty(&gateway).await;
            assert!(observed.try_recv().is_err());
            gateway.begin_drain();
            assert_eq!(server.await.unwrap(), Ok(()));
        });
        done.unwrap();
        drop(client);
        assert!(retired.complete(), "both TCP write halves must close");
    })
    .await
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http1_reauthenticates_every_keep_alive_request() {
    timeout(WALL, async {
        let Pair {
            gateway,
            backend,
            mut observed,
            mut client,
            retired,
            server,
        } = connect(false, 2).await;
        let (mut sender, driver) = hyper::client::conn::http1::handshake(TokioIo::new(&mut client))
            .await
            .unwrap();
        let (done, ()) = tokio::join!(driver, async {
            backend.release.add_permits(2);
            for (token, expected, status) in [
                (ALPHA, r#"{"observed":[1,7]}"#, 200),
                ("Bearer revoked", r#"{"code":"DENIED"}"#, 403),
                (BETA, r#"{"observed":[2,7]}"#, 200),
            ] {
                sender.ready().await.unwrap();
                let mut req = request("transaction", 7, token, 8000)
                    .map(|_| Full::new(Bytes::from_static(INPUT)));
                *req.uri_mut() = "/v1/transaction".parse().unwrap();
                req.headers_mut()
                    .insert("host", "localhost".parse().unwrap());
                let res = sender.send_request(req).await.unwrap();
                assert_eq!(res.status(), status);
                assert_eq!(res.version(), Version::HTTP_11);
                assert_eq!(res.collect().await.unwrap().to_bytes(), expected);
            }
            for tenant in [1, 2] {
                assert_eq!(
                    observed.recv().await.unwrap(),
                    (Action::Transaction, tenant, 7)
                );
            }
            assert!(observed.try_recv().is_err());
            empty(&gateway).await;
            gateway.begin_drain();
            assert_eq!(server.await.unwrap(), Ok(()));
        });
        done.unwrap();
        drop(client);
        assert!(retired.complete(), "both TCP write halves must close");
    })
    .await
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn zero_receive_window_is_charged_until_reset_and_connection_can_recover() {
    timeout(WALL, async {
        let Pair {
            gateway,
            backend,
            mut observed,
            mut client,
            retired,
            server,
        } = connect(true, 1).await;
        let (caller, driver) = h2::client::Builder::new()
            .initial_window_size(0)
            .handshake::<_, Bytes>(&mut client)
            .await
            .unwrap();
        let (done, ()) = tokio::join!(driver, async {
            for seq in [1, 2] {
                let (first, mut handle) = start(
                    &caller,
                    request("transaction", seq, ALPHA, 8000),
                    Some(Bytes::from_static(INPUT)),
                )
                .await;
                assert_eq!(
                    observed.recv().await.unwrap(),
                    (Action::Transaction, 1, u128::from(seq))
                );
                backend.release.add_permits(1);
                let response = first.await.unwrap();
                assert_eq!(response.status(), 200);
                assert!(!response.body().is_end_stream());
                let (busy, mut other) = start(
                    &caller,
                    request("transaction", 3, BETA, 8000),
                    Some(Bytes::from_static(INPUT)),
                )
                .await;
                let rejection = busy.await.unwrap();
                assert_eq!(rejection.status(), 429);
                other.send_reset(h2::Reason::CANCEL);
                assert_eq!(gateway.in_flight(), (1, 0));
                handle.send_reset(h2::Reason::CANCEL);
                drop(response);
                empty(&gateway).await;
            }
            assert!(observed.try_recv().is_err());
            gateway.begin_drain();
            assert_eq!(server.await.unwrap(), Ok(()));
        });
        done.unwrap();
        drop(client);
        assert!(retired.complete(), "both TCP write halves must close");
    })
    .await
    .unwrap()
}

// When HTTP/2 has an empty send queue it can finish with Ok on a
// transport EOF. The missing shutdown must still fail our close check.
async fn reject_truncated_tls() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let Pair {
        mut client,
        server,
        retired,
        mut observed,
        ..
    } = connect(true, 1).await;
    client
        .write_all(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n")
        .await
        .unwrap();
    client
        .write_all(&[0, 0, 0, 4, 0, 0, 0, 0, 0])
        .await
        .unwrap(); // Empty SETTINGS.
    client.flush().await.unwrap();
    let mut header = [0; 9];
    client.read_exact(&mut header).await.unwrap();
    assert_eq!(header[3], 4); // Gateway SETTINGS after the TLS handshake.
    // End just the TCP writer without TLS close_notify. Keep the read
    // half live to cause a deterministic EOF instead of an OS-specific reset.
    client.get_mut().0.shutdown().await.unwrap();
    assert_eq!(server.await.unwrap(), Ok(()));
    drop(client);
    assert!(!retired.complete());
    assert!(observed.try_recv().is_err());
}

// Malformed HTTP/2 must not become a successful drain even when handling
// the application response has already begun.
async fn reject_interrupted_response() {
    use tokio::io::AsyncWriteExt;
    let Pair {
        gateway,
        backend,
        mut client,
        server,
        retired,
        mut observed,
    } = connect(true, 1).await;
    let (caller, mut driver) = h2::client::handshake(&mut client).await.unwrap();
    let (reply, _stream) = start(
        &caller,
        request("transaction", 8, ALPHA, 8000),
        Some(Bytes::from_static(INPUT)),
    )
    .await;
    tokio::select! {
        result=&mut driver => panic!("client ended before dispatch: {result:?}"),
        call=observed.recv()=>assert_eq!(call.unwrap(),(Action::Transaction,1,8)),
    }
    assert_eq!(gateway.in_flight(), (1, 0));
    drop(driver);
    // A PING must carry exactly eight bytes. Keep the client TLS stream
    // open until the server rejects this zero-length payload.
    client
        .write_all(&[0, 0, 0, 6, 0, 0, 0, 0, 0])
        .await
        .unwrap();
    client.flush().await.unwrap();
    assert_eq!(server.await.unwrap(), Err(TransportError::Http));
    assert!(reply.await.is_err());
    drop(client);
    assert!(!retired.complete());
    assert_eq!(gateway.in_flight(), (1, 0));
    backend.release.add_permits(1);
    empty(&gateway).await;
    assert!(observed.try_recv().is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn drain_completes_the_admitted_stream_before_goaway() {
    timeout(WALL, async {
        reject_truncated_tls().await;
        reject_interrupted_response().await;
        let Pair {
            gateway,
            backend,
            mut observed,
            mut client,
            retired,
            server,
        } = connect(true, 1).await;
        let (caller, driver) = h2::client::handshake(&mut client).await.unwrap();
        let (done, ()) = tokio::join!(driver, async {
            let (first, _) = start(
                &caller,
                request("transaction", 9, ALPHA, 8000),
                Some(Bytes::from_static(INPUT)),
            )
            .await;
            assert_eq!(observed.recv().await.unwrap(), (Action::Transaction, 1, 9));
            gateway.begin_drain();
            assert!(gateway.reserve().is_none());
            assert_eq!(gateway.in_flight(), (1, 0));
            backend.release.add_permits(1);
            assert_eq!(received(first, 200).await, r#"{"observed":[1,9]}"#);
            assert_eq!(server.await.unwrap(), Ok(()));
            assert!(caller.ready().await.is_err());
            assert!(observed.try_recv().is_err());
            assert_eq!(gateway.in_flight(), (0, 0));
        });
        done.unwrap();
        drop(client);
        assert!(retired.complete(), "both TCP write halves must close");
    })
    .await
    .unwrap()
}
