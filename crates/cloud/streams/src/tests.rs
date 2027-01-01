#![cfg(test)]
use super::*;
use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair, KeyUsagePurpose};
use std::time::Duration;

const LEFT: Link = Link {
    deployment: Id::new(1 << 109).unwrap(),
    local: Id::new(1).unwrap(),
    remote: Id::new(2).unwrap(),
};
const RIGHT: Link = Link {
    local: LEFT.remote,
    remote: LEFT.local,
    ..LEFT
};
const A: Group = Group {
    group: Id::new(91).unwrap(),
    group_incarnation: Id::new(5).unwrap(),
};
const B: Group = Group {
    group_incarnation: Id::new((1 << 104) + 5).unwrap(),
    ..A
};

fn keys() -> (Credentials, Credentials) {
    let mut root = CertificateParams::new(Vec::new()).unwrap();
    root.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    root.key_usages = vec![
        KeyUsagePurpose::KeyCertSign,
        KeyUsagePurpose::DigitalSignature,
        KeyUsagePurpose::CrlSign,
    ];
    let key = KeyPair::generate().unwrap();
    let authority = root.self_signed(&key).unwrap().der().clone();
    let issuer = Issuer::new(root, key);
    let leaf = |link: Link| {
        let cert = CertificateParams::new(vec![link.server_name()]).unwrap();
        let signing = KeyPair::generate().unwrap();
        let actual = cert.signed_by(&signing, &issuer).unwrap();
        (
            actual.der().clone(),
            PrivateKeyDer::Pkcs8(signing.serialize_der().into()),
        )
    };
    let (a, ka) = leaf(LEFT);
    let (b, kb) = leaf(RIGHT);
    (
        Credentials {
            authority: authority.clone(),
            certificate: a.clone(),
            peer: b.clone(),
            key: ka,
        },
        Credentials {
            authority,
            certificate: b,
            peer: a,
            key: kb,
        },
    )
}

fn peers() -> (Peer, Peer) {
    let (left, right) = keys();
    (
        Peer::new(LEFT, &[A, B], left).unwrap(),
        Peer::new(RIGHT, &[B, A], right).unwrap(),
    )
}

async fn pair(left: &Peer, right: &Peer, lane: Lane, generation: u64) -> (Session, Session) {
    let (a, b) = tokio::io::duplex(8192);
    let (x, y) = tokio::join!(left.connect(a, lane, generation), right.accept(b));
    (x.unwrap(), y.unwrap())
}

async fn get(receiver: &mut Receiver) -> Result<Delivery> {
    tokio::time::timeout(Duration::from_secs(3), receiver.recv())
        .await
        .expect("read timed out")
}

#[tokio::test]
async fn bidirectional_sessions_keep_traffic_and_groups_separate() {
    let (left, right) = peers();
    for lane in [Lane::Control, Lane::Replication, Lane::CatchUp] {
        let (mut a, mut b) = pair(&left, &right, lane, 1).await;
        assert_eq!(a.link(), LEFT);
        assert_eq!(b.link(), RIGHT);
        assert_eq!(a.generation(), 1);
        assert_eq!(b.lane(), lane);
        assert_eq!(a.sender.try_send(A, b"forward").unwrap(), 1);
        assert_eq!(b.sender.try_send(B, b"back").unwrap(), 1);
        let (x, y) = tokio::join!(get(&mut b.receiver), get(&mut a.receiver));
        let x = x.unwrap();
        let y = y.unwrap();
        assert_eq!((x.link, x.lane, x.generation), (RIGHT, lane, 1));
        assert_eq!((y.link, y.lane, y.generation), (LEFT, lane, 1));
        assert_eq!(
            (x.group, x.sequence, x.payload()),
            (A, 1, b"forward".as_slice())
        );
        assert_eq!(
            (y.group, y.sequence, y.payload()),
            (B, 1, b"back".as_slice())
        );
        drop(a.sender);
        assert!(matches!(get(&mut b.receiver).await, Err(Error::Eof)));
        assert!(matches!(b.receiver.recv().await, Err(Error::Closed)));
        assert_eq!(b.sender.try_send(A, b"late"), Err(Error::Closed));
    }
}

#[test]
fn exact_roster_and_envelope_versions() {
    let bad = Link {
        remote: LEFT.local,
        ..LEFT
    };
    for (link, group) in [
        (bad, &[A][..]),
        (LEFT, &[]),
        (LEFT, &[A, A]),
        (LEFT, &[A; MAX_GROUPS + 1]),
    ] {
        assert!(matches!(
            Peer::new(link, group, keys().0),
            Err(Error::Identity)
        ));
    }
    let groups: Vec<_> = (1..=MAX_GROUPS)
        .map(|n| Group {
            group: Id::new(n as u128).unwrap(),
            ..A
        })
        .collect();
    assert!(wire::Route::new(LEFT, &groups).is_ok());
    let left = wire::Route::new(LEFT, &[A, B]).unwrap();
    let right = wire::Route::new(RIGHT, &[B, A]).unwrap();
    let tx = left.bind(Lane::Replication, 17);
    let hello = tx.hello(false);
    let rx = right.accept(&hello).unwrap();
    assert_eq!(rx.lane, Lane::Replication);
    assert_eq!(rx.generation, 17);
    assert!(matches!(right.accept(&[]), Err(Error::Protocol)));
    for at in [0, 1, 2, 11, 27, 43, 59, 90] {
        let mut bad = hello.to_vec();
        bad[at] ^= 255;
        assert!(matches!(right.accept(&bad), Err(Error::Protocol)));
    }
    let frame = tx.encode(A, 1, b"abc");
    let mut positions = [0; MAX_GROUPS];
    for at in [0, 1, 2, 3, 11, 27, 43] {
        let mut invalid = frame.to_vec();
        invalid[at] ^= 1;
        assert_eq!(
            rx.decode(invalid.into(), &mut positions),
            Err(Error::Protocol)
        );
    }
    assert_eq!(
        rx.decode(
            tx.encode(
                Group {
                    group: Id::MAX,
                    ..A
                },
                1,
                b"x"
            ),
            &mut positions
        ),
        Err(Error::Identity)
    );
    assert_eq!(
        rx.decode(tx.encode(A, 1, &[]), &mut positions),
        Err(Error::Size)
    );
    assert_eq!(
        rx.decode(
            tx.encode(A, 1, &vec![1; Lane::Replication.max_payload() + 1]),
            &mut positions
        ),
        Err(Error::Size)
    );
    assert_eq!(
        rx.decode(tx.encode(A, 2, b"gap"), &mut positions),
        Err(Error::Stale)
    );
    assert_eq!(rx.decode(frame.clone(), &mut positions).unwrap().0, A);
    assert_eq!(rx.decode(frame, &mut positions), Err(Error::Stale));
    assert_eq!(
        rx.decode(tx.encode(B, 1, b"ok"), &mut positions).unwrap().1,
        1
    );
    positions[0] = u64::MAX;
    assert_eq!(
        rx.decode(tx.encode(A, 0, b"wrapped"), &mut positions),
        Err(Error::Stale)
    );
}

#[test]
fn reject_identical_leaf_invalid_roots_and_mismatched_keys() {
    let (mut a, _) = keys();
    a.peer = a.certificate.clone();
    assert!(matches!(
        Peer::new(LEFT, &[A], a),
        Err(Error::Authentication)
    ));
    let (mut a, _) = keys();
    a.authority = CertificateDer::from(vec![0]);
    assert!(matches!(
        Peer::new(LEFT, &[A], a),
        Err(Error::Authentication)
    ));
    let (mut a, mut b) = keys();
    std::mem::swap(&mut a.key, &mut b.key);
    assert!(matches!(
        Peer::new(LEFT, &[A], a),
        Err(Error::Authentication)
    ));
    assert!(matches!(
        Peer::new(RIGHT, &[A], b),
        Err(Error::Authentication)
    ));
}

#[tokio::test]
async fn wrong_side_untrusted_peer_and_wrong_leaf_never_open() {
    let (left, right) = peers();
    let (a, b) = tokio::io::duplex(256);
    assert!(matches!(left.accept(a).await, Err(Error::Identity)));
    assert!(matches!(
        right.connect(b, Lane::Control, 1).await,
        Err(Error::Identity)
    ));
    let (_, untrusted) = peers();
    let (a, b) = tokio::io::duplex(8192);
    let (x, y) = tokio::join!(left.connect(a, Lane::Control, 1), untrusted.accept(b));
    assert!(matches!(x, Err(Error::Authentication)));
    assert!(y.is_err());
    for wrong_client in [true, false] {
        let (mut l, mut r) = keys();
        let (foreign, _) = keys();
        if wrong_client {
            l.peer = foreign.certificate;
        } else {
            r.peer = foreign.certificate;
        }
        let one = Peer::new(LEFT, &[A], l).unwrap();
        let two = Peer::new(RIGHT, &[A], r).unwrap();
        let (a, b) = tokio::io::duplex(8192);
        let (x, y) = tokio::join!(one.connect(a, Lane::Control, 1), two.accept(b));
        assert!(x.is_err() && y.is_err());
        if wrong_client {
            assert!(matches!(x, Err(Error::Authentication)))
        } else {
            assert!(matches!(y, Err(Error::Authentication)))
        }
    }
}

#[tokio::test]
async fn roster_and_deployment_rejected_after_tls() {
    for mismatch in [false, true] {
        let (l, r) = keys();
        let one = Peer::new(LEFT, &[A], l).unwrap();
        let address = if mismatch {
            Link {
                deployment: Id::MAX,
                ..RIGHT
            }
        } else {
            RIGHT
        };
        let two = Peer::new(address, &[B], r).unwrap();
        let (a, b) = tokio::io::duplex(8192);
        let (x, y) = tokio::join!(one.connect(a, Lane::Control, 1), two.accept(b));
        assert!(x.is_err());
        let error = if mismatch {
            Error::Closed
        } else {
            Error::Protocol
        };
        assert_eq!(y.err(), Some(error));
    }
}

#[tokio::test(start_paused = true)]
async fn handshake_deadline_capacity_and_generation_are_bounded() {
    let (left, right) = peers();
    let all = right
        .0
        .handshakes
        .acquire_many(MAX_HANDSHAKES as u32)
        .await
        .unwrap();
    let (a, b) = tokio::io::duplex(512);
    assert!(matches!(right.accept(a).await, Err(Error::Full)));
    drop(all);
    drop(b);
    let (a, _hold) = tokio::io::duplex(512);
    assert!(matches!(right.accept(a).await, Err(Error::Timeout)));
    let (a, _hold) = tokio::io::duplex(512);
    assert!(matches!(
        left.connect(a, Lane::CatchUp, 9).await,
        Err(Error::Timeout)
    ));
    let (a, b) = tokio::io::duplex(512);
    assert!(matches!(
        left.connect(a, Lane::CatchUp, 9).await,
        Err(Error::Stale)
    ));
    assert!(matches!(
        left.connect(b, Lane::Control, 0).await,
        Err(Error::Stale)
    ));
}

fn queued(lane: Lane) -> (Sender, queue::Outbound) {
    let route = wire::Route::new(LEFT, &[B, A]).unwrap().bind(lane, 1);
    Sender::open(route, Arc::new(AtomicBool::new(false)))
}

#[tokio::test]
async fn grouped_fairness_count_limits_and_full_disconnect() {
    use tokio_stream::StreamExt;
    let (mut sender, mut stream) = queued(Lane::Control);
    let opening = stream.next().await.unwrap();
    let remote = wire::Route::new(RIGHT, &[A, B])
        .unwrap()
        .accept(&opening)
        .unwrap();
    let mut positions = [0; MAX_GROUPS];
    let other = Group {
        group_incarnation: Id::MAX,
        ..A
    };
    assert_eq!(sender.try_send(other, b"wrong"), Err(Error::Identity));
    assert_eq!(sender.try_send(A, &[]), Err(Error::Size));
    for n in 1..=Lane::Control.queue_slots() {
        assert_eq!(sender.try_send(A, b"a"), Ok(n as u64));
    }
    assert_eq!(sender.try_send(A, b"full"), Err(Error::Full));
    sender.try_send(B, b"b").unwrap();
    for (group, seq) in [(A, 1), (B, 1), (A, 2)] {
        let item = stream.next().await.unwrap();
        let (g, n, _) = remote.decode(item, &mut positions).unwrap();
        assert_eq!((g, n), (group, seq));
    }
    assert_eq!(sender.try_send(A, b"resumed"), Ok(17));
    drop(stream);
    assert_eq!(sender.try_send(A, b"x"), Err(Error::Closed));
}

#[tokio::test]
async fn exact_lane_sizes_and_byte_charges() {
    use prost::Message;
    use tokio_stream::StreamExt;
    for lane in [Lane::Control, Lane::Replication, Lane::CatchUp] {
        let (mut sender, mut stream) = queued(lane);
        stream.next().await.unwrap();
        for size in [lane.max_payload() - 1, lane.max_payload()] {
            sender.try_send(A, &vec![0; size]).unwrap();
            let bytes = stream.next().await.unwrap();
            assert!(bytes.encoded_len() <= MAX_RPC_BYTES);
            if lane == Lane::Replication && size == lane.max_payload() {
                assert_eq!(bytes.encoded_len(), MAX_RPC_BYTES);
            }
        }
        assert_eq!(
            sender.try_send(A, &vec![0; lane.max_payload() + 1]),
            Err(Error::Size)
        );
    }
    let (mut sender, mut stream) = queued(Lane::Replication);
    stream.next().await.unwrap();
    assert_eq!(
        sender.try_send(A, &vec![0; Lane::Replication.max_payload()]),
        Ok(1)
    );
    assert_eq!(sender.try_send(A, b"x"), Err(Error::Full));
    assert_eq!(sender.try_send(B, b"unrelated"), Ok(1));
    stream.next().await.unwrap();
    assert_eq!(sender.try_send(A, b"refilled"), Ok(2));
}

#[tokio::test]
async fn retained_receive_slots_apply_backpressure_and_fence_reconnect() {
    let (left, right) = peers();
    let (mut a, mut b) = pair(&left, &right, Lane::Control, 41).await;
    assert!(matches!(
        right.clone().claim(Lane::Control, 42),
        Err(Error::Busy)
    ));
    assert!(matches!(right.claim(Lane::Control, 41), Err(Error::Stale)));
    let mut held = Vec::new();
    for _ in 0..4 {
        a.sender.try_send(A, b"x").unwrap();
        held.push(get(&mut b.receiver).await.unwrap());
    }
    a.sender.try_send(B, b"late").unwrap();
    assert!(matches!(b.receiver.recv().await, Err(Error::Full)));
    held.pop();
    let restored = get(&mut b.receiver).await.unwrap();
    assert_eq!(restored.payload(), b"late");
    drop(restored);
    drop(a);
    drop(b);
    tokio::task::yield_now().await;
    assert!(matches!(right.claim(Lane::Control, 42), Err(Error::Busy)));
    drop(held);
    let (mut a, mut b) = pair(&left, &right, Lane::Control, 42).await;
    assert_eq!(a.sender.try_send(A, b"new"), Ok(1));
    assert_eq!(get(&mut b.receiver).await.unwrap().payload(), b"new");
}

#[test]
fn no_wrap_no_protocol_downgrade_and_exact_method_only() {
    let (mut sender, _stream) = queued(Lane::Control);
    sender.slots[0].sequence = u64::MAX;
    assert_eq!(sender.try_send(A, b"wrap"), Err(Error::Stale));
    let (left, _) = peers();
    assert_eq!(
        left.0.auth.verify(Some(b"http/1.1"), None),
        Err(Error::Authentication)
    );
    let name = RIGHT.server_name();
    for (method, authority, path, media, valid) in [
        (
            "GET",
            &name[..],
            "/ahadb.v1.Peer/Exchange",
            "application/grpc",
            false,
        ),
        (
            "POST",
            "elsewhere",
            "/ahadb.v1.Peer/Exchange",
            "application/grpc",
            false,
        ),
        (
            "POST",
            &name,
            "/ahadb.v1.Peer/Exchange?retry=1",
            "application/grpc",
            false,
        ),
        (
            "POST",
            &name,
            "/ahadb.v1.Peer/Exchange",
            "text/plain",
            false,
        ),
        (
            "POST",
            &name,
            "/ahadb.v1.Peer/Exchange",
            "application/grpc",
            true,
        ),
    ] {
        let req = hyper::Request::builder()
            .method(method)
            .uri(format!("https://{authority}{path}"))
            .header("content-type", media)
            .body(())
            .unwrap();
        assert_eq!(rpc::valid(&req, &name), valid);
    }
}

#[tokio::test]
async fn peer_generation_also_checked_on_the_accepting_end() {
    let (left, right) = peers();
    let old = right.claim(Lane::Control, 3).unwrap();
    assert_eq!(right.occupancy(Lane::Control), (3, true));
    for (generation, expected) in [(3, Error::Stale), (4, Error::Busy)] {
        let (a, b) = tokio::io::duplex(8192);
        let (x, y) = tokio::join!(left.connect(a, Lane::Control, generation), right.accept(b));
        assert!(x.is_err());
        assert_eq!(y.err(), Some(expected));
    }
    drop(old);
    assert_eq!(right.occupancy(Lane::Control), (3, false));
}

#[tokio::test]
async fn closed_socket_and_truncated_or_oversized_open_are_rejected() {
    use bytes::Bytes;
    use http_body_util::Full;
    use hyper_util::rt::{TokioExecutor, TokioIo};
    let (a, b) = tokio::io::duplex(512);
    drop(b);
    let (_sender, stream) = queued(Lane::Control);
    assert!(matches!(
        rpc::client(Box::new(a), stream, RIGHT.server_name()).await,
        Err(Error::Closed)
    ));

    let (left, right) = peers();
    for (bytes, error) in [
        (vec![], Error::Eof),
        (vec![0, 0, 0, 0, 40, 0, 0], Error::Closed),
        (vec![0, 0, 32, 0, 1], Error::Closed),
    ] {
        let (a, b) = tokio::io::duplex(8192);
        let client = async {
            let secured = left.0.auth.handshake(Box::new(a), true).await.unwrap();
            let (mut h2, driver) =
                hyper::client::conn::http2::handshake(TokioExecutor::new(), TokioIo::new(secured))
                    .await
                    .unwrap();
            let task = tokio::spawn(driver);
            let body = tonic::body::Body::new(Full::new(Bytes::from(bytes)));
            let request = hyper::Request::post(format!(
                "https://{}/ahadb.v1.Peer/Exchange",
                RIGHT.server_name()
            ))
            .header("content-type", "application/grpc")
            .body(body)
            .unwrap();
            let _reply = h2.send_request(request).await;
            task.abort();
        };
        let (_, result) = tokio::join!(client, right.accept(b));
        assert_eq!(result.err(), Some(error));
    }
}

// A real gRPC peer with valid mTLS but a broken protocol. This fixture emits
// no greeting, a wrong greeting or an invalid data frame after a good one.
#[tokio::test]
async fn client_checks_the_server_greeting_and_fences_invalid_responses() {
    use bytes::Bytes;
    use hyper_util::rt::{TokioExecutor, TokioIo};
    use tonic::{Request, Response, Status, Streaming};
    for case in 0..4 {
        let (left, right) = peers();
        let (a, b) = tokio::io::duplex(8192);
        let greeting = right.0.route.bind(Lane::Control, 1).hello(false);
        let peer = tokio::spawn(async move {
            let secure = right.0.auth.handshake(Box::new(b), false).await.unwrap();
            let handler = hyper::service::service_fn(move |request| {
                let hello = greeting.clone();
                async move {
                    let svc = tower::service_fn(move |_: Request<Streaming<Bytes>>| {
                        let invalid = Bytes::from_static(b"invalid");
                        let frames: Vec<std::result::Result<_, Status>> = match case {
                            0 => vec![],
                            1 => vec![Ok(invalid)],
                            2 => vec![Ok(hello.clone()), Ok(invalid)],
                            _ => vec![Ok(hello.clone()), Err(Status::aborted("interrupted"))],
                        };
                        async move { Ok::<_, Status>(Response::new(tokio_stream::iter(frames))) }
                    });
                    let mut grpc =
                        tonic::server::Grpc::new(tonic_prost::ProstCodec::<Bytes, Bytes>::new());
                    Ok::<_, std::convert::Infallible>(grpc.streaming(svc, request).await)
                }
            });
            let _ = hyper::server::conn::http2::Builder::new(TokioExecutor::new())
                .serve_connection(TokioIo::new(secure), handler)
                .await;
        });
        let result = left.connect(a, Lane::Control, 1).await;
        match case {
            0 => assert_eq!(result.err(), Some(Error::Eof)),
            1 => assert_eq!(result.err(), Some(Error::Protocol)),
            _ => {
                let mut session = result.unwrap();
                let error = if case == 2 {
                    Error::Size
                } else {
                    Error::Closed
                };
                assert_eq!(get(&mut session.receiver).await.err(), Some(error));
                assert_eq!(session.sender.try_send(A, b"late"), Err(Error::Closed));
            }
        }
        peer.abort();
    }
}

#[tokio::test]
async fn rolling_and_legacy_cannot_share_one_authenticated_lane() {
    for rolling_dialer in [false, true] {
        let (l, r) = keys();
        let one = if rolling_dialer {
            Peer::new_rolling(LEFT, &[A], l)
        } else {
            Peer::new(LEFT, &[A], l)
        }
        .unwrap();
        let two = if rolling_dialer {
            Peer::new(RIGHT, &[A], r)
        } else {
            Peer::new_rolling(RIGHT, &[A], r)
        }
        .unwrap();
        let (a, b) = tokio::io::duplex(8192);
        let (x, y) = tokio::join!(one.connect(a, Lane::Replication, 7), two.accept(b));
        assert!(x.is_err() && y.is_err());
        assert_eq!(two.occupancy(Lane::Replication).0, 0);
    }
    let (l, r) = keys();
    let one = Peer::new_rolling(LEFT, &[A], l).unwrap();
    let two = Peer::new_rolling(RIGHT, &[A], r).unwrap();
    let (a, b) = tokio::io::duplex(8192);
    let (x, y) = tokio::join!(one.connect(a, Lane::CatchUp, 9), two.accept(b));
    let (mut sender, mut reader) = (x.unwrap(), y.unwrap());
    sender.sender.try_send(A, b"hello").unwrap();
    assert_eq!(reader.receiver.recv().await.unwrap().payload(), b"hello");
}

#[test]
fn rolling_requires_a_real_binding_before_using_credentials() {
    assert!(matches!(
        Peer::new_rolling(LEFT, &[], keys().0),
        Err(Error::Identity)
    ));
}
