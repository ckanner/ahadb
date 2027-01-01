//! Real local TCP sockets; no test transport implementation.
use ahadb_streams::{Credentials, Error, Group, Id, Lane, Link, Peer, PrivateKeyDer, Session};
use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair, KeyUsagePurpose};
use std::net::{Ipv4Addr, Shutdown, SocketAddr};
use std::time::Duration;
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;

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

struct Channel {
    left: Session,
    right: Session,
    source: SocketAddr,
    fault: std::net::TcpStream,
}

async fn sockets(listener: &TcpListener) -> (TcpStream, TcpStream) {
    let remote = listener.local_addr().unwrap();
    let (a, b) = tokio::join!(TcpStream::connect(remote), listener.accept());
    let a = a.unwrap();
    let (b, source) = b.unwrap();
    assert!(source.ip().is_loopback());
    assert_eq!(a.local_addr().unwrap(), source);
    assert_eq!(b.peer_addr().unwrap(), source);
    assert_eq!(a.peer_addr().unwrap(), b.local_addr().unwrap());
    a.set_nodelay(true).unwrap();
    b.set_nodelay(true).unwrap();
    (a, b)
}

async fn open(listener: &TcpListener, l: &Peer, r: &Peer, lane: Lane, generation: u64) -> Channel {
    let (a, b) = sockets(listener).await;
    let source = a.local_addr().unwrap();
    let raw = a.into_std().unwrap();
    let fault = raw.try_clone().unwrap();
    let a = TcpStream::from_std(raw).unwrap();
    let (client, server) = tokio::join!(l.connect(a, lane, generation), r.accept(b));
    let left = client.unwrap();
    let right = server.unwrap();
    assert_eq!(left.link(), LEFT);
    assert_eq!(right.link(), RIGHT);
    for end in [&left, &right] {
        assert_eq!((end.lane(), end.generation()), (lane, generation));
    }
    Channel {
        left,
        right,
        source,
        fault,
    }
}

async fn exchange(c: &mut Channel, group: Group, payload: &[u8]) {
    let forward = c.left.sender.try_send(group, payload).unwrap();
    let back = c.right.sender.try_send(group, b"ack\0bytes").unwrap();
    let (f, b) = tokio::join!(c.right.receiver.recv(), c.left.receiver.recv());
    let f = f.unwrap();
    let b = b.unwrap();
    assert_eq!(
        (f.link, f.lane, f.generation),
        (RIGHT, c.right.lane(), c.right.generation())
    );
    assert_eq!(
        (b.link, b.lane, b.generation),
        (LEFT, c.left.lane(), c.left.generation())
    );
    assert_eq!(
        (f.group, f.sequence, f.payload()),
        (group, forward, payload)
    );
    assert_eq!(
        (b.group, b.sequence, b.payload()),
        (group, back, b"ack\0bytes".as_slice())
    );
}

async fn wait_for_release(l: &Peer, r: &Peer, lane: Lane) {
    timeout(Duration::from_secs(3), async {
        while l.occupancy(lane).1 || r.occupancy(lane).1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("old generation is still retained");
}

async fn isolation() {
    let (l, r) = peers();
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let mut heartbeat = open(&listener, &l, &r, Lane::Control, 1).await;
    let mut log = open(&listener, &l, &r, Lane::Replication, 1).await;
    let mut catch = open(&listener, &l, &r, Lane::CatchUp, 1).await;
    assert_ne!(heartbeat.source, log.source);
    assert_ne!(heartbeat.source, catch.source);
    assert_ne!(catch.source, log.source);
    let bulk = vec![0xD5; Lane::Replication.max_payload()];
    // This exact maximum message plus gRPC framing exceeds the stream
    // window. The receiver must still be able to drain the last bytes.
    exchange(&mut log, A, &bulk).await;
    assert_eq!(
        log.left.sender.try_send(A, &vec![9; bulk.len() + 1]),
        Err(Error::Size)
    );

    let mut held = Vec::new();
    for _ in 0..ahadb_streams::INBOUND_SLOTS {
        log.left.sender.try_send(B, b"hold").unwrap();
        held.push(log.right.receiver.recv().await.unwrap());
    }
    assert_eq!(log.right.receiver.recv().await.err(), Some(Error::Full));

    let mut sent = Vec::new();
    let mut refused = 0;
    for n in 1..=16 {
        match log.left.sender.try_send(A, &bulk) {
            Ok(seq) => sent.push(seq),
            Err(Error::Full) => refused += 1,
            Err(e) => panic!("unexpected queue error: {e:?}"),
        }
        let tick = [0, 255, n];
        timeout(
            Duration::from_secs(2),
            exchange(&mut heartbeat, if n % 2 == 0 { A } else { B }, &tick),
        )
        .await
        .expect("heartbeat blocked by data lane");
        if n == 8 {
            exchange(&mut catch, A, &vec![77; Lane::CatchUp.max_payload()]).await;
        }
    }
    assert!(!sent.is_empty() && refused > 0);
    assert_eq!(sent.len() + refused, 16);
    assert_eq!(log.right.receiver.recv().await.err(), Some(Error::Full));
    drop(held);
    for &seq in &sent {
        let item = log.right.receiver.recv().await.unwrap();
        assert_eq!((item.group, item.sequence), (A, seq));
        assert_eq!(item.payload(), bulk);
    }
    exchange(&mut log, B, b"after release").await;
    println!(
        "isolation: 3 TCP connections, {} accepted and {refused} full, 16 heartbeat round trips",
        sent.len()
    );

    // End only the request half. EOF must not be mistaken for application
    // progress, and this physical connection is never silently redialed.
    drop(log.left.sender);
    assert_eq!(log.right.receiver.recv().await.err(), Some(Error::Eof));
    assert_eq!(log.right.sender.try_send(A, b"late"), Err(Error::Closed));
    drop(log.left.receiver);
    drop(log.right);
    drop(log.fault);
    wait_for_release(&l, &r, Lane::Replication).await;
    let (old, _unused) = sockets(&listener).await;
    assert_eq!(
        l.connect(old, Lane::Replication, 1).await.err(),
        Some(Error::Stale)
    );
    let mut replacement = open(&listener, &l, &r, Lane::Replication, 2).await;
    assert_eq!(replacement.left.sender.try_send(A, b"new"), Ok(1));
    let first = replacement.right.receiver.recv().await.unwrap();
    assert_eq!(first.payload(), b"new");
    exchange(&mut heartbeat, A, b"still alive").await;
    println!("eof: stale generation refused, explicit generation 2 starts at sequence 1");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn full_replication_lane_never_blocks_the_control_connection() {
    timeout(Duration::from_secs(30), tokio::spawn(isolation()))
        .await
        .expect("isolation watchdog")
        .unwrap();
}

#[tokio::test]
async fn disconnect_outstanding_frames_and_reconnect_without_replay() {
    timeout(Duration::from_secs(15), async {
        let (l, r) = peers();
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        let mut c = open(&listener, &l, &r, Lane::Control, 81).await;
        let (duplicate, _other) = sockets(&listener).await;
        assert_eq!(
            l.connect(duplicate, Lane::Control, 82).await.err(),
            Some(Error::Busy)
        );
        c.left.sender.try_send(A, b"before crash").unwrap();
        // The Tokio test uses one runtime thread. There is no await between
        // local admission and shutting down this exact socket.
        c.fault.shutdown(Shutdown::Both).unwrap();
        assert_eq!(c.right.receiver.recv().await.err(), Some(Error::Closed));
        assert_eq!(c.right.sender.try_send(A, b"reply"), Err(Error::Closed));
        drop(c);
        wait_for_release(&l, &r, Lane::Control).await;
        let mut new = open(&listener, &l, &r, Lane::Control, 82).await;
        exchange(&mut new, A, b"fresh only").await;
        println!("disconnect: admitted frame lost, no automatic resubmission");
    })
    .await
    .expect("disconnect watchdog");
}

#[tokio::test]
async fn wrong_pinned_identity_or_group_incarnation_is_rejected() {
    timeout(Duration::from_secs(15), async {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
        for wrong_leaf in [true, false] {
            let (l, mut r) = keys();
            if wrong_leaf {
                r.peer = keys().0.certificate;
            }
            let left = Peer::new(LEFT, &[A], l).unwrap();
            let right = Peer::new(RIGHT, &[if wrong_leaf { A } else { B }], r).unwrap();
            let (a, b) = sockets(&listener).await;
            let (x, y) = tokio::join!(left.connect(a, Lane::Control, 1), right.accept(b));
            assert!(x.is_err());
            let expected = if wrong_leaf {
                Error::Authentication
            } else {
                Error::Protocol
            };
            assert_eq!(y.err(), Some(expected));
        }
        println!("identity: wrong mTLS leaf and wrong group generation both rejected");
    })
    .await
    .expect("handshake watchdog");
}
