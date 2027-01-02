#![cfg(test)]
use super::*;
use ahadb_consensus::{MAX_WIRE_BYTES, Message};
use ahadb_transaction::{Id, Packet};
use protobuf::Message as _;
use raft_proto::eraftpb::MessageType::{self, *};
use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair, KeyUsagePurpose};
use std::{future::ready, io::ErrorKind, time::Duration};
use tokio::time::timeout;

const A: Binding = Binding {
    group: Group {
        group: Id::new(7).unwrap(),
        group_incarnation: Id::new(8).unwrap(),
    },
    seed: [0x67; 32],
};
const B: Binding = Binding {
    group: Group {
        group_incarnation: Id::new((1 << 97) + 8).unwrap(),
        ..A.group
    },
    seed: [0x43; 32],
};
const HIGH: u64 = 3 << 32;
const FIRST: u64 = HIGH + 1;
const SHORT: Duration = Duration::from_secs(5);

fn id(n: u128) -> Id {
    Id::new(n).unwrap()
}
fn identity(node: u128) -> Identity {
    Identity {
        deployment: id(1 << 119),
        node: id(node),
        volume_incarnation: id(201 + node),
    }
}
fn link(local: u128, remote: u128) -> Link {
    Link {
        deployment: identity(local).deployment,
        local: id(local),
        remote: id(remote),
    }
}

fn keys(local: u128, remote: u128) -> (Credentials, Credentials) {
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
        let signed = cert.signed_by(&signing, &issuer).unwrap();
        (
            signed.der().clone(),
            PrivateKeyDer::Pkcs8(signing.serialize_der().into()),
        )
    };
    let (a, ka) = leaf(link(local, remote));
    let (b, kb) = leaf(link(remote, local));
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

fn dial(node: u64, credentials: Credentials) -> Remote {
    Remote {
        node,
        credentials,
        epoch: NonZeroU32::new(3).unwrap(),
        endpoint: Endpoint::Dial(([127, 0, 0, 1], 0).into()),
    }
}
async fn bind() -> TcpListener {
    TcpListener::bind(("127.0.0.1", 0)).await.unwrap()
}

fn peers() -> [Remote; 2] {
    [dial(2, keys(1, 2).0), dial(3, keys(1, 3).0)]
}

// Session tests drive TLS and gRPC on bounded memory pairs. No automatic
// dialers compete with the deliberately stalled or malformed peer here.
async fn routes() -> (Network, Arc<Route>) {
    let (a, b) = keys(1, 2);
    let wake = Arc::new(Notify::new());
    let (left, _) = Route::build(identity(1), &[A, B], dial(2, a), wake.clone()).unwrap();
    let (other, _) = Route::build(identity(1), &[A, B], dial(3, keys(1, 3).0), wake).unwrap();
    let mut server = dial(1, b);
    server.endpoint = Endpoint::Listen(bind().await);
    let (right, _) = Route::build(identity(2), &[B, A], server, Arc::new(Notify::new())).unwrap();
    (
        Network {
            routes: [left, other],
            cursor: 0,
            _tasks: JoinSet::new(),
        },
        right,
    )
}

async fn sessions(
    left: &Route,
    right: &Route,
    lane: Lane,
    generation: u64,
) -> (streams::Session, streams::Session) {
    let (a, b) = tokio::io::duplex(8192);
    let (l, r) = tokio::join!(
        left.transport.connect(a, lane, generation),
        right.transport.accept(b)
    );
    (l.unwrap(), r.unwrap())
}

fn packet(from: u64, to: u64, b: Binding, kind: MessageType) -> Envelope {
    Envelope {
        seed: b.seed,
        packet: Packet {
            deployment: identity(1).deployment,
            group: b.group,
            message: Message {
                msg_type: kind,
                from,
                to,
                term: 17,
                ..Default::default()
            },
        },
    }
}

fn wire(p: &Envelope) -> Vec<u8> {
    let mut out = b"AHADBP01".to_vec();
    out.extend(p.seed);
    p.packet.message.write_to_vec(&mut out).unwrap();
    out
}

#[test]
fn runtime_is_required_before_launching_sockets() {
    assert!(matches!(
        Network::start(identity(1), &[A], peers()),
        Err(Error::Runtime)
    ));
}

#[tokio::test]
async fn validate_entire_roster_before_opening_any_link() {
    let rejected = |local, groups: &[Binding], peers| {
        assert!(Network::start(identity(local), groups, peers).is_err());
    };
    rejected(4, &[A], peers());
    rejected(1, &[A; 9], peers());
    rejected(1, &[A, A], peers());
    rejected(1, &[], peers());
    let [a, mut b] = peers();
    b.node = a.node;
    rejected(1, &[A], [a, b]);
    let [a, mut b] = peers();
    b.credentials.peer = a.credentials.peer.clone();
    rejected(1, &[A], [a, b]);
    let [a, mut b] = peers();
    b.credentials.certificate = a.credentials.peer.clone();
    rejected(1, &[A], [a, b]);
    let [a, mut b] = peers();
    b.credentials.peer = a.credentials.certificate.clone();
    rejected(1, &[A], [a, b]);
    let [a, mut b] = peers();
    b.node = 4;
    rejected(1, &[A], [a, b]);
    let [a, mut b] = peers();
    b.endpoint = Endpoint::Listen(bind().await);
    rejected(1, &[A], [a, b]);
    let [a, mut b] = peers();
    b.credentials.certificate = b.credentials.peer.clone();
    rejected(1, &[A], [a, b]);
}

#[tokio::test]
async fn disconnected_and_failed_accept_leave_no_active_generation() {
    // A bare socket that just closes exercises failed connects without
    // depending on real HTTP traffic, DNS, a port reservation or a cloud.
    let fake = bind().await;
    let mut incoming = dial(1, keys(2, 1).0);
    let listener = bind().await;
    let local = listener.local_addr().unwrap();
    incoming.endpoint = Endpoint::Listen(listener);
    let mut outgoing = dial(3, keys(2, 3).0);
    outgoing.endpoint = Endpoint::Dial(fake.local_addr().unwrap());
    let mut network = Network::start(identity(2), &[A], [incoming, outgoing]).unwrap();
    drop(tokio::net::TcpStream::connect(local).await.unwrap());
    for _ in 0..3 {
        let (s, _) = timeout(SHORT, fake.accept()).await.unwrap().unwrap();
        assert!(io::socket(Ok(s)).unwrap().nodelay().unwrap());
    }
    assert!(network.generation(1, Lane::Control).is_none());
    assert!(network.generation(2, Lane::Replication).is_none());
    assert!(network.generation(3, Lane::CatchUp).is_none());
    assert_eq!(network.dropped(2, Lane::Control), None);
    assert_eq!(network.dropped(3, Lane::CatchUp), None);
    assert_eq!(network.reset(2), Err(Error::Identity));
    assert!(network.try_recv().is_none());
    assert_eq!(
        network.try_send(&packet(2, 3, A, MsgAppend)),
        Err(streams::Error::Closed.into())
    );
    assert_eq!(
        network.try_send(&packet(2, 1, A, MsgHeartbeat)),
        Err(streams::Error::Closed.into())
    );
}

#[test]
fn retries_are_bounded_and_reset_only_on_admission() {
    let mut delay = Duration::ZERO;
    for expected in [25, 50, 100, 200, 400, 800, 1000, 1000] {
        delay = io::retry_after(delay, false);
        assert_eq!(delay, Duration::from_millis(expected));
    }
    assert_eq!(io::retry_after(delay, true), Duration::from_millis(25));
}

#[tokio::test]
async fn wire_rejects_bad_pair_binding_size_and_message_kind() {
    let (network, right) = routes().await;
    let mut p = packet(1, 2, A, MsgHeartbeat);
    let g = wire::group(A.group);
    let control = Lane::Control;
    let raw = wire(&p);
    let absent = streams::Group {
        group: id(104),
        ..g
    };
    assert_eq!(
        right.decode(absent, control, &raw).unwrap_err(),
        Error::Identity
    );
    let decoded = right.decode(g, control, &raw).unwrap();
    assert_eq!(decoded.0, 1);
    assert_eq!(decoded.1.packet.message, p.packet.message);
    let bad = |raw: &[u8]| right.decode(g, control, raw).unwrap_err();
    assert_eq!(bad(&raw[..7]), Error::Protocol);
    assert_eq!(
        right
            .decode(wire::group(B.group), control, &raw)
            .unwrap_err(),
        Error::Identity
    );
    assert_eq!(
        right.decode(g, Lane::Replication, &raw).unwrap_err(),
        Error::Protocol
    );
    let mut damaged = raw[..40].to_vec();
    damaged.push(0xff);
    assert_eq!(bad(&damaged), Error::Protocol);
    for (from, to, kind) in [(3, 2, MsgHeartbeat), (1, 3, MsgHeartbeat), (1, 2, MsgHup)] {
        assert_eq!(bad(&wire(&packet(from, to, A, kind))), Error::Protocol);
    }
    for kind in [
        MsgRequestVote,
        MsgRequestPreVote,
        MsgRequestVoteResponse,
        MsgRequestPreVoteResponse,
        MsgHeartbeatResponse,
    ] {
        right
            .decode(g, control, &wire(&packet(1, 2, A, kind)))
            .unwrap();
    }
    for kind in [MsgAppend, MsgAppendResponse] {
        right
            .decode(g, Lane::Replication, &wire(&packet(1, 2, A, kind)))
            .unwrap();
    }
    p.packet.message.context = vec![1; control.max_payload()].into();
    assert_eq!(bad(&wire(&p)), streams::Error::Size.into());
    assert_eq!(network.try_send(&p), Err(streams::Error::Size.into()));
    p.packet.message.msg_type = MsgAppend;
    p.packet.message.context = vec![0; MAX_WIRE_BYTES].into();
    assert_eq!(
        right.decode(g, Lane::Replication, &wire(&p)).unwrap_err(),
        streams::Error::Size.into()
    );
    assert_eq!(network.try_send(&p), Err(streams::Error::Size.into()));
    assert_eq!(
        network.try_send(&packet(1, 2, A, MsgSnapshot)),
        Err(Error::Protocol)
    );
    let mut p = packet(1, 2, A, MsgHeartbeat);
    p.packet.deployment = id(55);
    assert_eq!(network.try_send(&p), Err(Error::Identity));
    let mut p = packet(1, 2, A, MsgHeartbeat);
    p.seed = B.seed;
    assert_eq!(network.try_send(&p), Err(Error::Identity));
    p.packet.group.group = id(92);
    assert_eq!(network.try_send(&p), Err(Error::Identity));
    assert_eq!(
        network.try_send(&packet(3, 2, A, MsgHeartbeat)),
        Err(Error::Identity)
    );
    assert_eq!(
        network.try_send(&packet(1, 4, A, MsgHeartbeat)),
        Err(Error::Identity)
    );
}

#[tokio::test]
async fn bounded_inboxes_rotate_across_groups_and_discard_both_sides_of_reset() {
    let (mut network, right) = routes().await;
    let left = network.routes[0].clone();
    let lane = Lane::Control;
    let channel = left.channel(lane).unwrap();
    let (session, mut remote) = sessions(&left, &right, lane, FIRST).await;
    let (lease, mut stop) = channel.install(FIRST, session.sender, 2);
    let a = packet(1, 2, A, MsgHeartbeat);
    network.try_send(&a).unwrap();
    let frame = timeout(SHORT, remote.receiver.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(frame.payload(), wire(&a));
    for _ in 0..lane.queue_slots() {
        network.try_send(&a).unwrap();
    }
    assert_eq!(network.try_send(&a), Err(streams::Error::Full.into()));
    let push = |slot, size, sequence| {
        let mut m = packet(2, 1, [A, B][slot], MsgHeartbeatResponse);
        m.packet.message.index = sequence;
        lease.push(lane, slot, size, m, &left.wake)
    };
    for index in 1..=lane.queue_slots() + 1 {
        push(0, 100, index as u64).unwrap();
    }
    for i in 1..=5 {
        push(1, lane.max_payload(), i).unwrap();
    }
    assert_eq!(network.dropped(2, lane), Some(2));
    timeout(SHORT, network.notifier().notified()).await.unwrap();
    for (expected, index) in [(A, 1), (B, 1), (A, 2), (B, 2)] {
        let (source, p) = network.try_recv().unwrap();
        assert_eq!(
            (source, p.seed, p.packet.group, p.packet.message.index),
            (2, expected.seed, expected.group, index)
        );
    }
    push(1, lane.max_payload(), 6).unwrap();
    assert_eq!(network.dropped(2, lane), Some(2));
    network.reset(2).unwrap();
    assert!(stop.try_recv().is_err());
    assert_eq!(network.dropped(2, lane), Some(19));
    assert_eq!(channel.generation(), None);
    assert!(network.try_recv().is_none());
    assert_eq!(push(0, 1, 3), Err(streams::Error::Stale.into()));
    let (other, other_right) = routes().await;
    let (replacement, _) = sessions(&other.routes[0], &other_right, lane, FIRST + 1).await;
    let (live, _) = channel.install(FIRST + 1, replacement.sender, 2);
    assert_eq!(push(0, 1, 3), Err(streams::Error::Stale.into()));
    assert_eq!(
        channel.send(FIRST, wire::group(A.group), b"delayed"),
        Err(streams::Error::Stale.into())
    );
    drop(lease);
    assert_eq!(channel.generation(), Some(FIRST + 1));
    assert!(network.try_recv().is_none());
    drop(live);
    assert_eq!(channel.generation(), None);
}

#[tokio::test]
async fn wrong_epoch_reserved_generation_and_snapshot_lane_never_deliver() {
    for (generation, lane) in [
        (FIRST - 2, Lane::Control),
        (HIGH, Lane::Control),
        (FIRST, Lane::CatchUp),
    ] {
        let (mut network, right) = routes().await;
        let (ours, _) = sessions(&network.routes[0], &right, lane, generation).await;
        assert!(
            !timeout(SHORT, network.routes[0].serve(Some(ours)))
                .await
                .unwrap()
        );
        assert!(network.try_recv().is_none());
        assert_eq!(network.generation(2, lane), None);
    }
}

#[tokio::test]
async fn malformed_inner_payload_closes_lane_and_no_packet_escapes() {
    let (mut network, right) = routes().await;
    let left = network.routes[0].clone();
    let lane = Lane::Replication;
    let (ours, mut theirs) = sessions(&left, &right, lane, FIRST).await;
    theirs
        .sender
        .try_send(wire::group(A.group), b"bad")
        .unwrap();
    assert!(timeout(SHORT, left.serve(Some(ours))).await.unwrap());
    assert!(network.try_recv().is_none());
    assert_eq!(network.generation(2, lane), None);
}

#[tokio::test]
async fn in_memory_tls_dial_accept_handoff_and_closed_socket() {
    let (mut network, right) = routes().await;
    let left = network.routes[0].clone();
    let lane = Lane::Control;
    let (a, b) = tokio::io::duplex(8192);
    let (bad, dead) = tokio::io::duplex(128);
    drop(dead);
    let accept = tokio::spawn(right.clone().listen(futures_util::stream::iter([
        Err(ErrorKind::Interrupted.into()),
        Ok(bad),
        Ok(b),
    ])));
    let penultimate = HIGH | u64::from(u32::MAX - 2);
    let mut pending = Some(left.transport.connect(a, lane, penultimate).await.unwrap());
    let dialer = tokio::spawn(async move {
        left.dial(lane, |_| ready(pending.take())).await;
    });
    timeout(SHORT, async {
        while network.generation(2, lane) != Some(penultimate)
            || right.channel(lane).unwrap().generation() != Some(penultimate)
        {
            tokio::task::yield_now().await;
        }
        right.send(&packet(2, 1, B, MsgRequestVote)).unwrap();
        network.notifier().notified().await;
        let (source, b) = network.try_recv().unwrap();
        assert_eq!(source, 2);
        assert_eq!(b.packet.group, B.group);
        assert_eq!(b.packet.message.msg_type, MsgRequestVote);
        network
            .try_send(&packet(1, 2, B, MsgRequestVoteResponse))
            .unwrap();
        right.wake.notified().await;
        let response = right.channel(lane).unwrap().pop().unwrap();
        assert_eq!(response.packet.message.msg_type, MsgRequestVoteResponse);
        network.reset(2).unwrap();
        accept.await.unwrap();
        dialer.await.unwrap();
        assert_eq!(network.generation(2, lane), None);
    })
    .await
    .unwrap();
}

#[tokio::test(start_paused = true)]
async fn connect_failures_do_not_wrap_an_exhausted_dialer() {
    let (network, _right) = routes().await;
    let left = &network.routes[0];
    let dial = |outcome| async move {
        match outcome {
            Some(event) => event,
            None => std::future::pending().await,
        }
    };
    assert!(left.connect(dial(None), Lane::Control, 1).await.is_none());
    let refused = Some(Err(ErrorKind::ConnectionRefused.into()));
    assert!(
        left.connect(dial(refused), Lane::Control, 2)
            .await
            .is_none()
    );
    let fake = bind().await;
    let client = tokio::net::TcpStream::connect(fake.local_addr().unwrap())
        .await
        .unwrap();
    drop(fake.accept().await.unwrap());
    assert!(
        left.connect(dial(Some(Ok(client))), Lane::Control, 3)
            .await
            .is_none()
    );
    let check = |result| {
        io::configure(result, |enabled: &bool| {
            if *enabled {
                Ok(())
            } else {
                Err(ErrorKind::Unsupported.into())
            }
        })
    };
    assert_eq!(
        check(Err(ErrorKind::Interrupted.into()))
            .unwrap_err()
            .kind(),
        ErrorKind::Interrupted
    );
    assert_eq!(check(Ok(false)).unwrap_err().kind(), ErrorKind::Unsupported);
    assert!(check(Ok(true)).unwrap());
    let last = HIGH | u64::from(u32::MAX);
    for lane in [Lane::Control, Lane::Replication] {
        let (client, server) = tokio::io::duplex(32);
        drop(server);
        assert!(left.transport.connect(client, lane, last).await.is_err());
        assert_eq!(left.transport.occupancy(lane).0, last);
    }
    let mut tasks = JoinSet::new();
    io::spawn(&mut tasks, left, Endpoint::Dial(([127, 0, 0, 1], 0).into()));
    for _ in 0..2 {
        timeout(SHORT, tasks.join_next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }
    assert!(tasks.is_empty());
}

#[tokio::test]
async fn frame_already_on_the_wire_cannot_cross_local_retirement() {
    let (mut network, right) = routes().await;
    let left = network.routes[0].clone();
    let lane = Lane::Control;
    let (ours, mut theirs) = sessions(&left, &right, lane, FIRST).await;
    let (lease, _stop) = left.channel(lane).unwrap().install(FIRST, ours.sender, 2);
    let sent = packet(2, 1, A, MsgHeartbeat);
    theirs
        .sender
        .try_send(wire::group(A.group), &wire(&sent))
        .unwrap();
    network.reset(2).unwrap();
    assert_eq!(
        timeout(SHORT, left.receive(lease, ours.receiver))
            .await
            .unwrap(),
        Err(streams::Error::Stale.into())
    );
    assert!(network.try_recv().is_none());
}
