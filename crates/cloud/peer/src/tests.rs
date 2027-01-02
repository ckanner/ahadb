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
    let (left, _) =
        Route::build(identity(1), &[A, B], dial(2, a), wake.clone(), None, None).unwrap();
    let (other, _) = Route::build(
        identity(1),
        &[A, B],
        dial(3, keys(1, 3).0),
        wake,
        None,
        None,
    )
    .unwrap();
    let mut server = dial(1, b);
    server.endpoint = Endpoint::Listen(bind().await);
    let (right, _) = Route::build(
        identity(2),
        &[B, A],
        server,
        Arc::new(Notify::new()),
        None,
        None,
    )
    .unwrap();
    (
        Network {
            routes: [left, other],
            cursor: 0,
            transfer_cursor: 0,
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
        timeout(
            SHORT,
            left.receive(startup::Destination::Packet(lease), ours.receiver)
        )
        .await
        .unwrap(),
        Err(streams::Error::Stale.into())
    );
    assert!(network.try_recv().is_none());
}

use ahadb_consensus as raft;
use startup::Destination;

fn roster(launch: u32) -> Roster {
    Roster {
        members: [1, 2, 3].map(identity),
        launch: NonZeroU32::new(launch).unwrap(),
    }
}
async fn rolling_pair() -> (Network, Network) {
    profile_pair([None, None]).await
}
async fn profile_pair(approved: [Option<Digest>; 2]) -> (Network, Network) {
    let (a, b) = keys(1, 2);
    let mut server = dial(1, b);
    server.endpoint = Endpoint::Listen(bind().await);
    let pair = |n, bindings: &[Binding], r| {
        let wake = Arc::new(Notify::new());
        let current = Some(roster(3));
        let (local, _) = Route::build(
            identity(n),
            bindings,
            r,
            wake.clone(),
            current,
            approved[n as usize - 1],
        )
        .unwrap();
        let (other, _) = Route::build(
            identity(n),
            bindings,
            dial(3, keys(n, 3).0),
            wake,
            current,
            approved[n as usize - 1],
        )
        .unwrap();
        Network {
            routes: [local, other],
            cursor: 0,
            transfer_cursor: 0,
            _tasks: JoinSet::new(),
        }
    };
    (pair(1, &[A, B], dial(2, a)), pair(2, &[B, A], server))
}

#[tokio::test]
async fn new_profile_requires_exact_assignment_and_rejects_bad_startup_frames() {
    let active = Network::start_rolling(identity(1), &[A], peers(), roster(4)).unwrap();
    assert_eq!(active.remote_launch(2), Some(3));
    assert_eq!(active.dropped(2, Lane::CatchUp), Some(0));
    assert_eq!(active.generation(2, Lane::CatchUp), None);
    assert_eq!(
        active.try_send_proof(2, claim(1)).unwrap_err(),
        Error::Stream(streams::Error::Closed)
    );
    for bad in 0..3 {
        let mut r = roster(4);
        match bad {
            0 => r.members[1].deployment = id(400),
            1 => r.members.swap(1, 2),
            _ => r.members[0].volume_incarnation = id(400),
        }
        assert!(matches!(
            Network::start_rolling(identity(1), &[A], peers(), r),
            Err(Error::Identity)
        ));
    }
    let (legacy, _) = routes().await;
    assert_eq!(legacy.remote_launch(2), None);
    assert_eq!(legacy.dropped(2, Lane::CatchUp), None);
    for (g, bytes) in [
        (A, b"bad".as_slice()),
        (A, b"bad frame"),
        (B, b"wrong group"),
    ] {
        let (left, right) = rolling_pair().await;
        let (mut client, mut server) =
            sessions(&left.routes[0], &right.routes[0], Lane::Control, FIRST).await;
        server.sender.try_send(wire::group(g.group), bytes).unwrap();
        assert!(left.routes[0].negotiate(&mut client).await.is_err());
    }

    let (left, right) = rolling_pair().await;
    let (mut client, mut server) = sessions(
        &left.routes[0],
        &right.routes[0],
        Lane::Control,
        FIRST + HIGH,
    )
    .await;
    let (a, b) = tokio::join!(
        left.routes[0].negotiate(&mut client),
        right.routes[0].negotiate(&mut server)
    );
    assert_eq!((a, b), (Err(Error::Identity), Err(Error::Identity)));
}

fn claim(n: u128) -> raft::Proof {
    let voter = identity(n);
    raft::Proof::authenticated(
        voter,
        raft::Statement {
            identity: voter,
            group: A.group,
            index: 61,
            term: 5,
            digest: [32; 32],
            state: [33; 32],
        },
    )
    .unwrap()
}

fn ticket() -> raft::Ticket {
    raft::Ticket {
        leader: identity(1),
        target: identity(2),
        group: A.group,
        boot: id(1 << 100),
        sequence: 1,
        term: 7,
        index: 61,
        cut_term: 5,
        digest: [32; 32],
        state: [33; 32],
        length: 3,
    }
}

fn receipt(t: raft::Ticket) -> raft::Receipt {
    raft::Receipt::authenticated(
        t.target,
        t,
        raft::Progress {
            term: t.term,
            vote: 1,
            commit: t.index,
            last_index: t.index,
            last_term: t.cut_term,
            digest: t.digest,
        },
    )
    .unwrap()
}

#[tokio::test]
async fn exact_wire_lengths_and_authenticated_direction_for_all_transfer_types() {
    use codec::Outbound;
    let (left, right) = rolling_pair().await;
    let a = PeerSession::admitted(&left.routes[0], 3, FIRST).unwrap();
    let b = PeerSession::admitted(&right.routes[0], 3, FIRST).unwrap();
    let t = ticket();
    let fragment = raft::Fragment {
        ticket: t,
        offset: 0,
        bytes: b"abc",
        checksum: [4; 32],
    };
    for (sender, recipient, item) in [
        (a, b, Outbound::Offer(t)),
        (a, b, Outbound::Proof(claim(1))),
        (b, a, Outbound::Pull(t, 0)),
        (a, b, Outbound::Chunk(fragment)),
        (b, a, Outbound::Receipt(receipt(t))),
    ] {
        let (group, mut raw) = item.encode(sender).unwrap();
        assert_eq!(group, A.group);
        for n in 0..raw.len() {
            assert!(
                codec::decode(recipient, A, &raw[..n]).is_err(),
                "tag {}, n {n}",
                raw[0]
            );
        }
        codec::decode(recipient, A, &raw).unwrap();
        if matches!(raw[0], 3 | 4) {
            let mut bad = raw.clone();
            bad[120] = 1;
            assert!(codec::decode(recipient, A, &bad).is_err());
        }
        raw.push(0);
        assert!(codec::decode(recipient, A, &raw).is_err());
    }
    assert!(codec::decode(a, A, &[200]).is_err());
    assert!(Outbound::Proof(claim(2)).encode(a).is_err());
    assert!(Outbound::Offer(t).encode(b).is_err());
    assert!(Outbound::Pull(t, 3).encode(b).is_err());
    assert!(Outbound::Pull(t, 1).encode(b).is_err());
    let (_, mut bytes) = Outbound::Offer(t).encode(a).unwrap();
    bytes[1..17].fill(0);
    assert!(codec::decode(b, A, &bytes).is_err());
    for invalid in [
        raft::Ticket { sequence: 0, ..t },
        raft::Ticket { index: 0, ..t },
        raft::Ticket { cut_term: 0, ..t },
        raft::Ticket { term: 1, ..t },
        raft::Ticket {
            length: raft::MAX_SNAPSHOT_BYTES as u32 + 1,
            ..t
        },
    ] {
        let (_, body) = Outbound::Offer(invalid).encode(a).unwrap();
        assert!(codec::decode(b, A, &body).is_err());
    }
    let (_, mut claim_bytes) = Outbound::Proof(claim(1)).encode(a).unwrap();
    claim_bytes[1..9].fill(0);
    assert!(codec::decode(b, A, &claim_bytes).is_err());
    let (_, mut ack) = Outbound::Receipt(receipt(t)).encode(b).unwrap();
    *ack.last_mut().unwrap() ^= 1;
    assert!(codec::decode(a, A, &ack).is_err());
}

#[tokio::test]
async fn higher_launch_retires_all_lanes_and_invalidates_predecoded_packets() {
    let (mut left, right) = rolling_pair().await;
    let (ours, _) = sessions(&left.routes[0], &right.routes[0], Lane::Replication, FIRST).await;
    let (ours2, _) = sessions(&left.routes[0], &right.routes[0], Lane::CatchUp, FIRST).await;
    let (fresh, _) = sessions(&left.routes[0], &right.routes[0], Lane::Control, FIRST).await;
    let route = left.routes[0].clone();
    let (Destination::Packet(data), _stop) = route
        .admit(3, Lane::Replication, FIRST, ours.sender)
        .unwrap()
    else {
        panic!()
    };
    let (Destination::CatchUp(catchup, key), _stop2) =
        route.admit(3, Lane::CatchUp, FIRST, ours2.sender).unwrap()
    else {
        panic!()
    };
    let deliver_data = || {
        data.push(
            Lane::Replication,
            0,
            20,
            packet(2, 1, A, MsgAppend),
            &route.wake,
        )
    };
    let deliver_proof = || {
        catchup.push(
            Lane::CatchUp,
            0,
            81,
            Delivery::Ordinary(Arrival {
                session: key,
                event: Transfer::Proof(claim(2)),
            }),
            &route.wake,
        )
    };
    deliver_data().unwrap();
    deliver_proof().unwrap();
    assert_eq!(left.generation(2, Lane::CatchUp), Some(FIRST));
    assert!(left.transfer_active(key));
    let (_new, _stop3) = route.admit(4, Lane::Control, FIRST, fresh.sender).unwrap();
    assert_eq!(left.remote_launch(2), Some(4));
    assert!(left.try_recv().is_none() && left.try_recv_transfer().is_none());
    assert_eq!(left.dropped(2, Lane::Replication), Some(1));
    assert_eq!(left.dropped(2, Lane::CatchUp), Some(1));
    assert!(deliver_data().is_err());
    assert!(deliver_proof().is_err());
    assert!(!left.transfer_active(key));
    let (other, another) = rolling_pair().await;
    let (old, _) = sessions(
        &other.routes[0],
        &another.routes[0],
        Lane::CatchUp,
        FIRST + 1,
    )
    .await;
    assert!(matches!(
        route.admit(3, Lane::CatchUp, FIRST + 1, old.sender),
        Err(Error::Stream(streams::Error::Stale))
    ));
    let (next_left, next_right) = rolling_pair().await;
    let (next, _) = sessions(
        &next_left.routes[0],
        &next_right.routes[0],
        Lane::CatchUp,
        FIRST + 2,
    )
    .await;
    let (_lease, _stop4) = route
        .admit(4, Lane::CatchUp, FIRST + 2, next.sender)
        .unwrap();
    assert_eq!(
        left.try_send_receipt(key, receipt(ticket())),
        Err(Error::Stream(streams::Error::Stale))
    );
    assert!(!left.transfer_active(key));
}

struct Image;

impl raft::Machine for Image {
    fn apply(&mut self, _: Group, _: &raft::Entry) -> raft::Result<()> {
        Ok(())
    }
    fn snapshot(&self, _: Group, index: u64) -> raft::Result<Vec<u8>> {
        Ok(vec![index as u8; raft::CHUNK_BYTES * 5 + 19])
    }
}

// Build an actual certified sender. No test-only constructor exposes
// unverified snapshot bytes or allows installing arbitrary packet data.
fn snapshot() -> raft::Sender {
    use raft::Event::*;
    let dir = tempfile::tempdir().unwrap();
    let group = A.group;
    let mut hosts = [1, 2, 3].map(|n| {
        raft::Host::create(
            &dir.path().join(n.to_string()),
            identity(n),
            &[group],
            id(n),
            Image,
        )
        .unwrap()
    });
    let run = |hosts: &mut [raft::Host<Image>; 3], event, offline: bool| {
        let mut queue: std::collections::VecDeque<_> =
            hosts[0].drive(group, event).unwrap().packets.into();
        let mut steps = 0;
        while let Some(packet) = queue.pop_front() {
            steps += 1;
            assert!(steps < 200);
            let msg = &packet.message;
            if offline && msg.to == 2 {
                continue;
            }
            let out = hosts[msg.to as usize - 1]
                .drive(
                    group,
                    Receive {
                        from: msg.from,
                        packet: Box::new(packet),
                    },
                )
                .unwrap();
            queue.extend(out.packets);
        }
    };
    run(&mut hosts, Campaign, true);
    run(&mut hosts, Propose(b"committed".to_vec()), true);
    run(&mut hosts, Tick, true);
    let proofs = [0, 2].map(|i| hosts[i].prove(group).unwrap());
    let votes = raft::Certificate::new(roster(3).members, &proofs).unwrap();
    hosts[0].compact_certified(group, &votes).unwrap();
    for _ in 0..10 {
        run(&mut hosts, Tick, false);
        if let Some(request) = hosts[0].snapshot_requests(group).unwrap().pop() {
            assert_eq!(request.target, 2);
            return hosts[0].open_snapshot(request, &votes).unwrap();
        }
    }
    panic!("no snapshot requested");
}

async fn arrival(network: &mut Network) -> Arrival {
    loop {
        if let Some(item) = network.try_recv_transfer() {
            return item;
        }
        network.notifier().notified().await;
    }
}

#[tokio::test]
async fn verified_proof_private_offer_pull_chunks_and_receipt_share_one_generation() {
    let sender = snapshot();
    let ticket = sender.ticket();
    let (mut left, mut right) = rolling_pair().await;
    let (l, r) = (left.routes[0].clone(), right.routes[0].clone());
    let (s, t) = sessions(&l, &r, Lane::CatchUp, FIRST).await;
    let (x,y,())=timeout(SHORT,async {
        tokio::join!(l.serve(Some(s)),r.serve(Some(t)),async {
            while right.generation(1,Lane::CatchUp).is_none() || left.generation(2,Lane::CatchUp).is_none(){
                tokio::task::yield_now().await;
            }
            left.try_send_proof(2,claim(1)).unwrap();
            let a=arrival(&mut right).await;
            let reverse=a.session;
            assert_eq!(reverse.launch(),3);
            assert_eq!(reverse.source(),identity(1));
            assert_eq!(reverse.generation(),FIRST);
            assert!(matches!(a.event,Transfer::Proof(p) if p==claim(1)));
            assert!(left.try_send_proof(2,claim(2)).is_err());
            let session=left.try_send_snapshot(&sender).unwrap();
            assert_eq!(right.try_send_snapshot(&sender),Err(Error::Identity));
            assert_eq!(right.try_send_fragment(session,&sender,ticket,0),Err(Error::Identity));
            assert_eq!(left.try_pull(reverse,ticket,0),Err(Error::Identity));
            assert_eq!(left.try_send_receipt(reverse,receipt(ticket)),Err(Error::Identity));
            let mut s=claim(1).statement(); s.group.group=id(101);
            let foreign=raft::Proof::authenticated(identity(1),s).unwrap();
            assert_eq!(left.try_send_proof(2,foreign),Err(Error::Identity));
            assert!(left.transfer_active(session));
            let offered=arrival(&mut right).await;
            assert!(matches!(offered.event,Transfer::Offer(t) if t==ticket));
            assert_eq!(offered.session,reverse);
            for wrong in [1,ticket.length] {
                assert!(right.try_pull(reverse,ticket,wrong).is_err());
                assert!(left.try_send_fragment(session,&sender,ticket,wrong).is_err());
            }
            let other=raft::Ticket{sequence:ticket.sequence+1,..ticket};
            assert_eq!(left.try_send_fragment(session,&sender,other,0),Err(Error::Identity));
            for expected in sender.fragments(){
                right.try_pull(reverse,ticket,expected.offset).unwrap();
                let a=arrival(&mut left).await;
                assert_eq!(a.session,session);
                let Transfer::Pull{ticket:t,offset}=a.event else {panic!()};
                assert_eq!(t,ticket);
                left.try_send_fragment(session,&sender,t,offset).unwrap();
                let b=arrival(&mut right).await;
                assert_eq!(b.session,reverse);
                let Transfer::Chunk(chunk)=b.event else {panic!()};
                let got=chunk.fragment();
                assert_eq!((got.offset,got.ticket,got.bytes,got.checksum),(expected.offset,ticket,expected.bytes,expected.checksum));
            }
            right.try_send_receipt(reverse,receipt(ticket)).unwrap();
            let ack=arrival(&mut left).await;
            assert_eq!(ack.session,session);
            assert!(matches!(ack.event,Transfer::Receipt(r) if r.statement()==receipt(ticket).statement()));
            assert!(left.try_recv().is_none()&&right.try_recv().is_none());
            for _ in 0..Lane::CatchUp.queue_slots(){left.try_send_proof(2,claim(1)).unwrap();}
            assert_eq!(left.try_send_proof(2,claim(1)),Err(Error::Stream(streams::Error::Full)));
            left.reset(2).unwrap();
            assert!(!left.transfer_active(session));
        })
    }).await.unwrap();
    assert!(x && y);
}

#[tokio::test]
async fn startup_eof_stale_lease_and_foreign_groups_discard_catchup_frames() {
    let (left, right) = rolling_pair().await;
    let l = &left.routes[0];
    let r = &right.routes[0];
    assert_eq!(left.remote_launch(1), None);
    assert_eq!(left.try_send_proof(5, claim(1)), Err(Error::Identity));
    assert!(l.channel(Lane::CatchUp).is_err());
    assert!(Network::start_rolling(identity(1), &[], peers(), roster(3)).is_err());
    let foreign = Binding {
        group: Group {
            group: id(900),
            ..A.group
        },
        ..A
    };
    let (different, _) = Route::build(
        identity(1),
        &[foreign],
        dial(2, keys(1, 2).0),
        Arc::new(Notify::new()),
        Some(roster(3)),
        None,
    )
    .unwrap();
    let (mut a, _b) = sessions(l, r, Lane::Control, FIRST).await;
    assert_eq!(
        different.negotiate(&mut a).await,
        Err(Error::Stream(streams::Error::Identity))
    );

    let (mut a, mut b) = sessions(l, r, Lane::Replication, FIRST).await;
    let (eof, ()) = timeout(SHORT, async {
        tokio::join!(l.negotiate(&mut a), async {
            b.receiver.recv().await.unwrap();
            drop(b);
        })
    })
    .await
    .unwrap();
    assert!(matches!(eof, Err(Error::Stream(_))));
    for failure in 0..3 {
        let (left, right) = rolling_pair().await;
        let (l, r) = (&left.routes[0], &right.routes[0]);
        let (a, mut b) = sessions(l, r, Lane::CatchUp, FIRST).await;
        let (lease, _stop) = l.admit(3, Lane::CatchUp, FIRST, a.sender).unwrap();
        let key = PeerSession::admitted(r, 3, FIRST).unwrap();
        let (_, mut bytes) = codec::Outbound::Proof(claim(2)).encode(key).unwrap();
        let (receiver, reason) = match failure {
            0 => (different.as_ref(), Error::Identity),
            1 => {
                bytes.truncate(3);
                (l.as_ref(), Error::Protocol)
            }
            _ => {
                left.reset(2).unwrap();
                (l.as_ref(), Error::Stream(streams::Error::Stale))
            }
        };
        b.sender.try_send(wire::group(A.group), &bytes).unwrap();
        assert_eq!(
            timeout(SHORT, receiver.receive(lease, a.receiver))
                .await
                .unwrap(),
            Err(reason)
        );
        assert!(left.routes[0].catchup.pop().is_none());
    }
}

#[tokio::test]
async fn rolling_bindings_and_proof_only_driver_are_exact() {
    let (mut left, right) = rolling_pair().await;
    let members = roster(3).members;
    assert!(left.supports_rotation(identity(1), members, A));
    assert!(!left.supports_rotation(identity(2), members, A));
    let mut changed = members;
    changed[2].volume_incarnation = id(92);
    assert!(!left.supports_rotation(identity(1), changed, A));
    assert!(!left.supports_rotation(
        identity(1),
        members,
        Binding {
            seed: [95; 32],
            ..A
        }
    ));
    let (legacy, _) = routes().await;
    assert!(!legacy.supports_rotation(identity(1), members, A));
    let route = left.routes[0].clone();
    let (s, _) = sessions(&route, &right.routes[0], Lane::CatchUp, FIRST).await;
    let (Destination::CatchUp(q, key), _stop) =
        route.admit(3, Lane::CatchUp, FIRST, s.sender).unwrap()
    else {
        panic!()
    };
    assert!(left.try_recv_proof().is_none());
    for event in [Transfer::Offer(ticket()), Transfer::Proof(claim(2))] {
        q.push(
            Lane::CatchUp,
            0,
            117,
            Delivery::Ordinary(Arrival {
                session: key,
                event,
            }),
            &route.wake,
        )
        .unwrap();
    }
    assert_eq!(left.try_recv_proof(), None);
    assert_eq!(left.try_recv_proof(), Some(claim(2)));
    q.push(
        Lane::CatchUp,
        0,
        145,
        Delivery::Endorsed {
            session: key,
            proof: claim(2),
            signature: [3; 64],
        },
        &route.wake,
    )
    .unwrap();
    assert!(left.try_recv_transfer().is_none());
}

#[tokio::test]
async fn all_lanes_reject_mixed_or_stale_signature_rosters() {
    let approved = [23; 32];
    let net = Network::start_attested(identity(1), &[A], peers(), roster(3), approved).unwrap();
    assert_eq!(net.attestation(), Some(approved));
    assert!(net.supports_installation(identity(1), roster(3).members, A, Some(approved)));
    assert!(!net.supports_rotation(identity(1), roster(3).members, A));
    assert!(!net.supports_installation(identity(1), roster(3).members, A, Some([22; 32])));
    let mut wrong = roster(3);
    wrong.members.swap(1, 2);
    for (members, digest) in [(wrong, approved), (roster(3), [0; 32])] {
        assert!(matches!(
            Network::start_attested(identity(1), &[A], peers(), members, digest),
            Err(Error::Identity)
        ));
    }
    for lane in [Lane::Control, Lane::Replication, Lane::CatchUp] {
        for stale in [None, Some([22; 32])] {
            let (left, right) = profile_pair([Some(approved), stale]).await;
            let (a, b) = (&left.routes[0], &right.routes[0]);
            let (mut x, mut y) = sessions(a, b, lane, FIRST).await;
            let (p, q) = timeout(SHORT, async {
                tokio::join!(a.negotiate(&mut x), b.negotiate(&mut y))
            })
            .await
            .unwrap();
            assert_eq!(p, Err(Error::Identity));
            assert_eq!(q, Err(Error::Identity));
            assert!(left.generation(2, lane).is_none());
            assert!(right.generation(1, lane).is_none());
        }
    }
}

#[tokio::test]
async fn signed_frame_widths_and_profile_fences_are_exact() {
    use codec::Outbound;
    let (left, right) = profile_pair([Some([23; 32]); 2]).await;
    let a = PeerSession::admitted(&left.routes[0], 3, FIRST).unwrap();
    let b = PeerSession::admitted(&right.routes[0], 3, FIRST).unwrap();
    let (v, w) = rolling_pair().await;
    let v = PeerSession::admitted(&v.routes[0], 3, FIRST).unwrap();
    let w = PeerSession::admitted(&w.routes[0], 3, FIRST).unwrap();
    let t = ticket();
    for (item, len) in [
        (Outbound::Endorsed(claim(1), &[3; 64]), 145),
        (Outbound::Certified(t, &[[5; 64]; 3]), 309),
    ] {
        let (group, mut bytes) = item.encode(a).unwrap();
        assert_eq!((group, bytes.len()), (A.group, len));
        for n in 0..len {
            assert!(codec::decode(b, A, &bytes[..n]).is_err());
        }
        codec::decode(b, A, &bytes).unwrap();
        assert!(matches!(codec::decode(w, A, &bytes), Err(Error::Protocol)));
        bytes.push(0);
        assert!(codec::decode(b, A, &bytes).is_err());
    }
    for item in [Outbound::Proof(claim(1)), Outbound::Offer(t)] {
        let (_, bytes) = item.encode(v).unwrap();
        assert!(matches!(codec::decode(b, A, &bytes), Err(Error::Protocol)));
    }
    assert!(Outbound::Endorsed(claim(1), &[3; 64]).encode(v).is_err());
    assert!(Outbound::Certified(t, &[[3; 64]; 3]).encode(v).is_err());
}

async fn delivery(net: &mut Network) -> Delivery {
    loop {
        assert!(net.try_recv_transfer().is_none());
        if let Some(d) = net.try_recv_delivery() {
            return d;
        }
        tokio::task::yield_now().await;
    }
}

#[tokio::test]
async fn signed_transport_preserves_exact_signer_slots_and_direct_identity() {
    let sender = snapshot();
    let (mut left, mut right) = profile_pair([Some([23; 32]); 2]).await;
    let (l, r) = (left.routes[0].clone(), right.routes[0].clone());
    let (s, t) = sessions(&l, &r, Lane::CatchUp, FIRST).await;
    let (x,y,())=timeout(SHORT,async {
        tokio::join!(l.serve(Some(s)),r.serve(Some(t)),async {
            while right.generation(1,Lane::CatchUp).is_none() || left.generation(2,Lane::CatchUp).is_none() {
                tokio::task::yield_now().await;
            }
            let slots = [[7;64],[0;64],[9;64]];
            assert_eq!(left.try_send_proof(2,claim(1)),Err(Error::Protocol));
            assert_eq!(left.try_send_snapshot(&sender),Err(Error::Protocol));
            assert_eq!(left.try_send_endorsed(1,claim(1),&slots[0]),Err(Error::Identity));
            assert_eq!(left.try_send_endorsed(2,claim(3),&slots[0]),Err(Error::Identity));
            assert_eq!(right.try_send_certified(&sender,&slots),Err(Error::Identity));
            left.try_send_endorsed(2,claim(1),&slots[0]).unwrap();
            let Delivery::Endorsed{proof,session,signature}=delivery(&mut right).await else {panic!()};
            assert_eq!(proof,claim(1));
            assert_eq!(signature,slots[0]);
            assert_eq!(session.source(),identity(1));
            let token=left.try_send_certified(&sender,&slots).unwrap();
            let Delivery::Certified{session:next,ticket,signatures}=delivery(&mut right).await else {panic!()};
            assert_eq!(next,session);
            assert_eq!(signatures,slots);
            assert_eq!(ticket,sender.ticket());
            right.try_pull(next,ticket,0).unwrap();
            assert!(matches!(delivery(&mut left).await,Delivery::Ordinary(Arrival{event:Transfer::Pull{ticket:t,offset:0},session:s}) if s==token && t==ticket));
            right.reset(1).unwrap();
            assert!(!right.transfer_active(next));
        })
    }).await.unwrap();
    assert!(x && y);
}
