#![cfg(test)]
use super::*;
use ahadb_catalog::{Budget, Capacity, Catalog, Limits as BudgetLimits};
use ahadb_dispatch::Router;
use ahadb_peer::{Binding, Credentials, Endpoint, Link, PrivateKeyDer, Remote};
use ahadb_replica::{Attestor, Enrollment, Installation, Ownership, Workspace};
use ahadb_transaction::{Id, Identity, Limits, Open, Scope, Seed};
use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair, KeyUsagePurpose};
use std::{
    collections::VecDeque,
    num::{NonZeroU8, NonZeroU32},
    path::Path,
};
use tempfile::tempdir;

fn id(n: u128) -> Id {
    n.try_into().unwrap()
}
fn n(v: u16) -> NonZeroU16 {
    v.try_into().unwrap()
}
fn identity(node: u64) -> Identity {
    Identity {
        deployment: id(1),
        node: id(node.into()),
        volume_incarnation: id(100 + u128::from(node)),
    }
}
fn seed() -> Seed {
    group_seed(7)
}
fn group_seed(number: u128) -> Seed {
    let a = Authority {
        scope: scope(),
        group: id(number),
        group_incarnation: id(8),
        owner: id(1),
        owner_epoch: 1,
        acl_version: 1,
        policy_epoch: 1,
        placement_epoch: 1,
        schema_version: 1,
    };
    Seed::new(
        a,
        BTreeMap::from([(id(9), 1)]),
        Limits {
            max_members: 16.try_into().unwrap(),
            max_entries: 32.try_into().unwrap(),
            max_cancellations: 16.try_into().unwrap(),
            max_batch_bytes: 131072,
            max_retained_bytes: 1024 * 1024,
        },
        16,
    )
    .unwrap()
}
fn scope() -> Scope {
    Scope {
        deployment: id(1),
        tenant: id(2),
        database: id(3),
        branch: id(4),
        incarnation: id(5),
        generation: id(6),
    }
}
fn replica(root: &Path, node: u64, seed: Seed) -> Replica {
    local(root, node, seed, false)
}
fn local(root: &Path, node: u64, seed: Seed, rotating: bool) -> Replica {
    configure(root, node, seed, rotating, false)
}
fn configure(root: &Path, node: u64, seed: Seed, rotating: bool, rejoin: bool) -> Replica {
    configure_profile(root, node, seed, rotating, rejoin, None)
}
fn configure_profile(
    root: &Path,
    node: u64,
    seed: Seed,
    rotating: bool,
    rejoin: bool,
    signer: Option<Attestor>,
) -> Replica {
    let cap = Capacity {
        node: n(32),
        tenant: n(16),
        database: n(16),
    };
    let budget = Budget {
        running: cap,
        outstanding: cap,
    };
    let catalog = Catalog::new(
        id(1),
        0,
        BudgetLimits {
            tenants: n(4),
            write: budget,
            query: budget,
            resolution: budget,
        },
    )
    .unwrap();
    let mut router = Router::new(catalog, |_: &str| None);
    let queue = router
        .register(seed.group(), scope(), n(16), n(4), n(2))
        .unwrap();
    let install = Installation {
        identity: identity(node),
        boot: id(node.into()),
        expected: seed.digest(),
        seed,
        open: Open::Create,
        ownership: Ownership::Election,
        width: NonZeroU8::MIN,
    };
    let path = root.join(node.to_string());
    if rotating {
        let store = root.join(format!("authority-{node}"));
        let workspace = match signer {
            Some(key) => Workspace::attested(store, key),
            None => {
                let base = Workspace::local(store, [1, 2, 3].map(identity));
                if rejoin { base.with_rejoin() } else { base }
            }
        };
        Replica::open_rotating(&path, install, queue, workspace).unwrap()
    } else {
        Replica::open(&path, install, queue).unwrap()
    }
}
fn packet(root: &Path, seed: Seed) -> Envelope {
    let mut r = replica(root, 2, seed);
    r.drive(Input::Campaign, &mut |_| true)
        .unwrap()
        .packets
        .into_iter()
        .find(|e| e.packet.message.to == 1)
        .unwrap()
}
#[derive(Default)]
struct Bus {
    signal: Arc<Notify>,
    buffered: VecDeque<(u64, Envelope)>,
    votes: VecDeque<Proof>,
    sent: Vec<(u64, Proof)>,
    proof_failure: Option<LinkError>,
    failure: Option<LinkError>,
}
impl Channels for Bus {
    fn receive_proof(&mut self) -> Option<Proof> {
        self.votes.pop_front()
    }
    fn send_proof(&mut self, to: u64, proof: Proof) -> ahadb_peer::Result<()> {
        self.sent.push((to, proof));
        self.proof_failure.map_or(Ok(()), Err)
    }
    fn ready(&self) -> Arc<Notify> {
        self.signal.clone()
    }
    fn receive(&mut self) -> Option<(u64, Envelope)> {
        self.buffered.pop_front()
    }
    fn send(&mut self, _: &Envelope) -> ahadb_peer::Result<()> {
        self.failure.map_or(Ok(()), Err)
    }
}

#[test]
fn only_registered_groups_receive_work_in_bounded_turns() {
    let dir = tempdir().unwrap();
    let path = dir.path();
    let seed = seed();
    let pkt = packet(path, seed.clone());
    let one = replica(path, 1, seed.clone());
    let other = replica(path, 3, seed.clone());
    assert!(matches!(
        Host::new(Vec::new(), n(1)),
        Err(Error::Installation)
    ));
    assert!(matches!(
        Host::new(vec![one, other], n(1)),
        Err(Error::Installation)
    ));
    let alt = tempdir().unwrap();
    let mut host = Host::new(vec![replica(alt.path(), 1, seed)], n(5)).unwrap();
    let mut bus = Bus::default();
    bus.buffered
        .extend(std::iter::repeat_n((2, pkt.clone()), RECEIVE_BUDGET + 1));
    assert!(host.sweep(false, &mut bus, &mut |_| true).unwrap());
    assert_eq!(
        (bus.buffered.len(), host.stats.received),
        (1, RECEIVE_BUDGET as u64)
    );
    assert!(!host.sweep(true, &mut bus, &mut |_| true).unwrap());
    assert_eq!(host.stats.queued, RECEIVE_BUDGET as u64 + 1);
    let mut wrong = pkt.clone();
    wrong.packet.group.group_incarnation = id(3);
    bus.buffered.push_back((2, wrong));
    assert!(matches!(
        host.sweep(false, &mut bus, &mut |_| true),
        Err(Error::UnknownGroup)
    ));
    bus.buffered.push_back((3, pkt));
    assert!(matches!(
        host.sweep(false, &mut bus, &mut |_| true),
        Err(Error::Replica(_))
    ));
    for tick in [false, true] {
        assert!(matches!(
            host.sweep(tick, &mut bus, &mut |_| true),
            Err(Error::Replica(_))
        ));
    }
}
#[test]
fn transmission_loss_is_distinct_from_invalid_bindings() {
    let dir = tempdir().unwrap();
    let seed = seed();
    let pkt = packet(dir.path(), seed.clone());
    let mut stats = Activity::default();
    for error in [StreamError::Full, StreamError::Stale, StreamError::Closed] {
        stats
            .forward(
                &mut Bus {
                    failure: Some(error.into()),
                    ..Bus::default()
                },
                vec![pkt.clone()],
            )
            .unwrap();
    }
    assert_eq!((stats.skipped, stats.queued), (3, 0));
    let mut host = Host::new(vec![replica(dir.path(), 1, seed)], n(1)).unwrap();
    let mut bus = Bus {
        failure: Some(LinkError::Identity),
        ..Bus::default()
    };
    bus.buffered.push_back((2, pkt));
    assert!(matches!(
        host.sweep(false, &mut bus, &mut |_| true),
        Err(Error::Network(LinkError::Identity))
    ));
    for _ in 0..24 {
        if matches!(
            host.sweep(true, &mut bus, &mut |_| true),
            Err(Error::Network(LinkError::Identity))
        ) {
            return;
        }
    }
    panic!("election packet was not forwarded")
}

#[tokio::test(start_paused = true)]
async fn storage_loop_wakes_for_time_and_messages_and_stops_during_quiet_periods() {
    let dir = tempdir().unwrap();
    let seed = seed();
    let host = Host::new(vec![replica(dir.path(), 1, seed.clone())], n(10)).unwrap();
    let mut bus = Bus::default();
    let pkt = packet(dir.path(), seed.clone());
    bus.buffered
        .extend(std::iter::repeat_n((2, pkt.clone()), RECEIVE_BUDGET));
    let wake = bus.signal.clone();
    let (done, stop) = oneshot::channel();
    let mut publish = |_| true;
    let (result, ()) = tokio::join!(host.serve(&mut bus, stop, &mut publish), async move {
        tokio::time::sleep(Duration::from_millis(20)).await;
        wake.notify_one();
        tokio::time::sleep(Duration::from_millis(15)).await;
        done.send(()).unwrap();
    });
    let stats = result.unwrap();
    assert_eq!(stats.received, RECEIVE_BUDGET as u64);
    assert!(stats.ticks >= 2);
    let other = tempdir().unwrap();
    let host = Host::new(vec![replica(other.path(), 1, seed)], n(5)).unwrap();
    let mut invalid = Bus::default();
    invalid.buffered.push_back((3, pkt));
    let (_done, stop) = oneshot::channel();
    assert!(matches!(
        host.serve(&mut invalid, stop, &mut |_| true).await,
        Err(Error::Replica(_))
    ));
}

fn network(seed: &Seed) -> Network {
    wire(seed, false)
}
fn wire(seed: &Seed, rolling: bool) -> Network {
    let mut root = CertificateParams::new(Vec::new()).unwrap();
    root.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    root.key_usages = vec![
        KeyUsagePurpose::KeyCertSign,
        KeyUsagePurpose::DigitalSignature,
    ];
    let key = KeyPair::generate().unwrap();
    let authority = root.self_signed(&key).unwrap().der().clone();
    let issuer = Issuer::new(root, key);
    let certificate = |node| {
        let link = Link {
            deployment: id(1),
            local: id(node),
            remote: id(9),
        };
        let key = KeyPair::generate().unwrap();
        let cert = CertificateParams::new(vec![link.server_name()])
            .unwrap()
            .signed_by(&key, &issuer)
            .unwrap();
        (cert.der().clone(), key)
    };
    let (ours, key) = certificate(1);
    let peers = [2, 3].map(|node| Remote {
        node,
        epoch: NonZeroU32::MIN,
        endpoint: Endpoint::Dial("127.0.0.1:1".parse().unwrap()),
        credentials: Credentials {
            authority: authority.clone(),
            certificate: ours.clone(),
            peer: certificate(node.into()).0,
            key: PrivateKeyDer::Pkcs8(key.serialize_der().into()),
        },
    });
    let bindings = &[Binding {
        group: seed.group(),
        seed: seed.digest(),
    }];
    if rolling {
        Network::start_rolling(
            identity(1),
            bindings,
            peers,
            ahadb_peer::Roster {
                members: [1, 2, 3].map(identity),
                launch: NonZeroU32::MIN,
            },
        )
        .unwrap()
    } else {
        Network::start(identity(1), bindings, peers).unwrap()
    }
}

#[tokio::test]
async fn queued_shutdown_uses_official_wire_without_waiting_for_connections() {
    // The current-thread runtime has not yielded to any dialer.
    let dir = tempdir().unwrap();
    let seed = seed();
    let mut replica = replica(dir.path(), 1, seed.clone());
    let mut network = network(&seed);
    let p = replica
        .drive(Input::Campaign, &mut |_| true)
        .unwrap()
        .packets
        .pop()
        .unwrap();
    assert!(network.receive().is_none());
    assert!(matches!(
        network.send(&p),
        Err(LinkError::Stream(StreamError::Closed))
    ));
    let host = Host::new(vec![replica], n(5)).unwrap();
    let (done, stop) = oneshot::channel();
    drop(done);
    assert_eq!(
        host.run(network, stop, |_| true).await.unwrap(),
        Activity::default()
    );
}

#[test]
fn invalid_binding_on_a_newly_elected_owners_first_read_stops_the_sweep() {
    let dir = tempdir().unwrap();
    let origin = seed();
    let mut voters = (1..=3)
        .map(|i| (i, replica(dir.path(), i, origin.clone())))
        .collect::<BTreeMap<_, _>>();
    let a = voters.get_mut(&1).unwrap();
    let mut packets = VecDeque::from(a.drive(Input::Campaign, &mut |_| true).unwrap().packets);
    let mut delivered = 0;
    while let Some(packet) = packets.pop_front() {
        delivered += 1;
        assert!(delivered < 128);
        let target = voters.get_mut(&packet.packet.message.to).unwrap();
        let event = Input::Receive {
            from: packet.packet.message.from,
            packet: Box::new(packet),
        };
        packets.extend(target.drive(event, &mut |_| true).unwrap().packets);
    }
    let leader = voters.remove(&1).unwrap();
    assert!(leader.status().unwrap().ready);
    let mut host = Host::new(vec![leader], n(5)).unwrap();
    let mut bus = Bus {
        failure: Some(LinkError::Identity),
        ..Bus::default()
    };
    // With no clock tick or incoming packets, only a foreground inspection
    // can send here. The local leader is not sufficient to publish a route.
    assert!(matches!(
        host.sweep(false, &mut bus, &mut |_| panic!("inspection not confirmed")),
        Err(Error::Network(LinkError::Identity))
    ));
    assert_eq!(host.stats, Activity::default());
}

fn statement(node: u64, group: Group) -> Proof {
    let who = identity(node);
    Proof::authenticated(
        who,
        ahadb_consensus::Statement {
            identity: who,
            group,
            index: 1,
            term: 1,
            digest: [1; 32],
            state: [2; 32],
        },
    )
    .unwrap()
}

#[tokio::test]
async fn rotating_installations_require_a_matching_three_member_rolling_wire() {
    let seed = seed();
    for enabled in [false, true] {
        let dir = tempdir().unwrap();
        let replica = local(dir.path(), 1, seed.clone(), true);
        let mut network = wire(&seed, enabled);
        assert!(network.receive_proof().is_none());
        assert!(network.send_proof(2, statement(1, seed.group())).is_err());
        let host = Host::new(vec![replica], n(5)).unwrap();
        let (stop, rx) = oneshot::channel();
        drop(stop);
        let outcome = host.run(network, rx, |_| true).await;
        if enabled {
            assert_eq!(outcome.unwrap(), Activity::default());
        } else {
            assert!(matches!(outcome, Err(Error::Installation)));
        }
    }
}

#[test]
fn rotation_budget_survives_lost_votes_but_rejects_wrong_group_member_or_divergent_state() {
    let seed = seed();
    let dir = tempdir().unwrap();
    let mut single = Host::new(vec![local(dir.path(), 3, seed.clone(), true)], n(5)).unwrap();
    let mut bus = Bus::default();
    let vote = statement(2, seed.group());
    bus.votes
        .extend(std::iter::repeat_n(vote, RECEIVE_BUDGET + 1));
    assert!(single.sweep(false, &mut bus, &mut |_| true).unwrap());
    assert_eq!(bus.votes.len(), 1);
    assert!(!single.sweep(false, &mut bus, &mut |_| true).unwrap());
    let mut wrong = seed.group();
    wrong.group_incarnation = id(15);
    bus.votes.push_back(statement(2, wrong));
    assert!(matches!(
        single.sweep(false, &mut bus, &mut |_| true),
        Err(Error::UnknownGroup)
    ));
    bus.votes.push_back(statement(3, seed.group()));
    assert!(matches!(
        single.sweep(false, &mut bus, &mut |_| true),
        Err(Error::Replica(_))
    ));
    for failure in [
        None,
        Some(LinkError::Identity),
        Some(LinkError::Stream(StreamError::Full)),
    ] {
        let dir = tempdir().unwrap();
        let mut voters = [1, 2].map(|n| local(dir.path(), n, seed.clone(), true));
        let mut queue = VecDeque::from(
            voters[0]
                .drive(Input::Campaign, &mut |_| true)
                .unwrap()
                .packets,
        );
        let mut steps = 0;
        while let Some(p) = queue.pop_front() {
            steps += 1;
            assert!(steps < 100);
            if p.packet.message.to == 3 {
                continue;
            }
            let receiver = &mut voters[p.packet.message.to as usize - 1];
            let input = Input::Receive {
                from: p.packet.message.from,
                packet: Box::new(p),
            };
            queue.extend(receiver.drive(input, &mut |_| true).unwrap().packets);
        }
        let [leader, follower] = voters;
        assert!(leader.status().unwrap().ready);
        let mut host = Host::new(vec![follower], n(5)).unwrap();
        let mut bus = Bus {
            proof_failure: failure,
            ..Bus::default()
        };
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        loop {
            assert!(std::time::Instant::now() < deadline);
            let result = host.sweep(false, &mut bus, &mut |_| true);
            if !bus.sent.is_empty() {
                match failure {
                    Some(LinkError::Identity) => {
                        assert!(matches!(result, Err(Error::Network(LinkError::Identity))))
                    }
                    Some(_) => assert_eq!(host.stats.skipped, 2),
                    None => {
                        assert_eq!(host.stats.queued, 2);
                        assert_eq!([bus.sent[0].0, bus.sent[1].0], [1, 3]);
                        assert_eq!(bus.sent[0].1, bus.sent[1].1);
                        bus.votes.push_back(statement(1, seed.group()));
                        assert!(matches!(
                            host.sweep(false, &mut bus, &mut |_| true),
                            Err(Error::Replica(_))
                        ));
                    }
                }
                break;
            }
            result.unwrap();
            std::thread::sleep(Duration::from_millis(1));
        }
    }
}

fn elect_pair(voters: &mut [Replica; 3]) {
    let mut queue = VecDeque::from(
        voters[0]
            .drive(Input::Campaign, &mut |_| true)
            .unwrap()
            .packets,
    );
    let mut count = 0;
    while let Some(p) = queue.pop_front() {
        count += 1;
        assert!(count < 100);
        let target = p.packet.message.to;
        if target == 3 {
            continue;
        }
        let input = Input::Receive {
            from: p.packet.message.from,
            packet: Box::new(p),
        };
        let out = voters[target as usize - 1]
            .drive(input, &mut |_| true)
            .unwrap();
        queue.extend(out.packets);
    }
    assert!(voters[0].status().unwrap().ready);
    assert_eq!(voters[2].status().unwrap().progress.commit, 0);
}

fn rolling_pair(path: &Path, seed: &Seed) -> [Replica; 3] {
    let mut voters = [1, 2, 3].map(|i| configure(path, i, seed.clone(), true, true));
    elect_pair(&mut voters);
    let end = std::time::Instant::now() + Duration::from_secs(15);
    while voters[..2].iter().any(|r| r.certified().is_none()) {
        assert!(std::time::Instant::now() < end);
        for i in 0..2 {
            for p in voters[i].rotate(false).unwrap().into_iter().flatten() {
                voters[1 - i].accept_proof(p).unwrap();
            }
        }
        std::thread::sleep(Duration::from_millis(1));
    }
    voters
}

async fn mesh(seed: &Seed) -> [Network; 3] {
    bound_mesh(seed, None).await
}

async fn bound_mesh(seed: &Seed, approved: Option<[u8; 32]>) -> [Network; 3] {
    let mut root = CertificateParams::new(Vec::new()).unwrap();
    root.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    root.key_usages = vec![
        KeyUsagePurpose::KeyCertSign,
        KeyUsagePurpose::DigitalSignature,
        KeyUsagePurpose::CrlSign,
    ];
    let key = KeyPair::generate().unwrap();
    let ca = root.self_signed(&key).unwrap().der().clone();
    let issuer = Issuer::new(root, key);
    let keys = [1, 2, 3].map(|local| {
        let link = Link {
            deployment: id(1),
            local: id(local),
            remote: id(12),
        };
        let key = KeyPair::generate().unwrap();
        let cert = CertificateParams::new(vec![link.server_name()])
            .unwrap()
            .signed_by(&key, &issuer)
            .unwrap();
        (cert.der().clone(), key)
    });
    let mut endpoints = BTreeMap::new();
    for (a, b) in [(1, 2), (1, 3), (2, 3)] {
        let socket = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .unwrap();
        endpoints.insert((a, b), Endpoint::Dial(socket.local_addr().unwrap()));
        endpoints.insert((b, a), Endpoint::Listen(socket));
    }
    let nets = [1, 2, 3].map(|n| {
        let (leaf, key) = &keys[n as usize - 1];
        let remotes = [1, 2, 3]
            .into_iter()
            .filter(|&i| i != n)
            .map(|i| Remote {
                node: i,
                epoch: NonZeroU32::MIN,
                endpoint: endpoints.remove(&(n, i)).unwrap(),
                credentials: Credentials {
                    authority: ca.clone(),
                    certificate: leaf.clone(),
                    peer: keys[i as usize - 1].0.clone(),
                    key: PrivateKeyDer::Pkcs8(key.serialize_der().into()),
                },
            })
            .collect::<Vec<_>>();
        let remote = remotes.try_into().unwrap_or_else(|_| panic!("two peers"));
        let roster = ahadb_peer::Roster {
            members: [1, 2, 3].map(identity),
            launch: NonZeroU32::MIN,
        };
        let bindings = [Binding {
            group: seed.group(),
            seed: seed.digest(),
        }];
        match approved {
            Some(approval) => {
                Network::start_attested(identity(n), &bindings, remote, roster, approval)
            }
            None => Network::start_rolling(identity(n), &bindings, remote, roster),
        }
        .unwrap()
    });
    let until = Instant::now() + Duration::from_secs(10);
    while nets.iter().enumerate().any(|(i, net)| {
        (1..=3).filter(|&j| j != i as u64 + 1).any(|j| {
            use ahadb_peer::Lane::*;
            [Control, Replication, CatchUp]
                .iter()
                .any(|&lane| net.generation(j, lane).is_none())
        })
    }) {
        assert!(Instant::now() < until, "network handshake");
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    nets
}

#[tokio::test]
async fn three_authenticated_owners_stream_a_certified_cut_then_resume_real_replication() {
    let dir = tempdir().unwrap();
    let seed = seed();
    let group = seed.group();
    let mut hosts = rolling_pair(dir.path(), &seed).map(|r| Host::new(vec![r], n(50)).unwrap());
    let mut nets = mesh(&seed).await;
    let until = Instant::now() + Duration::from_secs(18);
    let mut turns = 0;
    let mut first = None;
    loop {
        turns += 1;
        assert!(
            Instant::now() < until,
            "no verified cut after {turns} turns"
        );
        for (i, h) in hosts.iter_mut().enumerate() {
            let reserve = h.reserve_export;
            let more = h
                .sweep(turns % 10 == 1 && i < 2, &mut nets[i], &mut |_| true)
                .unwrap();
            if reserve {
                assert!(more);
                assert!(!h.reserve_export);
            }
            if i == 0
                && let Some(out) = h.transfers[&group].outgoing.as_ref()
            {
                first = Some((out.session, out.sender.ticket()));
            }
        }
        if hosts[2].groups[&group].certified().is_some()
            && hosts[0].transfers[&group].outgoing.is_none()
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    let (session, ticket) = first.unwrap();
    let votes = hosts[2].groups[&group].certified().unwrap();
    assert_eq!(votes.index(), 1);
    assert!(votes.proofs().iter().all(Option::is_some));
    let after = hosts[2].groups[&group].status().unwrap();
    let receipt =
        ahadb_consensus::Receipt::authenticated(identity(3), ticket, after.progress).unwrap();
    hosts[0]
        .deliver(
            &nets[0],
            Arrival {
                session,
                event: Transfer::Receipt(receipt),
            },
        )
        .unwrap();
    let again = hosts[2].transfers[&group].proofs[0][0].0;
    for _ in 0..16 {
        for (i, h) in hosts.iter_mut().enumerate() {
            h.sweep(i == 0, &mut nets[i], &mut |_| true).unwrap();
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    let detached = wire(&seed, true);
    let receiver = &mut hosts[2];
    let route = receiver.transfers.get_mut(&group).unwrap();
    route.proofs = Default::default();
    let old = receiver.stats;
    route
        .begin(
            &detached,
            receiver.groups.get_mut(&group).unwrap(),
            &mut receiver.stats,
            again,
            ticket,
        )
        .unwrap();
    assert_eq!(receiver.stats, old);
    hosts[2]
        .deliver(
            &nets[2],
            Arrival {
                session: again,
                event: Transfer::Offer(ticket),
            },
        )
        .unwrap();
    let before = hosts[2].stats.queued;
    hosts[2].catch_up(&mut nets[2], false).unwrap();
    assert_eq!(hosts[2].stats.queued, before + 1);
    let follower = hosts[2].groups[&group].status().unwrap().progress;
    let leader = hosts[0].groups[&group].status().unwrap().progress;
    assert_eq!((follower.vote, leader.vote), (0, 1));
    assert_eq!(follower, ahadb_consensus::Progress { vote: 0, ..leader });
}

async fn peer_sessions(nets: &mut [Network; 3], group: Group) -> [PeerSession; 2] {
    for i in [0, 1] {
        nets[i]
            .try_send_proof(3, statement(i as u64 + 1, group))
            .unwrap();
    }
    let mut sessions = Vec::new();
    let until = Instant::now() + Duration::from_secs(5);
    while sessions.len() < 2 {
        assert!(Instant::now() < until);
        if let Some(p) = nets[2].try_recv_transfer() {
            sessions.push(p.session);
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    sessions.sort_by_key(|s| s.source().node);
    sessions.try_into().unwrap()
}

fn manifest(group: Group) -> Ticket {
    Ticket {
        group,
        leader: identity(1),
        target: identity(3),
        boot: id(8),
        sequence: 1,
        term: 1,
        index: 1,
        cut_term: 1,
        digest: [1; 32],
        state: [2; 32],
        length: ahadb_consensus::CHUNK_BYTES as u32 + 1,
    }
}

#[tokio::test]
async fn catchup_lanes_are_bounded_fair_and_never_count_a_superseded_session() {
    let seed = seed();
    let g = seed.group();
    let dir = tempdir().unwrap();
    let mut nets = mesh(&seed).await;
    let sessions = peer_sessions(&mut nets, g).await;
    let [a, b] = sessions;
    for k in 0..4 {
        let i = std::cell::Cell::new(0);
        let live = current(sessions, |_| {
            let pos = i.get();
            i.set(pos + 1);
            pos != k
        });
        assert_eq!(live, k == 3);
    }
    let mut host = Host::new(
        vec![configure(dir.path(), 3, seed.clone(), true, true)],
        n(10),
    )
    .unwrap();
    for _ in 0..6 {
        for i in [0, 1] {
            nets[i]
                .try_send_proof(3, statement(i as u64 + 1, g))
                .unwrap();
        }
        tokio::time::sleep(Duration::from_millis(4)).await;
    }
    let until = Instant::now() + Duration::from_secs(5);
    while [1, 2]
        .into_iter()
        .any(|n| nets[2].dropped(n, ahadb_peer::Lane::CatchUp) == Some(0))
    {
        assert!(Instant::now() < until, "expected full receiver mailboxes");
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    assert!(host.sweep(true, &mut nets[2], &mut |_| true).unwrap());
    let route = &host.transfers[&g];
    assert_eq!(route.proofs.each_ref().map(Vec::len), [1, 1, 0]);
    assert!(host.sweep(false, &mut nets[2], &mut |_| true).unwrap());
    assert!(!host.sweep(false, &mut nets[2], &mut |_| true).unwrap());
    let incoming = |source: PeerSession, index: u64| {
        let s = statement(source.source().node.get() as u64, g).statement();
        Arrival {
            session: source,
            event: Transfer::Proof(
                Proof::authenticated(source.source(), ahadb_consensus::Statement { index, ..s })
                    .unwrap(),
            ),
        }
    };
    for i in [2, 3, 4] {
        host.deliver(&nets[2], incoming(a, i)).unwrap();
    }
    assert_eq!(host.transfers[&g].proofs[0].len(), 2);
    let other = Group {
        group: id(321),
        ..g
    };
    assert!(matches!(
        host.deliver(
            &nets[2],
            Arrival {
                session: a,
                event: Transfer::Proof(statement(1, other))
            }
        ),
        Err(Error::UnknownGroup)
    ));
    let ticket = manifest(g);
    let offer = || Arrival {
        session: a,
        event: Transfer::Offer(ticket),
    };
    host.deliver(&nets[2], offer()).unwrap();
    host.catch_up(&mut nets[2], false).unwrap();
    assert!(host.transfers[&g].offer.is_some());
    assert!(matches!(
        host.sweep(false, &mut Bus::default(), &mut |_| true),
        Err(Error::Installation)
    ));
    host.deliver(&nets[2], incoming(a, 1)).unwrap();
    host.catch_up(&mut nets[2], false).unwrap();
    assert!(host.transfers[&g].incoming.is_none());
    let net = &nets[2];
    let route = host.transfers.get_mut(&g).unwrap();
    let replica = host.groups.get_mut(&g).unwrap();
    route
        .begin(
            net,
            replica,
            &mut host.stats,
            a,
            Ticket {
                length: 0,
                ..ticket
            },
        )
        .unwrap();
    let detached = wire(&seed, true);
    route
        .begin(&detached, replica, &mut host.stats, a, ticket)
        .unwrap();
    route.proofs[0][0].0 = b;
    let arrival = incoming(a, 7);
    host.deliver(&detached, arrival).unwrap();
    assert_eq!(host.transfers[&g].proofs[0].len(), 2);
    host.transfers.clear();
    host.deliver(net, offer()).unwrap();
}

fn lagged(seed: &Seed, path: &Path) -> [Replica; 3] {
    lagged_pair(seed, rolling_pair(path, seed))
}

fn lagged_pair(seed: &Seed, voters: [Replica; 3]) -> [Replica; 3] {
    let [mut a, b, mut c] = voters;
    let mut packet = VecDeque::from(a.drive(Input::Tick, &mut |_| true).unwrap().packets);
    let mut count = 0;
    while let Some(p) = packet.pop_front() {
        count += 1;
        assert!(count < 50);
        let replica = match p.packet.message.to {
            1 => &mut a,
            3 => &mut c,
            _ => continue,
        };
        packet.extend(
            replica
                .drive(
                    Input::Receive {
                        from: p.packet.message.from,
                        packet: Box::new(p),
                    },
                    &mut |_| true,
                )
                .unwrap()
                .packets,
        );
    }
    assert!(c.accepts_snapshot(manifest(seed.group())).unwrap());
    [a, b, c]
}

#[tokio::test]
async fn ordered_credit_and_failed_digests_never_publish_partial_bytes() {
    let seed = seed();
    let g = seed.group();
    let dir = tempdir().unwrap();
    let mut nets = mesh(&seed).await;
    let sessions = peer_sessions(&mut nets, g).await;
    let [session, b] = sessions;
    let [_, _, mut r] = lagged(&seed, dir.path());
    let mut route = Route::default();
    let mut stats = Activity::default();
    let net = &nets[2];
    route.remember(session, statement(1, g));
    route.remember(b, statement(2, g));
    let t = manifest(g);
    let zero = vec![0; ahadb_consensus::CHUNK_BYTES];
    // Independent SHA-256 fixtures for 128 KiB of zeroes and for one zero.
    let first = Fragment {
        ticket: t,
        offset: 0,
        bytes: &zero,
        checksum: [
            250, 67, 35, 155, 206, 231, 185, 124, 166, 47, 0, 124, 198, 132, 135, 86, 10, 57, 225,
            159, 116, 243, 221, 231, 72, 109, 179, 249, 141, 248, 228, 113,
        ],
    };
    let last = Fragment {
        ticket: t,
        offset: ahadb_consensus::CHUNK_BYTES as u32,
        bytes: &[0],
        checksum: [
            110, 52, 11, 156, 255, 179, 122, 152, 156, 165, 68, 230, 187, 120, 10, 44, 120, 144,
            29, 63, 179, 55, 56, 118, 133, 17, 163, 6, 23, 175, 160, 29,
        ],
    };
    route
        .chunk(net, &mut r, &mut stats, session, first)
        .unwrap();
    route.begin(net, &mut r, &mut stats, session, t).unwrap();
    assert!(route.incoming.is_some());
    route
        .chunk(
            net,
            &mut r,
            &mut stats,
            session,
            Fragment {
                ticket: Ticket { term: 2, ..t },
                ..first
            },
        )
        .unwrap();
    assert_eq!(route.incoming.as_ref().unwrap().next, 0);
    route.chunk(net, &mut r, &mut stats, session, last).unwrap();
    assert!(route.incoming.is_none());
    route.begin(net, &mut r, &mut stats, session, t).unwrap();
    route
        .chunk(net, &mut r, &mut stats, session, first)
        .unwrap();
    assert_eq!(
        route.incoming.as_ref().unwrap().next,
        ahadb_consensus::CHUNK_BYTES as u32
    );
    route.chunk(net, &mut r, &mut stats, session, last).unwrap();
    assert!(route.incoming.is_none());
    assert!(r.certified().is_none());
    assert_eq!(r.status().unwrap().progress.commit, 0);
    route.begin(net, &mut r, &mut stats, session, t).unwrap();
    route.incoming.as_mut().unwrap().grant = Grant::Direct([b, b]);
    route
        .chunk(net, &mut r, &mut stats, session, first)
        .unwrap();
    assert!(route.incoming.is_none());
    route.proofs[0].iter_mut().for_each(|p| p.0 = b);
    route.begin(net, &mut r, &mut stats, session, t).unwrap();
    assert!(route.incoming.is_none());
}

#[tokio::test]
async fn transfer_turns_rotate_targets_and_retire_unresponsive_stale_or_superseded_senders() {
    let seed = seed();
    let detached = wire(&seed, true);
    for mode in 0..6 {
        // Each fault gets its own three authenticated sessions, including
        // independent queue credits. No task is polled inside a blocked turn.
        let [net, _second, _third] = mesh(&seed).await;
        let dir = tempdir().unwrap();
        let [mut leader, mut follower, _] = lagged(&seed, dir.path());
        let mut route = Route {
            after: 3,
            ..Route::default()
        };
        let mut stats = Activity::default();
        route
            .turn(
                if mode == 0 { &detached } else { &net },
                &mut leader,
                &mut stats,
                false,
                true,
            )
            .unwrap();
        if mode == 0 {
            assert_eq!(stats.skipped, 1);
            assert!(route.outgoing.is_none());
            continue;
        }
        let out = route
            .outgoing
            .as_mut()
            .unwrap_or_else(|| panic!("missing transfer for mode {mode} {stats:?}"));
        assert_eq!(out.request.target, 3);
        let t = out.sender.ticket();
        let session = out.session;
        match mode {
            1 => out.remaining = 1,
            4 => out.request.index += 1,
            5 => {
                out.remaining = 1;
                out.request.group.group = id(720);
            }
            _ => {}
        }
        route
            .pull(&net, &mut stats, session, Ticket { term: 99, ..t }, 0)
            .unwrap();
        route.pull(&net, &mut stats, session, t, 1).unwrap();
        assert_eq!(stats.queued, 1);
        route.pull(&net, &mut stats, session, t, 0).unwrap();
        route.pull(&net, &mut stats, session, t, 0).unwrap();
        assert_eq!(stats.queued, 2, "one credit per accepted offset");
        let old = route.outgoing.as_ref().unwrap().request;
        if mode == 5 {
            assert!(matches!(
                route.turn(&net, &mut leader, &mut stats, true, true),
                Err(Error::Replica(_))
            ));
            continue;
        }
        let actor = if mode == 2 {
            &mut follower
        } else {
            &mut leader
        };
        route
            .turn(
                if mode == 3 { &detached } else { &net },
                actor,
                &mut stats,
                true,
                true,
            )
            .unwrap();
        assert!(route.outgoing.is_none());
        actor.report_snapshot(old, None).unwrap();
    }
}

#[tokio::test]
async fn rejected_proofs_close_the_owner_even_in_a_busy_bulk_turn() {
    let s = seed();
    let g = s.group();
    let mut nets = mesh(&s).await;
    let [a, b] = peer_sessions(&mut nets, g).await;
    let dir = tempdir().unwrap();
    let mut h = Host::new(vec![configure(dir.path(), 3, s.clone(), true, true)], n(20)).unwrap();
    let vote = statement(1, g);
    h.deliver(
        &nets[2],
        Arrival {
            session: a,
            event: Transfer::Proof(vote),
        },
    )
    .unwrap();
    let changed = Proof::authenticated(
        identity(1),
        ahadb_consensus::Statement {
            state: [44; 32],
            ..vote.statement()
        },
    )
    .unwrap();
    let route = h.transfers.get_mut(&g).unwrap();
    route.proofs[0][0].0 = b;
    route.remember(a, changed);
    assert_eq!(route.proofs[0].len(), 1);
    route.remember(b, statement(2, g));
    assert!(matches!(
        route.begin(
            &nets[2],
            h.groups.get_mut(&g).unwrap(),
            &mut h.stats,
            a,
            manifest(g)
        ),
        Err(Error::Installation)
    ));
    nets[0].try_send_proof(3, changed).unwrap();
    let until = Instant::now() + Duration::from_secs(4);
    loop {
        assert!(Instant::now() < until);
        if let Err(e) = h.sweep(false, &mut nets[2], &mut |_| true) {
            assert!(matches!(e, Error::Replica(_)));
            break;
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    assert!(h.catch_up(&mut nets[2], false).is_err());
}

#[tokio::test]
async fn final_fragment_is_bound_to_both_live_sessions_and_the_current_follower() {
    let seed = seed();
    let g = seed.group();
    let mut nets = mesh(&seed).await;
    let [a, b] = peer_sessions(&mut nets, g).await;
    let detached = wire(&seed, true);
    let dir = tempdir().unwrap();
    let [mut leader, mut follower, mut target] = lagged(&seed, dir.path());
    assert!(target.offer_snapshot(0).unwrap().is_none());
    let (_, sender) = leader.offer_snapshot(0).unwrap().unwrap();
    let votes = leader.certified().unwrap();
    let t = sender.ticket();
    let mut stats = Activity::default();
    let mut route = Route::default();
    for (session, p) in [a, b].into_iter().zip(votes.proofs()) {
        route.remember(session, p.unwrap());
    }
    route.admit(a, t, None);
    route.remaining = 2;
    route
        .turn(&nets[0], &mut leader, &mut stats, false, true)
        .unwrap();
    assert!(route.offer.is_none());
    let net = &nets[2];
    assert_eq!(sender.fragments().len(), 1);
    let fragment = sender.fragments().next().unwrap();
    route.begin(net, &mut target, &mut stats, a, t).unwrap();
    route
        .chunk(&detached, &mut target, &mut stats, a, fragment)
        .unwrap();
    assert!(target.certified().is_none());
    assert_eq!(target.status().unwrap().progress.commit, 0);
    route.begin(net, &mut target, &mut stats, a, t).unwrap();
    target.drive(Input::Campaign, &mut |_| true).unwrap();
    route
        .chunk(net, &mut target, &mut stats, a, fragment)
        .unwrap();
    assert!(target.certified().is_none());
    assert_eq!(stats.queued, 2);

    // A failed owner must not be revived by any older completed download.
    let d = Download::new(t.leader, t.target, t, votes).unwrap();
    route.incoming = Some(Box::new(Incoming {
        grant: Grant::Direct([a, b]),
        ticket: t,
        next: 0,
        download: d,
    }));
    assert!(target.accept_proof(statement(3, g)).is_err());
    assert!(
        route
            .chunk(net, &mut target, &mut stats, a, fragment)
            .is_err()
    );
    assert!(route.begin(net, &mut target, &mut stats, a, t).is_err());
    assert!(target.status().is_err());
    assert!(follower.offer_snapshot(0).unwrap().is_none());
}

#[tokio::test]
async fn distinct_groups_rotate_the_only_image_slot_while_an_export_turn_has_priority() {
    let a = group_seed(7);
    let b = group_seed(13);
    let first = tempdir().unwrap();
    let second = tempdir().unwrap();
    let [one, _, _] = lagged(&a, first.path());
    let [two, _, _] = lagged(&b, second.path());
    let mut h = Host::new(vec![two, one], n(30)).unwrap();
    let mut blocked = wire(&a, true);
    // Both groups have a real pending export to a disconnected target.
    assert!(!h.catch_up(&mut blocked, false).unwrap());
    assert_eq!(h.stats.skipped, 1);
    assert_eq!(h.transfers[&a.group()].after, 3);
    assert_eq!(h.transfers[&b.group()].after, 0);
    h.reserve_export = true;
    assert!(h.catch_up(&mut blocked, true).unwrap());
    assert_eq!(h.transfers[&b.group()].after, 3);
    assert_eq!(h.stats.skipped, 2);
    assert_eq!(h.image_cursor, 0);
    assert!(!h.reserve_export);
}

fn signed(path: &Path, seed: &Seed) -> ([Replica; 3], [u8; 32]) {
    let members = [1, 2, 3].map(identity);
    let keys = members.map(|_| KeyPair::generate_for(&rcgen::PKCS_ED25519).unwrap());
    let list = Enrollment {
        revision: id(12),
        bundle: seed.digest(),
        members,
        public_keys: keys
            .each_ref()
            .map(|k| k.public_key_raw().try_into().unwrap()),
    };
    let approved = list.digest().unwrap();
    let mut voters = [1, 2, 3].map(|i| {
        let key = list
            .unlock(approved, identity(i), &keys[i as usize - 1].serialize_der())
            .unwrap();
        configure_profile(path, i, seed.clone(), true, true, Some(key))
    });
    elect_pair(&mut voters);
    (voters, approved)
}

#[tokio::test]
async fn attested_rotations_certify_over_mtls_before_admitting_the_third_replica() {
    let root = tempdir().unwrap();
    let seed = seed();
    let g = seed.group();
    let (voters, approval) = signed(root.path(), &seed);
    let mut hosts = voters.map(|v| Host::new(vec![v], n(20)).unwrap());
    let mut nets = bound_mesh(&seed, Some(approval)).await;
    for i in 0..3 {
        hosts[i].verify_network(&nets[i]).unwrap();
        assert!(matches!(
            hosts[i].verify_network(&wire(&seed, true)),
            Err(Error::Installation)
        ));
    }
    let start = Instant::now();
    while hosts[..2]
        .iter()
        .any(|h| h.groups[&g].certified().is_none())
    {
        assert!(start.elapsed() < Duration::from_secs(15));
        for i in 0..2 {
            hosts[i].sweep(false, &mut nets[i], &mut |_| true).unwrap();
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    let votes = hosts[0].groups[&g].certified().unwrap();
    assert!(votes.proofs()[2].is_none());
    let mut turns = 0;
    while hosts[2].groups[&g].certified().is_none() || hosts[0].transfers[&g].outgoing.is_some() {
        assert!(start.elapsed() < Duration::from_secs(25));
        for i in 0..3 {
            hosts[i]
                .sweep(i == 0 && turns % 8 == 0, &mut nets[i], &mut |_| true)
                .unwrap();
        }
        turns += 1;
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    assert_eq!(
        hosts[2].groups[&g].certified().unwrap().anchor(),
        votes.anchor()
    );
    assert_eq!(hosts[2].groups[&g].status().unwrap().progress.commit, 1);
    // Even with a live transport swapped in after startup, the next
    // scheduled signature announcement cannot go out on the legacy wire.
    let mut legacy = mesh(&seed).await;
    for _ in 0..4 {
        hosts[2].sweep(true, &mut legacy[2], &mut |_| true).unwrap();
    }
    assert!(matches!(
        hosts[2].sweep(true, &mut legacy[2], &mut |_| true),
        Err(Error::Network(LinkError::Protocol))
    ));
    // A typed scheduling mismatch retires the owner. Never drop down to
    // unsigned polling after a publication, even for an empty round.
    let victim = &mut hosts[0];
    victim.transfers.clear();
    assert!(matches!(
        victim.sweep(false, &mut Bus::default(), &mut |_| true),
        Err(Error::Installation)
    ));
    assert!(matches!(
        victim.stats.announce(&nets[0], statement(2, g), [0; 64]),
        Err(Error::Network(_))
    ));
    assert!(
        victim
            .groups
            .get_mut(&g)
            .unwrap()
            .offer_snapshot(0)
            .is_err()
    );
    assert!(victim.sweep(false, &mut nets[0], &mut |_| true).is_err());
    let spare = tempdir().unwrap();
    let mut wrong = configure(spare.path(), 2, seed.clone(), true, true);
    assert!(wrong.offer_attested(0).is_err());
}

async fn signed_delivery(net: &mut Network) -> Delivery {
    let start = Instant::now();
    loop {
        if let Some(item) = net.try_recv_delivery() {
            return item;
        }
        assert!(start.elapsed() < Duration::from_secs(6));
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

fn signed_lag(path: &Path, seed: &Seed) -> ([Replica; 3], [u8; 32]) {
    let (mut voters, approved) = signed(path, seed);
    let start = Instant::now();
    while voters[..2].iter().any(|r| r.certified().is_none()) {
        assert!(start.elapsed() < Duration::from_secs(15));
        for i in 0..2 {
            for (proof, sig) in voters[i]
                .rotate_attested(false)
                .unwrap()
                .into_iter()
                .flatten()
            {
                voters[1 - i].accept_attested(proof, sig).unwrap();
            }
        }
        std::thread::sleep(Duration::from_millis(1));
    }
    (lagged_pair(seed, voters), approved)
}

#[tokio::test]
async fn a_stale_session_missing_signature_or_wrong_donor_cannot_replace_a_volume() {
    let root = tempdir().unwrap();
    let seed = seed();
    let g = seed.group();
    let ([mut a, mut b, target], approval) = signed_lag(root.path(), &seed);
    assert!(b.offer_attested(0).unwrap().is_none());
    let (_, sender, signatures) = a.offer_attested(0).unwrap().unwrap();
    let ticket = sender.ticket();
    let mut nets = bound_mesh(&seed, Some(approval)).await;
    let alternate = wire(&seed, true);
    let mut host = Host::new(vec![target], n(20)).unwrap();
    let votes = a.certified().unwrap().proofs();
    let p = votes[0].unwrap();
    let q = votes[1].unwrap();
    assert!(b.accept_attested(q, signatures[1]).is_err());
    nets[0].try_send_endorsed(3, p, &signatures[0]).unwrap();
    let Delivery::Endorsed { session, .. } = signed_delivery(&mut nets[2]).await else {
        panic!()
    };
    let signed_vote = |proof| Delivery::Endorsed {
        session,
        proof,
        signature: signatures[0],
    };
    let frame = |ticket, signatures| Delivery::Certified {
        session,
        ticket,
        signatures,
    };
    host.route(&alternate, signed_vote(p)).unwrap();
    host.route(&nets[2], signed_vote(q)).unwrap();
    host.route(&nets[2], signed_vote(statement(1, g))).unwrap();
    host.route(&nets[2], signed_vote(p)).unwrap();
    let foreign = group_seed(81).group();
    assert!(matches!(
        host.route(&nets[2], signed_vote(statement(1, foreign))),
        Err(Error::UnknownGroup)
    ));
    assert!(matches!(
        host.route(
            &nets[2],
            frame(
                Ticket {
                    group: foreign,
                    ..ticket
                },
                signatures
            )
        ),
        Err(Error::UnknownGroup)
    ));
    host.route(&alternate, frame(ticket, signatures)).unwrap();
    host.route(&nets[2], frame(ticket, [signatures[0], [0; 64], [0; 64]]))
        .unwrap();
    host.route(
        &nets[2],
        frame(ticket, [signatures[0], signatures[0], [0; 64]]),
    )
    .unwrap();
    assert!(host.transfers[&g].offer.is_none());
    let saved = host.transfers.remove(&g).unwrap();
    assert!(matches!(
        host.route(&nets[2], frame(ticket, signatures)),
        Err(Error::Installation)
    ));
    host.transfers.insert(g, saved);
    let issue = frame(ticket, signatures);
    host.route(&nets[2], issue).unwrap();
    let target = host.groups.get_mut(&g).unwrap();
    let route = host.transfers.get_mut(&g).unwrap();
    let mut stats = Activity::default();
    route
        .turn(&alternate, target, &mut stats, false, true)
        .unwrap();
    assert!(route.incoming.is_none());
    let fragment = sender.fragments().next().unwrap();
    let permit = || {
        Box::new(
            target
                .verify_offer(identity(1), ticket, signatures)
                .unwrap(),
        )
    };
    let permits = [(); 5].map(|_| permit());
    for (i, permit) in permits.into_iter().enumerate() {
        if i == 4 {
            assert_eq!(stats.queued, 3);
            let beat = a
                .drive(Input::Tick, &mut |_| true)
                .unwrap()
                .packets
                .into_iter()
                .find(|p| p.packet.message.to == 3)
                .unwrap();
            target
                .drive(
                    Input::Receive {
                        from: 1,
                        packet: Box::new(beat),
                    },
                    &mut |_| true,
                )
                .unwrap();
        }
        let offer = if i == 0 {
            Ticket {
                length: 0,
                ..ticket
            }
        } else {
            ticket
        };
        route
            .begin_attested(&nets[2], target, &mut stats, session, offer, permit)
            .unwrap();
        if i == 0 {
            assert!(route.incoming.is_none());
        } else if i < 3 {
            let wire = if i == 1 { &alternate } else { &nets[2] };
            route
                .chunk(wire, target, &mut stats, session, fragment)
                .unwrap();
            assert_eq!(target.status().unwrap().progress.commit, u64::from(i == 2));
        } else {
            // No repeat install. The new local Raft instance must first
            // observe its current leader before confirming a lost receipt.
            assert!(route.incoming.is_none());
        }
    }
    assert_eq!(stats.queued, 4);
    assert_eq!(target.certified().unwrap().index(), 1);
    let permit = Box::new(
        target
            .verify_offer(identity(1), ticket, signatures)
            .unwrap(),
    );
    let pull = || Arrival {
        session,
        event: Transfer::Pull { ticket, offset: 0 },
    };
    host.deliver(&nets[2], pull()).unwrap();
    assert!(host.groups.get_mut(&g).unwrap().offer_snapshot(0).is_err());
    assert!(host.deliver(&nets[2], pull()).is_err());
    assert!(
        host.transfers
            .get_mut(&g)
            .unwrap()
            .begin_attested(
                &nets[2],
                host.groups.get_mut(&g).unwrap(),
                &mut stats,
                session,
                ticket,
                permit
            )
            .is_err()
    );
    assert!(host.route(&nets[2], signed_vote(p)).is_err());
    assert!(
        host.groups[&g]
            .verify_offer(identity(1), ticket, signatures)
            .is_none()
    );
    let isolated = tempdir().unwrap();
    let unsigned = replica(isolated.path(), 3, seed);
    assert!(
        unsigned
            .verify_offer(identity(1), ticket, signatures)
            .is_none()
    );
}

#[tokio::test]
async fn a_queued_image_for_a_different_term_loses_credit_and_is_retired() {
    let root = tempdir().unwrap();
    let seed = seed();
    let group = seed.group();
    let ([mut a, _, _], approved) = signed_lag(root.path(), &seed);
    let (mut request, sender, signatures) = a.offer_attested(0).unwrap().unwrap();
    let mut host = Host::new(vec![a], n(50)).unwrap();
    let nets = bound_mesh(&seed, Some(approved)).await;
    let session = nets[0].try_send_certified(&sender, &signatures).unwrap();
    // Model an offer retained from another term while transport stays up.
    let ticket = sender.ticket();
    request.term += 1;
    host.transfers.get_mut(&group).unwrap().outgoing = Some(Outgoing {
        request,
        session,
        sender,
        next: 0,
        remaining: TICKS,
    });
    let pull = Arrival {
        session,
        event: Transfer::Pull {
            ticket: Ticket {
                term: request.term,
                ..ticket
            },
            offset: 0,
        },
    };
    host.deliver(&nets[0], pull).unwrap();
    let route = host.transfers.get_mut(&group).unwrap();
    assert_eq!(route.outgoing.as_ref().unwrap().next, 0);
    route
        .turn(
            &nets[0],
            host.groups.get_mut(&group).unwrap(),
            &mut host.stats,
            false,
            false,
        )
        .unwrap();
    assert!(route.outgoing.is_none());
    assert_eq!(host.stats.queued, 0);
}
