#![cfg(test)]
use super::*;
use ahadb_catalog::{Budget, Capacity, Catalog, Limits as BudgetLimits};
use ahadb_dispatch::Router;
use ahadb_peer::{Binding, Credentials, Endpoint, Link, PrivateKeyDer, Remote};
use ahadb_replica::{Installation, Ownership};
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
    let a = Authority {
        scope: scope(),
        group: id(7),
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
        let workspace = ahadb_replica::Workspace::local(
            root.join(format!("authority-{node}")),
            [1, 2, 3].map(identity),
        );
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
