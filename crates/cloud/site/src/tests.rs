#![cfg(test)]
use super::*;
use ahadb_catalog::{Access, Budget, Capacity, Limits as BudgetLimits};
use ahadb_peer::{Credentials, Endpoint, Link, PrivateKeyDer};
use ahadb_transaction::Scope;
use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair, KeyUsagePurpose};
use rustls::pki_types::CertificateDer;
use std::{num::NonZeroU32, path::Path, time::Duration};
use tempfile::tempdir;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::{Instant, timeout},
};

fn id(n: u128) -> Id {
    n.try_into().unwrap()
}
fn n(v: u16) -> NonZeroU16 {
    v.try_into().unwrap()
}
fn limit(n: u32) -> NonZeroU32 {
    n.try_into().unwrap()
}
fn definition() -> Definition {
    let authority = Authority {
        scope: Scope {
            deployment: id(1),
            tenant: id(2),
            database: id(3),
            branch: id(4),
            incarnation: id(5),
            generation: id(6),
        },
        group: id(7),
        group_incarnation: id(8),
        owner: id(1),
        owner_epoch: 1,
        acl_version: 1,
        policy_epoch: 1,
        placement_epoch: 1,
        schema_version: 1,
    };
    let limits = Limits {
        max_members: limit(8),
        max_entries: limit(32),
        max_cancellations: limit(16),
        max_batch_bytes: 131072,
        max_retained_bytes: 1024 * 1024,
    };
    let seed = Seed::new(authority, BTreeMap::from([(id(9), 1)]), limits, 16).unwrap();
    Definition {
        projects: BTreeSet::new(),
        content: false,
        authority,
        creation: id(80),
        plan: Plan {
            weight: NonZeroU8::MIN,
            scopes: n(4),
            subjects_per_scope: n(4),
        },
        subjects: BTreeMap::from([(
            id(9),
            (
                NonZeroU64::MIN,
                Rights {
                    write: true,
                    query: true,
                    lookup: true,
                    cancel: true,
                },
            ),
        )]),
        ownership: Ownership::Election,
        limits,
        baseline: seed.baseline().clone(),
    }
}
fn settings(voter: u128) -> Settings {
    let capacity = Capacity {
        node: n(32),
        tenant: n(16),
        database: n(8),
    };
    let budget = Budget {
        running: capacity,
        outstanding: capacity,
    };
    Settings {
        cursor_key: None,
        identity: Identity {
            deployment: id(1),
            node: id(voter),
            volume_incarnation: id(100 + voter),
        },
        boot: id(200 + voter),
        tick_ms: n(20),
        limits: BudgetLimits {
            tenants: n(4),
            write: budget,
            query: budget,
            resolution: budget,
        },
    }
}
fn database(definition: &Definition, root: &Path, voter: u128) -> Database {
    Database {
        definition: definition.clone(),
        expected: definition.digest().unwrap(),
        path: root.join(voter.to_string()),
        open: Open::Create,
        width: 8.try_into().unwrap(),
    }
}
fn create(voter: u128, dbs: Vec<Database>) -> Result<Site> {
    Site::open(settings(voter), dbs, Box::new(|_| None))
}

#[test]
fn independently_bound_digest_and_consistent_roster_before_first_open() {
    let dir = tempdir().unwrap();
    let common = definition();
    let digest = common.digest().unwrap();
    for field in 0..12 {
        let mut change = common.clone();
        let s = change.subjects.get_mut(&id(9)).unwrap();
        match field {
            0 => change.ownership = Ownership::Pinned,
            1 => change.creation = id(81),
            2 => change.plan.weight = 2.try_into().unwrap(),
            3 => change.plan.scopes = n(5),
            4 => change.plan.subjects_per_scope = n(5),
            5 => s.0 = 2.try_into().unwrap(),
            6 => s.1.write = false,
            7 => s.1.query = false,
            8 => s.1.lookup = false,
            9 => s.1.cancel = false,
            10 => change.limits.max_members = limit(9),
            _ => {
                let pair = *s;
                change.subjects = BTreeMap::from([(id(10), pair)]);
            }
        }
        assert_ne!(change.digest().unwrap(), digest, "field {field}");
    }
    assert!(matches!(create(1, Vec::new()), Err(Error::Configuration)));
    let make = || database(&common, dir.path(), 1);
    assert!(matches!(
        create(
            1,
            (0..=ahadb_consensus::GROUP_LIMIT).map(|_| make()).collect()
        ),
        Err(Error::Configuration)
    ));
    let mut wrong = make();
    wrong.definition.subjects.clear();
    assert!(matches!(create(1, vec![wrong]), Err(Error::Database(_))));
    let mut stale = make();
    stale.definition.subjects.get_mut(&id(9)).unwrap().1.cancel = false;
    assert!(matches!(
        create(1, vec![make(), stale]),
        Err(Error::Configuration)
    ));
    for width in [9, 17] {
        let mut wide = make();
        wide.width = width.try_into().unwrap();
        if width == 17 {
            wide.definition.limits.max_members = limit(17);
            wide.expected = wide.definition.digest().unwrap();
        }
        assert!(matches!(create(1, vec![wide]), Err(Error::Configuration)));
    }
    assert!(matches!(
        create(1, vec![make(), make()]),
        Err(Error::Directory(ahadb_catalog::Reject::Invalid))
    ));
    assert_eq!(dir.path().read_dir().unwrap().count(), 0);
    let site = create(1, vec![make()]).unwrap();
    assert_eq!(site.bindings[0].seed, digest);
    assert!(matches!(create(1, vec![make()]), Err(Error::Database(_))));
}

struct Certificates {
    root: CertificateDer<'static>,
    voters: [(CertificateDer<'static>, KeyPair); 3],
}
impl Certificates {
    fn new() -> Self {
        let mut root = CertificateParams::new(Vec::new()).unwrap();
        root.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        root.key_usages = vec![
            KeyUsagePurpose::KeyCertSign,
            KeyUsagePurpose::DigitalSignature,
        ];
        let key = KeyPair::generate().unwrap();
        let authority = root.self_signed(&key).unwrap().der().clone();
        let issuer = Issuer::new(root, key);
        let voters = [1, 2, 3].map(|node| {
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
        });
        Self {
            root: authority,
            voters,
        }
    }
    fn peer(&self, local: usize, other: usize, endpoint: Endpoint) -> Remote {
        let (cert, key) = &self.voters[local - 1];
        Remote {
            node: other as u64,
            epoch: NonZeroU32::MIN,
            endpoint,
            credentials: Credentials {
                authority: self.root.clone(),
                certificate: cert.clone(),
                peer: self.voters[other - 1].0.clone(),
                key: PrivateKeyDer::Pkcs8(key.serialize_der().into()),
            },
        }
    }
    async fn connections(&self, peers: [Remote; 2]) -> Connections {
        let cap = ahadb_gateway::Capacity {
            node: n(32),
            tenant: n(16),
            database: n(8),
        };
        let limits = ahadb_gateway::Limits {
            connections: n(1),
            authentication: n(2),
            transactions: cap,
            resolution: cap,
            request_ms: limit(2000),
            idle_ms: limit(3000),
            lifetime_ms: limit(5000),
            drain_ms: limit(200),
        };
        let (cert, key) = &self.voters[0];
        let tls = rustls::ServerConfig::builder_with_provider(
            rustls::crypto::aws_lc_rs::default_provider().into(),
        )
        .with_protocol_versions(&[&rustls::version::TLS13])
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(
            vec![cert.clone()],
            PrivateKeyDer::Pkcs8(key.serialize_der().into()),
        )
        .unwrap();
        Connections {
            listener: listener().await,
            tls,
            limits,
            peers,
            roster: None,
        }
    }
    fn dial(&self, other: usize) -> Remote {
        self.peer(1, other, Endpoint::Dial("127.0.0.1:1".parse().unwrap()))
    }
}
async fn listener() -> TcpListener {
    TcpListener::bind("127.0.0.1:0").await.unwrap()
}

#[tokio::test]
async fn invalid_network_and_broken_acceptor_stop_the_replica() {
    let dir = tempdir().unwrap();
    let def = definition();
    let open = |name: &str| {
        let parent = dir.path().join(name);
        std::fs::create_dir(&parent).unwrap();
        create(1, vec![database(&def, &parent, 1)]).unwrap()
    };
    let keys = Certificates::new();
    let peers = keys.connections([keys.dial(2), keys.dial(2)]).await;
    let (_tx, stop) = oneshot::channel();
    assert!(matches!(
        open("bad").run(peers, stop).await,
        Err(Error::Network(ahadb_peer::Error::Identity))
    ));
    let site = open("closed");
    let channels = keys.connections([keys.dial(2), keys.dial(3)]).await;
    let wire = Network::start(site.identity, &site.bindings, channels.peers).unwrap();
    let api = Gateway::new(site.router, channels.tls, channels.limits);
    let (_tx, stop) = oneshot::channel();
    let end = futures_util::stream::iter([Err(std::io::ErrorKind::ConnectionAborted.into())]);
    let result = serving::run(
        site.host,
        wire,
        site.catalog,
        api.clone(),
        Box::pin(end),
        stop,
    )
    .await;
    assert!(matches!(result, Err(Error::Listener)));
    assert!(api.reserve().is_none());
}

#[tokio::test]
async fn overload_and_invalid_handshakes_do_not_block_teardown() {
    let dir = tempdir().unwrap();
    let site = create(1, vec![database(&definition(), dir.path(), 1)]).unwrap();
    let keys = Certificates::new();
    let channels = keys.connections([keys.dial(2), keys.dial(3)]).await;
    let api = Gateway::new(site.router, channels.tls, channels.limits);
    let addr = channels.listener.local_addr().unwrap();
    let (tx, stop) = oneshot::channel();
    let incoming = tokio_stream::wrappers::TcpListenerStream::new(channels.listener);
    let task = tokio::spawn(serving::accept(api.clone(), Box::pin(incoming), stop));
    timeout(Duration::from_secs(10), async {
        let mut first = TcpStream::connect(addr).await.unwrap();
        while api.reserve().is_some() {
            tokio::task::yield_now().await;
        }
        let mut second = TcpStream::connect(addr).await.unwrap();
        assert_eq!(second.read(&mut [0; 1]).await.unwrap(), 0);
        first.write_all(b"GET / HTTP/1.1\r\n\r\n").await.unwrap();
        drop(first);
        while api.reserve().is_none() {
            tokio::task::yield_now().await;
        }
        let third = TcpStream::connect(addr).await.unwrap();
        while api.reserve().is_some() {
            tokio::task::yield_now().await;
        }
        tx.send(()).unwrap();
        tokio::task::yield_now().await;
        assert!(!task.is_finished());
        drop(third);
        task.await.unwrap();
        assert!(api.reserve().is_none());
    })
    .await
    .unwrap();
}

fn active(catalog: &Arc<Catalog>, scope: Scope) -> bool {
    let now = Instant::now();
    catalog
        .authorize(
            Credential {
                scope,
                subject: id(9),
                policy_epoch: 1,
                acl_version: 1,
                request_epoch: NonZeroU64::MIN,
                expires_at: now + Duration::from_secs(30),
            },
            scope,
            Access::Write,
            now + Duration::from_secs(2),
        )
        .is_ok()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn three_live_voters_publish_only_after_the_local_barrier_and_revoke_on_stop() {
    let dir = tempdir().unwrap();
    let def = definition();
    let scope = def.authority.scope;
    let [a, b, c] = [1, 2, 3].map(|j| create(j, vec![database(&def, dir.path(), j)]).unwrap());
    let catalogs = [&a, &b, &c].map(|s| s.catalog.clone());
    assert!(!catalogs.iter().any(|c| active(c, scope)));
    let keys = Certificates::new();
    let x = listener().await;
    let y = listener().await;
    let z = listener().await;
    let first = keys
        .connections([
            keys.peer(1, 2, Endpoint::Dial(x.local_addr().unwrap())),
            keys.peer(1, 3, Endpoint::Dial(y.local_addr().unwrap())),
        ])
        .await;
    let second = keys
        .connections([
            keys.peer(2, 1, Endpoint::Listen(x)),
            keys.peer(2, 3, Endpoint::Dial(z.local_addr().unwrap())),
        ])
        .await;
    let third = keys
        .connections([
            keys.peer(3, 1, Endpoint::Listen(y)),
            keys.peer(3, 2, Endpoint::Listen(z)),
        ])
        .await;
    let members = [1, 2, 3].map(|v| settings(v).identity);
    let rolling = |mut c: Connections| {
        c.roster = Some(ahadb_peer::Roster {
            members,
            launch: NonZeroU32::MIN,
        });
        c
    };
    let first = rolling(first);
    let second = rolling(second);
    let third = rolling(third);
    let (s1, r1) = oneshot::channel();
    let (s2, r2) = oneshot::channel();
    let (s3, r3) = oneshot::channel();
    let monitor = async {
        while !catalogs.iter().any(|c| active(c, scope)) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(catalogs.iter().filter(|c| active(c, scope)).count(), 1);
        drop((s1, s2, s3));
    };
    let (one, two, three, ()) = timeout(Duration::from_secs(30), async {
        tokio::join!(
            a.run(first, r1),
            b.run(second, r2),
            c.run(third, r3),
            monitor
        )
    })
    .await
    .unwrap();
    let total = [one, two, three]
        .map(|r| r.unwrap().received)
        .into_iter()
        .sum::<u64>();
    assert!(total > 0);
    assert!(!catalogs.iter().any(|c| active(c, scope)));
}

#[test]
fn rotating_installation_binds_the_entire_roster_and_reopens_only_with_the_witness() {
    let tmp = tempdir().unwrap();
    let progress = tempdir().unwrap();
    let def = definition();
    let members = [1, 2, 3].map(|i| settings(i).identity);
    let install = |open, roster, boot| {
        let mut db = database(&def, tmp.path(), 1);
        db.open = open;
        let mut cfg = settings(1);
        cfg.boot = id(boot);
        Site::open_rotating(cfg, vec![db], Box::new(|_| None), progress.path(), roster)
    };
    let mut wrong = members;
    wrong.swap(1, 2);
    assert!(matches!(
        install(Open::Create, wrong, 701),
        Err(Error::Configuration)
    ));
    assert_eq!(tmp.path().read_dir().unwrap().count(), 0);
    let held = install(Open::Create, members, 702).unwrap();
    let seal = progress.path().join("7-8/progress");
    assert!(seal.is_file());
    assert!(install(Open::Fenced, members, 703).is_err());
    drop(held);
    let mut changed = members;
    changed[1].volume_incarnation = id(305);
    assert!(install(Open::Fenced, changed, 704).is_err());
    drop(install(Open::Fenced, members, 705).unwrap());
    std::fs::remove_file(seal).unwrap();
    assert!(install(Open::Fenced, members, 706).is_err());
}

#[test]
fn project_restriction_is_pinned_and_never_replaces_catalog_authorization() {
    let mut db = definition();
    let v1 = db.digest().unwrap();
    db.projects.insert((id(9), id(200)));
    let allowed = db.digest().unwrap();
    assert_ne!(allowed, v1);
    db.projects.insert((id(9), id(201)));
    assert_ne!(allowed, db.digest().unwrap());
    db.projects = BTreeSet::from([(id(9), id(201))]);
    assert_ne!(allowed, db.digest().unwrap());

    let a = db.authority;
    let policy = project_check(Projects::from([(
        (a.group, a.group_incarnation),
        (a, db.projects.clone()),
    )]));
    for right in [Access::Write, Access::Query, Access::Cancel, Access::Lookup] {
        assert!(policy(a, id(9), id(201), right));
        assert!(!policy(a, id(9), id(200), right));
        assert!(!policy(a, id(10), id(201), right));
        let next = Authority {
            owner: id(2),
            owner_epoch: 2,
            ..a
        };
        assert!(policy(next, id(9), id(201), right));
        assert!(policy(
            Authority {
                owner_epoch: 3,
                ..a
            },
            id(9),
            id(201),
            right
        ));
        assert!(!policy(
            Authority {
                owner_epoch: 2,
                ..a
            },
            id(9),
            id(201),
            right
        ));
        assert!(!policy(
            Authority { owner: id(2), ..a },
            id(9),
            id(201),
            right
        ));
        assert!(!policy(
            Authority {
                owner_epoch: 0,
                ..a
            },
            id(9),
            id(201),
            right
        ));
        assert!(!policy(
            Authority {
                acl_version: 2,
                ..next
            },
            id(9),
            id(201),
            right
        ));
        assert!(!policy(next, id(10), id(201), right));
        assert!(!policy(next, id(9), id(200), right));
        let mut changed = a;
        changed.scope.tenant = id(20);
        assert!(!policy(changed, id(9), id(201), right));
        assert!(!policy(
            Authority { group: id(8), ..a },
            id(9),
            id(201),
            right
        ));
        assert!(!policy(
            Authority {
                group_incarnation: id(9),
                ..a
            },
            id(9),
            id(201),
            right
        ));
        assert!(!policy(
            Authority {
                policy_epoch: 2,
                ..a
            },
            id(9),
            id(201),
            right
        ));
        assert!(!policy(
            Authority {
                acl_version: 2,
                ..a
            },
            id(9),
            id(201),
            right
        ));
    }
    db.projects.insert((id(10), id(201)));
    assert!(matches!(db.digest(), Err(Error::Configuration)));
    db.projects = (1..=MAX_PROJECTS).map(|n| (id(9), id(n as u128))).collect();
    assert!(db.digest().is_ok());
    db.projects.insert((id(9), id(MAX_PROJECTS as u128 + 1)));
    assert!(matches!(db.digest(), Err(Error::Configuration)));
}

#[test]
fn project_mount_requires_a_dedicated_key_before_opening_any_volume() {
    let dir = tempdir().unwrap();
    let mut grant = definition();
    let open = |d: &Definition, key: Option<Digest>| {
        let mut cfg = settings(1);
        cfg.cursor_key = key.map(zeroize::Zeroizing::new);
        Site::open(cfg, vec![database(d, dir.path(), 1)], Box::new(|_| None))
    };
    assert!(matches!(
        open(&grant, Some([8; 32])),
        Err(Error::Configuration)
    ));
    grant.projects.insert((id(9), id(200)));
    assert!(matches!(open(&grant, None), Err(Error::Configuration)));
    assert!(matches!(
        open(&grant, Some([0; 32])),
        Err(Error::Configuration)
    ));
    assert_eq!(dir.path().read_dir().unwrap().count(), 0);
    assert!(open(&grant, Some([8; 32])).is_ok());
}

#[test]
fn content_policy_has_an_independent_installation_and_requires_a_project() {
    let dir = tempdir().unwrap();
    let mut d = definition();
    d.content = true;
    assert!(matches!(d.digest(), Err(Error::Configuration)));
    d.projects.insert((id(9), id(200)));
    let digest = d.digest().unwrap();
    d.content = false;
    let old = d.digest().unwrap();
    assert_ne!(digest, old);
    d.content = true;
    let make = |expected| {
        let mut db = database(&d, dir.path(), 1);
        db.expected = expected;
        let mut cfg = settings(1);
        cfg.cursor_key = Some(zeroize::Zeroizing::new([8; 32]));
        Site::open(cfg, vec![db], Box::new(|_| None))
    };
    assert!(matches!(make(old), Err(Error::Configuration)));
    assert_eq!(dir.path().read_dir().unwrap().count(), 0);
    assert!(make(digest).is_ok());
}

#[tokio::test]
async fn attested_installation_requires_the_bound_node_roster_and_transport() {
    let parent = tempdir().unwrap();
    let witness = tempdir().unwrap();
    let definition = definition();
    let members = [1, 2, 3].map(|i| settings(i).identity);
    let keys = members.map(|_| KeyPair::generate_for(&rcgen::PKCS_ED25519).unwrap());
    let enrollment = ahadb_replica::Enrollment {
        revision: id(1),
        members,
        bundle: [10; 32],
        public_keys: keys
            .each_ref()
            .map(|k| k.public_key_raw().try_into().unwrap()),
    };
    let binding = enrollment.digest().unwrap();
    let signer = enrollment
        .unlock(binding, members[0], &keys[0].serialize_der())
        .unwrap();
    let open = |voter, mode, boot| {
        let mut db = database(&definition, parent.path(), 1);
        db.open = mode;
        let mut cfg = settings(voter);
        cfg.boot = id(boot);
        Site::open_attested(
            cfg,
            vec![db],
            Box::new(|_| None),
            witness.path(),
            signer.clone(),
        )
    };
    assert!(matches!(
        open(2, Open::Create, 10),
        Err(Error::Configuration)
    ));
    assert!(parent.path().read_dir().unwrap().next().is_none());
    let site = open(1, Open::Create, 11).unwrap();
    assert_eq!(site.attestation, Some(binding));
    let record = std::fs::read(witness.path().join("7-8/progress")).unwrap();
    assert_eq!(&record[..8], b"AHADBRT3");
    assert_eq!(record[8..40], binding);
    let tls = Certificates::new();
    let run = async |site: Site, roster: Option<[Identity; 3]>| {
        let mut channels = tls.connections([tls.dial(2), tls.dial(3)]).await;
        channels.roster = roster.map(|members| ahadb_peer::Roster {
            members,
            launch: NonZeroU32::MIN,
        });
        let (tx, rx) = oneshot::channel();
        tx.send(()).unwrap();
        site.run(channels, rx).await
    };
    assert!(matches!(run(site, None).await, Err(Error::Configuration)));
    let mut wrong = members;
    wrong[2].volume_incarnation = id(42);
    assert!(matches!(
        run(open(1, Open::Fenced, 12).unwrap(), Some(wrong)).await,
        Err(Error::Storage(ahadb_host::Error::Installation))
    ));
    run(open(1, Open::Fenced, 13).unwrap(), Some(members))
        .await
        .unwrap();
}

#[test]
fn controlled_group_ports_belong_only_to_the_running_incarnation() {
    let tmp = tempdir().unwrap();
    let def = definition();
    let make = |boot, open| {
        let mut cfg = settings(1);
        cfg.boot = id(boot);
        let mut db = database(&def, tmp.path(), 1);
        db.open = open;
        Site::open_controlled(cfg, vec![db], Box::new(|_| None), None)
    };
    assert!(make(701, Open::Fenced).is_err());
    for (boot, open) in [(702, Open::Create), (703, Open::Fenced)] {
        let (site, ports) = make(boot, open).unwrap();
        assert_eq!(ports.len(), 1);
        let group = ahadb_transaction::Group {
            group: id(7),
            group_incarnation: id(8),
        };
        let port = ports.get(&group).unwrap();
        let mut observing = port.submit(def.authority.scope, None).unwrap();
        drop(site);
        assert_eq!(
            observing.try_recv(),
            Err(oneshot::error::TryRecvError::Closed)
        );
        assert!(port.submit(def.authority.scope, Some(id(90))).is_none());
    }
    let mut db = database(&def, tmp.path(), 1);
    db.open = Open::Fenced;
    assert!(create(1, vec![db]).is_err());
}

#[test]
fn controlled_volumes_reserve_an_exclusive_group_directory_in_both_directions() {
    let tmp = tempdir().unwrap();
    let def = definition();
    let db = || database(&def, tmp.path(), 1);
    assert!(controlled_path(Path::new("relative"), Open::Create).is_err());
    assert!(controlled_path(Path::new("/"), Open::Create).is_err());
    let alias = tmp.path().join("alias");
    std::os::unix::fs::symlink(tmp.path(), &alias).unwrap();
    assert!(controlled_path(&alias, Open::Fenced).is_err());
    drop(create(1, vec![db()]).unwrap());
    for open in [Open::Create, Open::Fenced] {
        let mut plain = db();
        plain.open = open;
        assert!(Site::open_controlled(settings(1), vec![plain], Box::new(|_| None), None).is_err());
    }
    let mut legacy = db();
    legacy.open = Open::Fenced;
    drop(create(1, vec![legacy]).unwrap());
}
