//! Real TLS and multiplexed HTTP/2 through the public gateway, dispatcher,
//! and three durable replicas. Raft packets alone use an in-process relay.
#[path = "../../gateway-network/tests/support/close.rs"]
mod close;

use ahadb_catalog::{
    Budget, Capacity, Catalog, Credential, Fact, Limits as BudgetLimits, Plan as Quota, Rights,
    Transition,
};
use ahadb_dispatch::{Inbox, Router};
use ahadb_gateway::{Gateway, TransportError};
use ahadb_replica::{Input, Installation, Ownership, Replica, Turn};
use ahadb_transaction::{
    Authority, Claim, EventWrite, Group, Id, Identity, Key, Limits, Open, Progress,
    Request as Attempt, Scope, Seed,
};
use bytes::Bytes;
use h2::client::{ResponseFuture, SendRequest};
use hyper::http::{Request, Version};
use rustls::{ClientConfig, RootCertStore, ServerConfig, pki_types::PrivatePkcs8KeyDer};
use std::collections::{BTreeMap, VecDeque};
use std::net::Ipv4Addr;
use std::num::{NonZeroU8, NonZeroU16, NonZeroU64};
use std::path::Path;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::time::Duration;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tokio::time::{Instant, timeout};
use tokio_rustls::TlsConnector;

type Service = Router<fn(&str) -> Option<Credential>>;

struct Client {
    gateway: Arc<Gateway<Service>>,
    sender: SendRequest<Bytes>,
    wake: Arc<Notify>,
    server: JoinHandle<Result<(), TransportError>>,
    driver: JoinHandle<Result<(), h2::Error>>,
    retired: close::Retired,
}

fn id(n: u128) -> Id {
    n.try_into().unwrap()
}
fn width() -> NonZeroU8 {
    16.try_into().unwrap()
}
fn n(v: u16) -> NonZeroU16 {
    v.try_into().unwrap()
}
fn authority() -> Authority {
    Authority {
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
        placement_epoch: 1,
        policy_epoch: 1,
        acl_version: 1,
        schema_version: 1,
    }
}
fn token(value: &str) -> Option<Credential> {
    (value == "fixture").then(|| Credential {
        scope: authority().scope,
        subject: id(9),
        policy_epoch: 1,
        acl_version: 1,
        request_epoch: NonZeroU64::MIN,
        expires_at: Instant::now() + Duration::from_secs(120),
    })
}
fn group() -> Group {
    Group {
        group: id(7),
        group_incarnation: id(8),
    }
}
fn installed(permit: Arc<AtomicBool>) -> (Arc<Service>, Inbox) {
    let cap = Capacity {
        node: n(32),
        tenant: n(32),
        database: n(32),
    };
    let budget = Budget {
        running: cap,
        outstanding: cap,
    };
    let cat = Catalog::new(
        id(1),
        0,
        BudgetLimits {
            tenants: n(1),
            write: budget,
            query: budget,
            resolution: budget,
        },
    )
    .unwrap();
    let mut a = authority();
    a.acl_version = 0;
    let change = |transition| Fact::Changed {
        expected: a,
        transition,
    };
    let operation = id(11);
    for (index, fact) in [
        Fact::Tenant {
            tenant: id(2),
            policy: NonZeroU64::MIN,
            plan: Quota {
                weight: NonZeroU8::MIN,
                scopes: n(1),
                subjects_per_scope: n(1),
            },
        },
        Fact::Reserved {
            authority: a,
            operation,
        },
        change(Transition::CreatedInactive(operation)),
        change(Transition::Activated(operation)),
        change(Transition::Granted {
            subject: id(9),
            window: NonZeroU64::MIN,
            rights: Rights {
                write: true,
                lookup: true,
                cancel: true,
                query: true,
            },
        }),
    ]
    .into_iter()
    .enumerate()
    {
        cat.observe(((index + 1) as u64).try_into().unwrap(), fact)
            .unwrap();
    }
    let mut router =
        Service::new(cat.clone(), token).with_projects(move |route, subject, project, _| {
            permit.load(Ordering::SeqCst)
                && route == authority()
                && subject == id(9)
                && project == id(200)
        });
    let inbox = router
        .register(group(), a.scope, n(16), n(16), n(16))
        .unwrap();
    (Arc::new(router), inbox)
}
fn claim(task: u16) -> Claim {
    Claim {
        task,
        expected: 0,
        operation: id(u128::from(task) * 909),
    }
}
fn key(task: u16) -> Key {
    Key {
        subject: id(9),
        epoch: 1,
        request: id(u128::from(task)),
    }
}
fn seed() -> Seed {
    Seed::new(
        authority(),
        BTreeMap::from([(id(9), 1)]),
        Limits {
            max_members: 16.try_into().unwrap(),
            max_entries: 64.try_into().unwrap(),
            max_cancellations: 32.try_into().unwrap(),
            max_batch_bytes: 128 * 1024,
            max_retained_bytes: 1024 * 1024,
        },
        16,
    )
    .unwrap()
}
fn installation(node: u64, seed: Seed) -> Installation {
    let who = id(node.into());
    Installation {
        identity: Identity {
            node: who,
            deployment: id(1),
            volume_incarnation: id(40 + u128::from(node)),
        },
        boot: who,
        expected: seed.digest(),
        seed,
        open: Open::Create,
        ownership: Ownership::Pinned,
        width: width(),
    }
}
fn event_write(task: u16, expected: u32) -> EventWrite {
    EventWrite::new(
        key(task),
        Claim {
            expected,
            ..claim(task)
        },
        ahadb_transaction::Change::Put {
            project: id(200),
            model: id(201),
            tag: id(202),
            content: vec![task as u8].into(),
            embedding: 1.0_f32.to_le_bytes().repeat(1536).into(),
            payload: vec![5, 6].into(),
        },
    )
    .unwrap()
}

struct Cluster {
    peers: BTreeMap<u64, Replica>,
    service: Arc<Service>,
    permit: Arc<AtomicBool>,
}

impl Cluster {
    fn open(dir: &Path, origin: &Seed, prior: Option<BTreeMap<u64, Progress>>) -> Self {
        let mut peers = BTreeMap::new();
        let mut owner = None;
        let permit = Arc::new(AtomicBool::new(true));
        for who in 1..=3 {
            let (service, inbox) = installed(permit.clone());
            if who == 1 {
                owner = Some(service);
            }
            let mut member = installation(who, origin.clone());
            if let Some(saved) = &prior {
                member.open = Open::Exact(saved[&who]);
                member.boot = id(100 + u128::from(who));
            }
            let path = dir.join(who.to_string());
            peers.insert(who, Replica::open(&path, member, inbox).unwrap());
        }
        let mut c = Self {
            peers,
            service: owner.unwrap(),
            permit,
        };
        c.run(1, Input::Campaign);
        c.poll();
        assert!(c.peers[&1].status().unwrap().ready);
        c
    }

    fn close(self) -> BTreeMap<u64, Progress> {
        self.peers
            .iter()
            .map(|(&who, peer)| (who, peer.status().unwrap().progress))
            .collect()
    }

    fn applied(&self) -> u64 {
        self.peers[&1].status().unwrap().applied
    }

    fn step(&mut self, n: u64, event: Input) -> Turn {
        self.peers
            .get_mut(&n)
            .unwrap()
            .drive(event, &mut |route| route == authority())
            .unwrap()
    }
    fn run(&mut self, n: u64, event: Input) -> bool {
        let turn = self.step(n, event);
        let mut q = VecDeque::from(turn.packets);
        let mut turns = 0;
        while let Some(packet) = q.pop_front() {
            turns += 1;
            assert!(turns < 1024);
            let from = packet.packet.message.from;
            let to = packet.packet.message.to;
            let next = self.step(
                to,
                Input::Receive {
                    from,
                    packet: Box::new(packet),
                },
            );
            q.extend(next.packets);
        }
        turn.again
    }
    fn poll(&mut self) {
        for _ in 0..32 {
            if !self.run(1, Input::Poll) {
                return;
            }
        }
        panic!("non-quiescent foreground");
    }
}
fn capacity(n: u16) -> ahadb_gateway::Capacity {
    ahadb_gateway::Capacity {
        node: n.try_into().unwrap(),
        tenant: n.try_into().unwrap(),
        database: n.try_into().unwrap(),
    }
}

async fn connect(cluster: &Cluster) -> Client {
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
    client_tls.alpn_protocols = vec![b"h2".to_vec()];
    let limits = ahadb_gateway::Limits {
        connections: 1.try_into().unwrap(),
        authentication: 32.try_into().unwrap(),
        transactions: capacity(16),
        resolution: capacity(16),
        request_ms: 15000.try_into().unwrap(),
        idle_ms: 20000.try_into().unwrap(),
        lifetime_ms: 90000.try_into().unwrap(),
        drain_ms: 3000.try_into().unwrap(),
    };
    let gateway = Gateway::new(cluster.service.clone(), server_tls, limits);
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
    assert_eq!(client.get_ref().1.alpn_protocol().unwrap(), b"h2");
    let (sender, driver) = h2::client::handshake(client).await.unwrap();
    Client {
        gateway,
        sender,
        wake: cluster.peers[&1].notifier(),
        driver: tokio::spawn(driver),
        retired,
        server,
    }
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

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn evidence(write: &EventWrite) -> Vec<u8> {
    let encoded = hex(write.bytes());
    format!(r#"{{"event_claim":"{encoded}"}}"#).into_bytes()
}

impl Client {
    async fn send(
        &self,
        path: &str,
        request: Attempt,
        body: Vec<u8>,
    ) -> (ResponseFuture, h2::SendStream<Bytes>) {
        let req = Request::post(format!("https://localhost/v1/{path}"))
            .header("authorization", "Bearer fixture")
            .header("content-type", "application/json")
            .header("content-length", body.len())
            .header("ahadb-target", "3/4/5/6")
            .header(
                "ahadb-request",
                format!("{}/{}", request.key.epoch, request.key.request),
            )
            .header("ahadb-fingerprint", hex(&request.fingerprint))
            .header("ahadb-timeout-ms", 15000)
            .body(())
            .unwrap();
        let mut channel = self.sender.clone().ready().await.unwrap();
        let (response, mut stream) = channel.send_request(req, body.is_empty()).unwrap();
        if !body.is_empty() {
            stream.send_data(body.into(), true).unwrap();
        }
        (response, stream)
    }

    async fn queue(
        &self,
        path: &str,
        request: Attempt,
        body: Vec<u8>,
    ) -> (ResponseFuture, h2::SendStream<Bytes>) {
        let stream = self.send(path, request, body).await;
        timeout(Duration::from_secs(5), self.wake.notified())
            .await
            .expect("request did not reach the owner");
        stream
    }

    async fn event(
        &self,
        cluster: &mut Cluster,
        path: &str,
        event: &EventWrite,
        status: u16,
    ) -> String {
        let (reply, _) = self.queue(path, event.request(), evidence(event)).await;
        cluster.poll();
        received(reply, status).await
    }

    async fn close(self) {
        timeout(Duration::from_secs(5), async {
            while self.gateway.in_flight() != (0, 0) {
                tokio::task::yield_now().await;
            }
            self.gateway.begin_drain();
            assert_eq!(self.server.await.unwrap(), Ok(()));
            self.driver.await.unwrap().unwrap();
            assert!(self.retired.complete(), "both TCP write halves must close");
            assert!(self.sender.ready().await.is_err());
            assert!(self.gateway.reserve().is_none());
        })
        .await
        .unwrap();
    }
}

const DENIED: &str = r#"{"code":"DENIED"}"#;
const CANCELLED: &str = r#"{"code":"CANCELLED"}"#;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn multiplexed_events_require_proof_and_a_live_grant_through_recovery() {
    timeout(Duration::from_secs(120), async {
        let dir = tempfile::tempdir().unwrap();
        let origin = seed();
        let mut group = Cluster::open(dir.path(), &origin, None);
        let client = connect(&group).await;
        let first = event_write(1, 0);
        let miss = event_write(2, 9);
        let old = claim(3).bind(key(3));
        let before = group.applied();
        // Three HTTP/2 streams are independently in flight on one TLS socket.
        let (a, _) = client
            .queue("transaction", first.request(), evidence(&first))
            .await;
        let (b, _) = client
            .queue("transaction", miss.request(), evidence(&miss))
            .await;
        let (v1, _) = client
            .queue("transaction", old.request, old.claim.bytes())
            .await;
        assert_eq!(client.gateway.in_flight(), (3, 0));
        assert!(group.run(1, Input::Poll));
        assert_eq!(group.applied(), before + 1);
        assert_eq!(client.gateway.in_flight(), (3, 0));
        group.poll();
        let one = received(a, 200).await;
        let two = received(b, 200).await;
        let plain = received(v1, 200).await;
        assert!(one.starts_with(r#"{"cut":"1","ordinal":0,"result":"01"#));
        assert!(two.starts_with(r#"{"cut":"1","ordinal":1,"result":"00"#));
        assert!(plain.starts_with(r#"{"cut":"2","ordinal":0,"result":"01"#));
        assert_eq!(group.applied(), before + 2);

        let (wrong, _) = client
            .send("lookup", first.request(), evidence(&miss))
            .await;
        assert_eq!(
            received(wrong, 409).await,
            r#"{"code":"IDENTITY_MISMATCH"}"#
        );
        // Revocation before admission, before proposal, and after a durable
        // vote have different consequences. No stale reply may escape.
        group.permit.store(false, Ordering::SeqCst);
        let (revoked, _) = client
            .send("lookup", first.request(), evidence(&first))
            .await;
        assert_eq!(received(revoked, 403).await, DENIED);
        let (empty, _) = client.queue("lookup", first.request(), Vec::new()).await;
        group.poll();
        assert_eq!(received(empty, 403).await, DENIED);
        group.permit.store(true, Ordering::SeqCst);
        let late = event_write(4, 0);
        let (blocked, _) = client
            .queue("transaction", late.request(), evidence(&late))
            .await;
        group.permit.store(false, Ordering::SeqCst);
        group.poll();
        assert_eq!(received(blocked, 429).await, r#"{"code":"NOT_ADMITTED"}"#);
        assert_eq!(group.applied(), before + 2);
        group.permit.store(true, Ordering::SeqCst);
        let (voted, _) = client
            .queue("transaction", late.request(), evidence(&late))
            .await;
        assert!(group.run(1, Input::Poll));
        group.permit.store(false, Ordering::SeqCst);
        group.poll();
        assert_eq!(received(voted, 403).await, DENIED);
        assert_eq!(group.applied(), before + 3);
        group.permit.store(true, Ordering::SeqCst);
        let approved = client.event(&mut group, "lookup", &late, 200).await;
        assert!(approved.starts_with(r#"{"cut":"3","ordinal":0,"result":"01"#));

        let interrupted = event_write(5, 0);
        let (lost, mut stream) = client
            .queue("transaction", interrupted.request(), evidence(&interrupted))
            .await;
        assert!(group.run(1, Input::Poll));
        stream.send_reset(h2::Reason::CANCEL);
        drop(stream);
        drop(lost);
        group.poll();
        let original = client.event(&mut group, "lookup", &interrupted, 200).await;
        assert!(original.starts_with(r#"{"cut":"4","ordinal":0,"result":"01"#));
        let cancelled = event_write(6, 0);
        assert_eq!(
            client.event(&mut group, "cancel", &cancelled, 409).await,
            CANCELLED
        );
        let all_miss = event_write(7, 15);
        let nonce = client
            .event(&mut group, "transaction", &all_miss, 200)
            .await;
        assert!(nonce.starts_with(r#"{"cut":"5","ordinal":0,"result":"00"#));
        client.close().await;
        let progress = group.close();
        let mut group = Cluster::open(dir.path(), &origin, Some(progress));
        let client = connect(&group).await;
        let recovered = group.applied();
        for (event, bytes) in [
            (&first, one),
            (&miss, two),
            (&late, approved),
            (&interrupted, original),
            (&all_miss, nonce),
        ] {
            let (bare, _) = client.queue("lookup", event.request(), Vec::new()).await;
            group.poll();
            assert_eq!(received(bare, 403).await, DENIED);
            assert_eq!(client.event(&mut group, "lookup", event, 200).await, bytes);
            assert_eq!(
                client.event(&mut group, "transaction", event, 200).await,
                bytes
            );
        }
        assert_eq!(
            client
                .event(&mut group, "transaction", &cancelled, 409)
                .await,
            CANCELLED
        );
        let (bare, _) = client.queue("lookup", old.request, Vec::new()).await;
        group.poll();
        assert_eq!(received(bare, 200).await, plain);
        assert_eq!(group.applied(), recovered);
        client.close().await;
    })
    .await
    .unwrap();
    println!("EVENT_CLAIM tls=h2 concurrent=3 revoked=denied replay=exact cancel=checked");
}
