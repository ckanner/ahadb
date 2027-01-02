//! Real storage owner plus a separate test control pipe. The witness wrapper
//! only pauses two CAS boundaries. All actual I/O uses the production store.
use super::*;
use ahadb_host::Host;
use ahadb_replica::{Input, Installation, Ownership, Replica};
use ahadb_rotation::{self as rotation, AttestedLocal, Local, Workspace};
use peer::Network;
use std::{
    io::{self, BufRead, Write},
    num::NonZeroU32,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering::SeqCst},
    },
    time::Duration,
};

async fn connect(init: &mut Initial, group: Group) -> Network {
    let local = init.n;
    let launch = NonZeroU32::new(init.launches[slot(local)]).unwrap();
    let mut remotes = Vec::new();
    for n in ALL.into_iter().filter(|n| *n != local) {
        let port = &mut init.ports[(local + n - 3) as usize];
        let endpoint = if local < n {
            assert_ne!(*port, 0);
            peer::Endpoint::Dial(([127, 0, 0, 1], *port).into())
        } else {
            let listener = tokio::net::TcpListener::bind(("127.0.0.1", *port))
                .await
                .unwrap();
            *port = listener.local_addr().unwrap().port();
            peer::Endpoint::Listen(listener)
        };
        remotes.push(peer::Remote {
            node: n,
            epoch: NonZeroU32::new(init.launches[slot(n)]).unwrap(),
            endpoint,
            credentials: peer::Credentials {
                authority: init.ca.clone().into(),
                certificate: init.certs[slot(local)].clone().into(),
                key: peer::PrivateKeyDer::Pkcs8(init.key.clone().into()),
                peer: init.certs[slot(n)].clone().into(),
            },
        });
    }
    let peers = remotes
        .try_into()
        .unwrap_or_else(|_| panic!("two remote peers expected"));
    let roster = peer::Roster {
        members: ALL.map(identity),
        launch,
    };
    let binding = peer::Binding {
        group,
        seed: init.digest,
    };
    match &init.signing {
        Some(config) => {
            Network::start_attested(identity(local), &[binding], peers, roster, config.approved)
        }
        None => Network::start_rolling(identity(local), &[binding], peers, roster),
    }
    .unwrap()
}

#[derive(Default)]
struct Control {
    armed: AtomicBool,
    paused: AtomicU8,
    published: AtomicU64,
}
struct Gate<A> {
    inner: A,
    control: Arc<Control>,
    fault: u8,
}

fn record(bytes: &[u8]) -> &[u8] {
    match bytes.len() {
        314 => bytes,
        770 => {
            assert_eq!(&bytes[..8], b"AHADBRT3");
            &bytes[40..354]
        }
        _ => panic!("invalid witness width"),
    }
}

fn transfer(b: &[u8]) -> bool {
    record(b)[201] & 0x80 != 0
}

impl<A> Gate<A> {
    fn stop(&self, phase: u8) {
        if self.fault == phase && self.control.armed.load(SeqCst) {
            self.control.paused.store(phase, SeqCst);
            std::thread::sleep(Duration::from_secs(120));
            panic!("controller failed to kill the suspended worker");
        }
    }
}
impl<A: rotation::Authority<S>, S: AsRef<[u8]>> rotation::Authority<S> for Gate<A> {
    fn load(&mut self) -> rotation::Result<Option<S>> {
        self.inner.load()
    }
    fn compare_exchange(&mut self, prior: Option<&S>, next: &S) -> rotation::Result<()> {
        if prior.is_some_and(|b| transfer(b.as_ref())) {
            self.stop(2);
        }
        self.inner.compare_exchange(prior, next)?;
        if transfer(next.as_ref()) {
            self.stop(1);
        }
        Ok(())
    }
}

fn report(initial: &Initial, network: Option<&Network>, control: &Control, replies: Vec<String>) {
    // Diagnostics only. The owner never takes a decision from this sample.
    let bytes = std::fs::read(
        initial
            .root
            .with_file_name(format!("authority-{}", initial.n))
            .join("progress"),
    )
    .unwrap();
    let bytes = record(&bytes);
    let f = |start: usize| u64::from_be_bytes(bytes[start..start + 8].try_into().unwrap());
    let witness = Witness {
        term: f(48),
        vote: f(56),
        commit: f(64),
        last: f(72),
        last_term: f(80),
        digest: bytes[88..120].try_into().unwrap(),
    };
    let state = State {
        ports: initial.ports,
        connected: ALL.map(|n| {
            network
                .filter(|net| LANES.iter().all(|&lane| net.generation(n, lane).is_some()))
                .and_then(|net| net.remote_launch(n))
        }),
        witness: Some(witness),
        floor: f(121),
        intent: f(202),
        revision: f(40),
        fault: control.paused.load(SeqCst),
        active: control.published.load(SeqCst),
        replies,
    };
    println!("{LINE}{}", serde_json::to_string(&state).unwrap());
    io::stdout().flush().unwrap();
}

pub fn worker() {
    let mut lines = io::stdin().lock().lines();
    let mut initial: Initial = serde_json::from_str(&lines.next().unwrap().unwrap()).unwrap();
    let baseline = tx::Baseline {
        scope: initial.scope,
        tasks: TASKS,
        image: std::mem::take(&mut initial.baseline).into(),
    };
    let mut known = authority(initial.owner);
    let seed = Seed::from_baseline(known, windows(), limits(), baseline).unwrap();
    let group = seed.group();
    let n = initial.n;
    let launch = u128::from(initial.launches[slot(n)]);
    let install = Installation {
        identity: identity(n),
        boot: id((launch << 80) + u128::from(n)),
        expected: initial.digest,
        seed,
        open: initial
            .prior
            .map_or(tx::Open::Create, |tip| tx::Open::Exact(tip.into())),
        ownership: Ownership::Election,
        width: 16.try_into().unwrap(),
    };
    let ctl = Arc::new(Control::default());
    let authority_dir = initial.root.with_file_name(format!("authority-{n}"));
    let create = initial.prior.is_none();
    let workspace = match &mut initial.signing {
        Some(config) => {
            let signer = enrollment(initial.digest, config.public_keys)
                .unlock(
                    config.approved,
                    identity(n),
                    &std::mem::take(&mut config.pkcs8),
                )
                .unwrap();
            let gate = Gate {
                inner: AttestedLocal::open(authority_dir, &initial.root, create).unwrap(),
                control: ctl.clone(),
                fault: initial.fault,
            };
            Workspace::attested_external(signer, Box::new(gate))
        }
        None => {
            let gate = Gate {
                inner: Local::open(authority_dir, &initial.root, create).unwrap(),
                control: ctl.clone(),
                fault: initial.fault,
            };
            Workspace::external(ALL.map(identity), Box::new(gate)).with_rejoin()
        }
    };
    let workspace = match std::env::var("AHADB_REJOIN_PUBLICATION").as_deref() {
        Err(std::env::VarError::NotPresent) | Ok("sync") => workspace,
        Ok("prepare") => workspace.with_preparation(45_000.try_into().unwrap()),
        _ => panic!("expected sync or prepare"),
    };
    let (catalog, router, inbox) = service::installed(initial.owner);
    let replica = Replica::open_rotating(&initial.root, install, inbox, workspace).unwrap();
    ctl.armed.store(true, SeqCst);
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let net = rt.block_on(connect(&mut initial, group));
    let mut setup = Some((net, replica, catalog));
    let mut running = None;
    report(&initial, setup.as_ref().map(|v| &v.0), &ctl, Vec::new());
    for line in lines {
        let cmd: Command = serde_json::from_str(&line.unwrap()).unwrap();
        let replies = match cmd {
            Command::Serve(campaign) => {
                let (net, mut replica, catalog) = setup.take().unwrap();
                if campaign {
                    for p in replica
                        .drive(Input::Campaign, &mut |_| true)
                        .unwrap()
                        .packets
                    {
                        if net.generation(p.packet.message.to, Lane::Control).is_some() {
                            net.try_send(&p).unwrap();
                        }
                    }
                }
                let (stop, rx) = tokio::sync::oneshot::channel();
                let handle = rt.handle().clone();
                let status = ctl.clone();
                let host = Host::new(vec![replica], 400.try_into().unwrap()).unwrap();
                let storage = std::thread::spawn(move || {
                    handle
                        .block_on(host.run(net, rx, |a| {
                            assert_eq!(a.owner, identity(n).node);
                            service::publish(&catalog, &mut known, a);
                            status.published.store(a.owner_epoch, SeqCst);
                            true
                        }))
                        .unwrap()
                });
                running = Some((stop, storage));
                Vec::new()
            }
            Command::Probe => Vec::new(),
            Command::Issue {
                first,
                width,
                lookup,
            } => rt.block_on(service::issue(&router, first, width, lookup)),
        };
        if let Some((_, t)) = &running {
            assert!(!t.is_finished(), "storage owner exited");
        }
        report(&initial, setup.as_ref().map(|v| &v.0), &ctl, replies);
    }
}
