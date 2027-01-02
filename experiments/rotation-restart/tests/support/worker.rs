//! One worker owns a real Node, a local directory and one live mTLS mesh.
//! Explicit ticks and bounded message polls let the controller reproduce cuts.
use super::*;
use ahadb_rotation::{Boot, Rotation, Workspace};
use peer::Network;
use std::{
    io::{self, BufRead, Write},
    num::NonZeroU32,
};
use tx::{Answer, Node, Query};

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
    Network::start_rolling(identity(local), &[binding], peers, roster).unwrap()
}

struct Actor {
    n: u64,
    stop_before_publication: bool,
    seed: Seed,
    node: Node,
    rotation: Rotation,
    network: Network,
    state: State,
    head: Option<tx::Head>,
    read: Option<tx::ReadId>,
}

fn sent(result: peer::Result<()>, target: u64) {
    if target == 1 {
        assert!(matches!(
            result,
            Err(peer::Error::Stream(ahadb_streams::Error::Closed))
        ));
    } else {
        result.unwrap();
    }
}

impl Actor {
    fn dispatch(&mut self, out: tx::Output) {
        let progress = self.node.status().unwrap().progress;
        let start = std::time::Instant::now();
        self.rotation.observe(progress).unwrap();
        self.state.witness_ns += start.elapsed().as_nanos() as u64;
        let suffix = progress.last_index - self.node.floor().unwrap();
        self.state.peak_suffix = self.state.peak_suffix.max(suffix);
        for packet in out.packets {
            sent(self.network.try_send(&packet), packet.packet.message.to);
        }
        if let Some(r) = out.read {
            assert!(self.read.replace(r).is_none());
            self.state.reply = None;
        }
        if let Some(a) = out.admission {
            self.state.admitted = a.index;
        }
        if let Some((r, result)) = out.answer {
            assert_eq!(self.read.take(), Some(r));
            self.state.reply = Some(match result.unwrap() {
                Answer::View { head, active: true } => {
                    self.head = Some(head);
                    Reply::View(head.cut)
                }
                Answer::Task { cut, row: Some(v) } => Reply::Row(cut, v.task, v.version, v.stamp),
                _ => panic!("unexpected answer"),
            });
        }
        if let Some(rows) = out.receipts {
            assert!(rows.active);
            assert_eq!(self.read.take(), Some(rows.read));
            self.head = Some(rows.head);
            let values = rows
                .decisions
                .into_vec()
                .into_iter()
                .map(|decision| {
                    let Answer::Committed(r) = decision.result.unwrap() else {
                        panic!("missing receipt")
                    };
                    (r.cut, r.ordinal, r.result.into_vec())
                })
                .collect();
            self.state.reply = Some(Reply::Batch(rows.head.cut, values));
        }
    }

    fn step(&mut self, command: Command) {
        use Command::*;
        // Probe the actual three mTLS channels before triggering replay.
        // A crash in a pending transition may make proofs available before
        // election. The controller requires every online send to succeed.
        if matches!(command, Probe) {
            return;
        }
        for _ in 0..64 {
            let Some((from, packet)) = self.network.try_recv() else {
                break;
            };
            let out = self.node.receive(from, packet).unwrap();
            self.dispatch(out);
        }
        for _ in 0..32 {
            let Some(proof) = self.network.try_recv_proof() else {
                break;
            };
            assert_ne!(proof.statement().identity.node, id(1));
            self.rotation.receive(proof).unwrap();
        }
        let start = std::time::Instant::now();
        let proofs = if self.stop_before_publication && self.rotation.intent().is_some() {
            [None; 2]
        } else {
            self.rotation
                .poll(&mut self.node, matches!(command, Tick))
                .unwrap()
        };
        self.state.rotation_ns += start.elapsed().as_nanos() as u64;
        for p in proofs.into_iter().flatten() {
            for to in ALL.into_iter().filter(|&i| i != self.n) {
                sent(self.network.try_send_proof(to, p), to);
            }
        }
        let out = match command {
            Poll | Probe => return,
            MeasureBase => {
                use ahadb_consensus::Machine;
                use std::time::Instant;
                let votes=self.rotation.current().unwrap();
                let start=Instant::now();
                let image=self.node.export_snapshot(&votes).unwrap();
                let export=start.elapsed();
                let load=Instant::now();
                let mut detached=self.seed.clone().project(self.seed.digest()).unwrap();
                detached.expect_snapshot(votes.index(),votes.anchor().state).unwrap();
                detached.restore(votes.group(),votes.index(),&image).unwrap();
                let restore=load.elapsed();
                let check=Instant::now();
                assert_eq!(detached.snapshot(votes.group(),votes.index()).unwrap(),image);
                eprintln!("node={} floor={} bytes={} export={export:?} restore={restore:?} reencode_compare={:?}", self.n,votes.index(),image.len(),check.elapsed());
                return;
            }
            Tick => self.node.tick(),
            Campaign => self.node.campaign(),
            Inspect => self.node.read(Query::Inspect),
            Write(start, width) => {
                let items = (start..start + width).map(operation).collect::<Vec<_>>();
                self.node.write(self.head.unwrap(), &items)
            }
            Read(start, width) => {
                let items = (start..start + width)
                    .map(|n| tx::Lookup {
                        scope: authority().scope,
                        subject: SUBJECT,
                        request: operation(n).request,
                    })
                    .collect::<Vec<_>>();
                self.node.read_receipts(&items)
            }
            Row(task) => self.node.read(Query::Task {
                scope: authority().scope,
                subject: SUBJECT,
                task,
            }),
        }
        .unwrap_or_else(|e| {
            panic!(
                "node {} floor={} after {}: {e:?}",
                self.n, self.state.floor, self.state.admitted
            )
        });
        self.dispatch(out);
    }

    fn report(&mut self) {
        let s = &mut self.state;
        let status = self.node.status().unwrap();
        assert_eq!(status.applied, status.progress.commit);
        s.witness = Some(status.progress.into());
        s.ready = status.ready;
        s.floor = self.node.floor().unwrap();
        s.intent = self.rotation.intent().map(|c| c.index());
        assert_eq!(self.rotation.current().map_or(0, |c| c.index()), s.floor);
        s.generations = ALL.map(|n| LANES.map(|lane| self.network.generation(n, lane)));
        s.launches = ALL.map(|n| self.network.remote_launch(n));
        println!("{LINE}{}", serde_json::to_string(&s).unwrap());
        io::stdout().flush().unwrap();
    }
}

pub fn worker() {
    let mut lines = io::stdin().lock().lines();
    let mut initial: Initial = serde_json::from_str(&lines.next().unwrap().unwrap()).unwrap();
    let baseline = tx::Baseline {
        scope: initial.scope,
        tasks: TASKS,
        image: std::mem::take(&mut initial.baseline).into(),
    };
    let seed = Seed::from_baseline(authority(), windows(), limits(), baseline).unwrap();
    assert_eq!(seed.digest(), initial.digest);
    let n = initial.n;
    let boot = (u128::from(initial.launches[slot(n)]) << 80) + (u128::from(n) << 64);

    let mode = match initial.prior {
        None => tx::Open::Create,
        Some(w) if n == PRIMARY => tx::Open::Exact(w.into()),
        Some(_) => tx::Open::Fenced,
    };
    let mut workspace = Workspace::local(
        initial.root.with_file_name(format!("authority-{n}")),
        ALL.map(identity),
    );
    if initial.prepare {
        workspace = workspace.with_preparation(45_000.try_into().unwrap());
    }
    let start = Boot {
        identity: identity(n),
        boot: id(boot),
        seed: seed.clone(),
        expected: seed.digest(),
        open: mode,
    };
    let (node, rotation) = workspace
        .open(&initial.root, start, Default::default())
        .unwrap();
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let network = rt.block_on(connect(&mut initial, seed.group()));
    let mut actor = Actor {
        n,
        stop_before_publication: initial.prepare && initial.prior.is_none(),
        seed,
        node,
        rotation,
        network,
        state: State {
            ports: initial.ports,
            ..State::default()
        },
        head: None,
        read: None,
    };
    actor.report();
    for line in lines {
        actor.step(serde_json::from_str(&line.unwrap()).unwrap());
        actor.report();
    }
}
