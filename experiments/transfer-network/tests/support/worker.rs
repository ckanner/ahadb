//! One worker owns a real Node, a local directory and one live mTLS mesh.
//! Explicit ticks and bounded message polls let the controller reproduce cuts.
use super::*;
use peer::{Arrival, Network, PeerSession, Transfer};
use std::{
    io::{self, BufRead, Write},
    num::NonZeroU32,
};
use tx::{Answer, Control, Node, Query};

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

fn event(task: u16) -> tx::EventWrite {
    let (key, claim) = command(task);
    let mut embedding = vec![0; 6144];
    embedding[..4].copy_from_slice(&f32::from(task).to_le_bytes());
    embedding[6140..].copy_from_slice(&1f32.to_le_bytes());
    tx::EventWrite::new(
        key,
        claim,
        tx::Change::Put {
            project: id(22),
            model: id(23),
            tag: id(24),
            content: format!("task-{task}").into_bytes().into(),
            payload: vec![0x7a; 640].into(),
            embedding: embedding.into(),
        },
    )
    .unwrap()
}

struct Actor {
    n: u64,
    root: PathBuf,
    boot: u128,
    seed: Seed,
    node: Option<Node>,
    network: Network,
    report: State,
    head: Option<tx::Head>,
    latest: Option<tx::Ticket>,
    read: Option<tx::ReadId>,
    proofs: [Option<raft::Proof>; 3],
    sender: Option<(PeerSession, raft::Sender, raft::Request)>,
    offer: Option<(PeerSession, raft::Ticket)>,
    installer: Option<tx::Installer>,
}

impl Actor {
    fn dispatch(&mut self, out: tx::Output) {
        for packet in out.packets {
            match self.network.try_send(&packet) {
                Ok(()) => (),
                Err(peer::Error::Stream(
                    ahadb_streams::Error::Closed | ahadb_streams::Error::Stale,
                )) => {
                    // Lost packets on the stopped link are legal. Nothing is
                    // copied across that link, retried here or sent in pipes.
                    assert!(self.n == 1 || packet.packet.message.to == 1);
                }
                other => panic!("unexpected delivery {other:?}"),
            }
        }
        if let Some(r) = out.read {
            assert!(self.read.replace(r).is_none());
            self.report.reply = None;
        }
        if let Some(t) = out.admission {
            self.latest = Some(t);
            self.report.admitted = t.index;
        }
        if let Some((barrier, result)) = out.answer {
            assert_eq!(self.read.take(), Some(barrier));
            self.report.reply = Some(match result.unwrap() {
                Answer::View { head, active } => {
                    self.head = Some(head);
                    Reply::Head(head.cut, active)
                }
                Answer::Applied(Ok(head)) => {
                    self.head = Some(head);
                    Reply::Applied(head.cut)
                }
                Answer::Committed(r) => {
                    assert_eq!(r.ordinal, 0);
                    Reply::Result(r.cut, r.result.into_vec())
                }
                Answer::Task { cut, row: Some(r) } => Reply::Row(cut, r.task, r.version, r.stamp),
                other => panic!("unexpected barrier answer {other:?}"),
            });
        }
    }

    fn certificate(&self) -> raft::Certificate {
        let signers = [0, 1].map(|i| self.proofs[i].unwrap());
        raft::Certificate::new(ALL.map(identity), &signers).unwrap()
    }

    fn receive(&mut self, Arrival { session, event }: Arrival) {
        assert!(self.network.transfer_active(session));
        let source = session.source();
        match event {
            Transfer::Proof(p) => {
                assert_eq!(source, p.statement().identity);
                let i = source.node.get() as usize - 1;
                assert!(self.proofs[i].replace(p).is_none());
            }
            Transfer::Offer(t) => {
                assert_eq!(self.n, 3);
                assert_eq!(source, identity(1));
                let cut = self.certificate().anchor();
                assert_eq!(
                    (t.index, t.cut_term, t.digest, t.state),
                    (cut.index, cut.term, cut.digest, cut.state)
                );
                let tip = self.node.as_ref().unwrap().status().unwrap().progress;
                let intent = Intent {
                    prior: tip.into(),
                    from: source.node.get() as u64,
                    boot: t.boot.get(),
                    sequence: t.sequence,
                    generation: session.generation(),
                    term: t.term,
                    index: t.index,
                    cut_term: t.cut_term,
                    digest: t.digest,
                    state: t.state,
                    length: t.length,
                };
                assert!(self.offer.replace((session, t)).is_none());
                self.report.pending = Some(intent);
            }
            Transfer::Pull { ticket, offset } => {
                let (active, sender, _) = self.sender.as_ref().unwrap();
                assert_eq!(session, *active);
                self.network
                    .try_send_fragment(session, sender, ticket, offset)
                    .unwrap();
            }
            Transfer::Chunk(bytes) => {
                let (active, ticket) = self.offer.unwrap();
                let part = bytes.fragment();
                assert_eq!((session, part.ticket), (active, ticket));
                self.installer.as_mut().unwrap().push(source, part).unwrap();
                self.report.chunks += 1;
                let next = part.offset + part.bytes.len() as u32;
                if next == ticket.length {
                    let (restored, ack) = self
                        .installer
                        .take()
                        .unwrap()
                        .finish(id(self.boot + 1), self.seed.clone(), self.seed.digest())
                        .unwrap();
                    assert_eq!(restored.floor().unwrap(), ticket.index);
                    assert!(self.node.replace(restored).is_none());
                    self.network.try_send_receipt(active, ack).unwrap();
                    self.offer = None;
                    self.report.pending = None;
                } else {
                    self.network.try_pull(active, ticket, next).unwrap();
                }
            }
            Transfer::Receipt(r) => {
                let (active, sender, _) = self.sender.take().unwrap();
                assert_eq!(active, session);
                assert_eq!(r.statement().0, sender.ticket());
                self.node.as_mut().unwrap().snapshot_accepted(r).unwrap();
                self.report.confirmed += 1;
            }
        }
    }

    fn poll(&mut self) {
        if self
            .offer
            .is_some_and(|(s, _)| !self.network.transfer_active(s))
        {
            assert!(self.installer.is_none());
            self.offer = None;
            self.report.pending = None;
        }
        for _ in 0..64 {
            let mut work = false;
            if let Some((from, packet)) = self.network.try_recv() {
                work = true;
                if let Some(node) = self.node.as_mut() {
                    let out = node.receive(from, packet).unwrap();
                    self.dispatch(out);
                }
            }
            if let Some(a) = self.network.try_recv_transfer() {
                work = true;
                self.receive(a);
            }
            if !work {
                break;
            }
        }
    }

    fn begin(&mut self, intent: Intent) {
        assert_eq!(self.report.pending, Some(intent));
        let (session, ticket) = self.offer.unwrap();
        assert!(self.network.transfer_active(session));
        let prior = self.node.as_ref().unwrap().status().unwrap().progress;
        assert_eq!(Witness::from(prior), intent.prior);
        let plan = tx::Transfer::new(
            identity(self.n),
            (self.seed.group(), prior),
            None,
            session.source(),
            &self.certificate(),
            ticket,
        )
        .unwrap();
        assert!(plan.begin(&self.root).is_err());
        drop(self.node.take());
        self.installer = Some(plan.begin(&self.root).unwrap());
        self.network.try_pull(session, ticket, 0).unwrap();
    }

    fn act(&mut self, command: Command) {
        use Command::*;
        match command {
            Poll => self.poll(),
            Prove => {
                let proof = self.node.as_mut().unwrap().prove().unwrap();
                assert!(self.proofs[slot(self.n)].replace(proof).is_none());
            }
            SendProof(to) => self
                .network
                .try_send_proof(to, self.proofs[slot(self.n)].unwrap())
                .unwrap(),
            Compact => {
                let cert = self.certificate();
                self.node
                    .as_mut()
                    .unwrap()
                    .compact_certified(&cert)
                    .unwrap();
            }
            Offer => {
                let cert = self.certificate();
                let node = self.node.as_mut().unwrap();
                let requests = node.snapshot_requests().unwrap();
                assert_eq!(requests.len(), 1);
                let sender = node.open_snapshot(requests[0], &cert).unwrap();
                assert!(sender.fragments().len() > 1);
                self.report.last_offer = sender.ticket().sequence;
                let key = self.network.try_send_snapshot(&sender).unwrap();
                assert!(self.sender.replace((key, sender, requests[0])).is_none());
            }
            Reset(to) => {
                let (session, _, request) = self.sender.take().unwrap();
                self.network.reset(to).unwrap();
                assert!(!self.network.transfer_active(session));
                self.node
                    .as_mut()
                    .unwrap()
                    .snapshot_failed(request)
                    .unwrap();
            }
            Begin(intent) => self.begin(*intent),
            other => {
                let node = self.node.as_mut().unwrap();
                let out = match other {
                    Campaign => node.campaign(),
                    Tick => node.tick(),
                    Inspect => node.read(Query::Inspect),
                    Write(task) => {
                        let (key, claim) = super::command(task);
                        node.write(self.head.unwrap(), &[claim.bind(key)])
                    }
                    Batch(first) => {
                        let items = (first..first + 8).map(event).collect::<Vec<_>>();
                        node.write_events(self.head.unwrap(), &items)
                    }
                    Resolve => node.read(Query::Outcome(self.latest.unwrap())),
                    Lookup(task) => {
                        let (key, claim) = super::command(task);
                        node.read(Query::Lookup {
                            scope: authority().scope,
                            subject: SUBJECT,
                            request: claim.bind(key).request,
                        })
                    }
                    Row(task) => node.read(Query::Task {
                        scope: authority().scope,
                        subject: SUBJECT,
                        task,
                    }),
                    Fence => node.control(self.head.unwrap(), Control::Fence(id(self.n.into()))),
                    Activate => node.control(self.head.unwrap(), Control::Activate),
                    _ => unreachable!(),
                }
                .unwrap();
                self.dispatch(out);
            }
        }
    }

    fn send_report(&mut self) {
        let s = &mut self.report;
        if let Some(node) = self.node.as_ref() {
            let status = node.status().unwrap();
            assert_eq!(status.applied, status.progress.commit);
            s.witness = Some(status.progress.into());
            s.ready = status.ready;
            s.floor = node.floor().unwrap();
            s.requested = !node.snapshot_requests().unwrap().is_empty();
        } else {
            s.witness = None;
            s.ready = false;
        }
        s.proofs = self.proofs.map(|p| p.map(|v| v.statement().index));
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
    let mode = initial
        .prior
        .map_or(tx::Open::Create, |w| tx::Open::Exact(w.into()));
    let node = Node::open(
        &initial.root,
        identity(n),
        id(boot),
        seed.clone(),
        seed.digest(),
        mode,
    )
    .unwrap();
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let network = rt.block_on(connect(&mut initial, seed.group()));
    let mut actor = Actor {
        n,
        boot,
        root: initial.root,
        seed,
        node: Some(node),
        network,
        report: State {
            ports: initial.ports,
            ..State::default()
        },
        head: None,
        latest: None,
        read: None,
        proofs: [None; 3],
        sender: None,
        offer: None,
        installer: None,
    };
    actor.send_report();
    for line in lines {
        let cmd: Command = serde_json::from_str(&line.unwrap()).unwrap();
        if matches!(cmd, Command::Stop) {
            break;
        }
        actor.act(cmd);
        actor.send_report();
    }
}
