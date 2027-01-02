//! A distinct OS process owns one fenced log volume and disposable SQL scratch.
use super::*;

fn ordinary(result: Result<Answer, Reject>) -> Seen {
    match result {
        Ok(Answer::Cancelled) => Seen::Cancelled,
        Ok(Answer::View { head, active }) => Seen::View(head, active),
        Ok(Answer::Committed(r)) => Seen::Original(r.cut, r.ordinal, r.result.into_vec()),
        Err(Reject::Denied) => Seen::Denied,
        other => panic!("unexpected ordinary result {other:?}"),
    }
}

fn business(result: Result<EventAnswer, EventError>) -> Seen {
    match result {
        Ok(EventAnswer::Row(row)) => Seen::Row(row.as_deref().map(Observed::record)),
        Ok(EventAnswer::Hits(items)) => Seen::Hits(
            items
                .iter()
                .map(|h| (h.task, h.revision, h.score.to_bits()))
                .collect(),
        ),
        Ok(EventAnswer::Page {
            snapshot_cut,
            covered_through,
            resume,
            events,
        }) => Seen::Page(
            snapshot_cut,
            covered_through.is_end(),
            resume.to_vec(),
            events.iter().map(Observed::record).collect(),
        ),
        Ok(EventAnswer::Operation(Resolution::Existing { cut, ordinal })) => {
            Seen::Existing(cut, ordinal)
        }
        Ok(EventAnswer::Installed(receipt)) => Seen::Initial(receipt),
        Ok(EventAnswer::Delivered {
            receipt,
            resume,
            count,
        }) => {
            let (applied, hash) = match receipt {
                Delivery::Applied(v) => (true, v),
                Delivery::Duplicate(v) => (false, v),
            };
            Seen::Delivered(applied, hash, resume.to_vec(), count)
        }
        Err(EventError::Decision(Reject::Denied)) => Seen::Denied,
        Err(EventError::Cursor) => Seen::InvalidCursor,
        other => panic!("unexpected event result {other:?}"),
    }
}

struct Replica {
    id: u64,
    db: Node,
    seed: Seed,
    sink: PathBuf,
}
impl Replica {
    fn run(&mut self, cmd: Action) -> ahadb_transaction::Result<Output> {
        let scope = authority().scope;
        let db = &mut self.db;
        match cmd {
            Action::Status | Action::Prove | Action::Rebuild(_) | Action::Compact(_) => {
                unreachable!()
            }
            Action::Advance(h, n) => {
                let write = Claim {
                    task: 6,
                    expected: n,
                    operation: id(60000 + u128::from(n)),
                }
                .bind(Key {
                    subject: ALICE,
                    epoch: 7,
                    request: id(50000 + u128::from(n)),
                });
                db.write(h, &[write])
            }
            Action::Cancel(input) => {
                db.cancel(authority(), input.subject, input.parsed().request())
            }
            Action::Campaign => db.campaign(),
            Action::Tick => db.tick(),
            Action::Receive(frame) => db.receive(frame.from, frame.envelope(self.id)),
            Action::View => db.read(Query::Inspect),
            Action::Lookup(i) => db.read(Query::Lookup {
                scope,
                subject: i.subject,
                request: i.parsed().request(),
            }),
            Action::Bare(task) => db.read(Query::Task {
                scope,
                subject: ALICE,
                task,
            }),
            Action::Write(h, inputs) => {
                let writes: Vec<_> = inputs.iter().map(Input::parsed).collect();
                db.write_events(h, &writes)
            }
            Action::Legacy(h) => {
                let write = Claim {
                    task: 1,
                    expected: 0,
                    operation: id(9900),
                }
                .bind(Key {
                    subject: ALICE,
                    epoch: 7,
                    request: id(9800),
                });
                db.write(h, &[write])
            }
            Action::Control(h, change) => db.control(h, change),
            Action::Events(h, subject, q) => db.read_events(q.query(h, subject, self.sink.clone())),
        }
    }
    fn handle(&mut self, cmd: Action) -> Response {
        let cmd = match cmd {
            Action::Prove => return Response::Certified(Vote::capture(self.db.prove().unwrap())),
            Action::Rebuild(c) => {
                self.db
                    .rebuild_candidate(&c.proofs(), self.seed.clone())
                    .unwrap();
                return Response::Finished;
            }
            Action::Compact(c) => {
                self.db.compact(&c.proofs()).unwrap();
                return Response::Finished;
            }
            other => other,
        };
        if matches!(cmd, Action::Status) {
            let s = self.db.status().unwrap();
            assert_eq!(s.applied, s.progress.commit);
            return Response::Status(s.ready, s.progress);
        }
        let out = match self.run(cmd) {
            Ok(out) => out,
            Err(Error::Unavailable) => return Response::Rejected(Seen::OwnerRequired),
            Err(Error::LookupRequired) => return Response::Rejected(Seen::LookupRequired),
            Err(Error::Rejected(Reject::Denied)) => return Response::Rejected(Seen::Denied),
            Err(e) => panic!("node error {e:?}"),
        };
        let answer = match (out.answer, out.events) {
            (None, None) => None,
            (Some((tag, r)), None) => Some((tag.into(), ordinary(r))),
            (None, Some((tag, r))) => Some((tag.into(), business(r))),
            _ => panic!("a read completed in both channels"),
        };
        Response::Step {
            packets: out
                .packets
                .into_iter()
                .map(|p| Wire::new(self.id, p))
                .collect(),
            admission: out.admission.map(|a| a.index),
            read: out.read.map(Into::into),
            answer,
        }
    }
}

pub fn child() -> bool {
    let scratch = env::current_dir().unwrap();
    if env::var_os(CHILD).as_deref() != Some(scratch.as_os_str()) {
        return false;
    }
    let local = scratch.parent().unwrap();
    let mut connection = socket(UnixStream::connect(local.join("control")).unwrap());
    let init: Install = receive(&mut connection);
    let node = init.node;
    let baseline = Baseline {
        scope: init.scope,
        tasks: init.tasks,
        image: init.image,
    };
    let seed = Seed::from_baseline(authority(), windows(), limits(init.entries), baseline).unwrap();
    let digest = seed.digest();
    let path = local.join("log");
    let boot = id(init.boot.into());
    let source = identity(node);
    let db = match init.mode {
        Mode::Create => Node::open(
            &path,
            source,
            boot,
            seed.clone(),
            init.expected,
            Open::Create,
        ),
        Mode::Exact(p) => Node::open(
            &path,
            source,
            boot,
            seed.clone(),
            init.expected,
            Open::Exact(p),
        ),
        Mode::Compacted(p, c) => Node::recover_at(
            &path,
            source,
            boot,
            seed.clone(),
            init.expected,
            p,
            Recovery::Compacted(&c.proofs()),
        ),
        Mode::Transition(p, prev, next) => Node::recover_at(
            &path,
            source,
            boot,
            seed.clone(),
            init.expected,
            p,
            Recovery::Transition {
                previous: Some(&prev.proofs()),
                next: &next.proofs(),
            },
        ),
    }
    .unwrap();
    let mut replica = Replica {
        id: node,
        db,
        seed,
        sink: local.parent().unwrap().join("sink"),
    };
    send(
        &mut connection,
        &Response::Started(std::process::id(), digest),
    );
    loop {
        let cmd = receive(&mut connection);
        send(&mut connection, &replica.handle(cmd));
    }
}
