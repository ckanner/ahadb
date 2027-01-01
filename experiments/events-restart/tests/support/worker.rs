//! A distinct OS process owns one fenced log volume and disposable SQL scratch.
use super::*;

fn ordinary(result: Result<Answer, Reject>) -> Seen {
    match result {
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
    sink: PathBuf,
}
impl Replica {
    fn run(&mut self, cmd: Action) -> ahadb_transaction::Result<Output> {
        let scope = authority().scope;
        let db = &mut self.db;
        match cmd {
            Action::Status => unreachable!(),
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
    let seed = Seed::from_baseline(authority(), windows(), limits(), baseline).unwrap();
    let digest = seed.digest();
    let mode = match init.mode {
        Mode::Create => Open::Create,
        Mode::Exact(p) => Open::Exact(p),
    };
    let identity = Identity {
        deployment: authority().scope.deployment,
        node: id(node.into()),
        volume_incarnation: id(700 + u128::from(node)),
    };
    let db = Node::open(
        &local.join("log"),
        identity,
        id(init.boot.into()),
        seed,
        init.expected,
        mode,
    )
    .unwrap();
    let mut replica = Replica {
        id: node,
        db,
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
