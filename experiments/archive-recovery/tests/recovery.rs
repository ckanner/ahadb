//! A synthetic driver with known claims and exactly one possible nonempty
//! frame per group. The writer and recovery use different OS processes.
use ahadb_archive::{
    Archive, Audit, Base, Checkpoint, Create, Creation, Error, Fault, Get, Head, Kind, Position,
    Prefix, Record, Recovery, Stream, Worker,
};
use ahadb_owner::{Baseline, Candidate, Claim, Head as SqlHead, Member, Owner, Reply, Row};
use std::{
    env,
    fs::{self, File},
    io::{ErrorKind, Read, Write},
    path::{Path, PathBuf},
    process::Command,
    sync::mpsc::{Receiver, Sender, channel},
    thread,
    time::{Duration, Instant},
};

const STATE: &[u8] = b"fixture-v1/tasks=2/log-origin=0/receipts=empty";
const CHILD: &str = "AHADB_ARCHIVE_RECOVERY_CHILD";
const ROOT: &str = "AHADB_ARCHIVE_RECOVERY_DIRECTORY";

fn stream() -> Stream {
    Stream {
        scope: [41; 32],
        group: 12.try_into().unwrap(),
        incarnation: 5.try_into().unwrap(),
        physical_generation: 7.try_into().unwrap(),
        profile: [23; 32],
        key_version: 1.try_into().unwrap(),
    }
}

fn prefix(decided: Position) -> Prefix {
    Prefix {
        stream: stream(),
        committed: decided.head.index,
        decided,
    }
}

fn save(path: &Path, bytes: &[u8]) {
    let mut file = File::create_new(path).unwrap();
    file.write_all(bytes).unwrap();
    file.sync_all().unwrap();
}

struct BucketWriter {
    root: PathBuf,
    created: usize,
    duplicates: usize,
    pause: Option<(Sender<()>, Receiver<()>)>,
}

impl Create for BucketWriter {
    fn create_if_absent(&mut self, key: &str, bytes: &[u8]) -> Result<Creation, Fault> {
        if let Some((entered, wait)) = self.pause.take() {
            entered.send(()).unwrap();
            wait.recv_timeout(Duration::from_secs(20)).unwrap();
        }
        let path = self.root.join(key);
        let parent = path.parent().unwrap();
        fs::create_dir_all(parent).unwrap();
        let mut temp = tempfile::NamedTempFile::new_in(parent).unwrap();
        temp.write_all(bytes).unwrap();
        temp.as_file().sync_all().unwrap();
        match fs::hard_link(temp.path(), path.as_path()) {
            Ok(()) => {
                File::open(parent).unwrap().sync_all().unwrap();
                self.created += 1;
                // Lose both the first payload response and a manifest response.
                if matches!(self.created, 1 | 4) {
                    return Err(Fault::Timeout);
                }
                Ok(Creation::Created)
            }
            Err(e) if e.kind() == ErrorKind::AlreadyExists => {
                self.duplicates += 1;
                Ok(Creation::Exists)
            }
            Err(e) => panic!("unexpected error writing fixture: {e}"),
        }
    }
}

struct BucketReader(PathBuf);

impl Get for BucketReader {
    fn get_exact(&mut self, key: &str, length: usize) -> Result<Vec<u8>, Fault> {
        let file = File::open(self.0.join(key)).map_err(|e| match e.kind() {
            ErrorKind::NotFound => Fault::Missing,
            _ => Fault::Unavailable,
        })?;
        let mut data = Vec::new();
        file.take(length as u64 + 1).read_to_end(&mut data).unwrap();
        Ok(data)
    }
}

fn requests(cut: u64) -> [Claim; 2] {
    [1, 2].map(|task| Claim {
        token: (100 * u128::from(cut) + u128::from(task))
            .try_into()
            .unwrap(),
        task,
        expected: u32::from(task == 2 || cut == 3),
    })
}

fn request_bytes(cut: u64) -> Vec<u8> {
    let mut bytes = Vec::new();
    for claim in requests(cut) {
        bytes.extend(claim.token.get().to_be_bytes());
        bytes.extend(claim.task.to_be_bytes());
        bytes.extend(claim.expected.to_be_bytes());
    }
    bytes
}

fn control(index: u64) -> Record {
    let kind = match index {
        42 => Kind::Rejected,
        43 | 48 => Kind::Control,
        44 | 49 => Kind::ArchiveProgress,
        46 => Kind::Configuration,
        _ => panic!("unknown control"),
    };
    Record {
        index,
        term: 8,
        kind,
        command: index.to_be_bytes().to_vec(),
        outcome: vec![3],
    }
}

fn approved(index: u64, owner: &mut Owner, replies: &mut Vec<u8>) -> Record {
    let cut = owner.head().unwrap().cut + 1;
    let candidate = owner.prepare(&requests(cut)).unwrap();
    let after = candidate.commitment().unwrap();
    let mut command = request_bytes(cut);
    let mut outcome = Vec::new();
    assert_eq!(candidate.members.len(), 2);
    for (member, request) in candidate.members.iter().zip(requests(cut)) {
        assert_eq!(member.claim, request);
        assert_eq!(member.delta.is_empty(), request.task == 2 || cut == 2);
        command.extend_from_slice(&member.delta);
        outcome.extend(member.reply.bytes());
    }
    replies.extend_from_slice(&outcome);
    owner.apply(&candidate, after).unwrap();
    Record {
        index,
        term: 8,
        kind: Kind::Approved {
            previous: candidate.base.root,
            root: after.root,
        },
        command,
        outcome,
    }
}

fn observation(owner: &Owner, mut replies: Vec<u8>) -> Vec<u8> {
    for row in owner.rows().unwrap() {
        replies.extend(row.task.to_be_bytes());
        replies.extend(row.version.to_be_bytes());
        replies.extend(row.stamp.to_be_bytes());
    }
    replies
}

fn reply(raw: &[u8]) -> Reply {
    match raw {
        [0, n @ ..] => Reply::Miss(i64::from_be_bytes(n.try_into().unwrap())),
        [1, row @ ..] => Reply::Updated(Row {
            task: u16::from_be_bytes(row[..2].try_into().unwrap()),
            version: u32::from_be_bytes(row[2..6].try_into().unwrap()),
            stamp: i64::from_be_bytes(row[6..].try_into().unwrap()),
        }),
        _ => panic!("unexpected fixture result"),
    }
}

#[derive(Default)]
struct Reopen {
    observed: Vec<u8>,
}

impl Audit for Reopen {
    fn accepts(&mut self, recovered: &Recovery) -> bool {
        assert_eq!(recovered.stream, stream());
        assert_eq!(recovered.base.state, STATE);
        let seed = Baseline {
            scope: stream().scope,
            tasks: 2,
            image: recovered.base.image.clone().into(),
        };
        let mut head = seed.head().unwrap();
        assert_eq!(recovered.base.head.root, head.root);
        let mut groups = Vec::new();
        let mut replies = Vec::new();
        let mut offset = 0;
        for rec in &recovered.records {
            let Kind::Approved { previous, root } = rec.kind else {
                assert!(*rec == control(rec.index));
                continue;
            };
            assert_eq!(head.root, previous);
            let cut = head.cut + 1;
            let claims = requests(cut);
            let delta = rec
                .command
                .strip_prefix(request_bytes(cut).as_slice())
                .unwrap();
            assert_eq!(delta.is_empty(), cut == 2);
            let (first, second) = rec.outcome.split_at(if cut == 2 { 9 } else { 15 });
            let members = [
                Member {
                    claim: claims[0],
                    reply: reply(first),
                    offset,
                    delta: delta.into(),
                },
                Member {
                    claim: claims[1],
                    reply: reply(second),
                    offset: offset + delta.len() as u64,
                    delta: Box::default(),
                },
            ];
            for m in &members {
                replies.extend(m.reply.bytes());
            }
            let group = Candidate {
                base: head,
                members: members.into(),
            };
            head = SqlHead { cut, root };
            assert_eq!(group.commitment().unwrap(), head);
            groups.push(group);
            offset += delta.len() as u64;
        }
        assert_eq!(head.cut, recovered.position.head.cut);
        assert_eq!(head.root, recovered.position.head.root);
        let owner = Owner::recover(seed, &groups, head).unwrap();
        assert_eq!(owner.head().unwrap(), head);
        self.observed = observation(&owner, replies);
        true
    }
}

fn publish(root: &Path) {
    let mut owner = Owner::bootstrap(stream().scope, 2).unwrap();
    let base = Base {
        head: Head {
            index: 40,
            term: 7,
            cut: 0,
            root: owner.head().unwrap().root,
        },
        image: owner.baseline().image.to_vec(),
        state: STATE.to_vec(),
    };
    let mut writer = BucketWriter {
        root: root.join("bucket"),
        created: 0,
        duplicates: 0,
        pause: None,
    };
    let mut reader = BucketReader(writer.root.clone());
    let mut reopen = Reopen::default();
    let mut archive = Archive::new(stream());
    let mut source = prefix(base.position(stream()).unwrap());
    let proof = archive
        .archive_base(
            &mut Worker {
                writer: &mut writer,
                reader: &mut reader,
                audit: &mut reopen,
            },
            source,
            &base,
        )
        .unwrap();
    archive.install(source, &proof).unwrap();
    let mut replies = Vec::new();
    let mut batch = vec![
        approved(41, &mut owner, &mut replies),
        control(42),
        control(43),
    ];
    for name in ["branch", "tip"] {
        source = prefix(source.decided.advance(&batch).unwrap());
        let live = observation(&owner, replies.clone());
        let previous = archive.checkpoint();
        let (entered, blocked) = channel();
        let (release, wait) = channel();
        if name == "branch" {
            writer.pause = Some((entered, wait));
        }
        let (retry, next) = thread::scope(|threads| {
            let pending = threads.spawn(|| {
                let mut worker = Worker {
                    writer: &mut writer,
                    reader: &mut reader,
                    audit: &mut reopen,
                };
                let first = archive
                    .archive_segment(&mut worker, source, &batch)
                    .unwrap();
                let retry = archive
                    .archive_segment(&mut worker, source, &batch)
                    .unwrap();
                assert_eq!(retry, first);
                retry
            });
            // Hold the object operation open until two more real SQL groups
            // have completed on the owner under the fixture's mock decisions.
            let mut next = Vec::new();
            if name == "branch" {
                blocked.recv_timeout(Duration::from_secs(20)).unwrap();
                next.extend([
                    control(44),
                    approved(45, &mut owner, &mut replies),
                    control(46),
                    approved(47, &mut owner, &mut replies),
                ]);
                assert_eq!(owner.head().unwrap().cut, 3);
                assert_eq!(archive.checkpoint(), previous);
                assert!(!pending.is_finished());
                release.send(()).unwrap();
            }
            (pending.join().unwrap(), next)
        });
        assert_eq!(archive.checkpoint(), previous);
        archive.install(source, &retry).unwrap();
        let pinned = archive.checkpoint().unwrap();
        save(&root.join(format!("{name}.pin")), &pinned.digest());
        save(&root.join(format!("{name}.checkpoint")), &pinned.encode());
        assert_eq!(reopen.observed, live);
        save(&root.join(format!("{name}.live")), &live);
        batch = next;
    }
    assert_eq!((writer.created, writer.duplicates), (6, 4));
    let closure = archive
        .restore(&mut reader, &mut reopen, source, &[])
        .unwrap();
    let tail = closure
        .references
        .iter()
        .rfind(|r| r.key.contains("/payload/"))
        .unwrap();
    save(&root.join("tail-key"), tail.key.as_bytes());
}

fn load(root: &Path, name: &str) -> Result<Checkpoint, Error> {
    let pin = fs::read(root.join(format!("{name}.pin")))
        .unwrap()
        .try_into()
        .unwrap();
    let raw = fs::read(root.join(format!("{name}.checkpoint"))).unwrap();
    Checkpoint::decode(stream(), pin, &raw)
}

fn recover(root: &Path, mode: &str) {
    let mut reader = BucketReader(root.join("bucket"));
    let mut audit = Reopen::default();
    if mode == "stale" {
        assert_eq!(load(root, "tip"), Err(Error::Corrupt));
        return;
    }
    let cp = load(root, "tip").unwrap();
    let tail = [control(48), control(49)];
    let source = prefix(cp.position().advance(&tail).unwrap());
    let result = Archive::resume(cp).restore(&mut reader, &mut audit, source, &tail);
    match mode {
        "missing" => assert!(matches!(result, Err(Error::Storage(Fault::Missing)))),
        "corrupt" => assert!(matches!(result, Err(Error::Corrupt))),
        "restore" => {
            let tip = result.unwrap();
            assert_eq!(
                (
                    tip.position.head.index,
                    tip.position.head.cut,
                    tip.records.len()
                ),
                (49, 3, 9)
            );
            assert_eq!(tip.references.len(), 6);
            save(&root.join("tip.restored"), &audit.observed);
        }
        _ => panic!("unrecognized test case"),
    }
    if mode != "restore" {
        assert!(audit.observed.is_empty());
    }
    let snapshot = load(root, "branch").unwrap();
    let old = Archive::resume(snapshot);
    assert!(matches!(
        old.restore(&mut reader, &mut audit, source, &[]),
        Err(Error::Source)
    ));
    let branch = old
        .restore(&mut reader, &mut audit, prefix(snapshot.position()), &[])
        .unwrap();
    assert_eq!(
        (branch.position.head.index, branch.position.head.cut),
        (43, 1)
    );
    assert_eq!(branch.references.len(), 4);
    if mode == "restore" {
        save(&root.join("branch.restored"), &audit.observed);
    }
}

fn run(root: &Path, role: &str) {
    let scratch = tempfile::tempdir().unwrap();
    let mut child = Command::new(env::current_exe().unwrap())
        .args(["--exact", "archive_after_discard", "--test-threads=1"])
        .stdout(File::create(scratch.path().join("child.log")).unwrap())
        .env(CHILD, role)
        .env(ROOT, root)
        .env("TMPDIR", scratch.path())
        .current_dir(scratch.path())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(45);
    while Instant::now() < deadline {
        if let Some(status) = child.try_wait().unwrap() {
            let log = fs::read_to_string(scratch.path().join("child.log")).unwrap();
            let summaries = log
                .lines()
                .filter(|line| line.starts_with("test result:"))
                .collect::<Vec<_>>();
            assert!(
                status.success()
                    && summaries.len() == 1
                    && summaries[0].starts_with("test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out;"),
                "{role} failed {status} {log}"
            );
            assert_eq!(
                fs::read(scratch.path().join("finished")).unwrap(),
                role.as_bytes()
            );
            println!("ARCHIVE_WORKER {role}");
            scratch.close().unwrap();
            return;
        }
        thread::sleep(Duration::from_millis(10));
    }
    let _ = child.kill();
    let _ = child.wait();
    panic!("{role} timed out");
}

#[test]
fn archive_after_discard() {
    if let Ok(role) = env::var(CHILD) {
        let root = PathBuf::from(env::var_os(ROOT).unwrap());
        if role == "publish" {
            publish(&root);
        } else {
            recover(&root, &role);
        }
        save(Path::new("finished"), role.as_bytes());
        return;
    }
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path();
    run(root, "publish");
    let key = fs::read_to_string(root.join("tail-key")).unwrap();
    let path = root.join("bucket").join(key);
    assert!(
        path.canonicalize()
            .unwrap()
            .starts_with(root.join("bucket").canonicalize().unwrap())
    );
    let data = fs::read(&path).unwrap();
    fs::remove_file(&path).unwrap();
    run(root, "missing");
    save(&path, &data[..data.len() - 1]);
    run(root, "corrupt");
    let mut bad = data.clone();
    bad[0] ^= 1;
    fs::write(&path, bad).unwrap();
    run(root, "corrupt");
    fs::write(path, data).unwrap();
    let tip = root.join("tip.checkpoint");
    let saved = fs::read(&tip).unwrap();
    fs::copy(root.join("branch.checkpoint"), &tip).unwrap();
    run(root, "stale");
    fs::write(tip, saved).unwrap();
    assert!(!root.join("tip.restored").exists());
    run(root, "restore");
    for name in ["branch", "tip"] {
        let before = fs::read(root.join(format!("{name}.live"))).unwrap();
        let after = fs::read(root.join(format!("{name}.restored"))).unwrap();
        assert_eq!(before, after);
    }
    println!("ARCHIVE children=6 objects=6 stale=1 missing=1 corrupt=2 resumed=49");
}
