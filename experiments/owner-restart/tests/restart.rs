//! Real process termination, disposable compute directories, and one mock
//! decision driver. No database durability, network, or client ACK inference.
use ahadb_owner::{Baseline, Candidate, Claim, Error, Head, Member, Owner, Reply, Row};
use std::{
    env,
    fs::{self, File},
    io::Write,
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    thread,
    time::{Duration, Instant},
};

const SCOPE: [u8; 32] = [41; 32];
const TIMEOUT: Duration = Duration::from_secs(45);
const PAUSE: Duration = Duration::from_millis(10);

fn requests() -> [Claim; 3] {
    [3_u16, 2, 1].map(|task| Claim {
        token: (200 + u128::from(task)).try_into().unwrap(),
        task,
        expected: u32::from(task == 2),
    })
}

fn save(path: &Path, bytes: &[u8]) {
    let mut file = File::create_new(path).unwrap();
    file.write_all(bytes).unwrap();
    file.sync_all().unwrap();
}

// This fixture fixes the request list and initial schema before starting the
// worker. Persist only its returned payloads and exact, ordered log fragments.
// The mock driver never executes SQL to reconstruct a missing reply.
fn writer(driver: &Path) {
    let mut owner = Owner::bootstrap(SCOPE, 3).unwrap();
    let group = owner.prepare(&requests()).unwrap();
    assert_eq!(owner.head().unwrap(), group.base);
    assert!(owner.rows().unwrap().iter().all(|r| r.version == 0));
    save(&driver.join("base"), &owner.baseline().image);
    save(&driver.join("root"), &group.base.root);
    assert_eq!(group.members.len(), requests().len());
    let mut end = 0;
    for (i, (m, request)) in group.members.iter().zip(requests()).enumerate() {
        assert_eq!(m.claim, request);
        assert_eq!(m.offset, end);
        assert_eq!(m.delta.is_empty(), i == 1);
        assert_eq!(matches!(m.reply, Reply::Miss(_)), i == 1);
        save(&driver.join(format!("reply-{i}")), &m.reply.bytes());
        save(&driver.join(format!("delta-{i}")), &m.delta);
        end += m.delta.len() as u64;
    }
    save(&driver.join("proposal"), &group.commitment().unwrap().root);
    save(&driver.join("sealed"), &[]);
    let deadline = Instant::now() + TIMEOUT;
    while !driver.join("apply").exists() {
        assert!(
            Instant::now() < deadline,
            "driver never released local apply"
        );
        thread::sleep(PAUSE);
    }
    let approved = target(driver);
    owner.apply(&group, approved).unwrap();
    assert_eq!(owner.head().unwrap(), approved);
    save(&driver.join("adopted"), &[]);
    // No reply sent. The parent must observe real process death.
    while Instant::now() < deadline {
        std::hint::black_box(&owner);
        thread::sleep(PAUSE);
    }
    panic!("writer was not terminated");
}

fn original(bytes: &[u8]) -> Reply {
    match bytes {
        [0, tail @ ..] => Reply::Miss(i64::from_be_bytes(tail.try_into().unwrap())),
        [1, tail @ ..] => Reply::Updated(Row {
            task: u16::from_be_bytes(tail[..2].try_into().unwrap()),
            version: u32::from_be_bytes(tail[2..6].try_into().unwrap()),
            stamp: i64::from_be_bytes(tail[6..].try_into().unwrap()),
        }),
        _ => panic!("invalid result envelope"),
    }
}

fn staged(driver: &Path) -> (Baseline, Candidate) {
    let seed = Baseline {
        scope: SCOPE,
        tasks: 3,
        image: fs::read(driver.join("base")).unwrap().into(),
    };
    let base = seed.head().unwrap();
    assert_eq!(base.root.as_slice(), fs::read(driver.join("root")).unwrap());
    let mut end = 0;
    let members = requests()
        .into_iter()
        .enumerate()
        .map(|(i, claim)| {
            let reply = fs::read(driver.join(format!("reply-{i}"))).unwrap();
            let delta = fs::read(driver.join(format!("delta-{i}"))).unwrap();
            let offset = end;
            end += delta.len() as u64;
            let decoded = original(&reply);
            assert_eq!(decoded.bytes(), reply);
            Member {
                claim,
                reply: decoded,
                offset,
                delta: delta.into(),
            }
        })
        .collect();
    let group = Candidate { base, members };
    assert_eq!(
        group.commitment().unwrap().root.as_slice(),
        fs::read(driver.join("proposal")).unwrap()
    );
    (seed, group)
}

fn target(driver: &Path) -> Head {
    let bytes = fs::read(driver.join("decision")).unwrap();
    Head {
        cut: u64::from_be_bytes(bytes[..8].try_into().unwrap()),
        root: bytes[8..].try_into().unwrap(),
    }
}

fn restart(driver: &Path) {
    let expected = target(driver);
    let (seed, group) = staged(driver);
    let commands = std::slice::from_ref(&group);
    if expected.cut == 0 {
        assert!(matches!(
            Owner::recover(seed.clone(), commands, expected),
            Err(Error::Inconsistent)
        ));
        let fresh = Owner::recover(seed, &[], expected).unwrap();
        assert_eq!(fresh.head().unwrap(), expected);
        assert!(
            fresh
                .rows()
                .unwrap()
                .iter()
                .all(|row| row.version == 0 && row.stamp == 0)
        );
    } else {
        assert!(matches!(
            Owner::recover(seed.clone(), &[], expected),
            Err(Error::Inconsistent)
        ));
        let mut short = group.clone();
        let last = short.members.last_mut().unwrap();
        last.delta = last.delta[..last.delta.len() - 1].into();
        assert!(matches!(
            Owner::recover(seed.clone(), &[short], expected),
            Err(Error::Inconsistent)
        ));
        let fresh = Owner::recover(seed, commands, expected).unwrap();
        assert_eq!(fresh.head().unwrap(), expected);
        for member in &group.members {
            let row = fresh.rows().unwrap()[usize::from(member.claim.task - 1)];
            match member.reply {
                Reply::Updated(returned) => assert_eq!(row, returned),
                Reply::Miss(_) => assert_eq!((row.version, row.stamp), (0, 0)),
            }
        }
    }
    save(&driver.join("verified"), &expected.root);
}

struct Process(Child);

impl Process {
    fn spawn(role: &str, driver: &Path, scratch: &Path) -> Self {
        let child = Command::new(env::current_exe().unwrap())
            .args([
                "--exact",
                "process_death_at_three_boundaries",
                "--nocapture",
                "--test-threads=1",
            ])
            .env("AHADB_OWNER_TEST_ROLE", role)
            .env("AHADB_OWNER_TEST_DRIVER", driver)
            .env("TMPDIR", scratch)
            .env("TEMP", scratch)
            .env("TMP", scratch)
            .current_dir(scratch)
            .stdout(Stdio::null())
            .spawn()
            .unwrap();
        Self(child)
    }

    fn until(&mut self, marker: &Path) {
        let deadline = Instant::now() + TIMEOUT;
        while !marker.exists() {
            assert_eq!(
                self.0.try_wait().unwrap(),
                None,
                "child exited before {marker:?}"
            );
            assert!(Instant::now() < deadline, "timeout waiting for {marker:?}");
            thread::sleep(PAUSE);
        }
    }

    fn assert_success(&mut self) {
        let deadline = Instant::now() + TIMEOUT;
        loop {
            if let Some(status) = self.0.try_wait().unwrap() {
                assert!(status.success(), "{status}");
                return;
            }
            assert!(Instant::now() < deadline, "recovery timed out");
            thread::sleep(PAUSE);
        }
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
fn process_death_at_three_boundaries() {
    if let Ok(role) = env::var("AHADB_OWNER_TEST_ROLE") {
        let driver = PathBuf::from(env::var_os("AHADB_OWNER_TEST_DRIVER").unwrap());
        return match role.as_str() {
            "writer" => writer(&driver),
            "restart" => restart(&driver),
            _ => panic!("invalid child role"),
        };
    }
    for boundary in ["prepared", "approved", "adopted"] {
        let driver = tempfile::tempdir().unwrap();
        let dir = driver.path();
        let scratch = tempfile::tempdir().unwrap();
        let mut original = Process::spawn("writer", dir, scratch.path());
        original.until(&dir.join("sealed"));
        let (_, group) = staged(dir);
        let approved = if boundary == "prepared" {
            group.base
        } else {
            group.commitment().unwrap()
        };
        let mut bytes = approved.cut.to_be_bytes().to_vec();
        bytes.extend_from_slice(&approved.root);
        save(&dir.join("decision"), &bytes);
        if boundary == "adopted" {
            save(&dir.join("apply"), &[]);
            original.until(&dir.join("adopted"));
        }
        original.0.kill().unwrap();
        let status = original.0.wait().unwrap();
        assert!(!status.success());
        #[cfg(unix)]
        {
            use std::os::unix::process::ExitStatusExt;
            assert_eq!(status.signal(), Some(9), "writer did not receive SIGKILL");
        }
        assert_eq!(dir.join("adopted").exists(), boundary == "adopted");
        scratch.close().unwrap();
        let replacement = tempfile::tempdir().unwrap();
        let mut fresh = Process::spawn("restart", dir, replacement.path());
        fresh.assert_success();
        assert_eq!(fs::read(dir.join("verified")).unwrap(), approved.root);
        replacement.close().unwrap();
    }
}
