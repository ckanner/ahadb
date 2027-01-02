//! A fresh executable, SQL scratch directory and boot ID per incarnation.
//! The only directory reused by a replica is its local log volume.
use super::*;
use serde::de::DeserializeOwned;
use std::{
    env,
    io::{ErrorKind, Read, Write as _},
    net::{Ipv4Addr, TcpListener, TcpStream},
    os::unix::process::ExitStatusExt,
    path::Path,
    process::{Child, Command},
    time::{Duration, Instant},
};
use tempfile::TempDir;

const CHILD: &str = "AHADB_TX_RESTART_CHILD";
const MAX_FRAME: usize = 8 << 20;
const WAIT: Duration = Duration::from_secs(20);

fn socket(stream: TcpStream, timeout: Duration) -> TcpStream {
    stream.set_nonblocking(false).unwrap();
    stream.set_nodelay(true).unwrap();
    stream.set_read_timeout(Some(timeout)).unwrap();
    stream.set_write_timeout(Some(timeout)).unwrap();
    stream
}

fn send<T: Serialize>(stream: &mut TcpStream, message: &T) {
    let body = serde_json::to_vec(message).unwrap();
    assert!(body.len() <= MAX_FRAME);
    stream
        .write_all(&(body.len() as u32).to_be_bytes())
        .unwrap();
    stream.write_all(&body).unwrap();
}

fn recv<T: DeserializeOwned>(stream: &mut TcpStream) -> T {
    let mut size = [0; 4];
    stream.read_exact(&mut size).unwrap();
    let n = u32::from_be_bytes(size) as usize;
    assert!((1..=MAX_FRAME).contains(&n));
    let mut body = vec![0; n];
    stream.read_exact(&mut body).unwrap();
    serde_json::from_slice(&body).unwrap()
}

#[derive(Serialize, Deserialize)]
struct Install {
    scope: Digest,
    tasks: u16,
    image: Box<[u8]>,
    expected: Digest,
    #[serde(with = "Mode")]
    mode: Open,
}

fn open(node: u64, boot: u64, install: Install) -> ahadb_transaction::Result<(Node, Digest)> {
    let baseline = Baseline {
        scope: install.scope,
        tasks: install.tasks,
        image: install.image,
    };
    let seed = Seed::from_baseline(authority(), windows(), limits(), baseline)?;
    let digest = seed.digest();
    let path = env::current_dir().unwrap().parent().unwrap().join("volume");
    Node::open(
        &path,
        identity(node),
        id(boot.into()),
        seed,
        install.expected,
        install.mode,
    )
    .map(|db| (db, digest))
}

struct Worker {
    node: u64,
    db: Node,
    lose: Option<ReadId>,
}

impl Worker {
    fn handle(&mut self, action: Action) -> ahadb_transaction::Result<ResultFrame> {
        let lose = matches!(action, Action::Read(Ask::LoseReply(_)));
        let out = match action {
            Action::Status => {
                let s = self.db.status()?;
                return Ok(ResultFrame::Status(Status {
                    leader: s.leader,
                    ready: s.ready,
                    applied: s.applied,
                    progress: s.progress,
                }));
            }
            Action::Campaign => self.db.campaign()?,
            Action::Tick => self.db.tick()?,
            Action::Receive(from, frame) => self.db.receive(from, frame.incoming())?,
            Action::Read(ask) => self.db.read(ask.query())?,
            Action::Write(base, attempts) => {
                let writes: Vec<_> = attempts.into_iter().map(Attempt::typed).collect();
                self.db.write(base, &writes)?
            }
            Action::Control(base, change) => self.db.control(base, change)?,
            Action::Cancel(base, attempt) => {
                self.db
                    .cancel(base.authority, attempt.subject, attempt.typed().request)?
            }
        };
        if lose {
            assert!(self.lose.replace(out.read.unwrap()).is_none());
        }
        let answer = out.answer.map(|(tag, reply)| {
            let hidden = self.lose.take().is_some_and(|pending| {
                assert_eq!(pending, tag);
                true
            });
            (tag.into(), Box::new(Seen::observe(reply, hidden)))
        });
        assert!(out.packets.len() <= 64);
        Ok(ResultFrame::Step {
            frames: out
                .packets
                .into_iter()
                .map(|p| Frame::outgoing(self.node, p))
                .collect(),
            ticket: out.admission.map(SavedTicket),
            read: out.read.map(Into::into),
            answer,
        })
    }
}

// The sole integration test also serves as the child process entry point.
pub fn run_child() -> bool {
    let Ok(value) = env::var(CHILD) else {
        return false;
    };
    let (node, boot, port): (u64, u64, u16) = serde_json::from_str(&value).unwrap();
    let peer = (Ipv4Addr::LOCALHOST, port).into();
    let mut socket = socket(TcpStream::connect_timeout(&peer, WAIT).unwrap(), WAIT * 6);
    let install: Install = recv(&mut socket);
    let (db, digest) = match open(node, boot, install) {
        Ok(opened) => opened,
        Err(error) => {
            send(&mut socket, &ResultFrame::Failed(error.into()));
            return true;
        }
    };
    let mut worker = Worker {
        node,
        db,
        lose: None,
    };
    send(
        &mut socket,
        &ResultFrame::Started(std::process::id(), node, boot, digest),
    );
    loop {
        let reply = worker
            .handle(recv(&mut socket))
            .unwrap_or_else(|e| ResultFrame::Failed(e.into()));
        send(&mut socket, &reply);
    }
}

struct Guard(Child);
impl Drop for Guard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

pub(super) struct Process {
    child: Guard,
    stream: TcpStream,
    pub boot: u64,
    scratch: TempDir,
}

impl Process {
    pub fn launch(
        dir: &Path,
        node: u64,
        boot: u64,
        seed: &Seed,
        expected: Digest,
        mode: Open,
    ) -> Result<Self, Fault> {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        listener.set_nonblocking(true).unwrap();
        let port = listener.local_addr().unwrap().port();
        let scratch = TempDir::new_in(dir).unwrap();
        let mut child = Guard(
            Command::new(env::current_exe().unwrap())
                .args([
                    "--exact",
                    "transaction_history_survives_process_loss",
                    "--nocapture",
                    "--test-threads=1",
                ])
                .current_dir(scratch.path())
                .stdout(std::process::Stdio::null())
                .env("TMPDIR", scratch.path())
                .env(CHILD, serde_json::to_string(&(node, boot, port)).unwrap())
                .spawn()
                .unwrap(),
        );
        let deadline = Instant::now() + WAIT;
        let mut stream = loop {
            assert!(Instant::now() < deadline, "worker startup timeout");
            assert_eq!(child.0.try_wait().unwrap(), None, "worker exited early");
            match listener.accept() {
                Ok((s, remote)) => {
                    assert!(remote.ip().is_loopback());
                    break socket(s, WAIT);
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => {
                    std::thread::sleep(Duration::from_millis(5))
                }
                Err(e) => panic!("listen failed: {e}"),
            }
        };
        let baseline = seed.baseline();
        send(
            &mut stream,
            &Install {
                scope: baseline.scope,
                tasks: baseline.tasks,
                image: baseline.image.clone(),
                expected,
                mode,
            },
        );
        match recv(&mut stream) {
            ResultFrame::Started(pid, n, b, digest) => {
                assert_eq!(
                    (pid, n, b, digest),
                    (child.0.id(), node, boot, seed.digest())
                );
                Ok(Self {
                    child,
                    stream,
                    boot,
                    scratch,
                })
            }
            ResultFrame::Failed(why) => {
                let deadline = Instant::now() + WAIT;
                while child.0.try_wait().unwrap().is_none() {
                    assert!(Instant::now() < deadline, "rejected worker did not exit");
                    std::thread::sleep(Duration::from_millis(5));
                }
                assert!(child.0.wait().unwrap().success());
                Err(why)
            }
            other => panic!("unexpected startup {other:?}"),
        }
    }

    pub fn exchange(&mut self, action: Action) -> ResultFrame {
        send(&mut self.stream, &action);
        recv(&mut self.stream)
    }

    pub fn pid(&self) -> u32 {
        self.child.0.id()
    }

    pub fn crash(mut self) {
        self.child.0.kill().unwrap();
        assert_eq!(self.child.0.wait().unwrap().signal(), Some(9));
        self.scratch.close().unwrap();
    }
}
