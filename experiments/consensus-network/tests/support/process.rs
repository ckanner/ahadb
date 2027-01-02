use super::*;
use nix::sys::signal::{Signal, kill};
use nix::sys::wait::{WaitPidFlag, WaitStatus, waitpid};
use nix::unistd::Pid;
use std::io::ErrorKind;
use std::net::{Ipv4Addr, SocketAddr, TcpListener};
use std::os::unix::process::ExitStatusExt;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::thread;
use std::time::Instant;

const CHILD: &str = "AHADB_CONSENSUS_NETWORK_CHILD";
const TEST: &str = "three_process_partition_and_recovery";
const START_TIMEOUT: Duration = Duration::from_secs(30);

fn connect(port: u16) -> TcpStream {
    let peer = SocketAddr::from((Ipv4Addr::LOCALHOST, port));
    let socket = TcpStream::connect_timeout(&peer, IO_TIMEOUT).unwrap();
    configure(&socket, Duration::from_secs(60));
    socket
}

pub fn run_if_child() -> bool {
    let Ok(config) = std::env::var(CHILD) else {
        return false;
    };
    let (node, boot, create, control_port, data_port): (u64, u64, bool, u16, u16) =
        serde_json::from_str(&config).unwrap();
    let cwd = std::env::current_dir().unwrap();
    assert_eq!(
        cwd.as_os_str(),
        std::env::var_os("AHADB_CONSENSUS_DIR").unwrap()
    );
    let mut control = connect(control_port);
    let mut data = connect(data_port);
    let pid = std::process::id();
    send(&mut data, &(pid, node, boot));
    let open = if create { Host::create } else { Host::recover };
    let host = open(
        &cwd.join("volume"),
        identity(node),
        &GROUPS,
        Id::new(boot.into()).unwrap(),
        Observer::default(),
    );
    match host {
        Err(err) => {
            send(&mut control, &Reply::Failed(err.into()));
            true
        }
        Ok(host) => {
            send(&mut control, &Reply::Started { node, boot, pid });
            serve(host, control, data)
        }
    }
}

// Unwind paths must not leave child processes or file locks behind.
struct Guard(Child);

impl Drop for Guard {
    fn drop(&mut self) {
        if let Ok(None) = self.0.try_wait() {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
}

fn accept(listener: TcpListener, child: &mut Guard) -> TcpStream {
    listener.set_nonblocking(true).unwrap();
    let until = Instant::now() + START_TIMEOUT;
    loop {
        match listener.accept() {
            Ok((socket, peer)) => {
                assert!(peer.ip().is_loopback());
                configure(&socket, IO_TIMEOUT);
                return socket;
            }
            Err(e) if e.kind() == ErrorKind::WouldBlock => {
                assert!(
                    child.0.try_wait().unwrap().is_none(),
                    "child exited before bind"
                );
                assert!(Instant::now() < until, "child startup timed out");
                thread::sleep(Duration::from_millis(3));
            }
            Err(e) => panic!("loopback accept failed: {e}"),
        }
    }
}

pub(super) struct Process {
    child: Guard,
    control: TcpStream,
    data: TcpStream,
    pub(super) boot: u64,
}

impl Process {
    pub(super) fn launch(dir: &Path, node: u64, boot: u64, create: bool) -> Result<Self, Fault> {
        let ctl = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let raw = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let args = (
            node,
            boot,
            create,
            ctl.local_addr().unwrap().port(),
            raw.local_addr().unwrap().port(),
        );
        let start = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", TEST, "--nocapture", "--test-threads=1"])
            .current_dir(dir)
            .env(CHILD, serde_json::to_string(&args).unwrap())
            .env("AHADB_CONSENSUS_DIR", dir.canonicalize().unwrap())
            .stdout(Stdio::null())
            .spawn()
            .unwrap();
        let mut child = Guard(start);
        let mut control = accept(ctl, &mut child);
        let mut data = accept(raw, &mut child);
        let hello: (u32, u64, u64) = receive(&mut data);
        assert_eq!(hello, (child.0.id(), node, boot));
        match receive(&mut control) {
            Reply::Started {
                node: id,
                boot: generation,
                pid,
            } => {
                assert_eq!(hello, (pid, id, generation));
                Ok(Self {
                    child,
                    control,
                    data,
                    boot,
                })
            }
            Reply::Failed(why) => {
                let until = Instant::now() + IO_TIMEOUT;
                loop {
                    if let Some(status) = child.0.try_wait().unwrap() {
                        assert!(status.success());
                        return Err(why);
                    }
                    assert!(Instant::now() < until, "failed open did not exit");
                    thread::sleep(Duration::from_millis(3));
                }
            }
            other => panic!("startup reply: {other:?}"),
        }
    }

    pub(super) fn request(&mut self, slot: usize, action: Action, frame: Option<&[u8]>) -> Reply {
        assert_eq!(matches!(action, Action::Receive(_)), frame.is_some());
        send(&mut self.control, &(slot, action));
        if let Some(bytes) = frame {
            write_frame(&mut self.data, bytes, DATA_CAP);
        }
        receive(&mut self.control)
    }

    pub(super) fn packet(&mut self) -> Vec<u8> {
        read_frame(&mut self.data, DATA_CAP)
    }

    fn pid(&self) -> Pid {
        Pid::from_raw(self.child.0.id() as i32)
    }

    pub(super) fn pause(&self) {
        let pid = self.pid();
        kill(pid, Signal::SIGSTOP).unwrap();
        let until = Instant::now() + IO_TIMEOUT;
        loop {
            match waitpid(pid, Some(WaitPidFlag::WNOHANG | WaitPidFlag::WUNTRACED)).unwrap() {
                WaitStatus::Stopped(id, Signal::SIGSTOP) if id == pid => return,
                WaitStatus::StillAlive if Instant::now() < until => {
                    thread::sleep(Duration::from_millis(2))
                }
                state => panic!("could not pause writer: {state:?}"),
            }
        }
    }

    pub(super) fn resume(&self) {
        kill(self.pid(), Signal::SIGCONT).unwrap();
    }

    pub(super) fn crash(mut self) {
        self.child.0.kill().unwrap();
        assert_eq!(self.child.0.wait().unwrap().signal(), Some(9));
    }
}
