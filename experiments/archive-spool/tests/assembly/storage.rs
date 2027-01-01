//! Test-only immutability fixture. The actual archiver owns transfer,
//! readback, control flow, cost accounting and projection verification.
use crate::support::{Files, sandbox, stream};
use ahadb_archive::{Create, Creation, Fault, Get};
use ahadb_archiver::{Agent, Backend, Completion, Error, Plan, Result};
use ahadb_transaction::{Digest, Replay, Seed};
use std::{
    path::PathBuf,
    sync::mpsc::{Receiver, SyncSender, sync_channel},
    thread,
    time::{Duration, Instant},
};

const DEADLINE: Duration = Duration::from_secs(45);

pub struct Hook {
    arrived: Receiver<()>,
    release: SyncSender<()>,
}
impl Hook {
    pub fn wait(&self) {
        self.arrived
            .recv_timeout(DEADLINE)
            .expect("worker failed to reach PUT")
    }
    pub fn release(self) {
        self.release
            .send(())
            .expect("deadline passed before foreground completed")
    }
}

struct Gate {
    arrived: SyncSender<()>,
    release: Receiver<()>,
}

pub struct Endpoint {
    path: PathBuf,
    stall: Option<Gate>,
    lose: bool,
}
impl Get for Endpoint {
    fn get_exact(&mut self, key: &str, n: usize) -> std::result::Result<Vec<u8>, Fault> {
        Files::new(&self.path).get_exact(key, n)
    }
}
impl Create for Endpoint {
    fn create_if_absent(&mut self, key: &str, body: &[u8]) -> std::result::Result<Creation, Fault> {
        if let Some(gate) = self.stall.take() {
            gate.arrived.send(()).unwrap();
            gate.release
                .recv_timeout(DEADLINE)
                .expect("blocked PUT not released");
            return Err(Fault::Unavailable);
        }
        let mut store = Files::new(&self.path);
        store.lose_reply = std::mem::take(&mut self.lose);
        store.create_if_absent(key, body)
    }
}

pub struct Service {
    seed: Seed,
    expected: Digest,
    path: PathBuf,
    gate: Option<Gate>,
    writable: bool,
}
impl Service {
    pub fn new(seed: Seed, expected: Digest, path: PathBuf, writable: bool) -> Self {
        Self {
            seed,
            expected,
            path,
            gate: None,
            writable,
        }
    }
    pub fn pause(&mut self) -> Hook {
        let (arrived, seen) = sync_channel(1);
        let (unblock, release) = sync_channel(1);
        self.gate = Some(Gate { arrived, release });
        Hook {
            arrived: seen,
            release: unblock,
        }
    }
}
impl Backend for Service {
    type Reader = Endpoint;
    type Writer = Endpoint;
    type Sandbox = Replay;
    fn reader(&mut self, _: Plan) -> Result<Endpoint> {
        Ok(Endpoint {
            path: self.path.clone(),
            stall: None,
            lose: false,
        })
    }
    fn writer(&mut self, _: Plan) -> Result<Endpoint> {
        if !self.writable {
            return Err(Error::Revoked);
        }
        Ok(Endpoint {
            path: self.path.clone(),
            stall: self.gate.take(),
            lose: true,
        })
    }
    fn isolate(&mut self, plan: Plan) -> Result<Replay> {
        assert_eq!(plan.window().stream(), stream(&self.seed));
        Ok(sandbox(&self.seed, self.expected, plan.window()))
    }
}

pub fn wait(agent: &mut Agent) -> Result<Completion> {
    let until = Instant::now() + DEADLINE;
    loop {
        if let Some(completion) = agent.try_poll()? {
            return Ok(completion);
        }
        assert!(Instant::now() < until, "worker deadline");
        thread::sleep(Duration::from_millis(1));
    }
}
