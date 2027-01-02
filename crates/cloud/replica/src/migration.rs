//! Local control capability. Only the trusted installer gets a sender.
//! One bounded queue per group, with the same wakeup as its dispatch inbox.
use super::*;
use ahadb_transaction::{Freeze, Scope};
use tokio::sync::{mpsc, oneshot};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Boundary {
    Open,
    Frozen {
        decision: Freeze,
        cut: u64,
        root: Digest,
    },
}

#[derive(Clone)]
pub struct Coordinator {
    ready: Arc<Notify>,
    send: mpsc::Sender<Call>,
}

impl Coordinator {
    /// None inspects. Some(id) requests a first permanent freeze if still
    /// open. Lost or absent receivers never imply a decision either way.
    pub fn submit(&self, scope: Scope, freeze: Option<Id>) -> Option<oneshot::Receiver<Boundary>> {
        let (reply, result) = oneshot::channel();
        let phase = freeze.map_or(Phase::Inspect, Phase::Start);
        self.send
            .try_send(Call {
                scope,
                phase,
                reply,
            })
            .ok()?;
        self.ready.notify_one();
        Some(result)
    }
}

enum Phase {
    Inspect,
    Start(Id),
    Propose(Box<Head>, Id),
    Confirm,
}

pub(super) struct Call {
    scope: Scope,
    phase: Phase,
    reply: oneshot::Sender<Boundary>,
}

pub(super) struct Lane {
    send: mpsc::Sender<Call>,
    recv: mpsc::Receiver<Call>,
}

impl Lane {
    pub(super) fn new() -> Self {
        let (send, recv) = mpsc::channel(1);
        Self { send, recv }
    }

    pub(super) fn coordinator(&self, ready: Arc<Notify>) -> Coordinator {
        Coordinator {
            ready,
            send: self.send.clone(),
        }
    }

    pub(super) fn take(&mut self) -> Option<Call> {
        self.recv.try_recv().ok()
    }
}

impl Call {
    /// The caller must wait for the previous read or proposal to finish.
    /// Once submitted, a command is never withdrawn or submitted again.
    pub(super) fn next(&mut self) -> Option<Plan> {
        if self.reply.is_closed() {
            return None;
        }
        if let Phase::Propose(head, id) = &self.phase {
            let plan = Plan::Control(**head, Control::Freeze(*id));
            self.phase = Phase::Confirm;
            return Some(plan);
        }
        Some(Plan::Boundary)
    }

    pub(super) fn observe(mut self, head: Head, frozen: Option<Freeze>) -> Option<Self> {
        if head.authority.scope != self.scope {
            return None;
        }
        let result = match (frozen, &self.phase) {
            (Some(decision), _) => Boundary::Frozen {
                decision,
                cut: head.cut,
                root: head.root,
            },
            (None, Phase::Inspect) => Boundary::Open,
            (None, Phase::Start(id)) => {
                self.phase = Phase::Propose(Box::new(head), *id);
                return Some(self);
            }
            // An unconfirmed or rejected freeze is not an OPEN response.
            _ => return None,
        };
        let _ = self.reply.send(result);
        None
    }
}
