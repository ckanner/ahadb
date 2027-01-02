//! Drive one fixed-voter transaction replica on its storage thread.
//! This crate has no credentials, timers, shared connection or async executor.
mod flow;
mod migration;
pub use migration::{Boundary, Coordinator};
mod rejoin;

use ahadb_consensus::Proof;
use ahadb_consensus::{Error as RaftError, Status};
use ahadb_dispatch::{Inbox, Item};
use ahadb_rotation::{self as rotation, Rotation};
pub use ahadb_rotation::{Attestor, Enrollment, Permit, Signature, Signatures, Workspace};
use ahadb_transaction::{
    Answer, Authority, Control, Digest, Envelope, Error, EventAnswer, EventError, EventQuery,
    EventWrite, Group, Head, Id, Identity, Lookup, Node, Open, Output, Query, ReadId, ReceiptCheck,
    Receipts, Result, Seed, Write, WriteTarget,
};
use flow::Flow;
use std::num::NonZeroU8;
use std::path::Path;
use std::sync::Arc;
use tokio::sync::Notify;

/// Election is suitable only for a fixed deployment in which all three voters
/// are explicitly authorized as potential SQL owners of the entire database.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Ownership {
    Pinned,
    Election,
}

pub struct Installation {
    pub identity: Identity,
    pub boot: Id,
    pub seed: Seed,
    pub expected: Digest,
    pub open: Open,
    pub ownership: Ownership,
    pub width: NonZeroU8,
}

pub struct Replica {
    node: Node,
    group: Group,
    inbox: Option<Inbox>,
    ready: Arc<Notify>,
    flow: Flow,
    rotation: Option<Rotation>,
}

pub struct Turn {
    /// True means the driver must schedule another bounded turn even if
    /// there was no outgoing packet and no further notification.
    pub again: bool,
    pub packets: Vec<Envelope>,
}

pub enum Input {
    Tick,
    Campaign,
    Receive {
        from: u64,
        packet: Box<Envelope>,
    },
    /// Do at most one unit of foreground or ownership work. Tick delivery
    /// and authenticated packet receipt are independent of this schedule.
    Poll,
}

enum Plan {
    Tick,
    Campaign,
    Receive(u64, Box<Envelope>),
    Inspect,
    Boundary,
    Control(Head, Control),
    Write(Head, Vec<Write>),
    Events(Head, Vec<EventWrite>),
    ReadEvent(Box<EventQuery>),
    Cancel(Authority, Lookup),
    Receipts(Vec<ReceiptCheck>),
}

impl Plan {
    fn issue(self, node: &mut Node) -> Result<Output> {
        match self {
            Self::Tick => node.tick(),
            Self::Campaign => node.campaign(),
            Self::Receive(from, packet) => node.receive(from, *packet),
            Self::Inspect => node.read(Query::Inspect),
            Self::Boundary => node.read(Query::FreezeStatus),
            Self::Control(head, change) => node.control(head, change),
            Self::Write(head, batch) => node.write(head, &batch),
            Self::Events(head, batch) => node.write_events(head, &batch),
            Self::ReadEvent(query) => node.read_events(*query),
            Self::Cancel(route, lookup) => node.cancel(route, lookup.subject, lookup.request),
            Self::Receipts(keys) => node.read_attempts(&keys),
        }
    }
}

impl Replica {
    pub fn open(path: &Path, install: Installation, inbox: Inbox) -> Result<Self> {
        let group = install.seed.group();
        let node = Node::open(
            path,
            install.identity,
            install.boot,
            install.seed,
            install.expected,
            install.open,
        )?;
        let flow = Flow::new(install.identity.node, install.ownership, install.width);
        Ok(Self {
            node,
            group,
            ready: inbox.notifier(),
            inbox: Some(inbox),
            flow,
            rotation: None,
        })
    }

    /// Use an independently durable rotation record. This is opt-in;
    /// Replica::open retains the original non-rolling installation.
    pub fn open_rotating(
        path: &Path,
        install: Installation,
        inbox: Inbox,
        workspace: Workspace,
    ) -> rotation::Result<Self> {
        let group = install.seed.group();
        let flow = Flow::new(install.identity.node, install.ownership, install.width);
        let ready = inbox.notifier();
        let boot = rotation::Boot {
            identity: install.identity,
            boot: install.boot,
            seed: install.seed,
            expected: install.expected,
            open: install.open,
        };
        let (node, rotation) = workspace.open(path, boot, ready.clone())?;
        Ok(Self {
            node,
            group,
            inbox: Some(inbox),
            ready,
            flow,
            rotation: Some(rotation),
        })
    }

    pub fn binding(&self) -> Option<(Identity, [Identity; 3], Digest)> {
        self.rotation
            .as_ref()
            .map(|r| (r.local(), r.members(), r.seed()))
    }

    pub fn accept_proof(&mut self, proof: Proof) -> Result<()> {
        let r = self.rotation.as_mut().ok_or(Error::Inconsistent)?;
        self.inbox.as_ref().ok_or(Error::Unavailable)?;
        r.receive(proof).map_err(|_| {
            self.inbox.take();
            self.flow.reset();
            Error::Inconsistent
        })
    }

    /// Independent of client admission. On failure, the owner must retire
    /// the entire replica before releasing another result or packet.
    pub fn rotate(&mut self, tick: bool) -> Result<[Option<Proof>; 2]> {
        let Some(r) = &mut self.rotation else {
            return Ok([None; 2]);
        };
        self.inbox.as_ref().ok_or(Error::Unavailable)?;
        r.poll(&mut self.node, tick).map_err(|_| {
            self.inbox.take();
            self.flow.reset();
            Error::Inconsistent
        })
    }

    pub fn group(&self) -> Group {
        self.group
    }

    /// Scoped to this exact group. Do not pass this to the SDK router.
    pub fn coordinator(&self) -> Coordinator {
        self.flow.controls.coordinator(self.ready.clone())
    }

    pub fn notifier(&self) -> Arc<Notify> {
        self.ready.clone()
    }

    /// For monitoring only. Status is never a reusable read barrier.
    pub fn status(&self) -> Result<Status> {
        self.inbox.as_ref().ok_or(Error::Unavailable)?;
        self.node.status()
    }

    /// The host must stop using this replica on error. It owns the authenticated
    /// route publisher, which returns true only for the exact approved view.
    /// A negative response leaves that database closed to new admissions.
    pub fn drive(
        &mut self,
        input: Input,
        publish: &mut dyn FnMut(Authority) -> bool,
    ) -> Result<Turn> {
        let Some(mut inbox) = self.inbox.take() else {
            return Err(Error::Unavailable);
        };
        let result = self.step(input, publish, &mut inbox);
        if result.is_ok() {
            self.inbox = Some(inbox);
        } else {
            self.flow.reset();
        }
        result
    }

    fn step(
        &mut self,
        input: Input,
        publish: &mut dyn FnMut(Authority) -> bool,
        inbox: &mut Inbox,
    ) -> Result<Turn> {
        let plan = match input {
            Input::Tick => Plan::Tick,
            Input::Campaign => Plan::Campaign,
            Input::Receive { from, packet } => Plan::Receive(from, packet),
            Input::Poll => {
                let status = self.node.status()?;
                let next = self.flow.next(status, inbox, publish);
                match next {
                    flow::Step::Continue(plan) => plan,
                    flow::Step::Break(again) => {
                        return Ok(Turn {
                            again,
                            packets: Vec::new(),
                        });
                    }
                }
            }
        };
        let request = matches!(
            plan,
            Plan::Write(..)
                | Plan::Events(..)
                | Plan::Cancel(..)
                | Plan::Control(_, Control::Freeze(_))
        );
        let outcome = plan.issue(&mut self.node);
        let status = self.node.status()?;
        if let Some(rotation) = &mut self.rotation {
            rotation
                .observe(status.progress)
                .map_err(|_| Error::Inconsistent)?;
        }
        self.flow.finish(request, outcome, status)
    }
}
