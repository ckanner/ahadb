//! One nonblocking control slot. Durable backlogs remain in separately
//! retained source directories, never in this channel or thread's stack.
use super::*;
use std::{
    io,
    num::NonZeroU64,
    sync::mpsc::{self, Receiver, SyncSender, TryRecvError},
    thread::{self, JoinHandle},
};
use transfer::{Checked, Permit};

/// Factories run on the dedicated worker. Readers and writers have separate
/// credentials and budgets. Each isolate is fresh and need not be Send.
pub trait Backend: Send + 'static {
    type Reader: Get;
    type Writer: Create;
    type Sandbox: Machine;
    fn reader(&mut self, plan: Plan) -> Result<Self::Reader>;
    fn writer(&mut self, plan: Plan) -> Result<Self::Writer>;
    fn isolate(&mut self, plan: Plan) -> Result<Self::Sandbox>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Position {
    pub index: NonZeroU64,
    pub pair: Pair,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Start<'a> {
    /// Independently authorized first window, never inferred from the bucket.
    Bootstrap(&'a Plan),
    /// Current ordered catalog position. Reopen remotely before any new work.
    Resume(&'a Position),
    /// Current external position and all independently pinned predecessors.
    Chain(&'a Position, &'a [Pair]),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Installation {
    /// The catalog commit index, distinct from the source log's index.
    pub index: NonZeroU64,
    /// Digest of the actual ordered comparison and installation command.
    pub decision: Digest,
}

#[derive(Debug)]
pub struct Completion {
    pub pair: Pair,
    pub proof: Verified,
    pub local: Cost,
    pub remote: Cost,
    /// Resume provides no proposal. A proposal needs a new catalog decision.
    pub proposal: Option<Digest>,
}

type Task = (Pair, source::Reader);
type Spawn = Box<dyn FnOnce() + Send + 'static>;

pub struct Agent {
    permit: Permit,
    thread: Option<JoinHandle<()>>,
    queue: SyncSender<Task>,
    replies: Receiver<Result<Checked>>,
    first: Plan,
    current: Option<Position>,
    opening: Option<NonZeroU64>,
    active: Option<Pair>,
    waiting: Option<Digest>,
    failed: bool,
}

impl Drop for Agent {
    fn drop(&mut self) {
        self.permit.revoke();
    }
}

fn command(previous: Option<Position>, next: Pair) -> Digest {
    let mut bytes = b"ahadb/remote-install/1\0".to_vec();
    if let Some(p) = previous {
        bytes.extend(p.index.get().to_be_bytes());
        bytes.extend(p.pair.digest());
    }
    bytes.extend(next.digest());
    image_digest(&bytes)
}

impl Agent {
    pub fn start(initial: Start<'_>, backend: impl Backend) -> Result<Self> {
        Self::launch(initial, backend, |run| {
            thread::Builder::new()
                .name("ahadb-archive".into())
                .spawn(run)
        })
    }

    pub(super) fn launch(
        initial: Start<'_>,
        mut backend: impl Backend,
        spawn: fn(Spawn) -> io::Result<JoinHandle<()>>,
    ) -> Result<Self> {
        let (queue, inbox) = mpsc::sync_channel::<Task>(1);
        let (outbox, replies) = mpsc::sync_channel(1);
        let permit = Permit::default();
        let guard = permit.clone();
        let (first, opening, active, chain) = match initial {
            Start::Bootstrap(plan) => {
                if plan.depth() != 0 {
                    return Err(Error::Dependency);
                }
                (*plan, None, None, Vec::new())
            }
            Start::Resume(p) => {
                if p.pair.plan.depth() != 0 {
                    return Err(Error::Dependency);
                }
                (p.pair.plan, Some(p.index), Some(p.pair), vec![p.pair])
            }
            Start::Chain(p, chain) => {
                if segment::endpoint(chain)? != p.pair {
                    return Err(Error::Dependency);
                }
                (p.pair.plan, Some(p.index), Some(p.pair), chain.to_vec())
            }
        };
        let run = move || {
            let mut cache = transfer::Cache::default();
            if active.is_some() {
                let checked = transfer::open(&mut backend, &guard, &chain, &mut cache);
                let _ = outbox.send(checked);
            }
            for (pair, mut local) in inbox {
                let checked = transfer::upload(&mut backend, &guard, pair, &mut local, &mut cache);
                let _ = outbox.send(checked);
            }
        };
        let thread = spawn(Box::new(run)).map_err(|_| Error::Offline)?;
        Ok(Self {
            permit,
            thread: Some(thread),
            queue,
            replies,
            first,
            current: None,
            opening,
            active,
            waiting: None,
            failed: false,
        })
    }

    fn ready(&self) -> Result<()> {
        if !self.permit.active() {
            return Err(Error::Revoked);
        }
        if self.failed {
            return Err(Error::Offline);
        }
        Ok(())
    }

    /// Call with the already pinned, explicitly chosen holder. A busy slot
    /// consumes nothing. No filesystem or network calls occur on this path.
    pub fn try_offer(&mut self, pair: Pair, holder: &Source) -> Result<()> {
        self.ready()?;
        if self.active.is_some() {
            return Err(Error::Busy);
        }
        if !pair.holders.contains(&holder.reader.member) {
            return Err(Error::Identity);
        }
        let ordered = match self.current {
            None => pair.plan == self.first,
            Some(prior) => pair.follows(prior.pair),
        };
        if !ordered {
            return Err(Error::Order);
        }
        self.queue
            .try_send((pair, holder.reader.clone()))
            .map_err(|_| Error::Offline)?;
        self.active = Some(pair);
        Ok(())
    }

    pub fn try_poll(&mut self) -> Result<Option<Completion>> {
        self.ready()?;
        if self.waiting.is_some() {
            return Ok(None);
        }
        let Some(pair) = self.active else {
            return Ok(None);
        };
        let reply = match self.replies.try_recv() {
            Ok(outcome) => outcome,
            Err(TryRecvError::Empty) => return Ok(None),
            Err(TryRecvError::Disconnected) => {
                self.failed = true;
                return Err(Error::Offline);
            }
        };
        let checked = match reply {
            Ok(checked) => checked,
            Err(e) => {
                self.active = None;
                self.failed = self.opening.is_some();
                return Err(e);
            }
        };
        if let Some(index) = self.opening.take() {
            self.current = Some(Position { index, pair });
            self.active = None;
        } else {
            self.waiting = Some(command(self.current, pair));
        }
        Ok(Some(Completion {
            pair,
            proof: checked.proof,
            local: checked.local,
            remote: checked.remote,
            proposal: self.waiting,
        }))
    }

    /// Supply the independent, authenticated catalog decision *after* the
    /// exact compare-and-set was durably ordered. Neither a client response
    /// nor a local custody pin can substitute for this decision.
    pub fn acknowledge(&mut self, ordered: Installation) -> Result<Position> {
        self.ready()?;
        if self.waiting != Some(ordered.decision)
            || self.current.is_some_and(|p| ordered.index <= p.index)
        {
            return Err(Error::Order);
        }
        let pair = self.active.take().expect("pending installation");
        self.waiting = None;
        let next = Position {
            index: ordered.index,
            pair,
        };
        self.current = Some(next);
        Ok(next)
    }

    pub fn position(&self) -> Option<Position> {
        self.current
    }
    pub fn revoke(&mut self) {
        self.permit.revoke();
    }

    /// Nonblocking retirement. Only a separate supervisor may join the
    /// returned handle. A blocked provider still needs a transport deadline.
    pub fn retire(mut self) -> JoinHandle<()> {
        self.revoke();
        self.thread.take().expect("owned worker")
    }
}
