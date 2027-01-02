use super::*;
use ahadb_transaction::{EventAnswer, EventError, EventQuery, Head};

/// A trusted owner may only answer with the result of this item's own fresh
/// lookup. Dropping without an answer, including during shutdown, means UNKNOWN.
pub struct Item {
    pub(super) route: Authority,
    pub(super) work: Work,
    pub(super) payload: Option<Payload>,
    pub(super) projects: Arc<ProjectPolicy>,
    pub(super) reply: oneshot::Sender<Reply>,
}

impl Item {
    pub fn deadline(&self) -> Instant {
        self.work.deadline()
    }

    pub fn current(&self) -> Result<Authority, Reject> {
        let route = self.work.current()?;
        if !self.allowed(self.work.action()) {
            return Err(Reject::Denied);
        }
        Ok(route)
    }

    fn allowed(&self, right: Access) -> bool {
        self.payload
            .as_ref()
            .and_then(Payload::project)
            .is_none_or(|project| {
                (self.projects)(self.route, self.work.request().key.subject, project, right)
            })
    }

    pub fn is_cancel(&self) -> bool {
        self.work.action() == Access::Cancel
    }

    pub fn write(&self) -> Option<Write> {
        match (&self.payload, self.work.action()) {
            (Some(Payload::Plain(claim)), Access::Write) => Some(Write {
                claim: *claim,
                request: self.work.request(),
            }),
            _ => None,
        }
    }

    pub fn event_write(&self) -> Option<&EventWrite> {
        match (&self.payload, self.work.action()) {
            (Some(Payload::Event(write)), Access::Write) => Some(write),
            _ => None,
        }
    }

    /// Bind client-visible reads to the owner's confirmed head. Never issue
    /// local consumer installation or delivery on behalf of an API caller.
    pub fn event_query(&self, head: Head) -> Option<EventQuery> {
        match &self.payload {
            Some(Payload::Read(read)) if head.authority == self.route => {
                Some(read.bind(head, self.work.request().key.subject))
            }
            _ => None,
        }
    }

    /// Correlation of this exact pending query and ReadId is the trusted
    /// owner's responsibility. The immutable grant must still be current.
    pub fn complete_query(self, head: Head, answer: Result<EventAnswer, EventError>) {
        let Some(Payload::Read(read)) = &self.payload else {
            return;
        };
        let result = match self.current() {
            Ok(route) if route == head.authority => read.encode(head, self.work.request(), answer),
            Err(Reject::Denied) => Err(Outcome::Denied),
            _ => Err(Outcome::Unknown),
        };
        let _ = self.reply.send(result);
    }

    /// Used for transactions, explicit cancellations and original receipt
    /// queries alike. No proposal response can substitute for the lookup.
    pub fn lookup(&self) -> Query {
        let ahadb_transaction::Lookup {
            scope,
            subject,
            request,
        } = self.receipt();
        Query::Lookup {
            scope,
            subject,
            request,
        }
    }

    /// Preserve authenticated authority, principal and identity before ReadIndex.
    pub fn receipt(&self) -> ahadb_transaction::Lookup {
        let request = self.work.request();
        ahadb_transaction::Lookup {
            scope: self.route.scope,
            subject: request.key.subject,
            request,
        }
    }

    /// Can only be called while this attempt is known never to have been proposed.
    pub fn refuse(self) {
        let _ = self.reply.send(Err(Outcome::NotAdmitted));
    }

    /// The owner supplies the exact authority and correlated authoritative
    /// lookup. Re-check policy, owner, generation and deadline at disclosure.
    pub fn complete(self, authority: Authority, decision: Decision) {
        if self.work.action() == Access::Query || decision.lookup != self.receipt() {
            return;
        }
        let result = match self.current() {
            Ok(view) if view == authority => match decision.result {
                Ok(Answer::Committed(_))
                    if (decision.requires_original && self.payload.is_none())
                        || (self.is_cancel()
                            && (self.work.current_for(Access::Lookup) != Ok(authority)
                                || !self.allowed(Access::Lookup))) =>
                {
                    Err(Outcome::Denied)
                }
                Ok(Answer::Committed(receipt)) => Ok(receipt.json().into_boxed_slice()),
                Ok(Answer::Cancelled) => Err(Outcome::Cancelled),
                // The fresh barrier ruled out an admitted mutation. Keep
                // the lookup API conservative even for a frozen database.
                Ok(Answer::FrozenAbsent) if self.work.action() != Access::Lookup => {
                    Err(Outcome::NotAdmitted)
                }
                Err(Reason::IdentityMismatch) => Err(Outcome::IdentityMismatch),
                Err(Reason::Denied) => Err(Outcome::Denied),
                _ => Err(Outcome::Unknown),
            },
            Err(Reject::Denied) => Err(Outcome::Denied),
            _ => Err(Outcome::Unknown),
        };
        let _ = self.reply.send(result);
    }
}

#[derive(Clone, Copy)]
enum Lane {
    Control,
    Data,
    Query,
}

/// One bounded turn per ready lane. A query never waits in the receipt
/// queue. All buffered items still own their admission slots.
pub struct Inbox {
    data: mpsc::Receiver<Item>,
    queries: mpsc::Receiver<Item>,
    control: mpsc::Receiver<Item>,
    ready: Arc<Notify>,
    held: Option<Item>,
    lane: Lane,
}

impl Inbox {
    pub(super) fn new(
        data: mpsc::Receiver<Item>,
        queries: mpsc::Receiver<Item>,
        control: mpsc::Receiver<Item>,
        ready: Arc<Notify>,
    ) -> Self {
        Self {
            data,
            queries,
            control,
            ready,
            held: None,
            lane: Lane::Control,
        }
    }

    /// Register before polling. Notifications may coalesce, so always drain
    /// until None or schedule an immediate continuation after a bounded turn.
    pub fn notifier(&self) -> Arc<Notify> {
        self.ready.clone()
    }

    /// Do not merge two claims on the same task, request or business operation.
    /// Preserve arrival order on contention. The caller can shrink the limit,
    /// for example when the remaining tenant quota is smaller than the SQL cap.
    pub fn take(&mut self, limit: NonZeroU8) -> Vec<Item> {
        for _ in 0..3 {
            let batch = match self.lane {
                Lane::Control => {
                    self.lane = Lane::Data;
                    self.control.try_recv().into_iter().collect()
                }
                Lane::Data => {
                    self.lane = Lane::Query;
                    self.writes(limit)
                }
                Lane::Query => {
                    self.lane = Lane::Control;
                    self.queries.try_recv().into_iter().collect()
                }
            };
            if !batch.is_empty() {
                return batch;
            }
        }
        Vec::new()
    }

    fn writes(&mut self, limit: NonZeroU8) -> Vec<Item> {
        let mut batch = Vec::new();
        let mut budget = EventWrite::BATCH_BYTES;
        while batch.len() < usize::from(limit.get()).min(ahadb_owner::MAX_MEMBERS) {
            let Some(next) = self.held.take().or_else(|| self.data.try_recv().ok()) else {
                break;
            };
            let charge = next.event_write().map_or(0, EventWrite::batch_bytes);
            if charge > budget || batch.iter().any(|item| conflict(item, &next)) {
                self.held = Some(next);
                break;
            }
            budget -= charge;
            batch.push(next);
        }
        batch
    }
}

fn conflict(left: &Item, right: &Item) -> bool {
    let a = left.payload.as_ref().expect("write lane");
    let b = right.payload.as_ref().expect("write lane");
    let scope = |p: &Payload, item: &Item| {
        p.project()
            .map(|project| (project, item.work.request().key.subject))
    };
    let claim_a = a.claim().expect("write lane");
    let claim_b = b.claim().expect("write lane");
    scope(a, left) != scope(b, right)
        || claim_a.task == claim_b.task
        || claim_a.operation == claim_b.operation
        || left.work.request().key == right.work.request().key
}
