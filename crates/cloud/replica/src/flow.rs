//! All wakeups and completions are serialized by one owner of the Raft group.
//! The inbox holds pre-proposal work. Moving it into a round never grants an ACK.
use super::*;

// Continue with one input or end this turn and report whether to reschedule.
pub(super) type Step = std::ops::ControlFlow<bool, Plan>;

#[derive(Default)]
struct Round {
    term: u64,
    verified: Option<(Head, bool)>,
    barrier: Option<ReadId>,
    items: Vec<Item>,
    migration: Option<migration::Call>,
    foreground_due: bool,
    // A public data read owns one fresh barrier. It cannot become a lookup.
    query: Option<(Head, Item)>,
}

pub(super) struct Flow {
    local: Id,
    policy: Ownership,
    width: NonZeroU8,
    round: Round,
    pub(super) controls: migration::Lane,
}

impl Flow {
    pub(super) fn new(local: Id, policy: Ownership, width: NonZeroU8) -> Self {
        Self {
            local,
            policy,
            width,
            round: Round::default(),
            controls: migration::Lane::new(),
        }
    }

    pub(super) fn reset(&mut self) {
        drop(self.controls.take());
        self.round = Round::default();
    }

    /// Never re-issue an in-flight proposal, nor attach a waiter to a new term.
    fn align(&mut self, status: Status) -> bool {
        if !status.ready || self.round.term != status.progress.term {
            // A queued control request must not wait across a loss of
            // leadership, even if another barrier occupied the group.
            drop(self.controls.take());
            self.round = Round {
                term: status.progress.term,
                ..Round::default()
            };
        }
        status.ready
    }

    pub(super) fn next(
        &mut self,
        status: Status,
        inbox: &mut Inbox,
        publish: &mut dyn FnMut(Authority) -> bool,
    ) -> Step {
        if !self.align(status) {
            return refuse(inbox.take(self.width));
        }
        let round = &mut self.round;
        if round.barrier.is_some()
            || round.query.is_some()
            || status.applied != status.progress.last_index
        {
            return Step::Break(false);
        }
        if !round.items.is_empty() {
            return Step::Continue(round.lookups());
        }
        // Complete any client round first. A management read owns its
        // own quorum barrier, even if a client just established one.
        if round.migration.is_none() && !round.foreground_due {
            round.migration = self.controls.take();
        }
        if let Some(call) = &mut round.migration {
            round.foreground_due = true;
            round.verified = None;
            if let Some(plan) = call.next() {
                return Step::Continue(plan);
            }
            round.migration = None;
            return Step::Break(true);
        }
        let Some((head, active)) = round.verified else {
            return Step::Continue(Plan::Inspect);
        };
        // Give foreground work a turn between management calls. If the
        // inbox is empty, another call may already be waiting on this wakeup.
        let revisit = std::mem::take(&mut round.foreground_due);
        let route = head.authority;
        if route.owner != self.local || !active {
            if self.policy == Ownership::Pinned {
                return refuse(inbox.take(self.width));
            }
            let action = if route.owner == self.local {
                Control::Activate
            } else {
                if route.owner_epoch == u64::MAX {
                    return refuse(inbox.take(self.width));
                }
                Control::Fence(self.local)
            };
            round.verified = None;
            return Step::Continue(Plan::Control(head, action));
        }
        if !publish(route) {
            return refuse(inbox.take(self.width));
        }
        let items = inbox.take(self.width);
        let Some(first) = items.first() else {
            return Step::Break(revisit);
        };
        if items.iter().any(|item| item.current() != Ok(route)) {
            return refuse(items);
        }
        round.verified = None;
        if let Some(query) = first.event_query(head) {
            let item = items.into_iter().next().expect("one query per turn");
            round.query = Some((head, item));
            return Step::Continue(Plan::ReadEvent(Box::new(query)));
        }
        let plan = if first.is_cancel() {
            Plan::Cancel(route, first.receipt())
        } else if first.event_write().is_some() {
            Plan::Events(
                head,
                items
                    .iter()
                    .map(|item| {
                        item.event_write()
                            .expect("single event project per batch")
                            .clone()
                    })
                    .collect(),
            )
        } else if first.write().is_some() {
            Plan::Write(
                head,
                items
                    .iter()
                    .map(|item| item.write().expect("one lane per batch"))
                    .collect(),
            )
        } else {
            Plan::Receipts(vec![receipt_check(first)])
        };
        round.items = items;
        Step::Continue(plan)
    }

    pub(super) fn finish(
        &mut self,
        request: bool,
        output: Result<Output>,
        status: Status,
    ) -> Result<Turn> {
        let out = match output {
            // A previous identity, window or business operation is resolved at
            // a new read barrier. Do not execute even the other members again.
            Err(Error::Rejected(_) | Error::LookupRequired) if request => Output::default(),
            Err(
                Error::Sql(ahadb_owner::Error::Limit)
                | Error::Unavailable
                | Error::Raft(RaftError::Limit),
            ) if request => {
                let _ = refuse(std::mem::take(&mut self.round.items));
                Output::default()
            }
            other => other?,
        };
        if self.align(status) {
            self.round
                .accept(out.read, out.answer, out.receipts, out.events, self.local)?;
        }
        Ok(Turn {
            again: true,
            packets: out.packets,
        })
    }
}

fn receipt_check(item: &Item) -> ReceiptCheck {
    let attempted = item
        .write()
        .map(|write| WriteTarget {
            task: write.claim.task,
            project: None,
        })
        .or_else(|| {
            item.event_write().map(|write| WriteTarget {
                task: write.claim().task,
                project: Some(write.project()),
            })
        });
    ReceiptCheck {
        lookup: item.receipt(),
        attempted,
    }
}

impl Round {
    fn lookups(&self) -> Plan {
        Plan::Receipts(self.items.iter().map(receipt_check).collect())
    }

    fn correlate(&mut self, id: ReadId) -> Result<()> {
        if self.barrier.take() != Some(id) {
            return Err(Error::Inconsistent);
        }
        Ok(())
    }

    fn accept(
        &mut self,
        read: Option<ReadId>,
        answer: Option<(
            ReadId,
            std::result::Result<Answer, ahadb_transaction::Reject>,
        )>,
        receipts: Option<Receipts>,
        events: Option<(ReadId, std::result::Result<EventAnswer, EventError>)>,
        local: Id,
    ) -> Result<()> {
        if let Some(id) = read
            && (id.term != self.term || self.barrier.replace(id).is_some())
        {
            return Err(Error::Inconsistent);
        }
        if (self.query.is_some() || events.is_some()) && (answer.is_some() || receipts.is_some()) {
            return Err(Error::Inconsistent);
        }
        if let Some((id, result)) = events {
            self.correlate(id)?;
            let (head, item) = self.query.take().ok_or(Error::Inconsistent)?;
            // A successful read used exactly this head under ledger authorization.
            // On any failure force the next attempt to inspect the group again.
            if result.is_ok() {
                self.verified = Some((head, true));
            }
            item.complete_query(head, result);
        }
        if let Some((id, answer)) = answer {
            self.correlate(id)?;
            if !self.items.is_empty() {
                return Err(Error::Inconsistent);
            }
            match (self.migration.take(), answer) {
                (None, Ok(Answer::View { head, active })) => self.verified = Some((head, active)),
                (Some(call), Ok(Answer::FreezeStatus { head, frozen })) => {
                    self.migration = call.observe(head, frozen);
                }
                _ => return Err(Error::Inconsistent),
            }
        }
        if let Some(set) = receipts {
            self.correlate(set.read)?;
            // Validate the whole vector before exposing even its first result.
            if self.items.is_empty()
                || self.items.len() != set.decisions.len()
                || self
                    .items
                    .iter()
                    .zip(&set.decisions)
                    .any(|(item, d)| item.receipt() != d.lookup)
            {
                return Err(Error::Inconsistent);
            }
            self.verified = Some((set.head, set.active));
            let pending = std::mem::take(&mut self.items);
            if set.active && set.head.authority.owner == local {
                for (item, decision) in pending.into_iter().zip(set.decisions) {
                    item.complete(set.head.authority, decision);
                }
            }
        }
        Ok(())
    }
}

fn refuse(items: Vec<Item>) -> Step {
    let again = !items.is_empty();
    for item in items {
        item.refuse();
    }
    Step::Break(again)
}

#[path = "tests.rs"]
mod tests;
