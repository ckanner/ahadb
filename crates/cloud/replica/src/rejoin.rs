//! The storage owner keeps exclusive access to Node and the independent
//! progress witness throughout the final replacement turn.
use super::*;
use ahadb_consensus::{Certificate, Downloaded, Receipt, Request, Sender, Ticket};

impl Replica {
    /// Local diagnostic only. It grants neither a read barrier nor a vote
    /// on behalf of any other node.
    pub fn certified(&self) -> Option<Certificate> {
        self.rotation.as_ref().and_then(Rotation::current)
    }

    pub fn rejoining(&self) -> bool {
        self.rotation.as_ref().is_some_and(Rotation::rejoining)
    }

    fn maintain<R>(
        &mut self,
        work: impl FnOnce(&mut Node, &mut Rotation) -> Result<R>,
    ) -> Result<R> {
        self.inbox.as_ref().ok_or(Error::Unavailable)?;
        let r = self
            .rotation
            .as_mut()
            .filter(|r| r.rejoining())
            .ok_or(Error::Inconsistent)?;
        work(&mut self.node, r).inspect_err(|_| {
            self.inbox.take();
            self.flow.reset();
        })
    }

    /// Yield at most one sender. Rotate the preferred target after every
    /// attempt so an unresponsive peer cannot monopolize the group.
    pub fn offer_snapshot(&mut self, after: u64) -> Result<Option<(Request, Sender)>> {
        self.maintain(|node, r| {
            let pending = node.status().and_then(|s| {
                if s.ready {
                    node.snapshot_requests()
                } else {
                    Ok(Vec::new())
                }
            });
            pending.and_then(|queue| {
                let request = queue
                    .iter()
                    .find(|p| p.target > after)
                    .or_else(|| queue.first());
                request
                    .map(|&request| {
                        r.current()
                            .ok_or(Error::Inconsistent)
                            .and_then(|votes| node.open_snapshot(request, &votes))
                            .map(|sender| (request, sender))
                    })
                    .transpose()
            })
        })
    }

    /// A newer generation, leadership loss or elapsed Raft timeout retires
    /// the original request. A delayed result then has no effect.
    pub fn report_snapshot(&mut self, request: Request, receipt: Option<Receipt>) -> Result<()> {
        self.maintain(|node, _| {
            let result = match receipt {
                Some(r) => node.snapshot_accepted(r),
                None => node.snapshot_failed(request),
            };
            match result {
                Err(Error::Raft(RaftError::Unavailable)) => Ok(()),
                other => other,
            }
        })
    }

    pub fn accepts_snapshot(&mut self, ticket: Ticket) -> Result<bool> {
        self.maintain(|node, r| r.accepts(node, ticket).map_err(|_| Error::Inconsistent))
    }

    pub fn confirm_snapshot(
        &mut self,
        source: Identity,
        ticket: Ticket,
        votes: &Certificate,
    ) -> Result<Option<Receipt>> {
        self.maintain(|node, r| {
            r.confirm(node, source, ticket, votes)
                .map_err(|_| Error::Inconsistent)
        })
    }

    /// The caller has just checked the two direct sessions for the complete
    /// image. A successful receipt follows the final witness CAS.
    pub fn install_snapshot(&mut self, image: Downloaded) -> Result<Option<Receipt>> {
        let result =
            self.maintain(|node, r| r.install(node, image).map_err(|_| Error::Inconsistent));
        if matches!(result, Ok(Some(_))) {
            self.flow.reset();
        }
        result
    }
}
