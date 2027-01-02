//! The storage owner keeps exclusive access to Node and the independent
//! progress witness throughout the final replacement turn.
use super::*;
use ahadb_consensus::{Certificate, Downloaded, Receipt, Request, Sender, Ticket};

impl Replica {
    pub fn attestation(&self) -> Option<Digest> {
        self.rotation.as_ref().and_then(Rotation::attestation)
    }

    /// A corrupt frame does not install a candidate or retire a healthy
    /// owner. Two valid but divergent statements remain a fatal conflict.
    pub fn accept_attested(&mut self, proof: Proof, signature: Signature) -> Result<()> {
        self.maintain(|_, r| match r.receive_attested(proof, signature) {
            Ok(()) | Err(rotation::Error::Signature(_)) => Ok(()),
            Err(_) => Err(Error::Inconsistent),
        })
    }

    pub fn rotate_attested(&mut self, tick: bool) -> Result<[Option<(Proof, Signature)>; 2]> {
        self.maintain(|node, r| r.poll_attested(node, tick).map_err(|_| Error::Inconsistent))
    }

    pub fn verify_offer(
        &self,
        source: Identity,
        ticket: Ticket,
        signatures: Signatures,
    ) -> Option<Permit> {
        self.inbox.as_ref()?;
        self.rotation
            .as_ref()?
            .verify_offer(source, ticket, signatures)
            .ok()
    }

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
            if r.attestation().is_some() {
                return Err(Error::Inconsistent);
            }
            pending(node, after, false).and_then(|next| {
                next.map(|request| {
                    r.current()
                        .ok_or(Error::Inconsistent)
                        .and_then(|votes| node.open_snapshot(request, &votes))
                        .map(|sender| (request, sender))
                })
                .transpose()
            })
        })
    }

    pub fn offer_attested(&mut self, after: u64) -> Result<Option<(Request, Sender, Signatures)>> {
        self.maintain(|node, r| {
            if r.attestation().is_none() {
                return Err(Error::Inconsistent);
            }
            pending(node, after, true).and_then(|next| {
                next.map(|request| {
                    r.open_attested_snapshot(node, request)
                        .map(|(sender, signatures)| (request, sender, signatures))
                        .map_err(|_| Error::Inconsistent)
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
        self.replace(|node, r| r.install(node, image))
    }

    pub fn confirm_attested(
        &mut self,
        source: Identity,
        ticket: Ticket,
        permit: &Permit,
    ) -> Result<Option<Receipt>> {
        self.maintain(|node, r| {
            r.confirm_attested(node, source, ticket, permit)
                .map_err(|_| Error::Inconsistent)
        })
    }

    pub fn install_attested(
        &mut self,
        image: Downloaded,
        permit: Permit,
    ) -> Result<Option<Receipt>> {
        self.replace(|node, r| r.install_attested(node, image, permit))
    }

    fn replace(
        &mut self,
        f: impl FnOnce(&mut Node, &mut Rotation) -> rotation::Result<Option<Receipt>>,
    ) -> Result<Option<Receipt>> {
        let result = self.maintain(|node, r| f(node, r).map_err(|_| Error::Inconsistent));
        if matches!(result, Ok(Some(_))) {
            self.flow.reset();
        }
        result
    }
}

fn pending(node: &Node, after: u64, attested: bool) -> Result<Option<Request>> {
    node.status().and_then(|status| {
        let serve = if attested {
            status.leader
        } else {
            status.ready
        };
        if !serve {
            return Ok(None);
        }
        node.snapshot_requests().map(|queue| {
            queue
                .iter()
                .find(|p| p.target > after)
                .or_else(|| queue.first())
                .copied()
        })
    })
}
