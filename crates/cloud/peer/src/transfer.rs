//! Typed traffic on the independent catch-up lane. A pull grants permission
//! for one bounded fragment. Application code owns the installation plan.
use super::*;
use ahadb_consensus::{CHUNK_BYTES, Fragment, Proof, Receipt, Sender, Ticket};
use codec::Outbound;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct PeerSession {
    pub(super) local: Identity,
    pub(super) source: Identity,
    pub(super) attestation: Option<Digest>,
    local_launch: u32,
    remote_launch: u32,
    generation: u64,
}

impl PeerSession {
    pub(super) fn admitted(route: &Route, remote_launch: u32, generation: u64) -> Result<Self> {
        let roster = route.roster.ok_or(Error::Protocol)?;
        Ok(Self {
            local: route.identity,
            source: roster.members[route.remote as usize - 1],
            attestation: route.attestation,
            local_launch: route.epoch,
            remote_launch,
            generation,
        })
    }

    pub fn source(self) -> Identity {
        self.source
    }
    pub fn launch(self) -> u32 {
        self.remote_launch
    }
    pub fn generation(self) -> u64 {
        self.generation
    }

    fn node(self) -> u64 {
        self.source.node.get() as u64
    }
}

#[derive(Debug)]
pub struct Chunk {
    pub(super) ticket: Ticket,
    pub(super) offset: u32,
    pub(super) checksum: Digest,
    pub(super) bytes: Vec<u8>,
}

impl Chunk {
    pub fn fragment(&self) -> Fragment<'_> {
        Fragment {
            ticket: self.ticket,
            offset: self.offset,
            checksum: self.checksum,
            bytes: &self.bytes,
        }
    }
}

#[derive(Debug)]
pub enum Transfer {
    Proof(Proof),
    Offer(Ticket),
    Pull { ticket: Ticket, offset: u32 },
    Chunk(Chunk),
    Receipt(Receipt),
}

#[derive(Debug)]
pub struct Arrival {
    pub session: PeerSession,
    pub event: Transfer,
}

/// A transport only authenticates the direct sender. A v3 signature or
/// forwarded proof set must still be verified by the installed authority.
#[derive(Debug)]
pub enum Delivery {
    Ordinary(Arrival),
    Endorsed {
        session: PeerSession,
        proof: Proof,
        signature: [u8; 64],
    },
    Certified {
        session: PeerSession,
        ticket: Ticket,
        signatures: [[u8; 64]; 3],
    },
}

impl Route {
    fn current(&self, launch: u32) -> Result<PeerSession> {
        let generation = self.catchup.generation().ok_or(streams::Error::Closed)?;
        PeerSession::admitted(self, launch, generation)
    }

    fn emit(&self, expected: Option<PeerSession>, item: Outbound<'_>) -> Result<PeerSession> {
        // No epoch upgrade can split session validation and enqueue.
        let guard = self.remote_launch.lock().unwrap();
        let session = self.current(*guard)?;
        if expected.is_some_and(|old| old != session) {
            return Err(streams::Error::Stale.into());
        }
        let (group, bytes) = item.encode(session)?;
        let group = wire::group(group);
        self.slot(group)?;
        self.catchup.send(session.generation, group, &bytes)?;
        Ok(session)
    }
}

impl Network {
    /// Last authenticated launch or the allocation floor on a cold start.
    /// Persist independent launch floors before rebuilding the whole network.
    pub fn remote_launch(&self, peer: u64) -> Option<u32> {
        let route = self.route(peer).ok()?;
        route.roster.map(|_| *route.remote_launch.lock().unwrap())
    }

    /// A session token never authorizes work across an EOF or promotion.
    pub fn transfer_active(&self, session: PeerSession) -> bool {
        self.route(session.node()).is_ok_and(|r| {
            let guard = r.remote_launch.lock().unwrap();
            r.current(*guard) == Ok(session)
        })
    }

    /// Transfer the local proof over its own authenticated channel. A
    /// forwarded claim cannot manufacture a second member's statement.
    pub fn try_send_proof(&self, peer: u64, proof: Proof) -> Result<()> {
        self.route(peer)?
            .emit(None, Outbound::Proof(proof))
            .map(drop)
    }

    pub fn try_send_endorsed(&self, peer: u64, proof: Proof, signature: &[u8; 64]) -> Result<()> {
        self.route(peer)?
            .emit(None, Outbound::Endorsed(proof, signature))
            .map(drop)
    }

    /// Enqueue only the manifest. Keep both the immutable sender and this
    /// token until completion. Match the token on every pull and receipt.
    pub fn try_send_snapshot(&self, sender: &Sender) -> Result<PeerSession> {
        let ticket = sender.ticket();
        self.route(ticket.target.node.get() as u64)?
            .emit(None, Outbound::Offer(ticket))
    }

    pub fn try_send_certified(
        &self,
        sender: &Sender,
        signatures: &[[u8; 64]; 3],
    ) -> Result<PeerSession> {
        let t = sender.ticket();
        self.route(t.target.node.get() as u64)?
            .emit(None, Outbound::Certified(t, signatures))
    }

    pub fn try_pull(&self, session: PeerSession, ticket: Ticket, offset: u32) -> Result<()> {
        self.route(session.node())?
            .emit(Some(session), Outbound::Pull(ticket, offset))
            .map(drop)
    }

    pub fn try_send_fragment(
        &self,
        session: PeerSession,
        sender: &Sender,
        ticket: Ticket,
        offset: u32,
    ) -> Result<()> {
        if sender.ticket() != ticket {
            return Err(Error::Identity);
        }
        let fragment = sender
            .fragments()
            .nth(offset as usize / CHUNK_BYTES)
            .filter(|f| f.offset == offset)
            .ok_or(Error::Protocol)?;
        self.route(session.node())?
            .emit(Some(session), Outbound::Chunk(fragment))
            .map(drop)
    }

    pub fn try_send_receipt(&self, session: PeerSession, receipt: Receipt) -> Result<()> {
        self.route(session.node())?
            .emit(Some(session), Outbound::Receipt(receipt))
            .map(drop)
    }

    /// For proof-only drivers. Consumes one catch-up item at most; other
    /// transfer types are not supported by this mode and are discarded.
    pub fn try_recv_proof(&mut self) -> Option<Proof> {
        match self.try_recv_transfer()?.event {
            Transfer::Proof(p) => Some(p),
            _ => None,
        }
    }

    /// Independent of the Raft packet cursor. Use the same notifier, and
    /// drain both streams in bounded turns. Never retain items across reset.
    pub fn try_recv_transfer(&mut self) -> Option<Arrival> {
        if self.attestation().is_some() {
            return None;
        }
        match self.try_recv_delivery()? {
            Delivery::Ordinary(a) => Some(a),
            _ => None,
        }
    }

    /// Unified scheduler for v2/v3. Never strip v3 signatures at a v2
    /// API boundary, even if the caller is only waiting for a chunk.
    pub fn try_recv_delivery(&mut self) -> Option<Delivery> {
        for _ in 0..2 {
            let route = &self.routes[self.transfer_cursor];
            self.transfer_cursor = (self.transfer_cursor + 1) % 2;
            let _guard = route.remote_launch.lock().unwrap();
            if let Some(item) = route.catchup.pop() {
                return Some(item);
            }
        }
        None
    }
}
