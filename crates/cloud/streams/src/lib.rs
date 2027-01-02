//! One authenticated bidirectional gRPC stream per peer and traffic class.
//!
//! Use one Peer for the lifetime of a fixed local/remote assignment. The
//! smaller node ID actively dials. Supply a new exclusively owned socket on
//! every attempt. A send accepts bytes into a bounded queue, never a vote,
//! durable receipt or acknowledgement. No frame is replayed on reconnect.
mod queue;
mod rpc;
mod security;
mod tests;
mod wire;

pub use queue::{Delivery, INBOUND_SLOTS, Receiver, Sender, Session};
pub use security::{CertificateDer, Credentials, PrivateKeyDer};

use std::num::NonZeroU128;
use std::sync::{Arc, Mutex, Weak, atomic::AtomicBool};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::Semaphore;

pub type Id = NonZeroU128;
pub type Result<T> = std::result::Result<T, Error>;
pub const MAX_GROUPS: usize = 8;
pub const MAX_RPC_BYTES: usize = 2 * 1024 * 1024;
pub const MAX_HANDSHAKES: usize = 4;
pub const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum Error {
    #[error("invalid node pair or fixed group roster")]
    Identity,
    #[error("invalid credentials or unauthenticated connection")]
    Authentication,
    #[error("unsupported or malformed stream envelope")]
    Protocol,
    #[error("generation or sequence is no longer valid")]
    Stale,
    #[error("previous session is still in use")]
    Busy,
    #[error("message size outside the lane limit")]
    Size,
    #[error("buffer or handshake budget exhausted")]
    Full,
    #[error("opening the stream exceeded its deadline")]
    Timeout,
    #[error("peer ended its stream")]
    Eof,
    #[error("connection, stream or session is closed")]
    Closed,
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct Group {
    pub group: Id,
    pub group_incarnation: Id,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Link {
    pub deployment: Id,
    pub local: Id,
    pub remote: Id,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub enum Lane {
    Control = 1,
    Replication = 2,
    CatchUp = 3,
}

impl Lane {
    pub fn max_payload(self) -> usize {
        match self {
            Self::Control => 16 * 1024,
            Self::Replication => MAX_RPC_BYTES - wire::OVERHEAD,
            Self::CatchUp => 256 * 1024,
        }
    }

    pub fn queue_slots(self) -> usize {
        match self {
            Self::Control => 16,
            Self::Replication | Self::CatchUp => 4,
        }
    }

    /// Per group. Includes the fixed envelope and maximum Protobuf overhead.
    pub fn queue_bytes(self) -> usize {
        match self {
            Self::Control => 64 * 1024,
            Self::Replication => MAX_RPC_BYTES,
            Self::CatchUp => self.queue_slots() * (self.max_payload() + wire::OVERHEAD),
        }
    }
}

#[derive(Default)]
struct Fence {
    highest: u64,
    active: Weak<AtomicBool>,
}

impl Fence {
    fn claim(&mut self, generation: u64) -> Result<Arc<AtomicBool>> {
        if generation <= self.highest {
            return Err(Error::Stale);
        }
        if self.active.upgrade().is_some() {
            return Err(Error::Busy);
        }
        let lease = Arc::new(AtomicBool::new(false));
        self.active = Arc::downgrade(&lease);
        self.highest = generation;
        Ok(lease)
    }
}

struct Pair {
    route: wire::Route,
    auth: security::Auth,
    fences: [Mutex<Fence>; 3],
    handshakes: Semaphore,
}

/// Clones share all generation fences and admission limits.
#[derive(Clone)]
pub struct Peer(Arc<Pair>);

impl Peer {
    /// Bind credentials to a fixed pair and a sorted, exact group roster.
    pub fn new(link: Link, groups: &[Group], credentials: Credentials) -> Result<Self> {
        Self::with_route(wire::Route::new(link, groups)?, credentials)
    }

    /// v2 reserves the first payload for the peer adapter's restart handshake.
    /// A v1 peer rejects the authenticated OPEN before admitting this lane.
    pub fn new_rolling(link: Link, groups: &[Group], credentials: Credentials) -> Result<Self> {
        Self::with_route(wire::Route::new(link, groups)?.rolling(), credentials)
    }

    fn with_route(route: wire::Route, credentials: Credentials) -> Result<Self> {
        let auth = security::Auth::new(route.link, credentials)?;
        Ok(Self(Arc::new(Pair {
            route,
            auth,
            fences: Default::default(),
            handshakes: Semaphore::new(MAX_HANDSHAKES),
        })))
    }

    /// Diagnostic generation and local resource ownership. A true flag also
    /// covers in-progress handshakes and retained receiver deliveries.
    pub fn occupancy(&self, lane: Lane) -> (u64, bool) {
        let fence = self.0.fences[lane as usize - 1].lock().unwrap();
        (fence.highest, fence.active.strong_count() != 0)
    }

    fn claim(&self, lane: Lane, generation: u64) -> Result<Arc<AtomicBool>> {
        self.0.fences[lane as usize - 1]
            .lock()
            .unwrap()
            .claim(generation)
    }

    /// Start a single attempt. A failed dial may consume its generation.
    /// Retry only with a higher generation and a newly opened socket.
    pub async fn connect(
        &self,
        socket: impl AsyncRead + AsyncWrite + Unpin + Send + 'static,
        lane: Lane,
        generation: u64,
    ) -> Result<Session> {
        let lease = self.claim(lane, generation)?;
        let job = rpc::dial(self, Box::new(socket), lane, generation, lease);
        tokio::time::timeout(HANDSHAKE_TIMEOUT, job)
            .await
            .unwrap_or(Err(Error::Timeout))
    }

    /// Accept one already connected socket. The authenticated remote peer,
    /// lane, generation and complete roster must agree before delivery.
    pub async fn accept(
        &self,
        socket: impl AsyncRead + AsyncWrite + Unpin + Send + 'static,
    ) -> Result<Session> {
        let _permit = self.0.handshakes.try_acquire().map_err(|_| Error::Full)?;
        let job = rpc::accept(self, Box::new(socket));
        tokio::time::timeout(HANDSHAKE_TIMEOUT, job)
            .await
            .unwrap_or(Err(Error::Timeout))
    }
}
