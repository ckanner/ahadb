//! Authenticated, bounded traffic between three fixed voters.
//!
//! The transport never acknowledges a log entry or retries a SQL command.
//! A successful enqueue may still be lost. Only invoke this with messages
//! emitted by the trusted transaction driver, never with client input.
mod channel;
mod io;
mod tests;
mod wire;

use ahadb_streams as streams;
pub use ahadb_streams::{CertificateDer, Credentials, Lane, Link, PrivateKeyDer};
pub use ahadb_transaction::{Digest, Envelope, Group, Identity};
use channel::Channel;
use std::{net::SocketAddr, num::NonZeroU32, sync::Arc};
use tokio::{net::TcpListener, sync::Notify, task::JoinSet};

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum Error {
    #[error("invalid voter, installation, or link configuration")]
    Identity,
    #[error("invalid Raft message or lane")]
    Protocol,
    #[error("no active Tokio runtime")]
    Runtime,
    #[error(transparent)]
    Stream(#[from] streams::Error),
}

/// The authenticated deployment, voter and allowable group generations come
/// from the installer. No address or message field can add a new binding.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Binding {
    pub group: Group,
    pub seed: Digest,
}

/// One listener per inbound pair, shared by all lanes of that pair.
pub enum Endpoint {
    Dial(SocketAddr),
    Listen(TcpListener),
}

pub struct Remote {
    pub node: u64,
    pub credentials: Credentials,
    /// The same trusted, strictly increasing installation epoch at both
    /// ends. Change it before replacing either endpoint or its generation state.
    pub epoch: NonZeroU32,
    pub endpoint: Endpoint,
}

struct Route {
    identity: Identity,
    remote: u64,
    epoch: u32,
    bindings: Vec<Binding>,
    transport: streams::Peer,
    lanes: [Channel; 2],
    wake: Arc<Notify>,
}

impl Route {
    fn build(
        identity: Identity,
        bindings: &[Binding],
        remote: Remote,
        wake: Arc<Notify>,
    ) -> Result<(Arc<Self>, Endpoint)> {
        if !matches!(remote.node, 1..=3) {
            return Err(Error::Identity);
        }
        let link = Link {
            deployment: identity.deployment,
            local: identity.node,
            remote: std::num::NonZeroU128::new(remote.node.into()).expect("validated voter"),
        };
        if matches!(remote.endpoint, Endpoint::Dial(_)) != (link.local < link.remote) {
            return Err(Error::Identity);
        }
        let groups: Vec<_> = bindings.iter().map(|b| wire::group(b.group)).collect();
        let transport = streams::Peer::new(link, &groups, remote.credentials)?;
        Ok((
            Arc::new(Self {
                identity,
                remote: remote.node,
                epoch: remote.epoch.get(),
                bindings: bindings.to_vec(),
                transport,
                lanes: Default::default(),
                wake,
            }),
            remote.endpoint,
        ))
    }

    fn channel(&self, lane: Lane) -> Result<&Channel> {
        match lane {
            Lane::Control => Ok(&self.lanes[0]),
            Lane::Replication => Ok(&self.lanes[1]),
            // This log format has no snapshots or catch-up blocks yet.
            Lane::CatchUp => Err(Error::Protocol),
        }
    }
}

/// Move this handle to the synchronous owner thread after startup. Exactly
/// one consumer drains inbound events. Dropping it aborts its connection tasks.
pub struct Network {
    routes: [Arc<Route>; 2],
    cursor: usize,
    _tasks: JoinSet<()>,
}

impl Network {
    /// Start on a live Tokio runtime with I/O and timers. Establishment is
    /// asynchronous. Each remote certificate must identify only one voter.
    pub fn start(identity: Identity, bindings: &[Binding], peers: [Remote; 2]) -> Result<Self> {
        tokio::runtime::Handle::try_current().map_err(|_| Error::Runtime)?;
        let [a, b] = peers;
        if !matches!(identity.node.get(), 1..=3)
            || bindings.len() > streams::MAX_GROUPS
            || a.node == b.node
            || a.credentials.peer == b.credentials.peer
            || a.credentials.peer == b.credentials.certificate
            || b.credentials.peer == a.credentials.certificate
        {
            return Err(Error::Identity);
        }
        let wake = Arc::new(Notify::new());
        // Complete all validation before launching any socket tasks.
        let (first, left) = Route::build(identity, bindings, a, wake.clone())?;
        let (second, right) = Route::build(identity, bindings, b, wake)?;
        let mut tasks = JoinSet::new();
        io::spawn(&mut tasks, &first, left);
        io::spawn(&mut tasks, &second, right);
        Ok(Self {
            routes: [first, second],
            cursor: 0,
            _tasks: tasks,
        })
    }

    fn route(&self, node: u64) -> Result<&Route> {
        self.routes
            .iter()
            .find(|r| r.remote == node)
            .map(Arc::as_ref)
            .ok_or(Error::Identity)
    }

    /// No network waits. On disconnection or pressure, report loss to the
    /// driver and let Raft regenerate messages under its current term.
    pub fn try_send(&self, envelope: &Envelope) -> Result<()> {
        self.route(envelope.packet.message.to)?.send(envelope)
    }

    /// The source is derived from the mTLS binding. Deliver immediately to
    /// Node::receive using the exact group and generation in this envelope.
    pub fn try_recv(&mut self) -> Option<(u64, Envelope)> {
        for _ in 0..4 {
            let position = self.cursor;
            self.cursor = (position + 1) % 4;
            let route = &self.routes[position / 2];
            if let Some(packet) = route.lanes[position % 2].pop() {
                return Some((route.remote, packet));
            }
        }
        None
    }

    /// Single-consumer hint. Drain to None before waiting on notified().
    /// Notifications coalesce, so a wakeup does not correspond to one frame.
    pub fn notifier(&self) -> Arc<Notify> {
        self.routes[0].wake.clone()
    }

    /// Discard both current sessions and queued inbound packets for a peer.
    /// Dialers reconnect automatically. This is not an authority fence.
    pub fn reset(&self, peer: u64) -> Result<()> {
        for channel in &self.route(peer)?.lanes {
            channel.reset();
        }
        Ok(())
    }

    /// Diagnostic only. Presence cannot prove liveness or grant a read lease.
    pub fn generation(&self, peer: u64, lane: Lane) -> Option<u64> {
        self.route(peer).ok()?.channel(lane).ok()?.generation()
    }

    /// Cumulative inbound admission drops, including discarded queues on
    /// session close. No counter is a delivery or loss oracle for the wire.
    pub fn dropped(&self, peer: u64, lane: Lane) -> Option<u64> {
        Some(self.route(peer).ok()?.channel(lane).ok()?.dropped())
    }
}
