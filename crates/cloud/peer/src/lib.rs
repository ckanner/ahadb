//! Authenticated, bounded traffic between three fixed voters.
//!
//! The transport never acknowledges a log entry or retries a SQL command.
//! A successful enqueue may still be lost. Only invoke this with messages
//! emitted by the trusted transaction driver, never with client input.
mod channel;
mod codec;
mod io;
mod startup;
mod tests;
mod transfer;
mod wire;

use ahadb_streams as streams;
pub use ahadb_streams::{CertificateDer, Credentials, Lane, Link, PrivateKeyDer};
pub use ahadb_transaction::{Digest, Envelope, Group, Identity};
use channel::Channel;
pub use startup::Roster;
use std::{
    net::SocketAddr,
    num::NonZeroU32,
    sync::{Arc, Mutex},
};
use tokio::{net::TcpListener, sync::Notify, task::JoinSet};
pub use transfer::{Arrival, Chunk, Delivery, PeerSession, Transfer};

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
    /// ends for Network::start. In start_rolling it is the independently
    /// trusted lower bound on that remote node's launch counter.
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
    catchup: Channel<Delivery>,
    roster: Option<Roster>,
    attestation: Option<Digest>,
    // All public lane access and admission are serialized across promotions.
    remote_launch: Mutex<u32>,
    wake: Arc<Notify>,
}

impl Route {
    fn build(
        identity: Identity,
        bindings: &[Binding],
        remote: Remote,
        wake: Arc<Notify>,
        roster: Option<Roster>,
        attestation: Option<Digest>,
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
        let mut bindings = bindings.to_vec();
        let (transport, epoch) = if let Some(r) = roster {
            bindings.sort_by_key(|b| wire::group(b.group));
            (
                streams::Peer::new_rolling(link, &groups, remote.credentials)?,
                r.launch.get(),
            )
        } else {
            (
                streams::Peer::new(link, &groups, remote.credentials)?,
                remote.epoch.get(),
            )
        };
        Ok((
            Arc::new(Self {
                identity,
                remote: remote.node,
                epoch,
                bindings,
                roster,
                attestation,
                remote_launch: Mutex::new(remote.epoch.get()),
                catchup: Default::default(),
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
            // The catch-up mailbox cannot carry ordinary packets.
            Lane::CatchUp => Err(Error::Protocol),
        }
    }
}

/// Move this handle to the synchronous owner thread after startup. Exactly
/// one consumer drains inbound events. Dropping it aborts its connection tasks.
pub struct Network {
    routes: [Arc<Route>; 2],
    cursor: usize,
    transfer_cursor: usize,
    _tasks: JoinSet<()>,
}

impl Network {
    /// Start on a live Tokio runtime with I/O and timers. Establishment is
    /// asynchronous. Each remote certificate must identify only one voter.
    pub fn start(identity: Identity, bindings: &[Binding], peers: [Remote; 2]) -> Result<Self> {
        Self::launch(identity, bindings, peers, None, None)
    }

    /// Opt into the v2 profile on all participants. The allocator must
    /// fence prior processes and issue a new local launch on each restart.
    pub fn start_rolling(
        identity: Identity,
        bindings: &[Binding],
        peers: [Remote; 2],
        roster: Roster,
    ) -> Result<Self> {
        roster.validate(identity)?;
        Self::launch(identity, bindings, peers, Some(roster), None)
    }

    /// A fixed v3 installation. All physical lanes must agree on the
    /// independently approved signer roster and revision before admission.
    pub fn start_attested(
        identity: Identity,
        bindings: &[Binding],
        peers: [Remote; 2],
        roster: Roster,
        approved: Digest,
    ) -> Result<Self> {
        roster.validate(identity)?;
        if approved == [0; 32] {
            return Err(Error::Identity);
        }
        Self::launch(identity, bindings, peers, Some(roster), Some(approved))
    }

    fn launch(
        identity: Identity,
        bindings: &[Binding],
        peers: [Remote; 2],
        roster: Option<Roster>,
        attestation: Option<Digest>,
    ) -> Result<Self> {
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
        let (first, left) = Route::build(identity, bindings, a, wake.clone(), roster, attestation)?;
        let (second, right) = Route::build(identity, bindings, b, wake, roster, attestation)?;
        let mut tasks = JoinSet::new();
        io::spawn(&mut tasks, &first, left);
        io::spawn(&mut tasks, &second, right);
        Ok(Self {
            routes: [first, second],
            cursor: 0,
            transfer_cursor: 0,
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

    /// Verify the fixed voters and exact installation before attaching a
    /// rolling replica to this adapter. A legacy lane cannot exchange votes.
    pub fn supports_rotation(
        &self,
        local: Identity,
        members: [Identity; 3],
        binding: Binding,
    ) -> bool {
        self.supports_installation(local, members, binding, None)
    }

    pub fn attestation(&self) -> Option<Digest> {
        self.routes[0].attestation
    }

    pub fn supports_installation(
        &self,
        local: Identity,
        members: [Identity; 3],
        binding: Binding,
        approved: Option<Digest>,
    ) -> bool {
        let route = &self.routes[0];
        route.identity == local
            && route.roster.is_some_and(|r| r.members == members)
            && route.bindings.contains(&binding)
            && route.attestation == approved
    }

    /// No network waits. On disconnection or pressure, report loss to the
    /// driver and let Raft regenerate messages under its current term.
    pub fn try_send(&self, envelope: &Envelope) -> Result<()> {
        let route = self.route(envelope.packet.message.to)?;
        let _guard = route.remote_launch.lock().unwrap();
        route.send(envelope)
    }

    /// The source is derived from the mTLS binding. Deliver immediately to
    /// Node::receive using the exact group and generation in this envelope.
    pub fn try_recv(&mut self) -> Option<(u64, Envelope)> {
        for _ in 0..4 {
            let position = self.cursor;
            self.cursor = (position + 1) % 4;
            let route = &self.routes[position / 2];
            let _guard = route.remote_launch.lock().unwrap();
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

    /// Discard all current sessions and queued inbound packets for a peer.
    /// Dialers reconnect automatically. This is not an authority fence.
    pub fn reset(&self, peer: u64) -> Result<()> {
        let route = self.route(peer)?;
        let _guard = route.remote_launch.lock().unwrap();
        route.retire();
        Ok(())
    }

    /// Diagnostic only. Presence cannot prove liveness or grant a read lease.
    pub fn generation(&self, peer: u64, lane: Lane) -> Option<u64> {
        let route = self.route(peer).ok()?;
        let _guard = route.remote_launch.lock().unwrap();
        match lane {
            Lane::CatchUp => route.catchup.generation(),
            Lane::Control | Lane::Replication => route.lanes[lane as usize - 1].generation(),
        }
    }

    /// Cumulative inbound admission drops, including discarded queues on
    /// session close. No counter is a delivery or loss oracle for the wire.
    pub fn dropped(&self, peer: u64, lane: Lane) -> Option<u64> {
        let route = self.route(peer).ok()?;
        let _guard = route.remote_launch.lock().unwrap();
        match lane {
            Lane::CatchUp => route.roster.map(|_| route.catchup.dropped()),
            Lane::Control | Lane::Replication => Some(route.lanes[lane as usize - 1].dropped()),
        }
    }
}
