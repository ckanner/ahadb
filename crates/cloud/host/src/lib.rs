//! Run one or more installed databases on a dedicated storage thread.
//! The Tokio runtime hosting network tasks must keep running independently.
mod rejoin;

use ahadb_consensus::Proof;
use ahadb_peer::{Binding, Error as LinkError, Network};
use ahadb_replica::{Input, Replica};
use ahadb_streams::Error as StreamError;
use ahadb_transaction::{Authority, Envelope, Error as ReplicaError, Group};
use futures_util::future::select_all;
use std::{collections::BTreeMap, num::NonZeroU16, sync::Arc, time::Duration};
use tokio::{
    sync::{Notify, oneshot},
    time::Instant,
};

pub const RECEIVE_BUDGET: usize = 32;
/// At most 512 KiB of image payload per turn across all groups. The
/// transport alternates peers and groups independently of the Raft lane.
pub const TRANSFER_BUDGET: usize = 4;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("invalid or duplicate group registration")]
    Installation,
    #[error("peer packet outside the installed roster")]
    UnknownGroup,
    #[error("replica stopped")]
    Replica(#[from] ReplicaError),
    #[error("invalid outbound route or message")]
    Network(#[from] LinkError),
}

pub type Result<T> = std::result::Result<T, Error>;

/// Best-effort process counters. They never establish readiness or durability.
#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
pub struct Activity {
    pub ticks: u64,
    pub received: u64,
    pub queued: u64,
    pub skipped: u64,
}

trait Channels {
    fn rolling(&mut self) -> Option<&mut Network> {
        None
    }
    fn ready(&self) -> Arc<Notify>;
    fn receive(&mut self) -> Option<(u64, Envelope)>;
    fn send(&mut self, envelope: &Envelope) -> ahadb_peer::Result<()>;
    fn receive_proof(&mut self) -> Option<Proof>;
    fn send_proof(&mut self, to: u64, proof: Proof) -> ahadb_peer::Result<()>;
}

impl Channels for Network {
    fn rolling(&mut self) -> Option<&mut Network> {
        Some(self)
    }
    fn ready(&self) -> Arc<Notify> {
        self.notifier()
    }
    fn receive(&mut self) -> Option<(u64, Envelope)> {
        self.try_recv()
    }
    fn send(&mut self, envelope: &Envelope) -> ahadb_peer::Result<()> {
        self.try_send(envelope)
    }
    fn receive_proof(&mut self) -> Option<Proof> {
        self.try_recv_proof()
    }
    fn send_proof(&mut self, to: u64, proof: Proof) -> ahadb_peer::Result<()> {
        self.try_send_proof(to, proof)
    }
}

pub struct Host {
    groups: BTreeMap<Group, Replica>,
    transfers: BTreeMap<Group, rejoin::Route>,
    image_cursor: usize,
    reserve_export: bool,
    period: Duration,
    stats: Activity,
}

impl Host {
    pub fn new(replicas: Vec<Replica>, tick_ms: NonZeroU16) -> Result<Self> {
        if !(1..=ahadb_consensus::GROUP_LIMIT).contains(&replicas.len()) {
            return Err(Error::Installation);
        }
        let mut groups = BTreeMap::new();
        for replica in replicas {
            if groups.insert(replica.group(), replica).is_some() {
                return Err(Error::Installation);
            }
        }
        let transfers = groups
            .iter()
            .filter(|(_, r)| r.rejoining())
            .map(|(&g, _)| (g, rejoin::Route::default()))
            .collect();
        Ok(Self {
            groups,
            transfers,
            image_cursor: 0,
            reserve_export: false,
            period: Duration::from_millis(tick_ms.get().into()),
            stats: Activity::default(),
        })
    }

    /// Run until the caller completes or drops stop. Poll from the storage
    /// thread, not a network executor worker. A fatal error drops all affected
    /// senders and returns UNKNOWN to callers still waiting for a receipt.
    pub async fn run(
        self,
        mut network: Network,
        stop: oneshot::Receiver<()>,
        mut publish: impl FnMut(Authority) -> bool,
    ) -> Result<Activity> {
        self.verify_network(&network)?;
        self.serve(&mut network, stop, &mut publish).await
    }

    fn verify_network(&self, network: &Network) -> Result<()> {
        for (&group, replica) in &self.groups {
            let policy = replica.attestation();
            if policy != network.attestation() {
                return Err(Error::Installation);
            }
            if let Some((identity, members, seed)) = replica.binding()
                && !network.supports_installation(
                    identity,
                    members,
                    Binding { group, seed },
                    policy,
                )
            {
                return Err(Error::Installation);
            }
        }
        Ok(())
    }

    async fn serve(
        mut self,
        wire: &mut dyn Channels,
        mut stop: oneshot::Receiver<()>,
        publish: &mut dyn FnMut(Authority) -> bool,
    ) -> Result<Activity> {
        let wakes: Vec<_> = self
            .groups
            .values()
            .map(Replica::notifier)
            .chain([wire.ready()])
            .collect();
        let mut tick_at = Instant::now() + self.period;
        while matches!(stop.try_recv(), Err(oneshot::error::TryRecvError::Empty)) {
            let now = Instant::now();
            let tick = now >= tick_at;
            if tick {
                // Do not replay an unbounded backlog of ticks after a long fsync.
                tick_at = now + self.period;
                self.stats.ticks = self.stats.ticks.saturating_add(1);
            }
            if self.sweep(tick, wire, publish)? {
                tokio::task::yield_now().await;
                continue;
            }
            let signal = select_all(wakes.iter().cloned().map(|n| Box::pin(n.notified_owned())));
            tokio::select! {
                biased;
                _=&mut stop=>break,
                _=tokio::time::sleep_until(tick_at)=>{},
                _=signal=>{},
            }
        }
        Ok(self.stats)
    }

    fn sweep(
        &mut self,
        tick: bool,
        wire: &mut dyn Channels,
        publish: &mut dyn FnMut(Authority) -> bool,
    ) -> Result<bool> {
        let mut more = false;
        if tick {
            for replica in self.groups.values_mut() {
                let turn = replica.drive(Input::Tick, publish)?;
                self.stats.forward(wire, turn.packets)?;
            }
        }
        for i in 0..RECEIVE_BUDGET {
            let Some((from, packet)) = wire.receive() else {
                break;
            };
            self.stats.received = self.stats.received.saturating_add(1);
            let replica = self
                .groups
                .get_mut(&packet.packet.group)
                .ok_or(Error::UnknownGroup)?;
            let turn = replica.drive(
                Input::Receive {
                    from,
                    packet: Box::new(packet),
                },
                publish,
            )?;
            self.stats.forward(wire, turn.packets)?;
            more = i + 1 == RECEIVE_BUDGET;
        }
        if self.transfers.is_empty() {
            for i in 0..RECEIVE_BUDGET {
                let Some(proof) = wire.receive_proof() else {
                    break;
                };
                self.groups
                    .get_mut(&proof.statement().group)
                    .ok_or(Error::UnknownGroup)?
                    .accept_proof(proof)?;
                more |= i + 1 == RECEIVE_BUDGET;
            }
        } else {
            more |= self.catch_up(wire.rolling().ok_or(Error::Installation)?, tick)?;
        }
        // At most one foreground turn per installed group on every sweep.
        for replica in self.groups.values_mut() {
            if replica.attestation().is_some() {
                let net = wire.rolling().ok_or(Error::Installation)?;
                for (proof, signature) in replica.rotate_attested(tick)?.into_iter().flatten() {
                    self.stats.announce(net, proof, signature)?;
                }
            } else {
                for proof in replica.rotate(tick)?.into_iter().flatten() {
                    self.stats.broadcast(wire, proof)?;
                }
            }
            let turn = replica.drive(Input::Poll, publish)?;
            self.stats.forward(wire, turn.packets)?;
            more |= turn.again;
        }
        Ok(more)
    }
}

impl Activity {
    fn announce(
        &mut self,
        net: &Network,
        proof: Proof,
        signature: ahadb_replica::Signature,
    ) -> Result<()> {
        for to in 1..=3 {
            if proof.statement().identity.node.get() != u128::from(to) {
                self.account(net.try_send_endorsed(to, proof, &signature))?;
            }
        }
        Ok(())
    }

    fn forward(&mut self, wire: &mut dyn Channels, packets: Vec<Envelope>) -> Result<()> {
        for packet in packets {
            self.account(wire.send(&packet))?;
        }
        Ok(())
    }

    fn broadcast(&mut self, wire: &mut dyn Channels, proof: Proof) -> Result<()> {
        for to in 1..=3 {
            if proof.statement().identity.node.get() != u128::from(to) {
                self.account(wire.send_proof(to, proof))?;
            }
        }
        Ok(())
    }

    fn account(&mut self, result: ahadb_peer::Result<()>) -> Result<()> {
        match result {
            Ok(()) => self.queued = self.queued.saturating_add(1),
            Err(LinkError::Stream(
                StreamError::Full | StreamError::Stale | StreamError::Closed,
            )) => self.skipped = self.skipped.saturating_add(1),
            Err(e) => return Err(e.into()),
        }
        Ok(())
    }
}
