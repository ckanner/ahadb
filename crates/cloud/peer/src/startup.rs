//! The process counter is allocated durably outside the data volume.
//! Same-boot TCP reconnects advance the dialer's low word instead.
use super::*;
use channel::Lease;
use tokio::sync::oneshot;

#[derive(Clone, Copy, Debug)]
pub struct Roster {
    pub members: [Identity; 3],
    pub launch: NonZeroU32,
}

impl Roster {
    pub(super) fn validate(self, local: Identity) -> Result<()> {
        for (position, member) in self.members.iter().enumerate() {
            if member.deployment != local.deployment || member.node.get() != position as u128 + 1 {
                return Err(Error::Identity);
            }
        }
        if !self.members.contains(&local) {
            return Err(Error::Identity);
        }
        Ok(())
    }

    fn hello(&self, launch: u32, bindings: &[Binding], approved: Option<Digest>) -> Vec<u8> {
        let mut out = launch.to_be_bytes().to_vec();
        if let Some(binding) = approved {
            out.extend_from_slice(b"AHADBPH3");
            out.extend_from_slice(&binding);
        } else {
            out.extend_from_slice(b"AHADBPH2");
        }
        for member in self.members {
            out.extend_from_slice(&member.volume_incarnation.get().to_be_bytes());
        }
        // The transport already checked the exact sorted group roster.
        // Bind each corresponding physical SQL baseline in the same order.
        for b in bindings {
            out.extend_from_slice(&b.seed);
        }
        out
    }
}

pub(super) enum Destination<'a> {
    Packet(Lease<'a>),
    CatchUp(Lease<'a, Delivery>, PeerSession),
}

impl Route {
    /// Called while holding remote_launch. Old leases cannot publish even
    /// if they were parsing a frame during retirement.
    pub(super) fn retire(&self) {
        for lane in &self.lanes {
            lane.reset();
        }
        self.catchup.reset();
    }

    pub(super) async fn negotiate(&self, session: &mut streams::Session) -> Result<u32> {
        let generation = session.generation();
        if generation as u32 == 0 {
            return Err(Error::Protocol);
        }
        let mut launch = self.epoch;
        let mut dialer = self.epoch;
        if let Some(r) = self.roster {
            let first = wire::group(self.bindings[0].group);
            session.sender.try_send(
                first,
                &r.hello(self.epoch, &self.bindings, self.attestation),
            )?;
            let opening = session.receiver.recv().await?;
            let bytes = opening.payload();
            launch = u32::from_be_bytes(*bytes.first_chunk().ok_or(Error::Protocol)?);
            if opening.group != first || bytes != r.hello(launch, &self.bindings, self.attestation)
            {
                return Err(Error::Identity);
            }
            if self.identity.node.get() > u128::from(self.remote) {
                dialer = launch;
            }
        }
        if generation >> 32 != u64::from(dialer) {
            return Err(Error::Identity);
        }
        Ok(launch)
    }

    pub(super) fn admit(
        &self,
        launch: u32,
        lane: Lane,
        generation: u64,
        sender: streams::Sender,
    ) -> Result<(Destination<'_>, oneshot::Receiver<()>)> {
        let mut current = self.remote_launch.lock().unwrap();
        if launch < *current {
            return Err(streams::Error::Stale.into());
        }
        if launch > *current {
            self.retire();
            *current = launch;
        }
        let n = self.bindings.len();
        if lane == Lane::CatchUp {
            let key = PeerSession::admitted(self, launch, generation)?;
            let (lease, stop) = self.catchup.install(generation, sender, n);
            Ok((Destination::CatchUp(lease, key), stop))
        } else {
            let (lease, stop) = self.lanes[lane as usize - 1].install(generation, sender, n);
            Ok((Destination::Packet(lease), stop))
        }
    }
}
