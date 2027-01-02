//! Local physical capture and detached validation. The caller pairs the
//! Node and Rotation returned by one workspace and authenticates the voter.
//! Only one job may be outstanding per custodian.
use super::*;
use ahadb_archiver::{Cost, Occupancy, Source};
use ahadb_checkpoint::Anchor;
use ahadb_rotation::Rotation;
use ahadb_transaction::{Node, Replay, Seed};
use std::path::Path;

/// Move this to an independently scheduled per-holder retention worker.
/// It contains exactly one approved image and at most WINDOW entries.
pub struct Capture {
    origin: Identity,
    pub(super) binding: Digest,
    pub(super) plan: Plan,
    image: Vec<u8>,
    pub(super) entries: Vec<Entry>,
}

/// Owns the exclusive spool lock and any fresh, verified receipts.
/// No mutable source handle or unchecked receipt enters the controller.
pub struct Keeper {
    binding: Digest,
    origin: Identity,
    seed: Seed,
    source: Source,
    pub(super) floor: Anchor,
    last: Option<Retained>,
}

fn project(seed: &Seed, plan: Plan) -> ahadb_archiver::Result<Replay> {
    let base = plan.window().base();
    seed.clone()
        .project(plan.window().stream().profile)
        .and_then(|mut replay| {
            replay
                .expect_snapshot(base.index, base.state)
                .map(|()| replay)
                .map_err(ahadb_transaction::Error::from)
        })
        .map_err(|_| ahadb_archiver::Error::Identity)
}

// Unreferenced files count too. A damaged or overfull volume cannot vote to
// release a log. Reservations for incomplete windows are never refunded.
fn grant(held: usize) -> Budget {
    Budget {
        files: PER_WINDOW.files * held as u32,
        bytes: PER_WINDOW.bytes * held as u64,
    }
}

fn charged(used: Occupancy, held: usize) -> Result<()> {
    let current = grant(held);
    if used.bytes > current.bytes || used.files > current.files {
        return Err(Error::Capacity);
    }
    Ok(())
}

impl Catalog {
    /// Open under an independent volume fence. Revalidate every complete
    /// chain on a restart in order, never from a scanned "latest" file.
    pub fn keeper(
        &self,
        root: &Path,
        origin: Identity,
        seed: Seed,
        create: bool,
    ) -> Result<Keeper> {
        let profile = self.profile;
        if seed.digest() != profile.stream.profile || seed.group() != profile.genesis.group() {
            return Err(Error::Profile);
        }
        let reservation = profile
            .holders
            .iter()
            .find(|h| h.origin == origin)
            .ok_or(Error::Profile)?;
        let pairs = self.pins()?;
        if create && !pairs.is_empty() {
            return Err(Error::Order);
        }
        let mut source = if create {
            Source::create(root, origin, reservation.budget)
        } else {
            Source::open(root, origin, reservation.budget)
        }
        .map_err(Error::Source)?;
        charged(
            source.occupancy(),
            pairs.len() + usize::from(self.history.pending.is_some()),
        )?;
        let mut last = None;
        for segment in pairs.chunks(MAX_WINDOWS) {
            last = Some(
                source
                    .resume(segment, |plan| project(&seed, plan))
                    .map_err(Error::Source)?,
            );
        }
        Ok(Keeper {
            binding: profile.binding,
            origin,
            seed,
            source,
            floor: self.history.tip.anchor(),
            last,
        })
    }

    /// Capture only a locally witnessed, pinned intent before compaction.
    /// The independently installed base may have a different voter mask.
    pub(super) fn capture(&self, node: &mut Node, rotation: &Rotation) -> Result<Capture> {
        let intent = self.pending()?.ok_or(Error::Order)?;
        let origin = rotation.local();
        let base = rotation.current().ok_or(Error::Order)?;
        if rotation.members() != self.profile.genesis.members()
            || rotation.seed() != self.profile.stream.profile
            || intent.tip.proofs()[origin.node.get() as usize - 1].is_none()
            || base.anchor() != self.history.tip.anchor()
        {
            return Err(Error::Evidence);
        }
        let image = node.export_snapshot(&base).map_err(|_| Error::Evidence)?;
        let entries = (base.index() + 1..=intent.tip.index())
            .map(|index| node.committed_entry(index))
            .collect::<ahadb_transaction::Result<_>>()
            .map_err(|_| Error::Evidence)?;
        Ok(Capture {
            origin,
            binding: self.profile.binding,
            plan: intent.plan,
            image,
            entries,
        })
    }

    /// The local adapter takes two live, independently locked custody
    /// handles. No detached byte string alone can grant a pin.
    pub fn confirm(&mut self, a: &Keeper, b: &Keeper) -> Result<Pair> {
        let a = a.receipt(self.profile.binding)?;
        let b = b.receipt(self.profile.binding)?;
        self.approve(a, b)
    }
}

impl Keeper {
    pub fn source(&self) -> &Source {
        &self.source
    }
    pub fn origin(&self) -> Identity {
        self.origin
    }
    fn receipt(&self, binding: Digest) -> Result<&Retained> {
        if binding != self.binding {
            return Err(Error::Profile);
        }
        self.last.as_ref().ok_or(Error::Order)
    }

    /// Blocking local CPU, replay and durability. Run on a dedicated
    /// worker. The controller cannot count a failed or stale attempt.
    pub fn retain(&mut self, input: Capture) -> Result<Cost> {
        let window = input.plan.window();
        if input.origin != self.origin || input.binding != self.binding {
            return Err(Error::Profile);
        }
        if window.base() != self.floor && window.tip() != self.floor {
            return Err(Error::Order);
        }
        self.last = None;
        let replay = project(&self.seed, input.plan).map_err(Error::Source)?;
        let held = (window.tip().index - 1).div_ceil(WINDOW) as usize;
        let evidence = self
            .source
            .retain_within(
                input.plan,
                &input.image,
                &input.entries,
                replay,
                grant(held),
            )
            .map_err(Error::Source)?;
        let cost = evidence.cost();
        self.floor = window.tip();
        self.last = Some(evidence);
        Ok(cost)
    }
}
