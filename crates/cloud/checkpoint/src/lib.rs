//! One local Raft log volume with a separately synced progress witness.
//!
//! The external allocator supplies the exact deployment, node, volume and
//! group incarnations. Fence the old writer, use a private stable local path
//! and prevent concurrent edits. A lock supplements that fencing. Restoring
//! both files from the same old image requires an independent progress check.
//! A single-group volume supports atomic local generation changes with a
//! separately certified cut. This layer never establishes quorum or ACK.
mod directory;
mod roll;
mod tests;
mod witness;

use ahadb_raft_io::Volume as Log;
pub use ahadb_raft_io::{
    Anchor, Entry, Error, Group, HardState, Id, Identity, MAX_BATCH_BYTES, MAX_BATCH_ENTRIES,
    MAX_ENTRY_BYTES, MAX_GROUPS, Progress, Result,
};
use directory::{Barrier, Directory};
pub use roll::{
    Image, MAX_SNAPSHOT_BYTES, PreparedRoll, Recovery, Replacement, RollJob, RollPhase,
    image_digest,
};
use std::fs::File;
use std::path::Path;
use witness::Witness;

/// Exclusive local storage for a fixed roster. Field order closes the inner
/// log before releasing the outer directory lock.
pub struct Volume {
    log: Log,
    witness: Witness,
    quarantined: bool,
    directory: Directory,
}

fn initial(groups: &[Group]) -> impl ExactSizeIterator<Item = (Group, Progress)> + '_ {
    groups.iter().map(|&group| (group, Progress::default()))
}

impl Volume {
    /// Explicit first installation only. A failed installation is never
    /// retried in place, even if the directory appears empty.
    pub fn create(root: &Path, identity: Identity, groups: &[Group]) -> Result<Self> {
        let witness = Witness::new(identity, initial(groups))?;
        let directory = Directory::acquire(root, true)?;
        Self::install(directory, witness, &mut File::sync_all)
    }

    fn install(directory: Directory, witness: Witness, sync: Barrier<'_>) -> Result<Self> {
        let groups: Vec<_> = witness.slots.keys().copied().collect();
        let log = Log::create(&directory.log(), witness.identity, &groups)?;
        directory.publish(&witness.encode(), sync)?;
        directory.sync_parent(sync)?;
        Ok(Self {
            log,
            witness,
            quarantined: false,
            directory,
        })
    }

    /// Validate the caller's fixed identities, a complete local witness and
    /// every retained entry. A paired rollback needs an external check.
    pub fn recover(root: &Path, identity: Identity, groups: &[Group]) -> Result<Self> {
        let witness = Witness::new(identity, initial(groups))?;
        Self::open(root, witness, false, &mut File::sync_all)
    }

    /// Also require exact progress from an independent, trusted source.
    pub fn recover_exact(
        root: &Path,
        identity: Identity,
        expected: &[(Group, Progress)],
    ) -> Result<Self> {
        let witness = Witness::new(identity, expected.iter().copied())?;
        Self::open(root, witness, true, &mut File::sync_all)
    }

    fn open(root: &Path, mut witness: Witness, exact: bool, sync: Barrier<'_>) -> Result<Self> {
        let directory = Directory::acquire(root, false)?;
        directory.check_layout()?;
        let bytes = directory.read(witness.size())?;
        witness.restore(&bytes, exact)?;
        let expected: Vec<_> = witness.slots.iter().map(|(&g, &p)| (g, p)).collect();
        let log = Log::recover(&directory.log(), witness.identity, &expected)?;
        directory.seal(sync)?;
        Ok(Self {
            log,
            witness,
            quarantined: false,
            directory,
        })
    }

    fn ready(&self) -> Result<()> {
        if self.quarantined || self.directory.abandoned() {
            return Err(Error::Quarantined);
        }
        Ok(())
    }

    /// Includes uncommitted entries. No application progress is implied.
    pub fn progress(&self, group: Group) -> Result<Progress> {
        self.ready()?;
        self.log.progress(group)
    }

    /// Reads local bytes regardless of commit status.
    pub fn entry(&mut self, group: Group, index: u64) -> Result<Option<Entry>> {
        self.ready()?;
        self.log.entry(group, index)
    }

    /// Return local progress only after both the log and its witness have
    /// completed their persistence barriers. The driver owns quorum.
    pub fn persist(
        &mut self,
        group: Group,
        entries: &[Entry],
        hard: Option<&HardState>,
    ) -> Result<Progress> {
        self.persist_with(group, entries, hard, &mut File::sync_all)
    }

    fn persist_with(
        &mut self,
        group: Group,
        entries: &[Entry],
        hard: Option<&HardState>,
        sync: Barrier<'_>,
    ) -> Result<Progress> {
        self.ready()?;
        // Never append across a missing or damaged witness. Input errors
        // and unknown groups must not be mistaken for failed publication.
        self.log.progress(group)?;
        self.quarantined = true;
        let prior = self.directory.read(self.witness.size())?;
        self.witness.verify(&prior)?;
        // A failed reservation must not create a live suffix that can no
        // longer be certified by the original progress witness.
        if self.directory.reserved.is_some() {
            self.directory.check_layout()?;
        }
        self.quarantined = false;
        // Log enforces its own fail-stop boundary for uncertain inner I/O.
        // Once it advances, a failed publish or panic freezes every group.
        let progress = self.log.persist(group, entries, hard)?;
        self.quarantined = true;
        self.directory.check_layout()?;
        self.witness.slots.insert(group, progress);
        self.directory.publish(&self.witness.encode(), sync)?;
        self.quarantined = false;
        Ok(progress)
    }
}
