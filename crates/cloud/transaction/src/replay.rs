//! A detached verifier for archived state, without a network path, proposer,
//! client read channel or dispatcher. The caller authenticates the common seed,
//! both certificates and the entire contiguous suffix before handing it over.

use super::*;
use projection::Projection;

enum Stage {
    Genesis,
    Expected(u64, Digest),
    Applied,
    Failed,
}

pub struct Replay {
    machine: Projection,
    stage: Stage,
}

impl Seed {
    /// Open an isolated recovery worker. A caller starting at genesis may
    /// immediately apply its authenticated tail. To start at a certified cut,
    /// bind the independently verified index and state digest first.
    pub fn project(self, expected: Digest) -> Result<Replay> {
        if self.digest() != expected {
            return Err(Error::Inconsistent);
        }
        Ok(Replay {
            machine: Projection::open(self)?,
            stage: Stage::Genesis,
        })
    }
}

impl Replay {
    /// The state field from a certified checkpoint, never the rolling log
    /// digest or a value computed from the incoming file by the caller.
    pub fn expect_snapshot(&mut self, index: u64, state: Digest) -> raft::Result<()> {
        if index == 0 || !matches!(self.stage, Stage::Genesis) {
            return Err(raft::Error::Invalid);
        }
        self.stage = Stage::Expected(index, state);
        Ok(())
    }

    /// Compare a known receipt against this historical projection. This
    /// cannot establish present authority, release data, or create a new ACK.
    pub fn matches_receipt(&self, lookup: Lookup, receipt: &Receipt) -> bool {
        let query = Query::Lookup {
            scope: lookup.scope,
            subject: lookup.subject,
            request: lookup.request,
        };
        matches!(self.stage, Stage::Applied)
            && matches!(self.machine.read(query),Ok(Answer::Committed(ref r)) if r==receipt)
    }
}

impl raft::Machine for Replay {
    fn apply(&mut self, group: Group, entry: &raft::Entry) -> raft::Result<()> {
        if !matches!(self.stage, Stage::Genesis | Stage::Applied) {
            return Err(raft::Error::Unavailable);
        }
        self.stage = Stage::Failed;
        self.machine.apply(group, entry)?;
        self.stage = Stage::Applied;
        Ok(())
    }

    fn snapshot(&self, group: Group, index: u64) -> raft::Result<Vec<u8>> {
        if !matches!(self.stage, Stage::Applied) {
            return Err(raft::Error::Unavailable);
        }
        self.machine.snapshot(group, index)
    }

    fn restore(&mut self, group: Group, index: u64, bytes: &[u8]) -> raft::Result<()> {
        let Stage::Expected(at, state) = std::mem::replace(&mut self.stage, Stage::Failed) else {
            return Err(raft::Error::Invalid);
        };
        if at != index
            || bytes.len() > raft::MAX_SNAPSHOT_BYTES
            || ahadb_checkpoint::image_digest(bytes) != state
        {
            return Err(raft::Error::Inconsistent);
        }
        self.machine.restore(group, index, bytes)?;
        self.stage = Stage::Applied;
        Ok(())
    }
}
