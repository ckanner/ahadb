//! Report only a certified installed floor to Raft. The embedded
//! MemStorage snapshot describes the latest commit and has no state bytes.
use crate::Entry;
use raft::{
    GetEntriesContext, RaftState, Storage, StorageError, eraftpb::Snapshot, storage::MemStorage,
};
use std::ops::Deref;

pub(super) struct Mirror(pub(super) MemStorage);

pub(super) fn marker(index: u64, term: u64) -> Snapshot {
    let mut snapshot = Snapshot::default();
    let meta = snapshot.mut_metadata();
    meta.index = index;
    meta.term = term;
    meta.set_conf_state((vec![1, 2, 3], vec![]).into());
    snapshot
}

impl Deref for Mirror {
    type Target = MemStorage;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl Storage for Mirror {
    fn initial_state(&self) -> raft::Result<RaftState> {
        self.0.initial_state()
    }

    fn entries(
        &self,
        low: u64,
        high: u64,
        max_size: impl Into<Option<u64>>,
        context: GetEntriesContext,
    ) -> raft::Result<Vec<Entry>> {
        self.0.entries(low, high, max_size, context)
    }

    fn term(&self, index: u64) -> raft::Result<u64> {
        self.0.term(index)
    }

    fn first_index(&self) -> raft::Result<u64> {
        self.0.first_index()
    }

    fn last_index(&self) -> raft::Result<u64> {
        self.0.last_index()
    }

    fn snapshot(&self, request_index: u64, _to: u64) -> raft::Result<Snapshot> {
        self.first_index().and_then(|first| {
            let floor = first - 1;
            if floor == 0 || floor < request_index {
                return Err(raft::Error::Store(
                    StorageError::SnapshotTemporarilyUnavailable,
                ));
            }
            self.term(floor).map(|term| marker(floor, term))
        })
    }
}
