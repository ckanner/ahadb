use crate::*;
use ahadb_checkpoint::{Anchor, HardState};
use raft::{
    Config, GetEntriesContext, RawNode, ReadOnlyOption, ReadState, StateRole, Storage,
    eraftpb::Snapshot, storage::MemStorage,
};

pub(super) struct Peer {
    pub(super) identity: Identity,
    group: Group,
    node: RawNode<MemStorage>,
    progress: Progress,
    applied: u64,
    applied_term: u64,
    boot: Id,
    sequence: u64,
    pub(super) pending: Option<ReadId>,
    pub(super) floor: u64,
}

impl ReadId {
    fn tag(self) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(32);
        bytes.extend_from_slice(&self.boot.get().to_be_bytes());
        bytes.extend_from_slice(&self.sequence.to_be_bytes());
        bytes.extend_from_slice(&self.term.to_be_bytes());
        bytes
    }
}

impl Peer {
    pub(super) fn load(
        volume: &mut Volume,
        identity: Identity,
        group: Group,
        boot: Id,
        machine: &mut dyn Machine,
    ) -> Result<Self> {
        let progress = volume.progress(group)?;
        Self::replay(
            identity,
            group,
            boot,
            machine,
            progress,
            volume.anchor(),
            &mut |index| volume.entry(group, index),
        )
    }

    fn replay(
        identity: Identity,
        group: Group,
        boot: Id,
        machine: &mut dyn Machine,
        progress: Progress,
        anchor: Option<Anchor>,
        fetch: &mut dyn FnMut(u64) -> ahadb_checkpoint::Result<Option<Entry>>,
    ) -> Result<Self> {
        let floor = anchor.map_or(0, |a| a.index);
        let retained = progress
            .last_index
            .checked_sub(floor)
            .ok_or(Error::Inconsistent)?;
        if retained > MAX_SLOTS || progress.vote > 3 {
            return Err(Error::Limit);
        }
        let mut entries = Vec::with_capacity(retained as usize);
        let mut applied_term = anchor.map_or(0, |a| a.term);
        for index in floor + 1..=progress.last_index {
            let entry = fetch(index)?.ok_or(Error::Inconsistent)?;
            if entry.index != index {
                return Err(Error::Inconsistent);
            }
            policy::entry(&entry, floor)?;
            if index <= progress.commit {
                machine.apply(group, &entry)?;
                applied_term = entry.term;
            }
            entries.push(entry);
        }
        let storage = MemStorage::new_with_conf_state((vec![1, 2, 3], vec![]));
        if let Some(cut) = anchor {
            Self::install(&storage, cut)?;
        }
        let config = Config {
            election_tick: ELECTION_TICKS,
            heartbeat_tick: HEARTBEAT_TICKS,
            id: identity.node.get() as u64,
            applied: progress.commit,
            check_quorum: true,
            pre_vote: true,
            read_only_option: ReadOnlyOption::Safe,
            disable_proposal_forwarding: true,
            max_pending_read_index_size: 0,
            max_size_per_msg: 512 * 1024,
            max_inflight_msgs: 8,
            max_apply_unpersisted_log_limit: 0,
            ..Config::default()
        };
        let node = Self::mirror(&storage, &entries, progress).and_then(|()| {
            RawNode::new(
                &config,
                storage,
                &slog::Logger::root(slog::Discard, slog::o!()),
            )
            .map_err(Error::Raft)
        })?;
        Ok(Self {
            identity,
            group,
            node,
            progress,
            applied: progress.commit,
            applied_term,
            boot,
            sequence: 0,
            pending: None,
            floor,
        })
    }

    fn install(storage: &MemStorage, cut: Anchor) -> Result<()> {
        // compact() alone forgets the term at first_index - 1. Persisted
        // suffix entries and the *current* HardState follow the metadata.
        let mut snapshot = Snapshot::default();
        let meta = snapshot.mut_metadata();
        meta.index = cut.index;
        meta.term = cut.term;
        meta.set_conf_state((vec![1, 2, 3], vec![]).into());
        storage.wl().apply_snapshot(snapshot).map_err(Error::Raft)
    }

    pub(super) fn roll(&mut self, cut: Anchor) -> Result<()> {
        let storage = self.node.store();
        let tail = storage.entries(
            cut.index + 1,
            self.progress.last_index + 1,
            None,
            GetEntriesContext::empty(false),
        )?;
        Self::install(storage, cut)?;
        Self::mirror(storage, &tail, self.progress)?;
        self.floor = cut.index;
        Ok(())
    }

    pub(super) fn can_propose(&self) -> bool {
        self.progress.last_index < self.floor.saturating_add(PROPOSAL_LIMIT)
    }

    pub(super) fn status(&self) -> Status {
        let leader = self.node.raft.state == StateRole::Leader;
        Status {
            leader,
            ready: leader && self.applied_term == self.node.raft.term,
            progress: self.progress,
            applied: self.applied,
        }
    }

    pub(super) fn check(&self, event: &Event) -> Result<()> {
        let status = self.status();
        match event {
            Event::Receive { from, packet } => {
                policy::envelope(self.identity, self.group, *from, packet)?;
                if let Some(last) = packet.message.entries.last() {
                    policy::entry(last, self.floor)?;
                }
                Ok(())
            }
            Event::Campaign if status.leader => Err(Error::Unavailable),
            Event::Propose(_) | Event::Read if !status.ready => Err(Error::Unavailable),
            Event::Propose(bytes)
                if bytes.is_empty() || bytes.len() > MAX_COMMAND || !self.can_propose() =>
            {
                Err(Error::Limit)
            }
            Event::Read if self.pending.is_some() => Err(Error::Busy),
            Event::Read if self.sequence == u64::MAX => Err(Error::Limit),
            _ => Ok(()),
        }
    }

    pub(super) fn drive(
        &mut self,
        event: Event,
        volume: &mut Volume,
        machine: &mut dyn Machine,
    ) -> Result<Output> {
        let mut out = Output::default();
        let dispatched = match event {
            Event::Tick => {
                self.node.tick();
                Ok(())
            }
            Event::Campaign => self.node.campaign(),
            Event::Receive { packet, .. } => self.node.step(packet.message),
            Event::Propose(data) => {
                out.proposed = Some(self.progress.last_index + 1);
                self.node.propose(Vec::new(), data)
            }
            Event::Read => {
                self.sequence += 1;
                let request = ReadId {
                    boot: self.boot,
                    sequence: self.sequence,
                    term: self.node.raft.term,
                };
                self.node.read_index(request.tag());
                self.pending = Some(request);
                out.read = self.pending;
                Ok(())
            }
        };
        dispatched?;
        if out
            .proposed
            .is_some_and(|index| index != self.node.raft.raft_log.last_index())
        {
            return Err(Error::Inconsistent);
        }
        while self.node.has_ready() {
            self.flush(volume, machine, &mut out)?;
        }
        if !self.status().ready {
            self.pending = None;
        }
        Ok(out)
    }

    fn persist(
        &mut self,
        volume: &mut Volume,
        entries: &[Entry],
        hard: Option<&HardState>,
    ) -> Result<()> {
        if entries.is_empty() && hard.is_none() {
            return Ok(());
        }
        for entry in entries {
            policy::entry(entry, self.floor)?;
        }
        self.progress = volume.persist(self.group, entries, hard)?;
        Self::mirror(self.node.store(), entries, self.progress)
    }

    // Fail before mutating the cache if the local witness describes a
    // different extent. The durable volume always precedes this mirror.
    fn mirror(storage: &MemStorage, entries: &[Entry], progress: Progress) -> Result<()> {
        if progress.commit > progress.last_index {
            return Err(Error::Inconsistent);
        }
        let mut store = storage.wl();
        store.set_hardstate(progress.hard_state());
        store.append(entries).map_err(Error::Raft)
    }

    fn apply(&mut self, machine: &mut dyn Machine, entry: &Entry) -> Result<()> {
        if entry.index != self.applied + 1 || entry.index > self.progress.commit {
            return Err(Error::Inconsistent);
        }
        machine.apply(self.group, entry)?;
        self.applied = entry.index;
        self.applied_term = entry.term;
        Ok(())
    }

    fn confirm(&mut self, state: &ReadState) -> Result<Barrier> {
        let read = self.pending.take().ok_or(Error::Inconsistent)?;
        if read.term != self.node.raft.term
            || !self.status().ready
            || state.index > self.applied
            || state.index == 0
            || state.request_ctx != read.tag()
        {
            return Err(Error::Inconsistent);
        }
        Ok(Barrier {
            read,
            index: state.index,
        })
    }

    fn flush(
        &mut self,
        volume: &mut Volume,
        machine: &mut dyn Machine,
        out: &mut Output,
    ) -> Result<()> {
        let mut ready = self.node.ready();
        if !ready.snapshot().is_empty() {
            return Err(Error::Inconsistent);
        }
        // Keep even the leader's early messages private until all local
        // persistence, application and read checks in this event succeed.
        self.persist(volume, ready.entries(), ready.hs())?;
        let mut messages = ready.take_messages();
        messages.extend(ready.take_persisted_messages());
        let mut committed = ready.take_committed_entries();
        let states = ready.take_read_states();
        let mut light = self.node.advance_append(ready);
        committed.extend(light.take_committed_entries());
        messages.extend(light.take_messages());
        self.finish(
            volume,
            machine,
            out,
            light.commit_index(),
            committed,
            states,
        )?;
        out.packets
            .extend(messages.into_iter().map(|message| Packet {
                deployment: self.identity.deployment,
                group: self.group,
                message,
            }));
        Ok(())
    }

    fn finish(
        &mut self,
        volume: &mut Volume,
        machine: &mut dyn Machine,
        out: &mut Output,
        commit: Option<u64>,
        committed: Vec<Entry>,
        states: Vec<ReadState>,
    ) -> Result<()> {
        if let Some(commit) = commit {
            let mut hard = self.progress.hard_state();
            hard.commit = commit;
            self.persist(volume, &[], Some(&hard))?;
        }
        for entry in committed {
            self.apply(machine, &entry)?;
        }
        self.node.advance_apply_to(self.applied);
        for state in states {
            out.barrier = Some(self.confirm(&state)?);
        }
        Ok(())
    }
}

#[path = "tests.rs"]
mod tests;
