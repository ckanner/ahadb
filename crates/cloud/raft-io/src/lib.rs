//! A synchronous, exclusive log volume. A successful write is durable on
//! this node. Only a Raft driver can establish quorum, apply and issue ACKs.
//!
//! The allocator owns the parent directory, the exact group roster and a
//! trusted restart expectation. It must fence the old process before opening
//! this volume and must never replace its path while the handle is live.
//! A local roll copies the retained suffix to a newly allocated generation.
//! The checkpoint owner must atomically bind that generation to its snapshot.
mod progress;
mod tests;

use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsStr;
use std::fs::{self, File};
use std::io::{self, Read};
use std::num::NonZeroU128;
use std::os::unix::fs::{DirBuilderExt, MetadataExt};
use std::path::Path;
use std::sync::Arc;

pub use progress::{Anchor, MAX_BATCH_BYTES, MAX_BATCH_ENTRIES, MAX_ENTRY_BYTES, Progress};
use raft_engine::env::{DefaultFileSystem, FileSystem};
use raft_engine::{Config, Engine, LogBatch, MessageExt, ReadableSize, RecoveryMode, Version};
pub use raft_proto::eraftpb::{Entry, HardState};

pub const MAX_GROUPS: usize = 1024;
const HEADER_KEY: &[u8] = b"ahadb/raft-io/v1";
const REWRITE: &str = "0000000000000001.rewrite";
// Pinned e7a2224b file header: magic, V2 and zero alignment, both u64 BE.
const V2_HEADER: &[u8] =
    b"RAFT-LOG-FILE-HEADER-9986AB3E47F320B394C8E84916EB0ED5\0\0\0\0\0\0\0\x02\0\0\0\0\0\0\0\0";

pub type Id = NonZeroU128;
pub type Result<T> = std::result::Result<T, Error>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Identity {
    pub deployment: Id,
    pub node: Id,
    pub volume_incarnation: Id,
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct Group {
    pub group: Id,
    pub group_incarnation: Id,
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("expected an absolute UTF-8 volume path in a trusted parent")]
    Path,
    #[error("empty or duplicate group roster")]
    Roster,
    #[error("group incarnation is not installed on this volume")]
    UnknownGroup,
    #[error("volume layout, identity, log or restart progress mismatch")]
    Mismatch,
    #[error("volume quarantined after an uncertain storage operation")]
    Quarantined,
    #[error("no new entries or hard state change")]
    Empty,
    #[error("group count or write size limit exceeded")]
    Capacity,
    #[error("invalid entry index, term or format")]
    Entry,
    #[error("invalid hard state or commit beyond the log")]
    HardState,
    #[error("replacement would touch the committed prefix or reuse an index and term")]
    Conflict,
    #[error(transparent)]
    Io(#[from] io::Error),
    #[error(transparent)]
    Engine(#[from] raft_engine::Error),
}

struct Record;

impl MessageExt for Record {
    type Entry = Entry;
    fn index(entry: &Entry) -> u64 {
        entry.index
    }
}

#[derive(Clone, Copy)]
struct Slot {
    number: u64,
    progress: Progress,
    anchor: Option<Anchor>,
}

fn roster(
    items: impl ExactSizeIterator<Item = (Group, Progress)>,
) -> Result<BTreeMap<Group, Slot>> {
    if items.len() > MAX_GROUPS {
        return Err(Error::Capacity);
    }
    let count = items.len();
    let mut slots: BTreeMap<_, _> = items
        .map(|(group, progress)| {
            (
                group,
                Slot {
                    number: 0,
                    progress,
                    anchor: None,
                },
            )
        })
        .collect();
    if count == 0 || slots.len() != count {
        return Err(Error::Roster);
    }
    // Never truncate or hash a 128-bit logical identity into a u64 region.
    for (i, slot) in slots.values_mut().enumerate() {
        slot.number = i as u64 + 1;
    }
    Ok(slots)
}

fn config(dir: &Path) -> Result<Config> {
    if !dir.is_absolute() || dir.file_name().is_none() {
        return Err(Error::Path);
    }
    Ok(Config {
        dir: dir.to_str().ok_or(Error::Path)?.to_owned(),
        recovery_mode: RecoveryMode::AbsoluteConsistency,
        format_version: Version::V2,
        enable_log_recycle: false,
        batch_compression_threshold: ReadableSize(0),
        ..Config::default()
    })
}

// Engine::open can create missing queues and skip files up to a gap. Refuse
// either before calling it. This format never purges, rewrites or recycles.
fn preflight(dir: &Path) -> Result<()> {
    if !dir.symlink_metadata()?.is_dir() {
        return Err(Error::Mismatch);
    }
    check_directory(fs::read_dir(dir))
}

fn checked_name(item: io::Result<fs::DirEntry>) -> Result<std::ffi::OsString> {
    let item = item?;
    let meta = item.metadata()?;
    if !meta.is_file() || meta.nlink() != 1 {
        return Err(Error::Mismatch);
    }
    let name = item.file_name();
    if name == "LOCK" {
        if meta.len() != 0 {
            return Err(Error::Mismatch);
        }
    } else {
        let mut header = [0; V2_HEADER.len()];
        File::open(item.path()).and_then(|mut file| file.read_exact(&mut header))?;
        if header != V2_HEADER || (name == REWRITE && meta.len() != V2_HEADER.len() as u64) {
            return Err(Error::Mismatch);
        }
    }

    Ok(name)
}

fn check_directory(files: io::Result<fs::ReadDir>) -> Result<()> {
    let mut names = BTreeSet::new();
    for item in files? {
        names.insert(checked_name(item)?);
    }
    if !names.remove(OsStr::new("LOCK")) || !names.remove(OsStr::new(REWRITE)) || names.is_empty() {
        return Err(Error::Mismatch);
    }
    for (i, name) in names.into_iter().enumerate() {
        if name != OsStr::new(&format!("{:016}.raftlog", i + 1)) {
            return Err(Error::Mismatch);
        }
    }
    Ok(())
}

// Native entries keep payloads out of Raft Engine's in-memory KV map.
// A single metadata key per slot binds the complete local progress to them.
struct Frame<'a> {
    number: u64,
    entries: &'a [Entry],
    key: &'a [u8],
    value: Vec<u8>,
}

impl Slot {
    fn verify(self, progress: Progress) -> Result<()> {
        if self.progress != progress {
            return Err(Error::Mismatch);
        }
        Ok(())
    }
    fn floor(self) -> u64 {
        self.anchor.map_or(0, |a| a.index)
    }

    fn header(self, id: Identity, group: Group) -> Vec<u8> {
        let mut bytes = self.progress.header(id, group);
        if let Some(anchor) = self.anchor {
            bytes.extend_from_slice(&anchor.encode());
        }
        bytes
    }

    fn frame(self, id: Identity, group: Group, entries: &[Entry]) -> Frame<'_> {
        Frame {
            number: self.number,
            entries,
            key: HEADER_KEY,
            value: self.header(id, group),
        }
    }
}

fn write_frames<'a, F: FileSystem>(
    engine: &Engine<F>,
    frames: impl IntoIterator<Item = Frame<'a>>,
) -> Result<()> {
    let mut batch = LogBatch::default();
    for frame in frames {
        batch
            .add_entries::<Record>(frame.number, frame.entries)
            .and_then(|()| batch.put(frame.number, frame.key.to_vec(), frame.value))?;
    }
    sync(engine, &mut batch)
}

fn completion(bytes: raft_engine::Result<usize>) -> Result<()> {
    if bytes? == 0 {
        return Err(Error::Mismatch);
    }
    Ok(())
}

fn sync<F: FileSystem>(engine: &Engine<F>, batch: &mut LogBatch) -> Result<()> {
    if batch.is_empty() {
        return Err(Error::Empty);
    }
    completion(engine.write(batch, true))
}

// The synchronous append does not sync the other queue's new header.
// Publish both file names and finally the new volume directory.
fn publish_directory(dir: &Path) -> Result<()> {
    let parent = dir.parent().ok_or(Error::Path)?;
    let rewrite = dir.join(REWRITE);
    for node in [rewrite.as_path(), dir, parent] {
        File::open(node).and_then(|handle| handle.sync_all())?;
    }
    Ok(())
}

/// The handle exclusively owns the fixed group slots. All operations that
/// might touch disk require mutable access. A failed write or read freezes
/// every slot, including when a storage panic unwinds through the caller.
pub struct Volume<F: FileSystem = DefaultFileSystem> {
    dir: std::path::PathBuf,
    identity: Identity,
    slots: BTreeMap<Group, Slot>,
    engine: Engine<F>,
    quarantined: bool,
}

impl Volume {
    /// Creates a fresh private directory. Even an empty existing directory
    /// is an error. A failed installation must be reconciled externally.
    pub fn create(dir: &Path, identity: Identity, groups: &[Group]) -> Result<Self> {
        Self::initialize(dir, identity, groups, DefaultFileSystem)
    }

    /// Fresh, empty suffix for an externally certified replacement. The
    /// owning checkpoint protocol checks the old state and publishes this
    /// generation only after verifying its full application image.
    pub fn create_compacted(
        dir: &Path,
        identity: Identity,
        group: Group,
        progress: Progress,
        anchor: Anchor,
    ) -> Result<Self> {
        let slot = Slot {
            number: 1,
            progress,
            anchor: Some(anchor),
        };
        slot.verify(anchor.prefix(progress)?)?;
        Self::install(
            dir,
            identity,
            BTreeMap::from([(group, slot)]),
            DefaultFileSystem,
        )
    }

    /// Re-open only the exact trusted state. A longer log after an ambiguous
    /// completion also requires reconciliation outside this handle.
    pub fn recover(dir: &Path, identity: Identity, expected: &[(Group, Progress)]) -> Result<Self> {
        let slots = roster(expected.iter().copied())?;
        Self::open(dir, identity, slots)
    }

    /// Reopen one bounded group at an independently certified cut. The
    /// caller must also authenticate the corresponding application image.
    pub fn recover_compacted(
        dir: &Path,
        identity: Identity,
        group: Group,
        progress: Progress,
        anchor: Anchor,
    ) -> Result<Self> {
        let slot = Slot {
            number: 1,
            progress,
            anchor: Some(anchor),
        };
        Self::open(dir, identity, BTreeMap::from([(group, slot)]))
    }

    fn open(dir: &Path, identity: Identity, slots: BTreeMap<Group, Slot>) -> Result<Self> {
        let cfg = config(dir)?;
        preflight(dir)?;
        let engine = Engine::open(cfg)?;
        let volume = Self {
            dir: dir.to_path_buf(),
            identity,
            slots,
            engine,
            quarantined: false,
        };
        volume.verify_contents()?;
        Ok(volume)
    }

    fn verify_contents(&self) -> Result<()> {
        if self.engine.raft_groups().len() != self.slots.len() {
            return Err(Error::Mismatch);
        }
        for (&group, &slot) in &self.slots {
            let progress = slot.progress;
            let tip = progress.last_index;
            self.verify_header(group, slot)?;
            let retained = tip > slot.floor();
            if self.engine.first_index(slot.number) != retained.then(|| slot.floor() + 1)
                || self.engine.last_index(slot.number) != retained.then_some(tip)
            {
                return Err(Error::Mismatch);
            }
            self.inspect(slot, tip, &[])?;
        }
        Ok(())
    }

    /// Recheck the active generation before serving or confirming a
    /// certified image. A missing file behind a still-open FD must fail.
    pub fn verify_live(&mut self) -> Result<()> {
        if self.quarantined {
            return Err(Error::Quarantined);
        }
        self.on_disk(|v| preflight(&v.dir).and_then(|()| v.verify_contents()))
    }

    // This format has exactly one KV record per group. Stop immediately
    // at a foreign key, whether it sorts before or after the expected one.
    fn verify_header(&self, group: Group, slot: Slot) -> Result<()> {
        let expected = slot.header(self.identity, group);
        let mut matches = false;
        self.engine
            .scan_raw_messages(slot.number, None, None, false, |key, value| {
                matches = key == HEADER_KEY && value == expected;
                matches
            })
            .map_err(Error::Engine)
            .and_then(|()| {
                if matches {
                    Ok(())
                } else {
                    Err(Error::Mismatch)
                }
            })
    }

    fn cut(&mut self, group: Group, anchor: Anchor) -> Result<(Slot, Slot)> {
        let slot = self.slot(group)?;
        if self.slots.len() != 1 || anchor.index <= slot.floor() {
            return Err(Error::Mismatch);
        }
        let progress = anchor.prefix(slot.progress)?;
        self.on_disk(|old| {
            old.verify_header(group, slot)?;
            let (prefix, _) = old.inspect(slot, anchor.index, &[])?;
            if prefix != progress {
                return Err(Error::Mismatch);
            }
            let base = Slot {
                number: 1,
                progress: Progress {
                    commit: anchor.index,
                    ..progress
                },
                anchor: Some(anchor),
            };
            Ok((slot, base))
        })
    }

    /// Check an independently retained certificate against the whole local
    /// chain before reconstructing a lost in-memory snapshot candidate.
    pub fn verify_cut(&mut self, group: Group, anchor: Anchor) -> Result<()> {
        self.cut(group, anchor).map(|_| ())
    }

    /// Build a new engine, leaving the source immutable. The checkpoint
    /// owner supplies a fresh private path and publishes it independently.
    /// The original digest, hard state and every uncommitted entry survive.
    pub fn roll(&mut self, dir: &Path, group: Group, anchor: Anchor) -> Result<Self> {
        let (slot, base) = self.cut(group, anchor)?;
        self.on_disk(|old| {
            let mut next = Self::install(
                dir,
                old.identity,
                BTreeMap::from([(group, base)]),
                DefaultFileSystem,
            )?;
            old.copy_suffix(slot, group, anchor.index, &mut next)
                .map(|()| next)
        })
    }

    /// Finish an independently built, empty-suffix generation. Only its
    /// certified prefix is reusable. The live source owns the current vote,
    /// term, commit and every retained (including uncommitted) entry.
    /// Consume and close the target before the caller reopens it by path.
    pub fn finish_roll(&mut self, group: Group, anchor: Anchor, mut target: Self) -> Result<()> {
        let staged = target.slot(group)?;
        if self.identity != target.identity
            || staged.anchor != Some(anchor)
            || staged.progress.last_index != anchor.index
        {
            return Err(Error::Mismatch);
        }
        target.verify_live()?;
        self.verify_live()?;
        let (slot, base) = self.cut(group, anchor)?;
        if staged.progress != base.progress {
            target.persist(group, &[], Some(&base.progress.hard_state()))?;
        }
        self.on_disk(|old| old.copy_suffix(slot, group, anchor.index, &mut target))
    }

    // Keep at most one bounded write batch, even with a long tail.
    fn copy_suffix(&self, slot: Slot, group: Group, floor: u64, next: &mut Self) -> Result<()> {
        let mut batch = Vec::new();
        for index in floor + 1..=slot.progress.last_index {
            batch.push(self.read(slot, index)?);
            if batch.len() >= MAX_BATCH_BYTES / MAX_ENTRY_BYTES {
                next.persist(group, &batch, None)?;
                batch.clear();
            }
        }
        if !batch.is_empty() || slot.progress.commit > floor {
            next.persist(group, &batch, Some(&slot.progress.hard_state()))?;
        }
        next.progress(group).and_then(|p| slot.verify(p))
    }
}

impl<F: FileSystem + 'static> Volume<F> {
    fn initialize(dir: &Path, identity: Identity, groups: &[Group], fs: F) -> Result<Self> {
        let slots = roster(groups.iter().map(|&g| (g, Progress::default())))?;
        Self::install(dir, identity, slots, fs)
    }

    fn install(
        dir: &Path,
        identity: Identity,
        slots: BTreeMap<Group, Slot>,
        fs: F,
    ) -> Result<Self> {
        let cfg = config(dir)?;
        fs::DirBuilder::new().mode(0o700).create(dir)?;
        let engine = Engine::open_with_file_system(cfg, Arc::new(fs))?;
        let records = slots
            .iter()
            .map(|(&group, slot)| slot.frame(identity, group, &[]));
        write_frames(&engine, records)?;
        publish_directory(dir)?;
        Ok(Self {
            dir: dir.to_path_buf(),
            identity,
            slots,
            engine,
            quarantined: false,
        })
    }

    fn slot(&self, group: Group) -> Result<Slot> {
        if self.quarantined {
            return Err(Error::Quarantined);
        }
        self.slots.get(&group).copied().ok_or(Error::UnknownGroup)
    }

    /// Returns the last local persistence result, including uncommitted log.
    pub fn progress(&self, group: Group) -> Result<Progress> {
        Ok(self.slot(group)?.progress)
    }

    fn on_disk<T>(&mut self, op: impl FnOnce(&mut Self) -> Result<T>) -> Result<T> {
        self.quarantined = true;
        let value = op(self)?;
        self.quarantined = false;
        Ok(value)
    }

    fn read(&self, slot: Slot, index: u64) -> Result<Entry> {
        self.engine
            .get_entry::<Record>(slot.number, index)?
            .filter(|e| e.index == index)
            .ok_or(Error::Mismatch)
    }

    // Validate the old chain in full before accepting a replacement prefix.
    // The first conflicting term can truncate the log. Rejoining the old
    // (index, term) at a later offset would break Raft log matching.
    fn inspect(&self, slot: Slot, keep: u64, replacement: &[Entry]) -> Result<(Progress, bool)> {
        let tip = slot.progress.last_index;
        let mut verified = match slot.anchor {
            Some(a) => a.prefix(slot.progress)?,
            None => slot.progress.base(),
        };
        let mut prefix = verified;
        let mut overlap = replacement.iter();
        let mut same_term = false;
        for index in slot.floor() + 1..=tip {
            let old = self.read(slot, index)?;
            verified.extend(&old)?;
            if index <= keep {
                prefix = verified;
            } else if let Some(incoming) = overlap.next() {
                same_term |= old.term == incoming.term;
            }
        }
        slot.verify(verified).map(|()| (prefix, same_term))
    }

    /// Fetch one local log entry. An absent index in the promised prefix is
    /// a storage failure. Indices outside the log return None.
    pub fn entry(&mut self, group: Group, index: u64) -> Result<Option<Entry>> {
        let slot = self.slot(group)?;
        if index <= slot.floor() || index > slot.progress.last_index {
            return Ok(None);
        }
        self.on_disk(|this| this.read(slot, index).map(Some))
    }

    /// Persist a single group's new Ready entries and/or changed HardState.
    /// For a conflicting uncommitted suffix, pass the first different term
    /// and the entire replacement tail. A roll is a separate operation.
    pub fn persist(
        &mut self,
        group: Group,
        entries: &[Entry],
        hard: Option<&HardState>,
    ) -> Result<Progress> {
        let slot = self.slot(group)?;
        if entries.len() > MAX_BATCH_ENTRIES {
            return Err(Error::Capacity);
        }
        let mut base = slot.progress;
        if let Some(first) = entries.first()
            && first.index <= base.last_index
        {
            if first.index <= base.commit {
                return Err(Error::Conflict);
            }
            let (prefix, reused) =
                self.on_disk(|this| this.inspect(slot, first.index - 1, entries))?;
            if reused {
                return Err(Error::Conflict);
            }
            base = prefix;
        }
        let progress = base.advance(entries, hard)?;
        self.on_disk(|this| {
            let next = Slot { progress, ..slot };
            write_frames(&this.engine, [next.frame(this.identity, group, entries)])?;
            this.slots.insert(group, next);
            Ok(progress)
        })
    }
}
