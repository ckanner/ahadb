//! Generation paths come only from externally certified cuts. A v2
//! checkpoint is the only selector. No search for the newest directory.
use crate::directory::{HEAD, LOG};
use crate::*;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::ffi::{OsStr, OsString};
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt};
use std::path::PathBuf;

#[path = "prepared.rs"]
mod prepared;
pub(super) use prepared::Reservation;
pub use prepared::{PreparedRoll, RollJob};

pub const MAX_SNAPSHOT_BYTES: usize = 8 * 1024 * 1024;
const STAGED: &str = "roll.pending";
const IMAGE: &str = "image";

pub struct Image {
    pub anchor: Anchor,
    pub bytes: Vec<u8>,
}

/// A fenced replica may receive a certified cut beyond its entire old
/// log. No local vote is copied from the sending leader. Transitions with
/// an ambiguous suffix, a lower term or a changed roster are unsupported.
#[derive(Clone, Copy, Debug)]
pub struct Replacement {
    pub previous: Option<Anchor>,
    pub prior: Progress,
    pub next: Anchor,
    pub leader_term: u64,
}

impl Replacement {
    pub fn progress(self) -> Result<Progress> {
        let old = self.prior;
        let cut = self.next;
        if old.commit > old.last_index
            || old.vote > 3
            || old.last_term > old.term
            || self.leader_term < old.term
            || self.leader_term < cut.term
        {
            return Err(Error::HardState);
        }
        if cut.index <= old.last_index
            || cut.index == u64::MAX
            || cut.term == 0
            || cut.term < old.last_term
        {
            return Err(Error::Conflict);
        }
        if let Some(prev) = self.previous
            && (prev.index > old.commit || prev.voters != cut.voters)
        {
            return Err(Error::Mismatch);
        }
        Ok(Progress {
            term: self.leader_term,
            vote: if self.leader_term == old.term {
                old.vote
            } else {
                0
            },
            commit: cut.index,
            last_index: cut.index,
            last_term: cut.term,
            digest: cut.digest,
        })
    }
}

struct Generation<'a> {
    group: Group,
    anchor: Anchor,
    progress: Progress,
    bytes: &'a [u8],
    replacement: bool,
}

pub fn image_digest(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(bytes).into()
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RollPhase {
    GenerationDurable,
    PointerStaged,
    PointerDurable,
}

/// Strict ordinary restart or reconciliation of one named transition.
/// The latter also requires the expected previous cut (None for v1).
#[derive(Clone, Copy)]
pub enum Recovery {
    Strict,
    Transition { previous: Option<Anchor> },
}

fn generation(index: Option<u64>) -> OsString {
    match index {
        Some(i) => format!("roll-{i:016x}").into(),
        None => LOG.into(),
    }
}

fn directory(path: &Path) -> Result<fs::ReadDir> {
    if !path.symlink_metadata()?.is_dir() {
        return Err(Error::Mismatch);
    }
    fs::read_dir(path).map_err(Error::Io)
}

// The root can contain at most the live pointer, two generations and
// a staged pointer. A fifth name is sufficient to reject the layout.
fn names(path: &Path) -> Result<BTreeSet<OsString>> {
    directory(path)?
        .take(5)
        .map(|e| e.map(|item| item.file_name()).map_err(Error::Io))
        .collect()
}

fn regular(path: &Path, limit: usize) -> Result<usize> {
    let meta = path.symlink_metadata()?;
    if !meta.is_file() || meta.nlink() != 1 || meta.len() > limit as u64 {
        return Err(Error::Mismatch);
    }
    Ok(meta.len() as usize)
}

fn verify_image(anchor: Anchor, bytes: &[u8]) -> Result<()> {
    if bytes.len() > MAX_SNAPSHOT_BYTES {
        return Err(Error::Capacity);
    }
    if image_digest(bytes) != anchor.state {
        return Err(Error::Mismatch);
    }
    Ok(())
}

fn bounded_read(path: &Path, limit: usize) -> Result<Vec<u8>> {
    regular(path, limit).and_then(|size| Directory::read_limited(path, size))
}

fn validate_pointer(path: &Path, witness: &Witness) -> Result<()> {
    bounded_read(path, witness.size()).and_then(|raw| witness.verify(&raw))
}

fn check_base(base: &Path) -> Result<()> {
    if names(base)? != BTreeSet::from([IMAGE.into(), LOG.into()]) {
        return Err(Error::Mismatch);
    }
    if !base.join(LOG).symlink_metadata().is_ok_and(|m| m.is_dir()) {
        return Err(Error::Mismatch);
    }
    Ok(())
}

fn load(base: &Path, anchor: Anchor) -> Result<Image> {
    check_base(base)?;
    let bytes = bounded_read(&base.join(IMAGE), MAX_SNAPSHOT_BYTES)?;
    verify_image(anchor, &bytes)?;
    Ok(Image { anchor, bytes })
}

fn open_generation(
    base: &Path,
    identity: Identity,
    group: Group,
    progress: Progress,
    anchor: Anchor,
) -> Result<Log> {
    load(base, anchor)?;
    Log::recover_compacted(&base.join(LOG), identity, group, progress, anchor)
}

fn durable_file(path: &Path, bytes: &[u8], sync: Barrier<'_>) -> Result<()> {
    let mut file = OpenOptions::new()
        .write(true)
        .mode(0o600)
        .create_new(true)
        .open(path)?;
    file.write_all(bytes)
        .and_then(|()| sync(&file))
        .map_err(Error::Io)
}

fn stage(base: &Path, bytes: &[u8], sync: Barrier<'_>) -> Result<()> {
    fs::DirBuilder::new()
        .mode(0o700)
        .create(base)
        .map_err(Error::Io)
        .and_then(|()| durable_file(&base.join(IMAGE), bytes, sync))
}

// Check every entry before retiring a partially created generation. A
// private, locked root and the allocator's process fence exclude concurrent
// edits. An unrelated file or link is never a disposable staging artifact.
fn engine_file(name: &OsStr) -> bool {
    let s = name.as_encoded_bytes();
    matches!(s, b"LOCK" | b"0000000000000001.rewrite")
        || (s.len() == 24 && s.ends_with(b".raftlog") && s[..16].iter().all(u8::is_ascii_digit))
}

fn check_retired(path: &Path, rolled: bool) -> Result<()> {
    let mut log = path.to_path_buf();
    if rolled {
        let mut files = names(path)?;
        if files.remove(OsStr::new(IMAGE)) {
            regular(&path.join(IMAGE), MAX_SNAPSHOT_BYTES)?;
        }
        if files.is_empty() {
            return Ok(());
        }
        if files != BTreeSet::from([LOG.into()]) {
            return Err(Error::Mismatch);
        }
        log = path.join(LOG);
    }
    // Walk every engine segment, without allocating a list of all names.
    directory(&log)?.try_for_each(|entry| {
        entry.map_err(Error::Io).and_then(|item| {
            if !engine_file(&item.file_name()) {
                return Err(Error::Mismatch);
            }
            regular(&item.path(), usize::MAX).map(|_| ())
        })
    })
}

// This plan is built under the exclusive lock and executed only after
// sealing the selected pointer. All names are derived from trusted cuts.
struct Retire {
    obsolete: Option<PathBuf>,
    staged: Option<PathBuf>,
}

impl Directory {
    pub(super) fn base(&self, index: Option<u64>) -> PathBuf {
        match index {
            Some(_) => self.root.join(generation(index)),
            None => self.root.clone(),
        }
    }

    pub(super) fn rolled_layout(&self) -> Result<()> {
        let mut files = names(&self.root)?;
        if let Some(reserved) = &self.reserved {
            let name = generation(Some(reserved.anchor.index));
            if !files.remove(&name) {
                return Err(Error::Mismatch);
            }
            reserved.validate()?;
        }
        if files != BTreeSet::from([HEAD.into(), generation(self.active)]) {
            return Err(Error::Mismatch);
        }
        if self.active.is_none() {
            return directory(&self.log()).map(drop);
        }
        let base = self.base(self.active);
        check_base(&base)?;
        regular(&base.join(IMAGE), MAX_SNAPSHOT_BYTES).map(|_| ())
    }

    // The ordinary append's "pending" file is deliberately not on this list.
    fn plan(&self, inactive: Option<u64>, pending_limit: Option<usize>) -> Result<Retire> {
        let mut files = names(&self.root)?;
        let staged = pending_limit.filter(|_| files.remove(OsStr::new(STAGED)));
        let old = generation(inactive);
        let remove = files.remove(&old);
        if files != BTreeSet::from([HEAD.into(), generation(self.active)]) {
            return Err(Error::Mismatch);
        }
        let path = self.root.join(old);
        if remove {
            check_retired(&path, inactive.is_some())?;
        }
        let pending = self.root.join(STAGED);
        if let Some(limit) = staged {
            regular(&pending, limit)?;
        }
        Ok(Retire {
            obsolete: remove.then_some(path),
            staged: staged.map(|_| pending),
        })
    }

    fn retire(&self, plan: Retire, sync: Barrier<'_>) -> Result<()> {
        if let Some(pending) = plan.staged {
            fs::remove_file(pending)?;
        }
        if let Some(path) = plan.obsolete {
            fs::remove_dir_all(path)?;
        }
        sync(&self.lock)?;
        self.check_layout()
    }
}

fn point(identity: Identity, expected: (Group, Progress), anchor: Option<Anchor>) -> Witness {
    Witness {
        identity,
        slots: BTreeMap::from([expected]),
        anchor,
    }
}

fn increasing(previous: Option<Anchor>, next: Anchor, tip: Progress) -> Result<()> {
    if next.index <= previous.map_or(0, |a| a.index) || next.index > tip.commit {
        return Err(Error::Mismatch);
    }
    Ok(())
}

impl Volume {
    pub fn anchor(&self) -> Option<Anchor> {
        self.witness.anchor
    }

    fn installed(&self) -> Result<Option<Image>> {
        let d = &self.directory;
        d.check_layout()?;
        validate_pointer(&d.root.join(HEAD), &self.witness)?;
        self.anchor()
            .map(|old| load(&d.base(d.active), old))
            .transpose()
    }

    /// Validate both the installed root and the certified prefix. Return
    /// the base image for a bounded replay into a separate machine.
    pub fn basis(&mut self, group: Group, anchor: Anchor) -> Result<Option<Image>> {
        self.ready()?;
        self.quarantined = true;
        let image = self.installed()?;
        self.log.verify_cut(group, anchor)?;
        self.quarantined = false;
        Ok(image)
    }

    pub fn export(&mut self, group: Group, expected: Anchor) -> Result<Image> {
        self.progress(group)?;
        self.quarantined = true;
        let image = self.installed()?;
        self.log.verify_live()?;
        self.quarantined = false;
        image
            .filter(|i| i.anchor == expected)
            .ok_or(Error::Mismatch)
    }

    /// Install a strictly higher certified prefix on a fenced node. The
    /// externally recorded plan contains both exact progress expectations.
    pub fn replace(
        &mut self,
        group: Group,
        plan: Replacement,
        bytes: &[u8],
        observe: &mut dyn FnMut(RollPhase),
    ) -> Result<()> {
        if self.progress(group)? != plan.prior
            || self.anchor() != plan.previous
            || self.witness.slots.len() != 1
        {
            return Err(Error::Mismatch);
        }
        let progress = plan.progress()?;
        self.publish_generation(
            Generation {
                group,
                progress,
                anchor: plan.next,
                bytes,
                replacement: true,
            },
            observe,
            &mut File::sync_all,
        )
    }

    /// Rewrite a single certified group without changing its absolute tip
    /// or hard state. After an uncertain I/O result this handle stays frozen.
    pub fn compact(
        &mut self,
        group: Group,
        anchor: Anchor,
        bytes: &[u8],
        observe: &mut dyn FnMut(RollPhase),
    ) -> Result<()> {
        self.compact_with(group, anchor, bytes, observe, &mut File::sync_all)
    }

    pub(super) fn compact_with(
        &mut self,
        group: Group,
        anchor: Anchor,
        bytes: &[u8],
        observe: &mut dyn FnMut(RollPhase),
        sync: Barrier<'_>,
    ) -> Result<()> {
        let progress = self.progress(group)?;
        if self.witness.slots.len() != 1 {
            return Err(Error::Roster);
        }
        increasing(self.anchor(), anchor, progress)?;
        self.publish_generation(
            Generation {
                group,
                anchor,
                progress,
                bytes,
                replacement: false,
            },
            observe,
            sync,
        )
    }

    fn publish_generation(
        &mut self,
        generation: Generation<'_>,
        observe: &mut dyn FnMut(RollPhase),
        sync: Barrier<'_>,
    ) -> Result<()> {
        let Generation {
            group,
            anchor,
            progress,
            bytes,
            replacement,
        } = generation;
        if self.directory.reserved.is_some() {
            return Err(Error::Conflict);
        }
        verify_image(anchor, bytes)?;
        self.quarantined = true;
        self.installed()?;
        let base = self.directory.base(Some(anchor.index));
        stage(&base, bytes, sync)?;
        let log_path = base.join(LOG);
        let id = self.witness.identity;
        let created = if replacement {
            Log::create_compacted(&log_path, id, group, progress, anchor)
        } else {
            self.log.roll(&log_path, group, anchor)
        };
        drop(created?);
        self.switch_generation(group, progress, anchor, observe, sync)
    }

    fn switch_generation(
        &mut self,
        group: Group,
        progress: Progress,
        anchor: Anchor,
        observe: &mut dyn FnMut(RollPhase),
        sync: Barrier<'_>,
    ) -> Result<()> {
        let id = self.witness.identity;
        let d = &mut self.directory;
        let head = d.root.join(HEAD);
        let next = Some(anchor.index);
        let base = d.base(next);
        File::open(&base).and_then(|dir| sync(&dir))?;
        sync(&d.lock)?;
        drop(open_generation(&base, id, group, progress, anchor)?);
        observe(RollPhase::GenerationDurable);

        let witness = point(id, (group, progress), Some(anchor));
        let pending = d.root.join(STAGED);
        durable_file(&pending, &witness.encode(), sync)?;
        observe(RollPhase::PointerStaged);
        validate_pointer(&pending, &witness)?;
        fs::rename(pending, &head)?;
        sync(&d.lock)?;
        observe(RollPhase::PointerDurable);
        // Reopen through the published identity. Damage during handoff
        // must stop this handle before retiring the previous generation.
        validate_pointer(&head, &witness)?;
        let old = std::mem::replace(&mut d.active, next);
        let retire = d.plan(old, None)?;
        self.log = open_generation(&base, id, group, progress, anchor)?;
        self.witness = witness;
        d.retire(retire, sync)?;
        self.quarantined = false;
        Ok(())
    }

    /// Open only the exact pointer authenticated by the caller. For an
    /// interrupted transition, the pointer alone selects old or new; the
    /// alternate is never tried when the selected generation is corrupt.
    pub fn recover_roll(
        root: &Path,
        id: Identity,
        expected: (Group, Progress),
        next: Anchor,
        mode: Recovery,
    ) -> Result<(Self, Option<Image>)> {
        Self::recover_with(root, id, expected, next, mode, &mut File::sync_all)
    }

    pub(super) fn recover_with(
        root: &Path,
        id: Identity,
        expected: (Group, Progress),
        next: Anchor,
        mode: Recovery,
        sync: Barrier<'_>,
    ) -> Result<(Self, Option<Image>)> {
        let before = match mode {
            Recovery::Strict => None,
            Recovery::Transition { previous } => {
                increasing(previous, next, expected.1)?;
                Some((expected.1, previous))
            }
        };
        Self::resolve(root, id, expected, next, before, sync)
    }

    pub fn recover_replacement(
        root: &Path,
        id: Identity,
        group: Group,
        plan: Replacement,
    ) -> Result<(Self, Option<Image>)> {
        let progress = plan.progress()?;
        Self::resolve(
            root,
            id,
            (group, progress),
            plan.next,
            Some((plan.prior, plan.previous)),
            &mut File::sync_all,
        )
    }

    fn resolve(
        root: &Path,
        id: Identity,
        expected: (Group, Progress),
        next: Anchor,
        before: Option<(Progress, Option<Anchor>)>,
        sync: Barrier<'_>,
    ) -> Result<(Self, Option<Image>)> {
        let mut d = Directory::acquire(root, false)?;
        let after = point(id, expected, Some(next));
        let head = d.root.join(HEAD);
        let raw = bounded_read(&head, after.size())?;
        let (witness, cleanup) = match before {
            None => (after, None),
            Some((prior, previous)) => {
                if raw == after.encode() {
                    (after, Some((previous.map(|a| a.index), None)))
                } else {
                    (
                        point(id, (expected.0, prior), previous),
                        Some((Some(next.index), Some(after.size()))),
                    )
                }
            }
        };
        witness.verify(&raw)?;
        d.active = witness.anchor.map(|a| a.index);
        let retire = match cleanup {
            Some((inactive, staged)) => Some(d.plan(inactive, staged)?),
            None => {
                d.check_layout()?;
                None
            }
        };
        let group = expected.0;
        let progress = witness.slots[&group];
        let (log, image) = match witness.anchor {
            Some(anchor) => {
                let image = load(&d.base(d.active), anchor)?;
                (
                    Log::recover_compacted(&d.log(), id, group, progress, anchor)?,
                    Some(image),
                )
            }
            None => (Log::recover(&d.log(), id, &[(group, progress)])?, None),
        };
        d.seal(sync)?;
        if let Some(plan) = retire {
            d.retire(plan, sync)?;
        }
        Ok((
            Self {
                log,
                witness,
                quarantined: false,
                directory: d,
            },
            image,
        ))
    }
}
