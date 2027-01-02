//! A reservation is the ordinary next generation, never a second selector.
//! Persist the certified transition intent outside this volume *before*
//! reserving. Until pointer publication only the old log owns new entries.
//! A restart uses the existing Transition protocol and latest exact tip.
use super::*;
use std::sync::Arc;

pub(crate) struct Reservation {
    pub(super) anchor: Anchor,
    group: Group,
    identity: Identity,
    prefix: Progress,
    base: PathBuf,
    dir: File,
    // Keep the outer lock even if the live Volume drops before the worker.
    root: Arc<File>,
}

fn pinned(path: &Path, fd: &File) -> Result<()> {
    let (expected, actual) = fd
        .metadata()
        .and_then(|e| path.symlink_metadata().map(|a| (e, a)))?;
    if !actual.is_dir() || (actual.dev(), actual.ino()) != (expected.dev(), expected.ino()) {
        return Err(Error::Mismatch);
    }
    Ok(())
}

impl Reservation {
    pub(super) fn validate(&self) -> Result<()> {
        pinned(self.base.parent().expect("absolute root"), &self.root)?;
        pinned(&self.base, &self.dir)?;
        // The worker only creates known, single-link files. A partial
        // generation may be empty, still missing its engine, or complete.
        check_retired(&self.base, true)
    }
}

impl Directory {
    pub(crate) fn abandoned(&self) -> bool {
        self.reserved
            .as_ref()
            .is_some_and(|r| Arc::strong_count(r) == 1)
    }
}

/// A linear work permit. Only its named, private generation may be touched.
/// Dropping either permit fences ordinary use until explicit discard.
pub struct RollJob {
    reservation: Arc<Reservation>,
    bytes: Vec<u8>,
}

/// A verified but unpublished empty suffix. Close the engine before
/// releasing the last reservation and its outer volume lock.
pub struct PreparedRoll {
    log: Log,
    reservation: Arc<Reservation>,
}

impl PreparedRoll {
    pub fn anchor(&self) -> Anchor {
        self.reservation.anchor
    }

    pub fn group(&self) -> Group {
        self.reservation.group
    }
}

impl RollJob {
    /// Run off the live volume's owner thread. This never reads or updates
    /// the live witness, its log or its application projection.
    pub fn run(self) -> Result<PreparedRoll> {
        self.run_with(&mut File::sync_all)
    }

    pub(crate) fn run_with(self, sync: Barrier<'_>) -> Result<PreparedRoll> {
        let Self { reservation, bytes } = self;
        let r = &reservation;
        verify_image(r.anchor, &bytes)?;
        r.validate()?;
        durable_file(&r.base.join(IMAGE), &bytes, sync)?;
        drop(bytes);
        drop(Log::create_compacted(
            &r.base.join(LOG),
            r.identity,
            r.group,
            r.prefix,
            r.anchor,
        )?);
        sync(&r.dir)?;
        sync(&r.root)?;
        r.validate()?;
        let log = open_generation(&r.base, r.identity, r.group, r.prefix, r.anchor)?;
        Ok(PreparedRoll { log, reservation })
    }
}

impl Volume {
    /// Reserve one previously certified local cut. The caller must first
    /// durably retain the recovery intent, then keep recording the latest
    /// exact progress while this job runs. This layer never counts votes.
    pub fn prepare_roll(
        &mut self,
        group: Group,
        anchor: Anchor,
        bytes: Vec<u8>,
    ) -> Result<RollJob> {
        self.reserve_with(group, anchor, bytes, &|base| {
            fs::DirBuilder::new()
                .mode(0o700)
                .create(base)
                .and_then(|()| File::open(base))
        })
    }

    pub(crate) fn reserve_with(
        &mut self,
        group: Group,
        anchor: Anchor,
        bytes: Vec<u8>,
        allocate: &dyn Fn(&Path) -> std::io::Result<File>,
    ) -> Result<RollJob> {
        let tip = self.progress(group)?;
        if self.witness.slots.len() != 1 {
            return Err(Error::Roster);
        }
        if self.directory.reserved.is_some() {
            return Err(Error::Conflict);
        }
        increasing(self.anchor(), anchor, tip)?;
        if bytes.len() > MAX_SNAPSHOT_BYTES {
            return Err(Error::Capacity);
        }
        if anchor.term == 0
            || anchor.term > tip.term
            || self.anchor().is_some_and(|a| a.voters != anchor.voters)
        {
            return Err(Error::Mismatch);
        }
        let prefix = Progress {
            commit: anchor.index,
            last_index: anchor.index,
            last_term: anchor.term,
            digest: anchor.digest,
            ..tip
        };
        self.quarantined = true;
        let d = &mut self.directory;
        pinned(&d.root, &d.lock)?;
        d.check_layout()?;
        validate_pointer(&d.root.join(HEAD), &self.witness)?;
        let base = d.base(Some(anchor.index));
        let reservation = Arc::new(Reservation {
            group,
            identity: self.witness.identity,
            anchor,
            prefix,
            dir: allocate(&base)?,
            base,
            root: Arc::clone(&d.lock),
        });
        d.reserved = Some(Arc::clone(&reservation));
        self.quarantined = false;
        Ok(RollJob { reservation, bytes })
    }

    /// Finish under the live owner. Recheck the old selector and both
    /// generations, copy the latest suffix, then use the ordinary publication
    /// barriers. No prepared file may stand in for a new progress witness.
    pub fn publish_prepared(
        &mut self,
        prepared: PreparedRoll,
        observe: &mut dyn FnMut(RollPhase),
    ) -> Result<()> {
        // Keep the token intact on early returns. Its engine must always
        // close before its root lock, including on a wrong-volume call.
        let group = prepared.group();
        let anchor = prepared.anchor();
        if !self
            .directory
            .reserved
            .as_ref()
            .is_some_and(|r| Arc::ptr_eq(r, &prepared.reservation))
        {
            return Err(Error::Mismatch);
        }
        let progress = self.progress(group)?;
        self.quarantined = true;
        self.installed()?;
        self.log.finish_roll(group, anchor, prepared.log)?;
        self.directory.reserved = None;
        self.switch_generation(group, progress, anchor, observe, &mut File::sync_all)
    }

    /// Reclaim a known failed or abandoned job after its worker has exited.
    /// An ambiguous publication, damaged source or unknown artifact still
    /// requires external reconciliation, never opportunistic cleanup.
    pub fn discard_prepared(&mut self, group: Group, anchor: Anchor) -> Result<()> {
        self.discard_with(group, anchor, &mut File::sync_all)
    }

    pub(crate) fn discard_with(
        &mut self,
        group: Group,
        anchor: Anchor,
        sync: Barrier<'_>,
    ) -> Result<()> {
        if self.quarantined {
            return Err(Error::Quarantined);
        }
        if !self
            .directory
            .reserved
            .as_ref()
            .is_some_and(|r| r.group == group && r.anchor == anchor)
        {
            return Err(Error::Mismatch);
        }
        if !self.directory.abandoned() {
            return Err(Error::Conflict);
        }
        self.quarantined = true;
        self.installed()?;
        self.log.verify_live()?;
        let d = &mut self.directory;
        d.seal(sync)?;
        let plan = d.plan(Some(anchor.index), None)?;
        d.reserved = None;
        d.retire(plan, sync)?;
        self.quarantined = false;
        Ok(())
    }
}
