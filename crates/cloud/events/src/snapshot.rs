//! Canonical attachment history for an authenticated combination of the
//! physical image, ledger and events. No index or cached vector score is
//! authoritative. Rebuild all derived state under the regular write rules.

use super::*;
use ahadb_decision::Key;
use ahadb_snapshot::{Error as FrameError, Reader as Input, Writer};

const FORMAT: &[u8; 8] = b"AHAEVT01";

impl From<FrameError> for Error {
    fn from(error: FrameError) -> Self {
        match error {
            FrameError::Capacity => Self::Capacity,
            FrameError::Invalid => Self::Inconsistent,
        }
    }
}

impl Projection {
    fn binding(&self) -> Digest {
        let scope = self.scope;
        let mut h = Sha256::new()
            .chain_update(b"ahadb/event-seed/1\0")
            .chain_update(self.roots[0])
            .chain_update(self.limits.max_cuts.get().to_be_bytes())
            .chain_update(self.limits.max_events.get().to_be_bytes())
            .chain_update(self.limits.max_bytes.get().to_be_bytes());
        for id in [
            scope.deployment,
            scope.tenant,
            scope.database,
            scope.branch,
            scope.incarnation,
            scope.generation,
        ] {
            h.update(id.get().to_be_bytes());
        }
        h.finalize().into()
    }

    /// Last physical root sealed in the event envelopes. At genesis the
    /// physical installation is authenticated by the external seed instead.
    pub fn physical_root(&self) -> Option<Digest> {
        self.physical
    }

    /// Trusted history check, independent of subsequent control transitions.
    pub fn includes(&self, head: Head) -> bool {
        self.scope == head.authority.scope
            && self
                .roots
                .get(usize::try_from(head.cut).unwrap_or(usize::MAX))
                == Some(&head.root)
    }

    /// Internal adoption check over a complete, ordered physical task image.
    pub fn matches_rows(&self, rows: &[(u16, u32, i64)]) -> bool {
        if !(1..=256).contains(&rows.len())
            || self
                .versions
                .keys()
                .any(|&task| usize::from(task) > rows.len())
        {
            return false;
        }
        for (i, &(task, version, stamp)) in rows.iter().enumerate() {
            if usize::from(task) != i + 1
                || self.versions.get(&task).copied().unwrap_or_default() != version
            {
                return false;
            }
            if let Some(&index) = self.latest.get(&task)
                && self.events[index].stamp != stamp
            {
                return false;
            }
        }
        true
    }

    /// Exact canonical length without re-encoding any stored vector.
    pub fn snapshot_size(&self) -> u128 {
        62 + 32 * (self.roots.len() - 1) as u128
            + 32 * u128::from(self.physical.is_some())
            + 6 * self.versions.len() as u128
            + 118 * self.events.len() as u128
            + u128::from(self.used)
    }

    pub fn snapshot(&self) -> Result<Vec<u8>> {
        let mut w = Writer::new(FORMAT);
        w.put(&self.binding());
        w.put(&((self.roots.len() - 1) as u64).to_be_bytes());
        for root in &self.roots[1..] {
            w.put(root);
        }
        if let Some(root) = self.physical {
            w.put(&root);
        }
        w.put(&self.next_offset.to_be_bytes());
        w.put(&(self.versions.len() as u16).to_be_bytes());
        for (task, revision) in &self.versions {
            w.put(&task.to_be_bytes());
            w.put(&revision.to_be_bytes());
        }
        w.put(&(self.events.len() as u32).to_be_bytes());
        for event in &self.events {
            let key = event.request.key;
            w.put(&event.position.cut.to_be_bytes());
            w.put(&event.position.member.to_be_bytes());
            w.put(&key.subject.get().to_be_bytes());
            w.put(&key.epoch.to_be_bytes());
            w.put(&key.request.get().to_be_bytes());
            w.put(&event.request.fingerprint);
            w.put(&event.operation.id.get().to_be_bytes());
            w.put(&event.task.to_be_bytes());
            w.put(&event.revision.to_be_bytes());
            w.put(&event.stamp.to_be_bytes());
            w.blob(&event.change.encode()?);
        }
        Ok(w.finish()?)
    }

    /// Supply the original genesis, the recovered ledger and a certified
    /// section digest. Revoked history remains subject to current read checks.
    pub fn restore(
        genesis: Head,
        limits: Limits,
        ledger: &Ledger,
        bytes: &[u8],
        approved: Digest,
    ) -> Result<Self> {
        let mut r = Input::open(bytes, approved, FORMAT)?;
        let mut p = Self::new(genesis, limits)?;
        let head = ledger.head();
        if r.fixed::<32>()? != p.binding()
            || r.u64()? != head.cut
            || head.cut > u64::from(limits.max_cuts.get())
        {
            return Err(Error::Inconsistent);
        }
        for _ in 0..head.cut {
            p.roots.push(r.fixed()?);
        }
        p.check(head)?;
        if head.cut > 0 {
            p.physical = Some(r.fixed()?);
        }
        p.next_offset = r.u64()?;
        for _ in 0..r.u16()? {
            let task = r.u16()?;
            let version = r.u32()?;
            if !(1..=256).contains(&task) || !(1..=head.cut).contains(&u64::from(version)) {
                return Err(Error::Inconsistent);
            }
            p.versions.insert(task, version);
        }
        for _ in 0..r.u32()? {
            p.read_event(&mut r, ledger)?;
        }
        r.finish()?;
        let retained = ledger.retention();
        if retained.offset != p.next_offset
            || retained.event_bytes != u64::from(retained.committed) * 40 + p.used
            || p.latest
                .iter()
                .any(|(task, &i)| p.versions.get(task) != Some(&p.events[i].revision))
            || p.snapshot().as_deref() != Ok(bytes)
        {
            return Err(Error::Inconsistent);
        }
        Ok(p)
    }

    fn read_event(&mut self, r: &mut Input<'_>, ledger: &Ledger) -> Result<()> {
        let position = Position {
            cut: r.u64()?,
            member: r.u32()?,
            event: 0,
        };
        if !(1..=ledger.head().cut).contains(&position.cut)
            || position.member >= 16
            || self
                .events
                .last()
                .is_some_and(|prev| prev.position >= position)
        {
            return Err(Error::Inconsistent);
        }
        let key = Key {
            subject: r.id()?,
            epoch: r.u64()?,
            request: r.id()?,
        };
        let request = Request {
            key,
            fingerprint: r.fixed()?,
        };
        let operation = Operation {
            id: r.id()?,
            semantics: request.fingerprint,
        };
        let task = r.u16()?;
        let revision = r.u32()?;
        let stamp = i64::from_be_bytes(r.fixed()?);
        if !(1..=256).contains(&task) || !(1..=position.cut).contains(&u64::from(revision)) {
            return Err(Error::Inconsistent);
        }
        if let Some(&index) = self.latest.get(&task) {
            let old = &self.events[index];
            if old.position.cut == position.cut || old.revision.checked_add(1) != Some(revision) {
                return Err(Error::Inconsistent);
            }
        }
        let encoded = r.blob()?;
        let change = Change::decode(encoded)?;
        let item = Event {
            position,
            request,
            operation,
            task,
            revision,
            stamp,
            change,
        };
        let mut result = vec![1];
        result.extend(task.to_be_bytes());
        result.extend(revision.to_be_bytes());
        result.extend(stamp.to_be_bytes());
        if !ledger.attests(
            request,
            operation,
            position.cut,
            position.member,
            &result,
            40 + encoded.len() as u64,
        ) {
            return Err(Error::Inconsistent);
        }
        let mut stage = Staged {
            offset: self.next_offset,
            used: self.used,
            ..Staged::default()
        };
        self.stage(&mut stage, item, encoded)?;
        self.install(stage);
        Ok(())
    }
}
