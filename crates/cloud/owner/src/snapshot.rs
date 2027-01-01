//! A trusted physical checkpoint carries the materialized generation plus
//! only its bounded, exact logical tail. It does not serialize private proofs.

use super::*;
use ahadb_snapshot::{Error as FrameError, Reader, Writer};

const FORMAT: &[u8; 8] = b"AHAOWN01";

/// Bound includes all headers, rows, generation image and logical tail.
pub const MAX_IMAGE_BYTES: usize =
    108 + 12 * MAX_TASKS as usize + MAX_BASE_BYTES + MAX_RETAINED_BYTES;

impl From<FrameError> for Error {
    fn from(error: FrameError) -> Self {
        match error {
            FrameError::Capacity => Self::Limit,
            FrameError::Invalid => Self::Inconsistent,
        }
    }
}

impl Owner {
    /// Requires a quiet committed cut. The caller certifies the entire image
    /// with the other state-machine sections before using it for recovery.
    pub fn snapshot(&self) -> Result<Vec<u8>> {
        let head = self.head()?;
        if !matches!(self.phase, Phase::Ready) {
            return Err(Error::Pending);
        }
        let mut out = Writer::new(FORMAT);
        out.put(&self.baseline.head()?.root);
        out.put(&head.cut.to_be_bytes());
        out.put(&head.root);
        out.put(&self.closed.to_be_bytes());
        out.put(&self.origin.to_be_bytes());
        out.put(&(self.charged as u32).to_be_bytes());
        out.blob(&self.generation.image);
        out.blob(&self.log);
        for row in &self.rows {
            out.put(&row.version.to_be_bytes());
            out.put(&row.stamp.to_be_bytes());
        }
        Ok(out.finish()?)
    }
}

impl Runtime {
    /// The approved digest is authenticated independently of the bytes. The
    /// original scope and physical genesis remain pinned by the trusted seed.
    pub fn restore(self, baseline: Baseline, bytes: &[u8], approved: Digest) -> Result<Owner> {
        let mut r = Reader::open(bytes, approved, FORMAT)?;
        let seed = baseline.head()?;
        if r.fixed::<32>()? != seed.root {
            return Err(Error::Inconsistent);
        }
        let head = Head {
            cut: r.u64()?,
            root: r.fixed()?,
        };
        let closed = r.u64()?;
        let origin = r.u64()?;
        let charged = r.u32()? as usize;
        let image = r.blob()?;
        let log = r.blob()?;
        let cuts = head.cut.checked_sub(closed).ok_or(Error::Inconsistent)?;
        if cuts >= MAX_CUT || charged > MAX_RETAINED_BYTES - MAX_BATCH_BYTES {
            return Err(Error::Limit);
        }
        let overhead = charged
            .checked_sub(log.len() + cuts as usize * 128)
            .ok_or(Error::Inconsistent)?;
        if !overhead.is_multiple_of(96)
            || !(cuts as usize..=cuts as usize * MAX_MEMBERS).contains(&(overhead / 96))
            || charged > cuts as usize * MAX_BATCH_BYTES
            || origin > closed.saturating_mul(MAX_BATCH_BYTES as u64)
            || origin.checked_add(log.len() as u64).is_none()
            || (origin == 0 && image != baseline.image.as_ref())
            || (head.cut == 0 && head != seed)
        {
            return Err(Error::Inconsistent);
        }
        // A partial generation can close only on byte pressure. Even 63
        // maximally wide group envelopes cannot themselves reach that mark.
        let most_envelopes = (MAX_CUT - 1) * (128 + 96 * MAX_MEMBERS as u64);
        if !closed.is_multiple_of(MAX_CUT)
            && origin <= (MAX_RETAINED_BYTES - MAX_BATCH_BYTES) as u64 - most_envelopes
        {
            return Err(Error::Inconsistent);
        }
        let generation = Baseline {
            scope: baseline.scope,
            tasks: baseline.tasks,
            image: image.into(),
        };
        generation.head()?;
        let mut rows = Vec::new();
        for task in 1..=baseline.tasks {
            let version = r.u32()?;
            let stamp = i64::from_be_bytes(r.fixed()?);
            if u64::from(version) > head.cut || (version == 0 && stamp != 0) {
                return Err(Error::Inconsistent);
            }
            rows.push(Row {
                task,
                version,
                stamp,
            });
        }
        r.finish()?;
        let rows = Engine::restore(&self, &generation, log, &rows)?.recovered;
        Ok(Owner {
            runtime: self,
            baseline,
            generation,
            head,
            closed,
            origin,
            rows,
            log: log.into(),
            charged,
            phase: Phase::Ready,
        })
    }
}
