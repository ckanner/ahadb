//! Bounded execution of typed task claims on Turso 0.8.4.
//!
//! Only the trusted log driver receives candidates. A local commit, a hash,
//! or successful reconstruction is not authority to acknowledge a client.
//! The driver supplies an independently approved head and enforces request,
//! owner, permission and read barriers. No arbitrary SQL or files are accepted
//! from public clients. Use a separate owner per authenticated scope.

mod execution;
mod record;
mod snapshot;
mod tests;

use execution::{Capture, Engine};
pub use record::{
    Baseline, Candidate, Claim, Digest, Head, MAX_BASE_BYTES, MAX_BATCH_BYTES, MAX_CUT,
    MAX_MEMBERS, MAX_RETAINED_BYTES, MAX_TASKS, Member, Reply, Row, batch_charge, generation_due,
};
pub use snapshot::MAX_IMAGE_BYTES;

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    Limit,
    InvalidClaim,
    Inconsistent,
    Pending,
    Isolated,
    Worker,
    Interrupted,
    Storage(std::io::ErrorKind),
    Engine,
}

impl From<std::io::Error> for Error {
    fn from(error: std::io::Error) -> Self {
        Self::Storage(error.kind())
    }
}

impl From<turso_core::LimboError> for Error {
    fn from(_: turso_core::LimboError) -> Self {
        Self::Engine
    }
}

// This is an owner-local capability. Never construct it from a received
// command, a target row set, or a serialized state-machine checkpoint.
struct Verified {
    head: Head,
    rows: Vec<Row>,
    log: Vec<u8>,
}

enum Phase {
    Ready,
    Pending(Verified),
    Isolated,
}

/// Cooperative local interruption between expensive calls. This can stop
/// private work or a rebuild, but it never decides or cancels a request in
/// the log. The caller can test a deadline and a shutdown flag here.
#[derive(Clone)]
pub struct Runtime(std::sync::Arc<dyn Fn() -> bool + Send + Sync>);

impl Default for Runtime {
    fn default() -> Self {
        Self::new(|| false)
    }
}

impl Runtime {
    pub fn new(interrupted: impl Fn() -> bool + Send + Sync + 'static) -> Self {
        Self(std::sync::Arc::new(interrupted))
    }

    fn call<T, E>(&self, operation: impl FnOnce() -> std::result::Result<T, E>) -> Result<T>
    where
        Error: From<E>,
    {
        if (self.0)() {
            return Err(Error::Interrupted);
        }
        operation().map_err(Error::from)
    }

    pub fn bootstrap(self, scope: Digest, tasks: u16) -> Result<Owner> {
        record::check_tasks(tasks)?;
        let baseline = Baseline {
            scope,
            tasks,
            image: self.seed(tasks)?,
        };
        let head = self.call(|| baseline.head())?;
        self.recover(baseline, &[], head)
    }
}

pub struct Owner {
    runtime: Runtime,
    baseline: Baseline,
    // A bounded physical generation beneath the never-reset public cut.
    generation: Baseline,
    closed: u64,
    origin: u64,
    head: Head,
    rows: Vec<Row>,
    log: Vec<u8>,
    charged: usize,
    phase: Phase,
}

fn charge(previous: usize, candidate: &Candidate) -> Result<usize> {
    let total = previous + candidate.charge()?;
    if total > MAX_RETAINED_BYTES {
        return Err(Error::Limit);
    }
    Ok(total)
}

impl Owner {
    pub fn bootstrap(scope: Digest, tasks: u16) -> Result<Self> {
        Runtime::default().bootstrap(scope, tasks)
    }

    pub fn recover(baseline: Baseline, groups: &[Candidate], expected: Head) -> Result<Self> {
        Runtime::default().recover(baseline, groups, expected)
    }

    /// The initial physical image belongs in the trusted recovery store.
    pub fn baseline(&self) -> &Baseline {
        &self.baseline
    }

    /// Last fully materialized physical generation and its absolute log end.
    /// This describes local adoption only, never a durable GC authorization.
    pub fn materialized(&self) -> Result<(u64, u64)> {
        self.head()?;
        Ok((self.closed, self.origin))
    }

    /// Frame and reservation charge of the current physical generation.
    pub fn generation_bytes(&self) -> Result<usize> {
        self.head()?;
        Ok(self.charged)
    }

    /// Absolute offset, including bytes already folded into the base image.
    pub fn offset(&self) -> Result<u64> {
        self.head()?;
        Ok(self.origin + self.log.len() as u64)
    }

    pub fn head(&self) -> Result<Head> {
        if matches!(self.phase, Phase::Isolated) {
            return Err(Error::Isolated);
        }
        Ok(self.head)
    }

    /// Only the last completely adopted projection is readable during preparation.
    pub fn rows(&self) -> Result<&[Row]> {
        self.head()?;
        Ok(&self.rows)
    }

    /// Up to 16 independent connections execute real concurrent DML. The sole
    /// unresolved group pins this owner until an ordered decision is known.
    pub fn prepare(&mut self, claims: &[Claim]) -> Result<Candidate> {
        self.prepare_sealed(claims).map(|(proposal, _)| proposal)
    }

    /// Return the already computed private identity along with its candidate.
    /// This is a correlation token only, never a decision or an ACK.
    pub fn prepare_sealed(&mut self, claims: &[Claim]) -> Result<(Candidate, Head)> {
        self.head()?;
        if !matches!(self.phase, Phase::Ready) {
            return Err(Error::Pending);
        }
        record::validate_claims(self.baseline.tasks, claims)?;
        if self.head.cut == u64::MAX || self.full() {
            return Err(Error::Limit);
        }
        let private = Engine::restore(&self.runtime, &self.generation, &self.log, &self.rows)?;
        let pending = private.stage(claims)?;
        private.verify(&self.rows, self.log.len())?;
        let capture = private.seal(&self.log, pending)?;
        self.finish(private, capture)
    }

    fn finish(&mut self, private: Engine, capture: Capture) -> Result<(Candidate, Head)> {
        let (mut candidate, log) = capture.checked(self.head)?;
        let mut expected = self.rows.clone();
        let mut offset = self.log.len();
        for member in &mut candidate.members {
            member.offset = self.origin.checked_add(member.offset).ok_or(Error::Limit)?;
            member.project(&mut expected, self.origin + offset as u64)?;
            offset += member.delta.len();
        }
        let head = self.runtime.call(|| candidate.commitment())?;
        private.verify(&expected, offset)?;
        // Independently materialize the real captured bytes. Only the rows
        // actually read back by Turso are eligible for later local adoption.
        let replayed = Engine::restore(&self.runtime, &self.generation, &log, &expected)?;
        self.phase = Phase::Pending(Verified {
            head,
            rows: replayed.recovered,
            log,
        });
        Ok((candidate, head))
    }

    /// Only an authoritative rejection of this exact proposal can release
    /// the slot. A timeout or a disconnected client cannot.
    pub fn discard_rejected(&mut self, proposal: Head) -> Result<()> {
        self.head()?;
        if !matches!(&self.phase,Phase::Pending(proof) if proof.head==proposal) {
            return Err(Error::Inconsistent);
        }
        self.phase = Phase::Ready;
        Ok(())
    }

    /// Apply a *new* approved command in order. Any failed adoption blocks
    /// further reads and writes until verified recovery on a fresh owner.
    pub fn apply(&mut self, candidate: &Candidate, approved: Head) -> Result<()> {
        let pending = match std::mem::replace(&mut self.phase, Phase::Isolated) {
            Phase::Isolated => return Err(Error::Isolated),
            Phase::Ready => None,
            Phase::Pending(verified) => Some(verified),
        };
        if candidate.base != self.head || candidate.commitment()? != approved {
            return Err(Error::Inconsistent);
        }
        let charged = charge(self.charged, candidate)?;
        let claims: Vec<_> = candidate.members.iter().map(|m| m.claim).collect();
        record::validate_claims(self.baseline.tasks, &claims)?;
        let (rows, log) = if let Some(verified) = pending {
            if verified.head != approved {
                return Err(Error::Inconsistent);
            }
            (verified.rows, verified.log)
        } else {
            self.replay_prefixes(candidate)?
        };
        self.rows = rows;
        self.log = log;
        self.charged = charged;
        self.head = approved;
        if self.full() {
            self.rotate()?;
        }
        self.phase = Phase::Ready;
        Ok(())
    }

    fn full(&self) -> bool {
        generation_due(self.head.cut - self.closed, self.charged)
    }

    // This exact boundary must be reached by every replica during apply.
    // Opportunistic local checkpoint timing cannot influence a later frame.
    fn rotate(&mut self) -> Result<()> {
        if !self.log.is_empty() {
            let db = Engine::restore(&self.runtime, &self.generation, &self.log, &self.rows)?;
            let fresh = Baseline {
                scope: self.baseline.scope,
                tasks: self.baseline.tasks,
                image: db.checkpoint()?,
            };
            self.runtime.call(|| fresh.head())?;
            Engine::restore(&self.runtime, &fresh, &[], &self.rows)?;
            self.generation = fresh;
            self.origin += self.log.len() as u64;
            self.log = Vec::new();
        }
        self.closed = self.head.cut;
        self.charged = 0;
        Ok(())
    }

    /// An imported proposal carries no local commit-boundary evidence.
    fn replay_prefixes(&self, candidate: &Candidate) -> Result<(Vec<Row>, Vec<u8>)> {
        let mut rows = self.rows.clone();
        let mut log = self.log.clone();
        // A valid last row set alone cannot prove per-member frame placement.
        // Reopen each changed prefix and compare both consumed offset and rows.
        // Zero-frame members instead prove an unchanged projection and offset.
        for member in &candidate.members {
            member.project(&mut rows, self.origin + log.len() as u64)?;
            log.extend_from_slice(&member.delta);
            if !member.delta.is_empty() {
                rows = Engine::restore(&self.runtime, &self.generation, &log, &rows)?.recovered;
            }
        }
        Ok((rows, log))
    }
}

impl Runtime {
    /// Authenticate the entire bounded chain against the driver's independent
    /// target before passing bytes to the engine. Never execute the user's DML
    /// during replay, including for an empty logical log.
    pub fn recover(
        self,
        baseline: Baseline,
        groups: &[Candidate],
        expected: Head,
    ) -> Result<Owner> {
        let genesis = baseline.head()?;
        if groups.len() as u64 > MAX_CUT {
            return Err(Error::Limit);
        }
        let mut target = genesis;
        let mut heads = Vec::new();
        let mut total = 0;
        for group in groups {
            if group.base != target {
                return Err(Error::Inconsistent);
            }
            target = self.call(|| group.commitment())?;
            heads.push(target);
            total = charge(total, group)?;
        }
        if target != expected {
            return Err(Error::Inconsistent);
        }
        let rows: Vec<Row> = (1..=baseline.tasks)
            .map(|task| Row {
                task,
                version: 0,
                stamp: 0,
            })
            .collect();
        let rows = Engine::restore(&self, &baseline, &[], &rows)?.recovered;
        let mut owner = Owner {
            runtime: self,
            generation: baseline.clone(),
            baseline,
            closed: 0,
            origin: 0,
            head: genesis,
            rows,
            log: Vec::new(),
            charged: 0,
            phase: Phase::Ready,
        };
        for (group, approved) in groups.iter().zip(heads) {
            owner.apply(group, approved)?;
        }
        Ok(owner)
    }
}
