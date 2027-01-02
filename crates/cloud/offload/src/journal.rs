//! Compact ordered control records. No field from either source, a voter
//! directory, or the object service selects a trusted restart position.
use super::*;
use ahadb_archiver::PAIR_BYTES;

const MAGIC: &[u8; 8] = b"AHACUS01";
const HEADER: usize = 8 + 32;
const TIP: usize = 80;
const ROW: usize = TIP + PAIR_BYTES + 32;
pub(super) const LIMIT: usize = HEADER + MAX_PINS * ROW;

/// The implementation is a separately provisioned, single-writer control
/// authority. A successful replacement is a durable CAS; a returned error
/// may mean either outcome. Before a crash, retain the authorized digest
/// (or the exact before/after transition) in a rollback-protected witness.
pub trait Authority: Send + 'static {
    fn read(&self) -> Result<Option<Vec<u8>>>;
    fn compare_exchange(&mut self, prior: Option<&[u8]>, next: &[u8]) -> Result<()>;
}

/// Supplied by the independent supervisor, never calculated from the
/// register bytes being opened. Interrupted resolves exactly two states.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Expectation {
    Exact(Digest),
    Interrupted { before: Digest, after: Digest },
}

impl Expectation {
    pub fn exact(authorized: &[u8]) -> Self {
        Self::Exact(image_digest(authorized))
    }
    fn accepts(self, actual: Digest) -> bool {
        match self {
            Self::Exact(expected) => expected == actual,
            Self::Interrupted { before, after } => actual == before || actual == after,
        }
    }
}

/// Reusable one-value register. The data format is the caller's, bounded
/// by the maximum size of one custody history. No IO runs on reads of
/// confirmed state. All CAS work belongs on an independent control lane.
pub struct Register {
    store: Box<dyn Authority>,
    bytes: Vec<u8>,
    expected: Expectation,
}
impl Register {
    pub fn create(mut store: impl Authority, bytes: Vec<u8>) -> Result<Self> {
        if bytes.len() > LIMIT {
            return Err(Error::Capacity);
        }
        store.compare_exchange(None, &bytes)?;
        Self::resume(store, Expectation::exact(&bytes))
    }

    pub fn resume(store: impl Authority, expected: Expectation) -> Result<Self> {
        let bytes = store.read()?.ok_or(Error::Evidence)?;
        let actual = image_digest(&bytes);
        if bytes.len() > LIMIT || !expected.accepts(actual) {
            return Err(Error::Evidence);
        }
        Ok(Self {
            store: Box::new(store),
            bytes,
            expected: Expectation::Exact(actual),
        })
    }

    pub fn expectation(&self) -> Expectation {
        self.expected
    }

    pub fn bytes(&self) -> Result<&[u8]> {
        match self.expected {
            Expectation::Exact(_) => Ok(&self.bytes),
            Expectation::Interrupted { .. } => Err(Error::Fenced),
        }
    }

    pub fn replace(&mut self, next: Vec<u8>) -> Result<()> {
        let Expectation::Exact(before) = self.expected else {
            return Err(Error::Fenced);
        };
        if next.len() > LIMIT {
            return Err(Error::Capacity);
        }
        let after = image_digest(&next);
        self.expected = Expectation::Interrupted { before, after };
        self.store.compare_exchange(Some(&self.bytes), &next)?;
        if self.store.read()?.as_ref() != Some(&next) {
            return Err(Error::Evidence);
        }
        self.expected = Expectation::Exact(after);
        self.bytes = next;
        Ok(())
    }
}

impl History {
    pub(super) fn encode(&self, profile: Profile) -> Vec<u8> {
        let mut raw = Vec::with_capacity(HEADER + self.pairs.len() * ROW + TIP);
        raw.extend(MAGIC);
        raw.extend(profile.binding);
        for pair in &self.pairs {
            raw.extend_from_slice(&pair.plan().window().tip().encode()[..TIP]);
            raw.extend(pair.encode());
            raw.extend(pair.digest());
        }
        if let Some(pending) = self.pending {
            raw.extend_from_slice(&pending.tip.anchor().encode()[..TIP]);
        }
        raw
    }

    /// The fixed signer roster is committed by the profile. Restore
    /// individual votes only from a fully authenticated control record.
    pub(super) fn certificate(profile: Profile, raw: &[u8]) -> Result<Certificate> {
        let vote = |holder: Reservation| {
            let identity = holder.origin;
            Proof::authenticated(
                identity,
                Statement {
                    identity,
                    group: profile.genesis.group(),
                    index: u64::from_be_bytes(raw[..8].try_into().unwrap()),
                    term: u64::from_be_bytes(raw[8..16].try_into().unwrap()),
                    digest: raw[16..48].try_into().unwrap(),
                    state: raw[48..TIP].try_into().unwrap(),
                },
            )
            .map_err(|_| Error::Evidence)
        };
        let [a, b] = profile.holders;
        profile.certify([vote(a)?, vote(b)?])
    }

    pub(super) fn decode(profile: Profile, raw: &[u8]) -> Result<Self> {
        if raw.len() < HEADER || &raw[..8] != MAGIC || raw[8..HEADER] != profile.binding {
            return Err(Error::Evidence);
        }
        let (rows, rest) = raw[HEADER..].as_chunks::<ROW>();
        let mut history = Self::empty(profile);
        for row in rows {
            let tip = Self::certificate(profile, &row[..TIP])?;
            let pending = history.propose(profile, tip)?;
            let (bytes, digest) = row[TIP..].split_at(PAIR_BYTES);
            let pair = Pair::decode(pending.plan, bytes, digest.try_into().unwrap())
                .map_err(Error::Source)?;
            history.pending = Some(pending);
            history.approve(profile, pair)?;
        }
        if !rest.is_empty() {
            if rest.len() != TIP {
                return Err(Error::Evidence);
            }
            history.pending = Some(history.propose(profile, Self::certificate(profile, rest)?)?);
        }
        Ok(history)
    }
}
