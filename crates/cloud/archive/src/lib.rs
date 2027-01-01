//! A bounded, single-database archive projection of an already decided log.
//!
//! Run object work in an isolated background pool. The group supplies a
//! trusted source prefix and installs the verified receipt without I/O. This
//! module grants neither write authority nor permission to trim the log.

mod format;
mod tests;

use format::{Manifest, digest, encode_base, encode_records};
use std::num::{NonZeroU32, NonZeroU128};

pub type Digest = [u8; 32];
pub type Result<T> = std::result::Result<T, Error>;

pub const MAX_PAYLOAD: usize = 1024 * 1024;
pub const MAX_BATCH: usize = 128;
pub const MAX_ROUNDS: usize = 65;
pub const MAX_RECORDS: usize = 1024;
pub const MAX_BYTES: usize = 8 * MAX_PAYLOAD;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fault {
    Missing,
    Timeout,
    Credentials,
    Throttled,
    Unavailable,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    Storage(Fault),
    /// A timed-out create could not be resolved by the exact read.
    Unconfirmed(Fault),
    Corrupt,
    Source,
    Conflict,
    Limit,
    ProgressOnly,
    Audit,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Creation {
    Created,
    Exists,
}

/// The adapter must never replace an existing key. Timeout includes a lost
/// response. All other failures stop the attempt without advancing coverage.
pub trait Create {
    fn create_if_absent(&mut self, key: &str, bytes: &[u8])
    -> std::result::Result<Creation, Fault>;
}

/// Use a separate, read-only client. Enforce the response cap while streaming.
pub trait Get {
    fn get_exact(&mut self, key: &str, length: usize) -> std::result::Result<Vec<u8>, Fault>;
}

/// Independently open the image and replay the exact commands in isolation.
/// Check the engine profile, actual consumption, SQL state and retained results.
pub trait Audit {
    fn accepts(&mut self, recovered: &Recovery) -> bool;
}

pub struct Worker<'a> {
    pub writer: &'a mut dyn Create,
    pub reader: &'a mut dyn Get,
    pub audit: &'a mut dyn Audit,
}

/// Scope includes deployment, tenant, database, branch, incarnation and
/// generation. Allocate a fresh physical namespace after a restore or rebase.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Stream {
    pub scope: Digest,
    pub group: NonZeroU128,
    pub incarnation: NonZeroU128,
    pub physical_generation: NonZeroU128,
    pub profile: Digest,
    pub key_version: NonZeroU32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Head {
    pub index: u64,
    pub term: u64,
    pub cut: u64,
    pub root: Digest,
}

/// History commits to the base and every physical record, including decisions
/// that leave the SQL root unchanged. It is independent of segment boundaries.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Position {
    pub head: Head,
    pub history: Digest,
}

/// Obtain this independently from the trusted decided log. The chosen D may
/// be an earlier complete prefix than the live applied limit.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Prefix {
    pub stream: Stream,
    pub committed: u64,
    pub decided: Position,
}

impl Prefix {
    fn check(self, stream: Stream, position: Position) -> Result<()> {
        if self.stream != stream || self.decided != position || position.head.index > self.committed
        {
            return Err(Error::Source);
        }
        Ok(())
    }
}

#[derive(Clone, PartialEq, Eq)]
#[cfg_attr(test, derive(Debug))]
pub struct Base {
    pub head: Head,
    pub image: Vec<u8>,
    /// Required caller-owned state, including schema, receipts, control,
    /// events and exact engine log origin, in the declared profile.
    pub state: Vec<u8>,
}

impl Base {
    pub fn position(&self, stream: Stream) -> Result<Position> {
        Ok(encode_base(self, stream)?.0)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Approved {
        previous: Digest,
        root: Digest,
    },
    Rejected,
    Control,
    Configuration,
    /// Authenticated coverage descriptor only. Never carry another tenant's data.
    OtherScope,
    ArchiveProgress,
}

#[derive(Clone, PartialEq, Eq)]
#[cfg_attr(test, derive(Debug))]
pub struct Record {
    pub index: u64,
    pub term: u64,
    pub kind: Kind,
    /// A complete command with identity, actual deltas and other dependencies.
    pub command: Vec<u8>,
    pub outcome: Vec<u8>,
}

impl Position {
    pub fn advance(self, records: &[Record]) -> Result<Self> {
        Ok(encode_records(self, records)?.0)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Usage {
    rounds: usize,
    records: usize,
    bytes: usize,
}

impl Usage {
    fn checked(self) -> Result<Self> {
        if !(1..=MAX_ROUNDS).contains(&self.rounds)
            || self.records > MAX_RECORDS
            || self.bytes > MAX_BYTES
        {
            return Err(Error::Limit);
        }
        Ok(self)
    }
}

/// Hold the encoded reference and its independently committed digest under a
/// durable pin. Copying the value alone does not protect any objects from GC.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Checkpoint {
    stream: Stream,
    position: Position,
    manifest: Digest,
    usage: Usage,
}

impl Checkpoint {
    pub fn stream(self) -> Stream {
        self.stream
    }

    pub fn position(self) -> Position {
        self.position
    }
}

/// Private construction requires a successful independent read and audit.
#[derive(Debug, PartialEq, Eq)]
pub struct Verified {
    previous: Option<Checkpoint>,
    next: Checkpoint,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Reference {
    pub key: String,
    pub bytes: usize,
}

#[derive(PartialEq, Eq)]
#[cfg_attr(test, derive(Debug))]
pub struct Recovery {
    pub stream: Stream,
    pub base: Base,
    pub records: Vec<Record>,
    pub position: Position,
    /// The complete set needed to read this exact archived prefix.
    pub references: Vec<Reference>,
}

pub struct Archive {
    stream: Stream,
    current: Option<Checkpoint>,
}

impl Archive {
    pub fn new(stream: Stream) -> Self {
        Self {
            stream,
            current: None,
        }
    }

    /// Only use a checkpoint authenticated by the calling group.
    pub fn resume(checkpoint: Checkpoint) -> Self {
        Self {
            stream: checkpoint.stream,
            current: Some(checkpoint),
        }
    }

    pub fn checkpoint(&self) -> Option<Checkpoint> {
        self.current
    }

    pub fn archive_base(
        &self,
        worker: &mut Worker<'_>,
        source: Prefix,
        base: &Base,
    ) -> Result<Verified> {
        if self.current.is_some() {
            return Err(Error::Conflict);
        }
        let (position, bytes) = encode_base(base, self.stream)?;
        self.upload(worker, source, position, bytes, 0)
    }

    pub fn archive_segment(
        &self,
        worker: &mut Worker<'_>,
        source: Prefix,
        records: &[Record],
    ) -> Result<Verified> {
        let previous = self.current.ok_or(Error::Conflict)?;
        let (position, bytes) = encode_records(previous.position, records)?;
        require_work(records)?;
        self.upload(worker, source, position, bytes, records.len())
    }

    fn upload(
        &self,
        worker: &mut Worker<'_>,
        source: Prefix,
        position: Position,
        bytes: Vec<u8>,
        count: usize,
    ) -> Result<Verified> {
        source.check(self.stream, position)?;
        let bytes = self.stream.payload(self.current.is_none(), &bytes);
        let mut usage = Usage {
            rounds: 1,
            records: count,
            bytes: bytes.len(),
        };
        let mut predecessor = [0; 32];
        if let Some(cp) = self.current {
            usage.rounds += cp.usage.rounds;
            usage.records += cp.usage.records;
            usage.bytes += cp.usage.bytes;
            predecessor = cp.manifest;
        }
        let usage = usage.checked()?;
        let payload = digest(&[&bytes]);
        let manifest = Manifest {
            predecessor,
            position,
            payload,
            bytes: bytes.len(),
        }
        .encode(self.stream, self.current.is_none());
        let next = Checkpoint {
            stream: self.stream,
            position,
            manifest: digest(&[&manifest]),
            usage,
        };
        let data = self.stream.reference("payload", payload, bytes.len());
        put(worker.writer, worker.reader, &data, &bytes)?;
        drop(bytes);
        put(worker.writer, worker.reader, &next.directory(), &manifest)?;
        // Reopen the complete closure, including earlier segments, after
        // publishing the manifest. A successful PUT alone is insufficient.
        Self::resume(next).restore(worker.reader, worker.audit, source, &[])?;
        Ok(Verified {
            previous: self.current,
            next,
        })
    }

    /// Deterministic state-machine step. The group orders this after deciding
    /// the source. Never perform an object read from the apply thread.
    pub fn install(&mut self, source: Prefix, proof: &Verified) -> Result<()> {
        source.check(self.stream, proof.next.position)?;
        if proof.next.stream != self.stream {
            return Err(Error::Conflict);
        }
        if self.current == Some(proof.next) {
            return Ok(());
        }
        if self.current != proof.previous {
            return Err(Error::Conflict);
        }
        self.current = Some(proof.next);
        Ok(())
    }

    /// Reconstruct into an isolated verifier. The caller must recheck live
    /// permissions and the activation generation before exposing this state.
    pub fn restore(
        &self,
        reader: &mut dyn Get,
        audit: &mut dyn Audit,
        source: Prefix,
        tail: &[Record],
    ) -> Result<Recovery> {
        let cp = self.current.ok_or(Error::Conflict)?;
        let (position, suffix) = encode_records(cp.position, tail)?;
        source.check(self.stream, position)?;
        if cp.usage.records + tail.len() > MAX_RECORDS || cp.usage.bytes + suffix.len() > MAX_BYTES
        {
            return Err(Error::Limit);
        }
        drop(suffix);
        let mut recovered = cp.read(reader)?;
        recovered.records.extend_from_slice(tail);
        recovered.position = position;
        if !audit.accepts(&recovered) {
            return Err(Error::Audit);
        }
        Ok(recovered)
    }
}

fn require_work(records: &[Record]) -> Result<()> {
    if records.iter().all(|r| r.kind == Kind::ArchiveProgress) {
        return Err(Error::ProgressOnly);
    }
    Ok(())
}

fn put(
    writer: &mut dyn Create,
    reader: &mut dyn Get,
    object: &Reference,
    bytes: &[u8],
) -> Result<()> {
    let read_error = match writer.create_if_absent(&object.key, bytes) {
        Ok(_) => Error::Storage,
        Err(Fault::Timeout) => Error::Unconfirmed,
        Err(error) => return Err(Error::Storage(error)),
    };
    if reader
        .get_exact(&object.key, object.bytes)
        .map_err(read_error)?
        != bytes
    {
        return Err(Error::Corrupt);
    }
    Ok(())
}

fn fetch(reader: &mut dyn Get, object: &Reference, expected: Digest) -> Result<Vec<u8>> {
    let bytes = reader
        .get_exact(&object.key, object.bytes)
        .map_err(Error::Storage)?;
    if bytes.len() != object.bytes || digest(&[&bytes]) != expected {
        return Err(Error::Corrupt);
    }
    Ok(bytes)
}

/// Shared immutable page transport for separately versioned archive formats.
/// Neither a page nor its provider response is an authenticated checkpoint.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ObjectKind {
    Payload,
    Manifest,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Object {
    reference: Reference,
    expected: Digest,
}

impl Object {
    pub fn store(&self, writer: &mut dyn Create, reader: &mut dyn Get, bytes: &[u8]) -> Result<()> {
        if bytes.len() != self.reference.bytes || digest(&[bytes]) != self.expected {
            return Err(Error::Corrupt);
        }
        put(writer, reader, &self.reference, bytes)
    }
    pub fn read(&self, reader: &mut dyn Get) -> Result<Vec<u8>> {
        fetch(reader, &self.reference, self.expected)
    }
    pub fn into_reference(self) -> Reference {
        self.reference
    }
}

impl Stream {
    /// Construct one bounded content-addressed object. The caller still has
    /// to verify its format, position and authorization against trusted state.
    pub fn object(self, kind: ObjectKind, expected: Digest, bytes: usize) -> Result<Object> {
        if !(1..=MAX_PAYLOAD).contains(&bytes) {
            return Err(Error::Limit);
        }
        let kind = match kind {
            ObjectKind::Payload => "payload",
            ObjectKind::Manifest => "manifest",
        };
        Ok(Object {
            reference: self.reference(kind, expected, bytes),
            expected,
        })
    }

    fn reference(self, kind: &str, id: Digest, bytes: usize) -> Reference {
        Reference {
            key: format!("ahadb/archive/1/{}/{kind}/{}", hex(self.digest()), hex(id)),
            bytes,
        }
    }
}

fn hex(bytes: Digest) -> String {
    let mut out = String::with_capacity(64);
    for b in bytes {
        const HEX: &[u8; 16] = b"0123456789abcdef";
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 15) as usize] as char);
    }
    out
}
