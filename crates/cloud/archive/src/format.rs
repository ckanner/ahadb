//! Canonical v1 objects. Numbers are unsigned big-endian. No native struct
//! layout or provider metadata participates in identity or recovery.

use super::*;
use sha2::{Digest as _, Sha256};

const CHECKPOINT: [u8; 8] = *b"ahadb/c1";
const MANIFEST: [u8; 8] = *b"ahadb/m1";
const PAYLOAD: [u8; 8] = *b"ahadb/p1";
const MANIFEST_LEN: usize = 197;
const HEADER_LEN: usize = 41;

pub(super) fn digest(parts: &[&[u8]]) -> Digest {
    let mut h = Sha256::new();
    for part in parts {
        h.update(part);
    }
    h.finalize().into()
}

impl Stream {
    /// Stable archive v1 namespace for a stream selected by a trusted catalog.
    /// Calling this method does not authenticate or authorize the stream.
    pub fn digest(self) -> Digest {
        digest(&[
            b"ahadb/stream/1",
            &self.scope,
            &self.group.get().to_be_bytes(),
            &self.incarnation.get().to_be_bytes(),
            &self.physical_generation.get().to_be_bytes(),
            &self.profile,
            &self.key_version.get().to_be_bytes(),
        ])
    }

    fn header(self, magic: [u8; 8], base: bool) -> Vec<u8> {
        let mut bytes = magic.to_vec();
        bytes.extend(self.digest());
        bytes.push(u8::from(base));
        bytes
    }

    pub(super) fn payload(self, base: bool, data: &[u8]) -> Vec<u8> {
        let mut bytes = self.header(PAYLOAD, base);
        bytes.extend_from_slice(data);
        bytes
    }
}

fn blob(out: &mut Vec<u8>, bytes: &[u8]) -> Result<()> {
    if (out.len() + 4 + HEADER_LEN).saturating_add(bytes.len()) > MAX_PAYLOAD {
        return Err(Error::Limit);
    }
    out.extend((bytes.len() as u32).to_be_bytes());
    out.extend_from_slice(bytes);
    Ok(())
}

impl Head {
    fn encode(self, out: &mut Vec<u8>) {
        out.extend(self.index.to_be_bytes());
        out.extend(self.term.to_be_bytes());
        out.extend(self.cut.to_be_bytes());
        out.extend(self.root);
    }
}

impl Position {
    fn encode(self, out: &mut Vec<u8>) {
        self.head.encode(out);
        out.extend(self.history);
    }
}

pub(super) fn encode_base(base: &Base, stream: Stream) -> Result<(Position, Vec<u8>)> {
    if base.head.index == 0 || base.head.term == 0 || base.image.is_empty() || base.state.is_empty()
    {
        return Err(Error::Source);
    }
    let mut bytes = Vec::new();
    base.head.encode(&mut bytes);
    blob(&mut bytes, &base.image)?;
    blob(&mut bytes, &base.state)?;
    let history = digest(&[b"ahadb/base/1", &stream.digest(), &bytes]);
    Ok((
        Position {
            head: base.head,
            history,
        },
        bytes,
    ))
}

pub(super) fn encode_records(
    mut position: Position,
    records: &[Record],
) -> Result<(Position, Vec<u8>)> {
    if records.len() > MAX_BATCH {
        return Err(Error::Limit);
    }
    let mut bytes = Vec::new();
    for r in records {
        let head = &mut position.head;
        if head.index.checked_add(1) != Some(r.index) || head.term > r.term || r.command.is_empty()
        {
            return Err(Error::Source);
        }
        if matches!(r.kind, Kind::Approved { .. } | Kind::Rejected) && r.outcome.is_empty() {
            return Err(Error::Source);
        }
        let start = bytes.len();
        bytes.extend(r.index.to_be_bytes());
        bytes.extend(r.term.to_be_bytes());
        match r.kind {
            Kind::Approved { previous, root } => {
                if previous != head.root || root == previous {
                    return Err(Error::Source);
                }
                head.cut = head.cut.checked_add(1).ok_or(Error::Limit)?;
                head.root = root;
                bytes.push(1);
                bytes.extend(previous);
                bytes.extend(root);
            }
            Kind::Rejected => bytes.push(2),
            Kind::Control => bytes.push(3),
            Kind::Configuration => bytes.push(4),
            Kind::OtherScope => {
                if r.command.len() != 32 || !r.outcome.is_empty() {
                    return Err(Error::Source);
                }
                bytes.push(5);
            }
            Kind::ArchiveProgress => bytes.push(6),
        }
        blob(&mut bytes, &r.command)?;
        blob(&mut bytes, &r.outcome)?;
        head.index = r.index;
        head.term = r.term;
        position.history = digest(&[b"ahadb/record/1", &position.history, &bytes[start..]]);
    }
    Ok((position, bytes))
}

struct Reader<'a>(&'a [u8]);

impl Reader<'_> {
    fn take<const N: usize>(&mut self) -> Result<[u8; N]> {
        let (value, tail) = self.0.split_first_chunk().ok_or(Error::Corrupt)?;
        self.0 = tail;
        Ok(*value)
    }

    fn size(&mut self) -> Result<usize> {
        Ok(u32::from_be_bytes(self.take()?) as usize)
    }

    fn blob(&mut self) -> Result<Vec<u8>> {
        let n = self.size()?;
        let (bytes, tail) = self.0.split_at_checked(n).ok_or(Error::Corrupt)?;
        self.0 = tail;
        Ok(bytes.to_vec())
    }

    fn end(self) -> Result<()> {
        if !self.0.is_empty() {
            return Err(Error::Corrupt);
        }
        Ok(())
    }

    fn head(&mut self) -> Result<Head> {
        Ok(Head {
            index: u64::from_be_bytes(self.take()?),
            term: u64::from_be_bytes(self.take()?),
            cut: u64::from_be_bytes(self.take()?),
            root: self.take()?,
        })
    }

    fn position(&mut self) -> Result<Position> {
        Ok(Position {
            head: self.head()?,
            history: self.take()?,
        })
    }

    fn base(mut self) -> Result<Base> {
        let base = Base {
            head: self.head()?,
            image: self.blob()?,
            state: self.blob()?,
        };
        self.end()?;
        Ok(base)
    }

    fn records(mut self) -> Result<Vec<Record>> {
        let mut records = Vec::new();
        while !self.0.is_empty() {
            if records.len() == MAX_BATCH {
                return Err(Error::Limit);
            }
            let index = u64::from_be_bytes(self.take()?);
            let term = u64::from_be_bytes(self.take()?);
            let kind = match self.take()? {
                [1] => Kind::Approved {
                    previous: self.take()?,
                    root: self.take()?,
                },
                [2] => Kind::Rejected,
                [3] => Kind::Control,
                [4] => Kind::Configuration,
                [5] => Kind::OtherScope,
                [6] => Kind::ArchiveProgress,
                _ => return Err(Error::Corrupt),
            };
            records.push(Record {
                index,
                term,
                kind,
                command: self.blob()?,
                outcome: self.blob()?,
            });
        }
        Ok(records)
    }
}

#[derive(Clone, Copy)]
pub(super) struct Manifest {
    pub(super) predecessor: Digest,
    pub(super) position: Position,
    pub(super) payload: Digest,
    pub(super) bytes: usize,
}

impl Manifest {
    pub(super) fn encode(self, stream: Stream, base: bool) -> Vec<u8> {
        let mut out = stream.header(MANIFEST, base);
        out.extend(self.predecessor);
        self.position.encode(&mut out);
        out.extend(self.payload);
        out.extend((self.bytes as u32).to_be_bytes());
        out
    }

    pub(super) fn decode(stream: Stream, base: bool, raw: &[u8]) -> Result<Self> {
        let mut r = Reader(raw);
        if r.take::<HEADER_LEN>()?.as_slice() != stream.header(MANIFEST, base) {
            return Err(Error::Corrupt);
        }
        let m = Self {
            predecessor: r.take()?,
            position: r.position()?,
            payload: r.take()?,
            bytes: r.size()?,
        };
        r.end()?;
        if (base && m.predecessor != [0; 32]) || !(HEADER_LEN..=MAX_PAYLOAD).contains(&m.bytes) {
            return Err(Error::Corrupt);
        }
        Ok(m)
    }

    fn read(
        reader: &mut dyn Get,
        stream: Stream,
        id: Digest,
        base: bool,
        references: &mut Vec<Reference>,
        remaining: &mut usize,
    ) -> Result<Self> {
        let object = stream.reference("manifest", id, MANIFEST_LEN);
        let raw = fetch(reader, &object, id)?;
        let m = Self::decode(stream, base, &raw)?;
        *remaining = remaining.checked_sub(m.bytes).ok_or(Error::Corrupt)?;
        references.push(object);
        Ok(m)
    }

    fn data(
        self,
        reader: &mut dyn Get,
        stream: Stream,
        base: bool,
        references: &mut Vec<Reference>,
    ) -> Result<Vec<u8>> {
        let object = stream.reference("payload", self.payload, self.bytes);
        let bytes = fetch(reader, &object, self.payload)?;
        if !bytes.starts_with(&stream.header(PAYLOAD, base)) {
            return Err(Error::Corrupt);
        }
        references.push(object);
        Ok(bytes)
    }
}

impl Checkpoint {
    /// Size of this closure only. Shared prefixes, abandoned attempts and
    /// independent backups must be accounted for by the retention service.
    pub fn object_bytes(self) -> usize {
        self.usage.bytes + self.usage.rounds * MANIFEST_LEN
    }

    pub(super) fn directory(self) -> Reference {
        self.stream
            .reference("manifest", self.manifest, MANIFEST_LEN)
    }

    pub fn encode(self) -> Vec<u8> {
        let mut out = CHECKPOINT.to_vec();
        out.extend(self.stream.digest());
        out.extend(self.manifest);
        self.position.encode(&mut out);
        for n in [self.usage.rounds, self.usage.records, self.usage.bytes] {
            out.extend((n as u32).to_be_bytes());
        }
        out
    }

    pub fn digest(self) -> Digest {
        digest(&[&self.encode()])
    }

    /// The expected value must come from an independent trusted source.
    /// Never derive it from the bytes returned by an object store.
    pub fn decode(stream: Stream, expected: Digest, bytes: &[u8]) -> Result<Self> {
        let mut r = Reader(bytes);
        if r.take()? != CHECKPOINT || r.take()? != stream.digest() {
            return Err(Error::Corrupt);
        }
        let manifest = r.take()?;
        let position = r.position()?;
        let usage = Usage {
            rounds: r.size()?,
            records: r.size()?,
            bytes: r.size()?,
        }
        .checked()?;
        r.end()?;
        let segments = usage.rounds - 1;
        if !(segments..=segments * MAX_BATCH).contains(&usage.records)
            || !(usage.rounds * HEADER_LEN..=usage.rounds * MAX_PAYLOAD).contains(&usage.bytes)
            || position.head.index <= usage.records as u64
            || position.head.term == 0
        {
            return Err(Error::Corrupt);
        }
        let cp = Self {
            stream,
            position,
            manifest,
            usage,
        };
        if cp.digest() != expected {
            return Err(Error::Corrupt);
        }
        Ok(cp)
    }

    pub(super) fn read(self, reader: &mut dyn Get) -> Result<Recovery> {
        let mut references = Vec::new();
        let mut stack = Vec::new();
        let mut remaining = self.usage.bytes;
        let mut id = self.manifest;
        for _ in 1..self.usage.rounds {
            let m = Manifest::read(
                reader,
                self.stream,
                id,
                false,
                &mut references,
                &mut remaining,
            )?;
            id = m.predecessor;
            stack.push(m);
        }
        let first = Manifest::read(
            reader,
            self.stream,
            id,
            true,
            &mut references,
            &mut remaining,
        )?;
        if remaining != 0 {
            return Err(Error::Corrupt);
        }
        let bytes = first.data(reader, self.stream, true, &mut references)?;
        let base = Reader(&bytes[HEADER_LEN..]).base()?;
        drop(bytes);
        let mut position = base.position(self.stream)?;
        if position != first.position {
            return Err(Error::Corrupt);
        }
        let mut records = Vec::new();
        for m in stack.into_iter().rev() {
            let bytes = m.data(reader, self.stream, false, &mut references)?;
            let batch = Reader(&bytes[HEADER_LEN..]).records()?;
            drop(bytes);
            require_work(&batch)?;
            position = position.advance(&batch)?;
            if position != m.position || records.len() + batch.len() > self.usage.records {
                return Err(Error::Corrupt);
            }
            records.extend(batch);
        }
        if position != self.position || records.len() != self.usage.records {
            return Err(Error::Corrupt);
        }
        Ok(Recovery {
            stream: self.stream,
            base,
            records,
            position,
            references,
        })
    }
}
