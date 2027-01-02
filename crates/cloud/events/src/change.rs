//! User payload codec. Integers are big-endian except for the opaque IEEE
//! binary32 vector bytes. No text normalization, host float encoding or SQL.
use super::*;

pub const MAX_CHANGE_BYTES: usize = 8192;
pub(crate) const MAX_FIELD: usize = 768;
const VERSION: &[u8] = b"ahadb/change/1\0";

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Change {
    Put {
        project: Id,
        model: Id,
        tag: Id,
        content: Box<[u8]>,
        embedding: Box<[u8]>,
        payload: Box<[u8]>,
    },
    Delete {
        project: Id,
        payload: Box<[u8]>,
    },
    /// A live row without a model, tag or vector. Replaces the full attachment.
    Content {
        project: Id,
        content: Box<[u8]>,
        payload: Box<[u8]>,
    },
}

pub(crate) struct Reader<'a>(pub(crate) &'a [u8]);

impl<'a> Reader<'a> {
    pub(crate) fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        let (first, rest) = self.0.split_at_checked(n).ok_or(Error::Invalid)?;
        self.0 = rest;
        Ok(first)
    }

    pub(crate) fn fixed<const N: usize>(&mut self) -> Result<[u8; N]> {
        Ok(self.take(N)?.try_into().expect("exact slice"))
    }

    pub(crate) fn id(&mut self) -> Result<Id> {
        Id::new(u128::from_be_bytes(self.fixed()?)).ok_or(Error::Invalid)
    }

    pub(crate) fn field(&mut self, max: usize) -> Result<Box<[u8]>> {
        let n = usize::from(u16::from_be_bytes(self.fixed()?));
        if !(1..=max).contains(&n) {
            return Err(Error::Invalid);
        }
        Ok(self.take(n)?.into())
    }

    pub(crate) fn finish(self) -> Result<()> {
        if !self.0.is_empty() {
            return Err(Error::Invalid);
        }
        Ok(())
    }
}

pub(crate) fn field(out: &mut Vec<u8>, bytes: &[u8], max: usize) -> Result<()> {
    if !(1..=max).contains(&bytes.len()) {
        return Err(Error::Invalid);
    }
    out.extend((bytes.len() as u16).to_be_bytes());
    out.extend(bytes);
    Ok(())
}

pub(crate) fn components(bytes: &[u8]) -> impl Iterator<Item = f64> {
    bytes
        .as_chunks::<4>()
        .0
        .iter()
        .map(|part| f64::from(f32::from_le_bytes(*part)))
}

pub(crate) fn magnitude(bytes: &[u8]) -> Result<f64> {
    if !matches!(bytes.len(), 2048 | 6144) {
        return Err(Error::Invalid);
    }
    let mut squared = 0.0;
    for x in components(bytes) {
        if !x.is_finite() {
            return Err(Error::Invalid);
        }
        squared += x * x;
    }
    if squared == 0.0 {
        return Err(Error::Invalid);
    }
    Ok(squared.sqrt())
}

impl Change {
    pub fn project(&self) -> Id {
        match self {
            Self::Put { project, .. }
            | Self::Delete { project, .. }
            | Self::Content { project, .. } => *project,
        }
    }

    pub fn payload(&self) -> &[u8] {
        match self {
            Self::Put { payload, .. }
            | Self::Delete { payload, .. }
            | Self::Content { payload, .. } => payload,
        }
    }

    pub fn encode(&self) -> Result<Box<[u8]>> {
        let mut out = Vec::from(VERSION);
        match self {
            Self::Put {
                project,
                model,
                tag,
                content,
                embedding,
                payload,
            } => {
                out.push(1);
                for id in [project, model, tag] {
                    out.extend(id.get().to_be_bytes());
                }
                field(&mut out, content, MAX_FIELD)?;
                field(&mut out, embedding, 6144)?;
                magnitude(embedding)?;
                field(&mut out, payload, MAX_FIELD)?;
            }
            Self::Content {
                project,
                content,
                payload,
            } => {
                out.push(3);
                out.extend(project.get().to_be_bytes());
                field(&mut out, content, MAX_FIELD)?;
                field(&mut out, payload, MAX_FIELD)?;
            }
            Self::Delete { project, payload } => {
                out.push(2);
                out.extend(project.get().to_be_bytes());
                field(&mut out, payload, MAX_FIELD)?;
            }
        }
        Ok(out.into())
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        if bytes.len() > MAX_CHANGE_BYTES {
            return Err(Error::Capacity);
        }
        let mut r = Reader(bytes.strip_prefix(VERSION).ok_or(Error::Invalid)?);
        let item = match r.fixed()? {
            [1] => {
                let project = r.id()?;
                let model = r.id()?;
                let tag = r.id()?;
                let content = r.field(MAX_FIELD)?;
                let embedding = r.field(6144)?;
                magnitude(&embedding)?;
                Self::Put {
                    project,
                    model,
                    tag,
                    content,
                    embedding,
                    payload: r.field(MAX_FIELD)?,
                }
            }
            [2] => Self::Delete {
                project: r.id()?,
                payload: r.field(MAX_FIELD)?,
            },
            [3] => Self::Content {
                project: r.id()?,
                content: r.field(MAX_FIELD)?,
                payload: r.field(MAX_FIELD)?,
            },
            _ => return Err(Error::Invalid),
        };
        r.finish()?;
        Ok(item)
    }

    pub fn fingerprint(&self, task: u16, expected: u32, operation: Id) -> Result<Digest> {
        if !(1..=256).contains(&task) {
            return Err(Error::Invalid);
        }
        Ok(Self::digest(task, expected, operation, &self.encode()?))
    }

    pub(super) fn digest(task: u16, expected: u32, operation: Id, encoded: &[u8]) -> Digest {
        Sha256::new()
            .chain_update(b"ahadb/claim/2\0")
            .chain_update(task.to_be_bytes())
            .chain_update(expected.to_be_bytes())
            .chain_update(operation.get().to_be_bytes())
            .chain_update(encoded)
            .finalize()
            .into()
    }

    /// Only append to an actual Updated member. A Miss has no application
    /// events, even when the original command included an attachment.
    pub fn seal(&self, physical: Digest, offset: u64) -> Result<Box<[u8]>> {
        let mut bytes = Vec::from(physical);
        bytes.extend(offset.to_be_bytes());
        bytes.extend_from_slice(&self.encode()?);
        Ok(bytes.into())
    }
}
