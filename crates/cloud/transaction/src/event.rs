//! Immutable, canonical claim input. Every proposal, retry and operation
//! resolution uses the same complete v2 command including Miss inputs.
use super::*;
use std::path::PathBuf;

const HEADER: usize = 2 + 4 + 16;

#[derive(Clone, Eq, PartialEq)]
pub struct EventWrite {
    request: Request,
    claim: Claim,
    project: Id,
    content: bool,
    body: Box<[u8]>,
}

impl EventWrite {
    pub const MAX_BYTES: usize = HEADER + events::MAX_CHANGE_BYTES;
    /// The log's remaining space after the header and worst-case SQL batch.
    pub const BATCH_BYTES: usize = wire::EVENT_BUDGET;

    pub fn batch_bytes(&self) -> usize {
        wire::EVENT_MEMBER + self.change_bytes().len()
    }

    pub fn new(key: Key, claim: Claim, change: Change) -> Result<Self> {
        let bytes = change.encode().map_err(|_| Error::Invalid)?;
        Self::checked(key, claim, &change, &bytes)
    }

    pub fn parse(key: Key, bytes: &[u8]) -> Result<Self> {
        let (head, payload) = bytes.split_first_chunk::<HEADER>().ok_or(Error::Invalid)?;
        let claim = Claim {
            task: u16::from_be_bytes(head[..2].try_into().expect("task width")),
            expected: u32::from_be_bytes(head[2..6].try_into().expect("expected width")),
            operation: Id::new(u128::from_be_bytes(
                head[6..].try_into().expect("operation width"),
            ))
            .ok_or(Error::Invalid)?,
        };
        Self::from_change(key, claim, payload)
    }

    pub(super) fn from_change(key: Key, claim: Claim, bytes: &[u8]) -> Result<Self> {
        let change = Change::decode(bytes).map_err(|_| Error::Invalid)?;
        Self::checked(key, claim, &change, bytes)
    }

    fn checked(key: Key, claim: Claim, change: &Change, bytes: &[u8]) -> Result<Self> {
        if !(1..=sql::MAX_TASKS).contains(&claim.task) {
            return Err(Error::Invalid);
        }
        let mut body = Vec::with_capacity(HEADER + bytes.len());
        body.extend(claim.task.to_be_bytes());
        body.extend(claim.expected.to_be_bytes());
        body.extend(claim.operation.get().to_be_bytes());
        body.extend(bytes);
        let fingerprint = Sha256::new()
            .chain_update(b"ahadb/claim/2\0")
            .chain_update(&body)
            .finalize()
            .into();
        Ok(Self {
            request: Request { key, fingerprint },
            claim,
            project: change.project(),
            content: matches!(change, Change::Content { .. }),
            body: body.into(),
        })
    }

    pub fn request(&self) -> Request {
        self.request
    }
    pub fn claim(&self) -> Claim {
        self.claim
    }
    pub fn project(&self) -> Id {
        self.project
    }
    /// Derived from the canonical Change, never from an untrusted feature flag.
    pub fn is_content(&self) -> bool {
        self.content
    }
    pub fn operation(&self) -> Operation {
        Operation {
            id: self.claim.operation,
            semantics: self.request.fingerprint,
        }
    }
    pub fn bytes(&self) -> &[u8] {
        &self.body
    }
    pub(super) fn change_bytes(&self) -> &[u8] {
        &self.body[HEADER..]
    }
}

/// Access always comes from a trusted project authorization decision. Local
/// inbox paths belong to the host, never to a network caller. The dispatcher
/// must fence old processes and forbid copied or frozen branches.
pub enum EventQuery {
    Row {
        access: Access,
        task: u16,
    },
    Search {
        access: Access,
        model: Id,
        tag: Option<Id>,
        embedding: Box<[u8]>,
        k: u16,
    },
    Watch {
        access: Access,
        previous: Option<[u8; CURSOR_BYTES]>,
        limit: u16,
    },
    Resolve {
        access: Access,
        write: EventWrite,
    },
    /// First installation only. Independently save the returned checkpoint.
    Install {
        access: Access,
        path: PathBuf,
    },
    /// One synchronous local delivery. Record the returned receipt externally.
    Deliver {
        access: Access,
        path: PathBuf,
        minimum: Digest,
        limit: u16,
    },
}

impl EventQuery {
    // Check variable-sized fields before retaining anything as a pending read.
    pub(super) fn bounded(&self) -> bool {
        match self {
            Self::Search { embedding, .. } => matches!(embedding.len(), 2048 | 6144),
            Self::Install { path, .. } | Self::Deliver { path, .. } => {
                path.is_absolute() && path.as_os_str().len() <= 4096
            }
            _ => true,
        }
    }
}

#[derive(Debug, PartialEq)]
pub struct EventHit {
    pub task: u16,
    pub revision: u32,
    pub stamp: i64,
    pub score: f64,
}

#[derive(Debug, PartialEq)]
pub enum EventAnswer {
    Row(Option<Box<Record>>),
    Hits(Box<[EventHit]>),
    Page {
        snapshot_cut: u64,
        covered_through: Position,
        resume: [u8; CURSOR_BYTES],
        events: Box<[Record]>,
    },
    Operation(Resolution),
    Installed(Digest),
    Delivered {
        receipt: Delivery,
        resume: [u8; CURSOR_BYTES],
        count: usize,
    },
}
