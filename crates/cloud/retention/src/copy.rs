//! Isolated copy and restore. Workers receive distinct storage capabilities.
use super::*;
use ahadb_archive::{Archive, Audit, Base, Create, Get, Prefix, Recovery, Verified, Worker};
use sha2::{Digest as _, Sha256};
use std::num::NonZeroU32;

pub struct Source<'a> {
    pub vault: Id,
    pub reader: &'a mut dyn Get,
}

pub struct Destination<'a> {
    pub vault: Id,
    pub writer: &'a mut dyn Create,
    pub reader: &'a mut dyn Get,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Inventory {
    /// Canonical, schema-bound business data and index projection.
    pub business: Digest,
    /// Verified fresh identity, ACL, receipts, cursors and event state.
    /// No inherited or dispatchable operations or external tools.
    pub isolated: bool,
}

/// A trusted, version-specific engine adapter. Its audit must open the
/// actual image and consume every record. Never trust the source's own
/// isolation declaration. A preview has no object references. Verify both
/// that local preview and the independently reopened stored copy.
pub trait Profile: Audit {
    fn inventory(&mut self, data: &Recovery) -> Inventory;
    fn isolate(&mut self, data: &Recovery, target: Stream) -> Option<Base>;
}

/// Only independent verification can produce a new object closure.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Image {
    pub(super) vault: Id,
    pub(super) checkpoint: Checkpoint,
    pub(super) inventory: Inventory,
    pub(super) keys: BTreeSet<String>,
    pub(super) ticket: Option<Backup>,
    pub(super) retain_until: u64,
}

impl Image {
    pub fn root(&self) -> Root {
        Root {
            vault: self.vault,
            digest: self.checkpoint.digest(),
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct Prepared {
    pub(super) work: Work,
    pub(super) image: Image,
}

/// Persist separately from the active cluster. A locator alone conveys no
/// permission to read or dispatch any original business event.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Backup {
    pub vault: Id,
    pub operation: Id,
    pub digest: Digest,
}

const MAGIC: [u8; 8] = *b"ahadb/b1";
const LENGTH: usize = 368;

fn header(vault: Id, operation: Id, until: u64, cp: Checkpoint) -> Vec<u8> {
    let stream = cp.stream();
    let mut bytes = MAGIC.to_vec();
    bytes.extend(vault.get().to_be_bytes());
    bytes.extend(operation.get().to_be_bytes());
    bytes.extend(until.to_be_bytes());
    bytes.extend(stream.scope);
    bytes.extend(stream.group.get().to_be_bytes());
    bytes.extend(stream.incarnation.get().to_be_bytes());
    bytes.extend(stream.physical_generation.get().to_be_bytes());
    bytes.extend(stream.profile);
    bytes.extend(stream.key_version.get().to_be_bytes());
    bytes.extend(cp.digest());
    bytes.extend(cp.encode());
    bytes
}

fn take<const N: usize>(bytes: &mut &[u8]) -> Option<[u8; N]> {
    let (value, rest) = bytes.split_first_chunk()?;
    *bytes = rest;
    Some(*value)
}

fn id(bytes: &mut &[u8]) -> Option<Id> {
    Id::new(u128::from_be_bytes(take(bytes)?))
}

impl Backup {
    pub(super) fn key(self) -> String {
        format!("ahadb/backup/1/{:032x}/{:032x}", self.vault, self.operation)
    }

    pub(super) fn parse(self, mut bytes: &[u8]) -> Option<(Checkpoint, u64)> {
        if take(&mut bytes)? != MAGIC
            || id(&mut bytes)? != self.vault
            || id(&mut bytes)? != self.operation
        {
            return None;
        }
        let until = u64::from_be_bytes(take(&mut bytes)?);
        let stream = Stream {
            scope: take(&mut bytes)?,
            group: id(&mut bytes)?,
            incarnation: id(&mut bytes)?,
            physical_generation: id(&mut bytes)?,
            profile: take(&mut bytes)?,
            key_version: NonZeroU32::new(u32::from_be_bytes(take(&mut bytes)?))?,
        };
        let cp = Checkpoint::decode(stream, take(&mut bytes)?, bytes).ok()?;
        Some((cp, until))
    }

    fn read(self, source: &mut Source<'_>) -> Result<(Checkpoint, u64)> {
        if self.vault != source.vault {
            return Err(Error::Conflict);
        }
        let bytes = source
            .reader
            .get_exact(&self.key(), LENGTH)
            .map_err(Error::Storage)?;
        if bytes.len() != LENGTH || Digest::from(Sha256::digest(&bytes)) != self.digest {
            return Err(Error::Corrupt);
        }
        self.parse(&bytes).ok_or(Error::Corrupt)
    }
}

fn prefix(cp: Checkpoint) -> Prefix {
    let decided = cp.position();
    Prefix {
        stream: cp.stream(),
        committed: decided.head.index,
        decided,
    }
}

fn read(
    cp: Checkpoint,
    source: Source<'_>,
    profile: &mut dyn Profile,
    bootstrap: Option<(Backup, u64)>,
) -> Result<(Image, Recovery)> {
    let mut keys = BTreeSet::new();
    if let Some((t, _)) = bootstrap {
        keys.insert(t.key());
    }
    let data = Archive::resume(cp).restore(source.reader, profile, prefix(cp), &[])?;
    keys.extend(data.references.iter().map(|r| r.key.clone()));
    let inventory = profile.inventory(&data);
    let image = Image {
        vault: source.vault,
        checkpoint: cp,
        inventory,
        keys,
        ticket: bootstrap.map(|b| b.0),
        retain_until: bootstrap.map_or(0, |b| b.1),
    };
    Ok((image, data))
}

/// The caller supplies an already installed, protected primary checkpoint.
pub fn inspect(cp: Checkpoint, source: Source<'_>, profile: &mut dyn Profile) -> Result<Image> {
    Ok(read(cp, source, profile, None)?.0)
}

/// A separate vault and the authenticated locator suffice to bootstrap.
/// The active cluster and its read path need not exist.
pub fn open_backup(
    ticket: Backup,
    mut source: Source<'_>,
    profile: &mut dyn Profile,
) -> Result<Image> {
    let (cp, until) = ticket.read(&mut source)?;
    Ok(read(cp, source, profile, Some((ticket, until)))?.0)
}

// Copy exactly the bytes the archive verifier authenticated. A second read
// could return a different body and poison an immutable destination key.
struct Capture<'a> {
    input: &'a mut dyn Get,
    copying: bool,
    saved: Vec<(String, Vec<u8>)>,
}

impl Get for Capture<'_> {
    fn get_exact(&mut self, key: &str, length: usize) -> std::result::Result<Vec<u8>, Fault> {
        let bytes = self.input.get_exact(key, length)?;
        if bytes.len() != length {
            return Err(Fault::Unavailable);
        }
        if self.copying {
            self.saved.push((key.to_owned(), bytes.clone()));
        }
        Ok(bytes)
    }
}

impl Destination<'_> {
    fn put(&mut self, key: &str, bytes: &[u8]) -> Result<()> {
        let failed = match self.writer.create_if_absent(key, bytes) {
            Ok(_) => Error::Storage,
            Err(Fault::Timeout) => Error::Unconfirmed,
            Err(err) => return Err(Error::Storage(err)),
        };
        if self.reader.get_exact(key, bytes.len()).map_err(failed)? != bytes {
            return Err(Error::Corrupt);
        }
        Ok(())
    }

    fn source(&mut self) -> Source<'_> {
        Source {
            vault: self.vault,
            reader: self.reader,
        }
    }

    /// Validate the sealed evidence against a fresh target and independently
    /// reopen its objects before admitting any business-data projection.
    pub(super) fn verify_base(
        &mut self,
        p: Prefix,
        proof: &Verified,
        profile: &mut dyn Profile,
    ) -> Result<Image> {
        let mut output = Archive::new(p.stream);
        output.install(p, proof)?;
        let cp = output.checkpoint().expect("installed base");
        let image = inspect(cp, self.source(), profile)?;
        if !image.inventory.isolated {
            return Err(Error::Corrupt);
        }
        Ok(image)
    }
}

impl Work {
    /// No catalog locks or foreground connections are required. Completion
    /// always needs a separate ordered Command::Complete authorization check.
    pub fn execute(
        self,
        mut source: Source<'_>,
        mut destination: Destination<'_>,
        profile: &mut dyn Profile,
    ) -> Result<Prepared> {
        if source.vault != self.request.source.vault || destination.vault != self.destination {
            return Err(Error::Conflict);
        }
        let bootstrap = if let Some(ticket) = self.ticket {
            let (cp, until) = ticket.read(&mut source)?;
            if cp != self.source {
                return Err(Error::Corrupt);
            }
            Some((ticket, until))
        } else {
            None
        };
        let mut captured = Capture {
            input: source.reader,
            copying: self.request.target == Target::Backup,
            saved: Vec::new(),
        };
        let input = Source {
            vault: source.vault,
            reader: &mut captured,
        };
        let (verified, data) = read(self.source, input, profile, bootstrap)?;
        if verified.inventory != self.inventory {
            return Err(Error::Corrupt);
        }
        let image = match self.request.target {
            Target::Backup => {
                drop(data);
                // Archive v1 reads newest manifest first, down to the base,
                // then all payloads. Reverse order makes dependencies durable first.
                for (key, bytes) in captured.saved.into_iter().rev() {
                    destination.put(&key, &bytes)?;
                }
                let bytes = header(
                    self.destination,
                    self.request.id,
                    self.request.retain_until,
                    self.source,
                );
                let ticket = Backup {
                    vault: self.destination,
                    operation: self.request.id,
                    digest: Sha256::digest(&bytes).into(),
                };
                destination.put(&ticket.key(), &bytes)?;
                open_backup(ticket, destination.source(), profile)?
            }
            Target::Branch(target) | Target::Restore(target) => {
                drop(captured);
                let base = profile.isolate(&data, target).ok_or(Error::Corrupt)?;
                if base.head.cut != 0 || base.head.root == data.position.head.root {
                    return Err(Error::Corrupt);
                }
                let decided = base.position(target)?;
                // Nothing from the old authority domain should land in an
                // unactivated destination even if a projector is defective.
                let preview = Recovery {
                    stream: target,
                    base,
                    records: Vec::new(),
                    position: decided,
                    references: Vec::new(),
                };
                if !profile.accepts(&preview) {
                    return Err(Error::Archive(ahadb_archive::Error::Audit));
                }
                let inspected = profile.inventory(&preview);
                if !inspected.isolated || inspected.business != self.inventory.business {
                    return Err(Error::Corrupt);
                }
                let p = Prefix {
                    stream: target,
                    committed: decided.head.index,
                    decided,
                };
                let output = Archive::new(target);
                let mut worker = Worker {
                    writer: destination.writer,
                    reader: destination.reader,
                    audit: profile,
                };
                let proof = output.archive_base(&mut worker, p, &preview.base)?;
                destination.verify_base(p, &proof, profile)?
            }
        };
        if image.inventory.business != self.inventory.business {
            return Err(Error::Corrupt);
        }
        Ok(Prepared { work: self, image })
    }
}
