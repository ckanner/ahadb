//! Append-only local recipient. The accepted effect, operation binding and
//! resume token are one checksummed frame. There is no remote side effect here.
//! The caller provisions a private stable directory and fences old writers.
use super::*;
use change::{MAX_FIELD, field};
use std::fs::{File, OpenOptions};
use std::io::{self, Read, Write};
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::Path;
use watch::{Token, boundary, identity, upper_cut};

pub const MAX_BYTES: usize = 8 * 1024 * 1024;
const MAX_FRAME: usize = CURSOR_BYTES + 2 + 256 * (16 + 32 + 2 + MAX_FIELD);

impl From<io::Error> for Error {
    fn from(error: io::Error) -> Self {
        Self::Storage(error.kind())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Delivery {
    Applied(Digest),
    Duplicate(Digest),
}

type Effects = BTreeMap<Id, (Digest, Box<[u8]>)>;

struct State {
    last: Digest,
    cursor: Option<Token>,
    effects: Effects,
    bytes: usize,
}

pub struct Inbox {
    file: File,
    owner: Digest,
    state: State,
    quarantined: bool,
}

fn checksum(previous: Digest, data: &[u8]) -> Digest {
    Sha256::new()
        .chain_update(b"ahadb/inbox/1\0")
        .chain_update(previous)
        .chain_update((data.len() as u32).to_be_bytes())
        .chain_update(data)
        .finalize()
        .into()
}

pub(super) fn projected_size(used: usize, payload: usize) -> Result<usize> {
    let total = used
        .checked_add(payload)
        .and_then(|n| n.checked_add(36))
        .ok_or(Error::Capacity)?;
    if total > MAX_BYTES {
        return Err(Error::Capacity);
    }
    Ok(total)
}

fn authorized(ledger: &Ledger, grant: Access) -> Result<Digest> {
    ledger.authorize(grant.head, grant.subject)?;
    if !grant.dispatch {
        return Err(Error::Denied);
    }
    Ok(identity(grant))
}

fn open(path: &Path, fresh: bool) -> Result<File> {
    if !path.is_absolute() || path.file_name().is_none() {
        return Err(Error::Invalid);
    }
    if !fresh {
        let meta = path.symlink_metadata()?;
        if !meta.is_file() || meta.nlink() != 1 {
            return Err(Error::Inconsistent);
        }
    }
    let file = OpenOptions::new()
        .create_new(fresh)
        .read(true)
        .append(true)
        .mode(0o600)
        .open(path)?;
    file.try_lock().map_err(io::Error::from)?;
    Ok(file)
}

// Each cut contains at most 16 members with at most one effect per member.
// Shape and monotonicity are checked even for a fully checksummed frame.
fn slots(position: Position) -> u128 {
    let end = u128::from(position.cut) * 16;
    if position.is_end() {
        end
    } else {
        end - (15 - u128::from(position.member))
    }
}

impl State {
    fn new(owner: Digest) -> Self {
        Self {
            last: owner,
            cursor: None,
            effects: Effects::new(),
            bytes: owner.len(),
        }
    }

    fn check_horizon(&self, grant: Access) -> Result<()> {
        if self
            .cursor
            .as_ref()
            .is_some_and(|token| upper_cut(token) > grant.head.cut)
        {
            return Err(Error::Inconsistent);
        }
        Ok(())
    }

    fn decode(bytes: &[u8], owner: Digest, minimum: Digest) -> Result<Self> {
        let mut input = Reader(bytes.strip_prefix(&owner).ok_or(Error::Inconsistent)?);
        let mut state = Self::new(owner);
        let mut witnessed = minimum == owner;
        let mut previous: Option<(u64, Position)> = None;
        while !input.0.is_empty() {
            let n = u32::from_be_bytes(input.fixed()?) as usize;
            if n > MAX_FRAME {
                return Err(Error::Capacity);
            }
            let frame = input.take(n)?;
            let digest = input.fixed()?;
            if checksum(state.last, frame) != digest {
                return Err(Error::Inconsistent);
            }
            let mut data = Reader(frame);
            let token = data.fixed::<CURSOR_BYTES>()?;
            let count = u16::from_be_bytes(data.fixed()?);
            let (upper, position) = boundary(&token)?;
            let prior_slots = previous.map_or(0, |(_, old)| slots(old));
            if count > 256
                || (count == 0 && !position.is_end())
                || previous.is_some_and(|(old_upper, old)| {
                    old >= position || (!old.is_end() && upper != old_upper)
                })
                || slots(position) - prior_slots < u128::from(count)
            {
                return Err(Error::Inconsistent);
            }
            previous = Some((upper, position));
            for _ in 0..count {
                let op = data.id()?;
                let effect = (data.fixed()?, data.field(MAX_FIELD)?);
                if state.effects.insert(op, effect).is_some() {
                    return Err(Error::Conflict);
                }
            }
            data.finish()?;
            state.cursor = Some(token);
            state.last = digest;
            witnessed |= minimum == digest;
        }
        if !witnessed {
            return Err(Error::Inconsistent);
        }
        state.bytes = bytes.len();
        Ok(state)
    }
}

impl Inbox {
    /// Explicit first installation only. Save the returned checkpoint in an
    /// independent trusted store before starting delivery.
    pub fn create(path: &Path, ledger: &Ledger, grant: Access) -> Result<Self> {
        let owner = authorized(ledger, grant)?;
        Self::install(path, open(path, true)?, owner, None, &mut File::sync_all)
    }

    /// Reject missing, ambiguous or torn tails. The caller supplies the last
    /// independently acknowledged receipt. A later unacknowledged append is OK.
    pub fn recover(path: &Path, ledger: &Ledger, grant: Access, minimum: Digest) -> Result<Self> {
        let owner = authorized(ledger, grant)?;
        let installed = Self::install(
            path,
            open(path, false)?,
            owner,
            Some(minimum),
            &mut File::sync_all,
        )?;
        installed.state.check_horizon(grant)?;
        Ok(installed)
    }

    pub(super) fn install(
        path: &Path,
        mut file: File,
        owner: Digest,
        minimum: Option<Digest>,
        sync: &mut dyn FnMut(&File) -> io::Result<()>,
    ) -> Result<Self> {
        let state = if let Some(minimum) = minimum {
            let mut bytes = Vec::new();
            (&file)
                .take((MAX_BYTES + 1) as u64)
                .read_to_end(&mut bytes)?;
            if bytes.len() > MAX_BYTES {
                return Err(Error::Capacity);
            }
            State::decode(&bytes, owner, minimum)?
        } else {
            file.write_all(&owner)?;
            State::new(owner)
        };
        sync(&file)?;
        sync(&File::open(path.parent().expect("named absolute path"))?)?;
        Ok(Self {
            file,
            owner,
            state,
            quarantined: false,
        })
    }

    fn ready(&self) -> Result<&State> {
        if self.quarantined {
            return Err(Error::Quarantined);
        }
        Ok(&self.state)
    }

    pub fn checkpoint(&self) -> Result<Digest> {
        Ok(self.ready()?.last)
    }

    pub fn resume(&self) -> Result<Option<&[u8]>> {
        Ok(self.ready()?.cursor.as_ref().map(Token::as_slice))
    }

    pub fn bytes_used(&self) -> Result<usize> {
        Ok(self.ready()?.bytes)
    }

    pub fn count(&self) -> Result<usize> {
        Ok(self.ready()?.effects.len())
    }

    pub fn effect<'a>(
        &'a self,
        ledger: &'a Ledger,
        grant: Access,
        operation: Operation,
    ) -> Result<Option<&'a [u8]>> {
        if self.owner != authorized(ledger, grant)? {
            return Err(Error::Denied);
        }
        let state = self.ready()?;
        state.check_horizon(grant)?;
        let Some((semantics, payload)) = state.effects.get(&operation.id) else {
            return Ok(None);
        };
        if *semantics != operation.semantics {
            return Err(Error::Conflict);
        }
        Ok(Some(payload))
    }

    pub(super) fn accept(
        &mut self,
        page: &Page<'_>,
        sync: &mut dyn FnMut(&File) -> io::Result<()>,
    ) -> Result<Delivery> {
        let state = self.ready()?;
        if self.owner != identity(page.grant) {
            return Err(Error::Denied);
        }
        if state.cursor == Some(page.next) {
            for item in &page.items {
                let op = item.operation;
                if !state.effects.get(&op.id).is_some_and(|(hash, bytes)| {
                    *hash == op.semantics && bytes.as_ref() == item.change.payload()
                }) {
                    return Err(Error::Conflict);
                }
            }
            return Ok(Delivery::Duplicate(state.last));
        }
        if state.cursor != page.prior {
            return Err(Error::Cursor);
        }
        let mut data = vec![0; 4];
        data.extend(page.next);
        data.extend((page.items.len() as u16).to_be_bytes());
        let mut pending = Effects::new();
        for item in &page.items {
            let op = item.operation;
            let payload = item.change.payload();
            if state.effects.contains_key(&op.id)
                || pending
                    .insert(op.id, (op.semantics, payload.into()))
                    .is_some()
            {
                return Err(Error::Conflict);
            }
            data.extend(op.id.get().to_be_bytes());
            data.extend(op.semantics);
            field(&mut data, payload, MAX_FIELD)?;
        }
        let size = data.len() - 4;
        let total = projected_size(state.bytes, size)?;
        let receipt = checksum(state.last, &data[4..]);
        data[..4].copy_from_slice(&(size as u32).to_be_bytes());
        data.extend(receipt);
        // An error after the first write has unknown durability. Never append
        // again or serve a stale checkpoint until full recovery verifies it.
        self.quarantined = true;
        self.file.write_all(&data)?;
        sync(&self.file)?;
        self.state.effects.extend(pending);
        self.state.bytes = total;
        self.state.last = receipt;
        self.state.cursor = Some(page.next);
        self.quarantined = false;
        Ok(Delivery::Applied(receipt))
    }
}
