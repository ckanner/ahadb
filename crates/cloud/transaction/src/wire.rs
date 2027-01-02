//! Versioned, bounded, fixed-width network byte order. This format is for
//! trusted replica logs. No client may submit a raw entry.
use super::*;

const MAGIC: &[u8; 8] = b"AHATXN01";
const EVENT_MAGIC: &[u8; 8] = b"AHATXN02";

// Reserve the entire SQL batch before executing any statement, even if all
// requests eventually miss. The two-byte change lengths are part of framing.
const EVENT_HEADER: usize = 8 + 32 + 32 + 1 + 8 + 32 + 1;
pub(super) const EVENT_MEMBER: usize = 40 + 2 + 4 + 16 + 15 + 8 + 4 + 2;
pub(super) const EVENT_BUDGET: usize = raft::MAX_COMMAND - sql::MAX_BATCH_BYTES - EVENT_HEADER;

pub(super) fn reserve(writes: &[EventWrite]) -> Result<()> {
    if !(1..=sql::MAX_MEMBERS).contains(&writes.len()) {
        return Err(Error::Invalid);
    }
    let encoded: usize = writes.iter().map(EventWrite::batch_bytes).sum();
    if encoded > EventWrite::BATCH_BYTES {
        return Err(Reject::Capacity.into());
    }
    Ok(())
}

pub(super) fn scope(s: Scope) -> Digest {
    let mut h = Sha256::new().chain_update(b"ahadb/scope/1\0");
    for id in [
        s.deployment,
        s.tenant,
        s.database,
        s.branch,
        s.incarnation,
        s.generation,
    ] {
        h.update(id.get().to_be_bytes());
    }
    h.finalize().into()
}

fn authority(a: Authority) -> Digest {
    let mut h = Sha256::new()
        .chain_update(b"ahadb/authority/1\0")
        .chain_update(scope(a.scope));
    for id in [a.group, a.group_incarnation, a.owner] {
        h.update(id.get().to_be_bytes());
    }
    for n in [
        a.placement_epoch,
        a.owner_epoch,
        a.policy_epoch,
        a.acl_version,
        a.schema_version,
    ] {
        h.update(n.to_be_bytes());
    }
    h.finalize().into()
}

pub(super) fn seed(
    a: Authority,
    windows: &BTreeMap<Id, u64>,
    limits: Limits,
    physical: Digest,
) -> Digest {
    let mut h = Sha256::new()
        .chain_update(b"ahadb/seed/1\0")
        .chain_update(authority(a))
        .chain_update(physical);
    for n in [
        limits.max_members.get(),
        limits.max_entries.get(),
        limits.max_cancellations.get(),
    ] {
        h.update(n.to_be_bytes());
    }
    h.update(limits.max_batch_bytes.to_be_bytes());
    h.update(limits.max_retained_bytes.to_be_bytes());
    h.update((windows.len() as u64).to_be_bytes());
    for (id, window) in windows {
        h.update(id.get().to_be_bytes());
        h.update(window.to_be_bytes());
    }
    h.finalize().into()
}

pub(super) enum Action {
    Write(Vec<Key>, sql::Candidate),
    Events(Vec<EventWrite>, sql::Candidate),
    Cancel(Id, Request),
    Change(Control),
}

fn key(out: &mut Vec<u8>, k: Key) {
    out.extend(k.subject.get().to_be_bytes());
    out.extend(k.epoch.to_be_bytes());
    out.extend(k.request.get().to_be_bytes());
}

fn write(
    out: &mut Vec<u8>,
    c: &sql::Candidate,
    keys: &mut dyn Iterator<Item = (Key, Option<&[u8]>)>,
) {
    out.push(1);
    out.extend(c.base.cut.to_be_bytes());
    out.extend(c.base.root);
    out.push(c.members.len() as u8);
    for ((k, change), m) in keys.zip(&c.members) {
        key(out, k);
        out.extend(m.claim.task.to_be_bytes());
        out.extend(m.claim.expected.to_be_bytes());
        out.extend(m.claim.token.get().to_be_bytes());
        out.extend(m.reply.bytes());
        out.extend(m.offset.to_be_bytes());
        out.extend((m.delta.len() as u32).to_be_bytes());
        out.extend(&m.delta);
        if let Some(bytes) = change {
            out.extend((bytes.len() as u16).to_be_bytes());
            out.extend(bytes);
        }
    }
}

impl Action {
    pub(super) fn basis(&self, head: Head) -> Digest {
        // Cancellation only depends on current authority. A concurrent
        // update is resolved by find() against the latest terminal.
        let mut h = Sha256::new()
            .chain_update(b"ahadb/basis/1\0")
            .chain_update(authority(head.authority));
        if !matches!(self, Self::Cancel(..)) {
            h.update(head.cut.to_be_bytes());
            h.update(head.root);
        }
        h.finalize().into()
    }

    pub(super) fn encode(&self, seed: Digest, head: Head) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend(if matches!(self, Self::Events(..)) {
            EVENT_MAGIC
        } else {
            MAGIC
        });
        out.extend(seed);
        out.extend(self.basis(head));
        match self {
            Self::Write(keys, c) => write(&mut out, c, &mut keys.iter().map(|key| (*key, None))),
            Self::Events(items, c) => write(
                &mut out,
                c,
                &mut items
                    .iter()
                    .map(|w| (w.request().key, Some(w.change_bytes()))),
            ),
            Self::Cancel(subject, r) => {
                out.push(2);
                out.extend(subject.get().to_be_bytes());
                key(&mut out, r.key);
                out.extend(r.fingerprint);
            }
            Self::Change(Control::Revoke(id)) => {
                out.push(3);
                out.extend(id.get().to_be_bytes());
            }
            Self::Change(Control::Fence(owner)) => {
                out.push(4);
                out.extend(owner.get().to_be_bytes());
            }
            Self::Change(Control::Activate) => out.push(5),
            Self::Change(Control::Freeze(id)) => {
                out.push(6);
                out.extend(id.get().to_be_bytes());
            }
        }
        out
    }
}

struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        let (a, b) = self.0.split_at_checked(n).ok_or(Error::Invalid)?;
        self.0 = b;
        Ok(a)
    }

    fn fixed<const N: usize>(&mut self) -> Result<[u8; N]> {
        let mut buf = [0; N];
        buf.copy_from_slice(self.take(N)?);
        Ok(buf)
    }

    fn id(&mut self) -> Result<Id> {
        Id::new(u128::from_be_bytes(self.fixed()?)).ok_or(Error::Invalid)
    }

    fn key(&mut self) -> Result<Key> {
        Ok(Key {
            subject: self.id()?,
            epoch: u64::from_be_bytes(self.fixed()?),
            request: self.id()?,
        })
    }

    fn member(&mut self) -> Result<sql::Member> {
        let claim = sql::Claim {
            task: u16::from_be_bytes(self.fixed()?),
            expected: u32::from_be_bytes(self.fixed()?),
            token: self.id()?,
        };
        let reply = match self.fixed()? {
            [0] => sql::Reply::Miss(i64::from_be_bytes(self.fixed()?)),
            [1] => sql::Reply::Updated(Row {
                task: u16::from_be_bytes(self.fixed()?),
                version: u32::from_be_bytes(self.fixed()?),
                stamp: i64::from_be_bytes(self.fixed()?),
            }),
            _ => return Err(Error::Invalid),
        };
        let offset = u64::from_be_bytes(self.fixed()?);
        let len = u32::from_be_bytes(self.fixed()?) as usize;
        let delta = self.take(len)?.into();
        Ok(sql::Member {
            claim,
            reply,
            offset,
            delta,
        })
    }

    fn write(&mut self, attached: bool) -> Result<Action> {
        let base = sql::Head {
            cut: u64::from_be_bytes(self.fixed()?),
            root: self.fixed()?,
        };
        let n = u8::from_be_bytes(self.fixed()?) as usize;
        if !(1..=sql::MAX_MEMBERS).contains(&n) {
            return Err(Error::Invalid);
        }
        let mut members = Vec::with_capacity(n);
        let mut keys = Vec::new();
        let mut items = Vec::new();
        for _ in 0..n {
            let key = self.key()?;
            let m = self.member()?;
            if attached {
                let len = usize::from(u16::from_be_bytes(self.fixed()?));
                let change = self.take(len)?;
                let claim = Claim {
                    task: m.claim.task,
                    expected: m.claim.expected,
                    operation: m.claim.token,
                };
                items.push(EventWrite::from_change(key, claim, change)?);
            } else {
                keys.push(key);
            }
            members.push(m);
        }
        let candidate = sql::Candidate {
            base,
            members: members.into_boxed_slice(),
        };
        if attached {
            Ok(Action::Events(items, candidate))
        } else {
            Ok(Action::Write(keys, candidate))
        }
    }
}

pub(super) fn decode(bytes: &[u8], seed: Digest) -> Result<(Digest, Action)> {
    let mut r = Reader(bytes);
    let version = match &r.fixed::<8>()? {
        MAGIC => false,
        EVENT_MAGIC => true,
        _ => return Err(Error::Invalid),
    };
    if bytes.len() > raft::MAX_COMMAND || r.fixed::<32>()? != seed {
        return Err(Error::Invalid);
    }
    let basis = r.fixed()?;
    let action = match (version, r.fixed()?) {
        (_, [1]) => r.write(version)?,
        (false, [2]) => Action::Cancel(
            r.id()?,
            Request {
                key: r.key()?,
                fingerprint: r.fixed()?,
            },
        ),
        (false, [3]) => Action::Change(Control::Revoke(r.id()?)),
        (false, [4]) => Action::Change(Control::Fence(r.id()?)),
        (false, [5]) => Action::Change(Control::Activate),
        (false, [6]) => Action::Change(Control::Freeze(r.id()?)),
        _ => return Err(Error::Invalid),
    };
    if !r.0.is_empty() {
        return Err(Error::Invalid);
    }
    Ok((basis, action))
}
