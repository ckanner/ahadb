//! Fixed size, canonical, big-endian external restart record. The checksum
//! detects corruption. Authentication and rollback exclusion come from the
//! independently managed authority, not from bytes on the data volume.
use super::*;
use sha2::{Digest as _, Sha256};

const MAGIC: &[u8; 8] = b"AHADBRT1";
const BODY: usize = 282;
pub type Seal = [u8; BODY + 32];

#[derive(Clone, Copy)]
pub(super) struct Profile {
    pub members: [Identity; 3],
    pub local: Identity,
    pub group: Group,
    binding: Digest,
    pub seed: Digest,
}

impl Profile {
    pub fn scoped(mut self, approved: Digest) -> Self {
        let mut h = Sha256::new();
        h.update(b"ahadb/rotation/profile/3\0");
        h.update(approved);
        h.update(self.binding);
        self.binding = h.finalize().into();
        self
    }

    pub fn binding(self) -> Digest {
        self.binding
    }

    pub fn new(
        members: [Identity; 3],
        local: Identity,
        group: Group,
        seed: Digest,
    ) -> Result<Self> {
        let mut h = Sha256::new();
        h.update(b"ahadb/rotation/profile/1\0");
        for (i, member) in members.iter().enumerate() {
            if member.node.get() != i as u128 + 1 || member.deployment != local.deployment {
                return Err(Error::Invalid);
            }
            h.update(member.volume_incarnation.get().to_be_bytes());
        }
        if !members.contains(&local) {
            return Err(Error::Invalid);
        }
        for id in [
            local.deployment,
            local.node,
            group.group,
            group.group_incarnation,
        ] {
            h.update(id.get().to_be_bytes());
        }
        h.update(seed);
        h.update(WINDOW.to_be_bytes());
        Ok(Self {
            members,
            local,
            group,
            binding: h.finalize().into(),
            seed,
        })
    }

    fn certificate(self, bytes: &[u8], incoming: bool) -> Result<Option<Certificate>> {
        if bytes == [0; 81] {
            return Ok(None);
        }
        let mask = bytes[0];
        let local = 1 << (self.local.node.get() - 1);
        if incoming {
            if mask != (0x80 | (7 ^ local)) {
                return Err(Error::Invalid);
            }
        } else if mask > 7 || mask & local == 0 {
            return Err(Error::Invalid);
        }
        let mut proofs = Vec::with_capacity(3);
        for (position, identity) in self.members.into_iter().enumerate() {
            if mask & (1 << position) != 0 {
                proofs.push(Proof::authenticated(
                    identity,
                    raft::Statement {
                        identity,
                        group: self.group,
                        index: number(&bytes[1..9]),
                        term: number(&bytes[9..17]),
                        digest: bytes[17..49].try_into().unwrap(),
                        state: bytes[49..81].try_into().unwrap(),
                    },
                )?);
            }
        }
        let votes = Certificate::new(self.members, &proofs)?;
        if !(votes.index() - 1).is_multiple_of(WINDOW) {
            return Err(Error::Invalid);
        }
        Ok(Some(votes))
    }
}

fn number(bytes: &[u8]) -> u64 {
    u64::from_be_bytes(bytes.try_into().expect("u64 field"))
}

fn write_certificate(buf: &mut [u8], votes: Option<Certificate>) {
    if let Some(votes) = votes {
        for (i, p) in votes.proofs().iter().enumerate() {
            buf[0] |= u8::from(p.is_some()) << i;
        }
        buf[1..].copy_from_slice(&votes.anchor().encode()[..80]);
    }
}

#[derive(Clone, Copy, Default, Debug, Eq, PartialEq)]
pub(super) struct Record {
    pub revision: u64,
    pub tip: Progress,
    pub active: Option<Certificate>,
    pub next: Option<Certificate>,
}

impl Record {
    // Every accepted proof reserved MAX_SLOTS of index space above it.
    pub fn target(self) -> u64 {
        self.active.map_or(1, |c| c.index() + WINDOW)
    }

    // Ignore votes for a different window and retain only one vote per
    // remote identity. Return true only when this is the current target.
    pub fn accept(
        &self,
        p: Profile,
        proofs: &mut [Option<Proof>; 3],
        proof: Proof,
    ) -> Result<bool> {
        let s = proof.statement();
        if s.group != p.group || s.identity == p.local || !p.members.contains(&s.identity) {
            return Err(Error::Invalid);
        }
        if s.index != self.target() {
            return Ok(false);
        }
        if let Some(pending) = self.next {
            let cut = pending.anchor();
            if (s.term, s.digest, s.state) != (cut.term, cut.digest, cut.state) {
                return Err(Error::Invalid);
            }
        }
        let at = attestation::slot(s.identity);
        if proofs[at].is_some_and(|old| old != proof) {
            return Err(Error::Invalid);
        }
        proofs[at] = Some(proof);
        Ok(true)
    }

    pub fn encode(self, p: Profile) -> Seal {
        let mut out = [0; BODY + 32];
        out[..8].copy_from_slice(MAGIC);
        out[8..40].copy_from_slice(&p.binding);
        let t = self.tip;
        for (slot, n) in out[40..88].as_chunks_mut::<8>().0.iter_mut().zip([
            self.revision,
            t.term,
            t.vote,
            t.commit,
            t.last_index,
            t.last_term,
        ]) {
            slot.copy_from_slice(&n.to_be_bytes());
        }
        out[88..120].copy_from_slice(&t.digest);
        write_certificate(&mut out[120..201], self.active);
        write_certificate(&mut out[201..BODY], self.next);
        if self.incoming(p).is_some() {
            out[201] |= 0x80;
        }
        let digest = Sha256::digest(&out[..BODY]);
        out[BODY..].copy_from_slice(&digest);
        out
    }

    pub fn decode(p: Profile, raw: &Seal) -> Result<Self> {
        if &raw[..8] != MAGIC
            || raw[8..40] != p.binding
            || raw[BODY..] != Sha256::digest(&raw[..BODY])[..]
        {
            return Err(Error::Invalid);
        }
        let out = Self {
            revision: number(&raw[40..48]),
            tip: Progress {
                term: number(&raw[48..56]),
                vote: number(&raw[56..64]),
                commit: number(&raw[64..72]),
                last_index: number(&raw[72..80]),
                last_term: number(&raw[80..88]),
                digest: raw[88..120].try_into().unwrap(),
            },
            active: p.certificate(&raw[120..201], false)?,
            next: p.certificate(&raw[201..BODY], raw[201] & 0x80 != 0)?,
        };
        if let Some(next) = out.incoming(p) {
            raft::Rejoin::new(p.local, p.group, out.tip, out.active.as_ref(), next)?;
            return Ok(out);
        }
        if let Some(next) = out.next
            && next.index() != out.target()
        {
            return Err(Error::Invalid);
        }
        if out
            .next
            .or(out.active)
            .is_some_and(|c| c.index() > out.tip.commit)
        {
            return Err(Error::Invalid);
        }
        Ok(out)
    }

    pub fn complete(self, votes: Certificate) -> Self {
        Self {
            active: Some(votes),
            next: None,
            ..self
        }
    }

    pub fn publish(
        &mut self,
        p: Profile,
        authority: &mut dyn Authority,
        mut next: Self,
    ) -> Result<()> {
        next.revision = self.revision.checked_add(1).ok_or(Error::Invalid)?;
        authority.compare_exchange(Some(&self.encode(p)), &next.encode(p))?;
        *self = next;
        Ok(())
    }
}
