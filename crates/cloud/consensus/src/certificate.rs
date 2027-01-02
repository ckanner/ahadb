//! Certificates bind the independently configured three-member roster to
//! at least two authenticated same-cut statements. Reception of an ordinary
//! Raft packet or a snapshot manifest alone cannot create a certificate.
use crate::*;
use ahadb_checkpoint::Anchor;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Certificate {
    members: [Identity; 3],
    group: Group,
    cut: Anchor,
    signed: [Option<Proof>; 3],
}

impl Certificate {
    /// Receiver-provided trusted roster, ordered by fixed node id. Including
    /// the non-signing member prevents an offline node from silently changing
    /// its allocated volume when it later returns.
    pub fn new(members: [Identity; 3], proofs: &[Proof]) -> Result<Self> {
        if !(2..=3).contains(&proofs.len()) {
            return Err(Error::Invalid);
        }
        let claim = proofs[0].statement();
        for (i, member) in members.iter().enumerate() {
            if member.node.get() != i as u128 + 1 || member.deployment != claim.identity.deployment
            {
                return Err(Error::Identity);
            }
        }
        let mut signed = [None; 3];
        for proof in proofs {
            let s = proof.statement();
            let slot = s.identity.node.get() as usize - 1;
            if members[slot] != s.identity || signed[slot].is_some() {
                return Err(Error::Identity);
            }
            let expected = Statement {
                identity: s.identity,
                ..claim
            };
            if s != expected {
                return Err(Error::Inconsistent);
            }
            signed[slot] = Some(*proof);
        }
        Ok(Self {
            members,
            group: claim.group,
            cut: Anchor {
                index: claim.index,
                term: claim.term,
                digest: claim.digest,
                state: claim.state,
                voters: members.map(|i| i.volume_incarnation),
            },
            signed,
        })
    }

    pub fn unanimous(proofs: &[Proof; 3]) -> Result<Self> {
        let mut members = proofs.map(|p| p.statement().identity);
        members.sort_by_key(|v| v.node);
        Self::new(members, proofs)
    }

    /// Already authenticated signers, in the fixed voter order.
    pub fn proofs(&self) -> [Option<Proof>; 3] {
        self.signed
    }

    pub fn members(&self) -> [Identity; 3] {
        self.members
    }

    pub fn group(&self) -> Group {
        self.group
    }

    pub fn index(&self) -> u64 {
        self.cut.index
    }

    pub fn anchor(&self) -> Anchor {
        self.cut
    }

    pub(super) fn check(&self, node: Identity, group: Group) -> Result<Anchor> {
        if !self.members.contains(&node) || group != self.group {
            return Err(Error::Identity);
        }
        Ok(self.cut)
    }

    pub(super) fn signer(&self, node: Identity, group: Group) -> Result<(Anchor, Proof)> {
        let cut = self.check(node, group)?;
        self.signed[node.node.get() as usize - 1]
            .map(|proof| (cut, proof))
            .ok_or(Error::Identity)
    }
}
