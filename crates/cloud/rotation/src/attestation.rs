//! A separate offline checkpoint identity for a fixed installation.
//! The signing primitive is private. Only the storage owner can route a
//! locally materialized, committed cut into it.
use super::*;
use aws_lc_rs::signature::{ED25519, Ed25519KeyPair, KeyPair, UnparsedPublicKey};
use sha2::{Digest as _, Sha256};

pub type Signature = [u8; 64];
pub type Signatures = [Signature; 3];

/// Provision all three keys out of band. The allocator is responsible for
/// identity registration, key ownership, revocation and a monotone revision.
/// Never derive authorization from fields read from the log or transport.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Enrollment {
    pub revision: Id,
    pub bundle: Digest,
    pub members: [Identity; 3],
    pub public_keys: [[u8; 32]; 3],
}

struct Key {
    enrollment: Enrollment,
    binding: Digest,
    local: Identity,
    private: Ed25519KeyPair,
}

/// Clones use the same in-process key for distinct provisioned groups.
/// No private key bytes, raw signing interface or Debug representation.
#[derive(Clone)]
pub struct Attestor {
    key: Arc<Key>,
    pub(super) submit: Sign,
}

// Keep provider failures distinct from a malformed proof. The only
// constructor binds this operation to the native Ed25519 implementation.
type Sign =
    fn(
        &Ed25519KeyPair,
        &[u8],
    ) -> std::result::Result<aws_lc_rs::signature::Signature, aws_lc_rs::error::Unspecified>;

impl Enrollment {
    /// Canonical commitment for the trusted issuer. The verifier must get
    /// an independently approved value, even on first creation.
    pub fn digest(&self) -> Result<Digest> {
        let deployment = self.members[0].deployment;
        let mut h = Sha256::new();
        h.update(b"ahadb/snapshot/keys/3\0");
        h.update(self.revision.get().to_be_bytes());
        h.update(self.bundle);
        h.update(deployment.get().to_be_bytes());
        for (at, member) in self.members.iter().enumerate() {
            let key = self.public_keys[at];
            if member.node.get() != at as u128 + 1
                || member.deployment != deployment
                || key == [0; 32]
                || self.public_keys[..at].contains(&key)
            {
                return Err(Error::Invalid);
            }
            h.update(member.node.get().to_be_bytes());
            h.update(member.volume_incarnation.get().to_be_bytes());
            h.update(key);
        }
        Ok(h.finalize().into())
    }

    pub fn unlock(self, approved: Digest, local: Identity, pkcs8: &[u8]) -> Result<Attestor> {
        if self.digest()? != approved || !self.members.contains(&local) {
            return Err(Error::Invalid);
        }
        let private = Ed25519KeyPair::from_pkcs8(pkcs8).map_err(Error::Key)?;
        if private.public_key().as_ref() != self.public_keys[slot(local)] {
            return Err(Error::Invalid);
        }
        Ok(Attestor {
            submit: Ed25519KeyPair::try_sign,
            key: Arc::new(Key {
                enrollment: self,
                binding: approved,
                local,
                private,
            }),
        })
    }
}

pub(super) fn slot(voter: Identity) -> usize {
    voter.node.get() as usize - 1
}

impl Attestor {
    pub fn binding(&self) -> Digest {
        self.key.binding
    }

    pub(super) fn members(&self) -> [Identity; 3] {
        self.key.enrollment.members
    }

    pub(super) fn local(&self) -> Identity {
        self.key.local
    }

    // This is a prefix statement, not a leadership vote, a receipt, or
    // authorization to install. Boot and channel epochs expire independently.
    fn statement(&self, p: Profile, proof: Proof) -> Result<Vec<u8>> {
        let s = proof.statement();
        if p.members != self.members()
            || p.local != self.local()
            || !p.members.contains(&s.identity)
            || p.group != s.group
            || !(s.index - 1).is_multiple_of(WINDOW)
        {
            return Err(Error::Invalid);
        }
        let mut out = b"ahadb/snapshot/vote/3\0".to_vec();
        out.extend_from_slice(&self.binding());
        for id in [p.group.group, p.group.group_incarnation, s.identity.node] {
            out.extend_from_slice(&id.get().to_be_bytes());
        }
        out.extend_from_slice(&p.seed);
        out.extend_from_slice(&s.index.to_be_bytes());
        out.extend_from_slice(&s.term.to_be_bytes());
        out.extend_from_slice(&s.digest);
        out.extend_from_slice(&s.state);
        Ok(out)
    }

    pub(super) fn issue(&self, p: Profile, proof: Proof) -> Result<Signature> {
        if proof.statement().identity != self.local() {
            return Err(Error::Invalid);
        }
        let bytes = self.statement(p, proof)?;
        let signature = (self.submit)(&self.key.private, &bytes).map_err(Error::Signature)?;
        Ok(signature
            .as_ref()
            .try_into()
            .expect("Ed25519 signature width"))
    }

    pub(super) fn verify(&self, p: Profile, proof: Proof, signature: Signature) -> Result<()> {
        let bytes = self.statement(p, proof)?;
        let key = self.key.enrollment.public_keys[slot(proof.statement().identity)];
        UnparsedPublicKey::new(&ED25519, key)
            .verify(&bytes, &signature)
            .map_err(Error::Signature)
    }
}
