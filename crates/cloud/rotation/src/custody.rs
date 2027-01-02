//! One atomic record for progress and both signed generations. A local
//! witness proves neither freshness of a request nor key ownership on a
//! different machine. Transferable proof is limited to the committed prefix.
use super::*;
use attestation::slot;
use raft::Ticket;
use sha2::{Digest as _, Sha256};

const MAGIC: &[u8; 8] = b"AHADBRT3";
const RECORD: usize = 40;
const FIRST: usize = RECORD + std::mem::size_of::<Seal>();
const SECOND: usize = FIRST + std::mem::size_of::<Signatures>();
const BODY: usize = SECOND + std::mem::size_of::<Signatures>();
pub type AttestedSeal = [u8; BODY + 32];
const ABSENT: Signature = [0; 64];
type Endorsements = [Option<(Proof, Signature)>; 3];
const EMPTY: Endorsements = [None; 3];

pub(super) enum Registry {
    Direct(Box<dyn Authority>),
    Signed(Box<Signed>),
}

pub(super) struct Signed {
    key: Attestor,
    context: Profile,
    records: Box<dyn Authority<AttestedSeal>>,
    prior: Option<AttestedSeal>,
    active: Endorsements,
    next: Endorsements,
    staged: Endorsements,
}

/// The verified proof for one offer, scoped to the fixed identity, group,
/// configuration and exact ticket. The owner must independently recheck
/// the sender session before both starting and installing the download.
pub struct Permit {
    binding: Digest,
    request: Ticket,
    certificate: Certificate,
    proofs: Endorsements,
}

impl Permit {
    pub fn votes(&self) -> Certificate {
        self.certificate
    }
}

impl Workspace {
    pub fn attested(root: PathBuf, key: Attestor) -> Self {
        Self {
            members: key.members(),
            provider: Provider::Attested(root, key),
            preparation: None,
            rejoin: true,
        }
    }

    pub fn attested_external(key: Attestor, authority: Box<dyn Authority<AttestedSeal>>) -> Self {
        Self {
            members: key.members(),
            provider: Provider::Managed(key, authority),
            preparation: None,
            rejoin: true,
        }
    }
}

impl Registry {
    pub(super) fn attach(
        provider: Provider,
        p: Profile,
        path: &Path,
        create: bool,
    ) -> Result<(Profile, Self)> {
        if let Provider::Attested(_, key) | Provider::Managed(key, _) = &provider
            && key.local() != p.local
        {
            return Err(Error::Invalid);
        }
        let (key, records) = match provider {
            Provider::Local(root) => {
                let a = Local::open(root, path, create)?;
                return Ok((p, Self::Direct(Box::new(a))));
            }
            Provider::External(a) => return Ok((p, Self::Direct(a))),
            Provider::Attested(root, key) => {
                let a = AttestedLocal::open(root, path, create)?;
                (key, Box::new(a) as Box<dyn Authority<AttestedSeal>>)
            }
            Provider::Managed(key, a) => (key, a),
        };
        let context = p.scoped(key.binding());
        let signed = Signed {
            key,
            context,
            records,
            prior: None,
            active: EMPTY,
            next: EMPTY,
            staged: EMPTY,
        };
        Ok((context, Self::Signed(Box::new(signed))))
    }

    fn signed(&self) -> Result<&Signed> {
        match self {
            Self::Signed(s) => Ok(s),
            Self::Direct(_) => Err(Error::Invalid),
        }
    }

    fn signed_mut(&mut self) -> Result<&mut Signed> {
        match self {
            Self::Signed(s) => Ok(s),
            Self::Direct(_) => Err(Error::Invalid),
        }
    }

    /// Reachable only after Node::stage, or verified adoption of the
    /// exact selected image. Never issue a signature for network input.
    pub(super) fn endorse(&mut self, proof: Proof) -> Result<()> {
        if let Self::Signed(s) = self {
            let sig = s.key.issue(s.context, proof)?;
            s.remember(proof, sig);
        }
        Ok(())
    }

    pub(super) fn adopted(&mut self, votes: Certificate, p: Profile) -> Result<()> {
        let local = votes.proofs()[slot(p.local)].ok_or(Error::Invalid)?;
        self.endorse(local)
    }
}

impl Authority for Registry {
    fn load(&mut self) -> Result<Option<Seal>> {
        match self {
            Self::Direct(a) => a.load(),
            Self::Signed(s) => s.open(),
        }
    }

    fn compare_exchange(&mut self, prior: Option<&Seal>, next: &Seal) -> Result<()> {
        match self {
            Self::Direct(a) => a.compare_exchange(prior, next),
            Self::Signed(s) => s.publish(prior, next),
        }
    }
}

fn raw(bytes: &AttestedSeal) -> &Seal {
    bytes[RECORD..FIRST].try_into().unwrap()
}

fn signatures(set: Endorsements) -> Signatures {
    set.map(|x| x.map_or(ABSENT, |(_, s)| s))
}

impl Signed {
    fn validate(&self, certificate: Option<Certificate>, bytes: &[u8]) -> Result<Endorsements> {
        let proofs = certificate.map_or([None; 3], |c| c.proofs());
        let mut set = EMPTY;
        for (at, signature) in bytes.as_chunks::<64>().0.iter().enumerate() {
            if let Some(proof) = proofs[at] {
                self.key.verify(self.context, proof, *signature)?;
                set[at] = Some((proof, *signature));
            } else if *signature != ABSENT {
                return Err(Error::Invalid);
            }
        }
        Ok(set)
    }

    fn open(&mut self) -> Result<Option<Seal>> {
        let Some(bytes) = self.records.load()? else {
            return Ok(None);
        };
        if &bytes[..8] != MAGIC
            || bytes[8..RECORD] != self.key.binding()
            || bytes[BODY..] != Sha256::digest(&bytes[..BODY])[..]
        {
            return Err(Error::Invalid);
        }
        let record = Record::decode(self.context, raw(&bytes))?;
        let active = self.validate(record.active, &bytes[FIRST..SECOND])?;
        let next = self.validate(record.next, &bytes[SECOND..BODY])?;
        self.prior = Some(bytes);
        self.active = active;
        self.next = next;
        Ok(Some(*raw(&bytes)))
    }

    fn remember(&mut self, proof: Proof, signature: Signature) {
        self.staged[slot(proof.statement().identity)] = Some((proof, signature));
    }

    fn find(&self, proof: Proof) -> Result<Signature> {
        let at = slot(proof.statement().identity);
        [self.active[at], self.next[at], self.staged[at]]
            .into_iter()
            .flatten()
            .find(|(known, _)| *known == proof)
            .map(|(_, sig)| sig)
            .ok_or(Error::Invalid)
    }

    fn collect(&self, certificate: Option<Certificate>) -> Result<Endorsements> {
        let mut set = EMPTY;
        if let Some(c) = certificate {
            for proof in c.proofs().into_iter().flatten() {
                let at = slot(proof.statement().identity);
                set[at] = Some((proof, self.find(proof)?));
            }
        }
        Ok(set)
    }

    fn publish(&mut self, previous: Option<&Seal>, record: &Seal) -> Result<()> {
        if self.prior.as_ref().map(raw) != previous {
            return Err(Error::Invalid);
        }
        let data = Record::decode(self.context, record)?;
        let current = self.collect(data.active)?;
        let next = self.collect(data.next)?;
        let mut body = [0; BODY + 32];
        body[..8].copy_from_slice(MAGIC);
        body[8..RECORD].copy_from_slice(&self.key.binding());
        body[RECORD..FIRST].copy_from_slice(record);
        body[FIRST..SECOND].copy_from_slice(signatures(current).as_flattened());
        body[SECOND..BODY].copy_from_slice(signatures(next).as_flattened());
        let digest = Sha256::digest(&body[..BODY]);
        body[BODY..].copy_from_slice(&digest);
        self.records.compare_exchange(self.prior.as_ref(), &body)?;
        self.prior = Some(body);
        self.active = current;
        self.next = next;
        Ok(())
    }
}

impl Rotation {
    /// Required peer handshake commitment for an explicitly signed group.
    pub fn attestation(&self) -> Option<Digest> {
        match &self.authority {
            Registry::Direct(_) => None,
            Registry::Signed(s) => Some(s.key.binding()),
        }
    }

    /// Read only a pre-existing local attestation, never sign the argument.
    pub fn endorsement(&self, proof: Proof) -> Result<Signature> {
        if proof.statement().identity != self.local() {
            return Err(Error::Invalid);
        }
        self.authority.signed()?.find(proof)
    }

    /// The sender of this direct vote is independently bound by the channel.
    pub fn receive_attested(&mut self, proof: Proof, signature: Signature) -> Result<()> {
        let registry = self.authority.signed_mut()?;
        registry.key.verify(self.profile, proof, signature)?;
        if self.record.accept(self.profile, &mut self.proofs, proof)? {
            registry.remember(proof, signature);
        }
        Ok(())
    }

    /// Distinct from direct-mode polling. A v3 owner cannot accidentally
    /// send unsigned votes when using a legacy dispatcher.
    pub fn poll_attested(
        &mut self,
        node: &mut Node,
        tick: bool,
    ) -> Result<[Option<(Proof, Signature)>; 2]> {
        if self.attestation().is_none() {
            return Err(Error::Invalid);
        }
        let mut out = [None; 2];
        for (slot, update) in out.iter_mut().zip(self.poll_local(node, tick)?) {
            if let Some(proof) = update {
                *slot = Some((proof, self.endorsement(proof)?));
            }
        }
        Ok(out)
    }

    /// Export only the signatures for the exact durable sender image.
    pub fn offer_signatures(&self, ticket: Ticket) -> Result<Signatures> {
        let s = self.authority.signed()?;
        if !self
            .current()
            .is_some_and(|c| c.covers(self.local(), ticket.target, ticket))
        {
            return Err(Error::Invalid);
        }
        Ok(signatures(s.active))
    }

    /// The selected generation and progress must match the independent
    /// witness. Recheck every required signature before disk export, even
    /// if this leader has already committed in its current term.
    pub fn open_attested_snapshot(
        &self,
        node: &mut Node,
        request: raft::Request,
    ) -> Result<(raft::Sender, Signatures)> {
        self.within_budget()?;
        let s = self.authority.signed()?;
        let votes = self.current().ok_or(Error::Invalid)?;
        if node.status()?.progress != self.record.tip {
            return Err(Error::Invalid);
        }
        let signatures = signatures(s.active);
        let verify = |local, cert: &Certificate| {
            local == self.local() && s.validate(Some(*cert), signatures.as_flattened()).is_ok()
        };
        node.open_attested_snapshot(request, &votes, &verify)
            .map(|sender| (sender, signatures))
            .map_err(Error::from)
    }

    pub fn verify_offer(
        &self,
        source: Identity,
        ticket: Ticket,
        signatures: Signatures,
    ) -> Result<Permit> {
        let s = self.authority.signed()?;
        let mut proofs = EMPTY;
        let mut votes = Vec::with_capacity(3);
        for (at, signature) in signatures.into_iter().enumerate() {
            if signature == ABSENT {
                continue;
            }
            let identity = self.profile.members[at];
            let proof = Proof::authenticated(
                identity,
                raft::Statement {
                    identity,
                    group: ticket.group,
                    index: ticket.index,
                    term: ticket.cut_term,
                    digest: ticket.digest,
                    state: ticket.state,
                },
            )?;
            s.key.verify(self.profile, proof, signature)?;
            votes.push(proof);
            proofs[at] = Some((proof, signature));
        }
        let certificate = Certificate::new(self.profile.members, &votes)?;
        if !certificate.covers(source, self.local(), ticket) {
            return Err(Error::Invalid);
        }
        Ok(Permit {
            binding: self.profile.binding(),
            request: ticket,
            certificate,
            proofs,
        })
    }

    pub(super) fn allow(&self, ticket: Ticket, votes: Certificate, permit: &Permit) -> Result<()> {
        if self.profile.binding() != permit.binding
            || permit.request != ticket
            || permit.certificate != votes
        {
            return Err(Error::Invalid);
        }
        Ok(())
    }

    pub fn install_attested(
        &mut self,
        node: &mut Node,
        data: raft::Downloaded,
        permit: Permit,
    ) -> Result<Option<raft::Receipt>> {
        self.allow(data.ticket(), data.votes(), &permit)?;
        if !self.accepts(node, data.ticket())? {
            return Ok(None);
        }
        self.authority
            .signed_mut()
            .map(|s| s.staged = permit.proofs)
            .and_then(|()| self.replace(node, data))
    }

    pub fn confirm_attested(
        &self,
        node: &mut Node,
        source: Identity,
        ticket: Ticket,
        permit: &Permit,
    ) -> Result<Option<raft::Receipt>> {
        self.allow(ticket, permit.certificate, permit)?;
        self.confirm_installed(node, source, ticket, &permit.certificate)
    }
}
