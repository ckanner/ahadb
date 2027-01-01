//! Strict v2 CatchUp payloads. Deployment, volumes, sender, group and
//! baseline are supplied by the authenticated lane, never a forwarded body.
//! Fixed-width integers are big endian. No inbound length triggers allocation.
use super::*;
use ahadb_consensus::{
    CHUNK_BYTES, Fragment, Id, MAX_SLOTS, MAX_SNAPSHOT_BYTES, Progress, Proof, Receipt, Statement,
    Ticket,
};

const PROOF: u8 = 1;
const OFFER: u8 = 2;
const PULL: u8 = 3;
const CHUNK: u8 = 4;
const ACK: u8 = 5;

pub(super) enum Outbound<'a> {
    Proof(Proof),
    Offer(Ticket),
    Pull(Ticket, u32),
    Chunk(Fragment<'a>),
    Receipt(Receipt),
}

fn write_ticket(output: &mut Vec<u8>, t: Ticket) {
    output.extend_from_slice(&t.boot.get().to_be_bytes());
    for value in [t.sequence, t.term, t.index, t.cut_term] {
        output.extend_from_slice(&value.to_be_bytes());
    }
    output.extend_from_slice(&t.digest);
    output.extend_from_slice(&t.state);
    output.extend_from_slice(&t.length.to_be_bytes());
}

fn extent(t: Ticket, offset: u32) -> Result<usize> {
    if offset >= t.length || !(offset as usize).is_multiple_of(CHUNK_BYTES) {
        return Err(Error::Protocol);
    }
    Ok(((t.length - offset) as usize).min(CHUNK_BYTES))
}

impl Outbound<'_> {
    pub(super) fn encode(self, session: PeerSession) -> Result<(Group, Vec<u8>)> {
        let mut bytes = Vec::new();
        let (kind, t, returning) = match self {
            Self::Proof(p) => {
                let s = p.statement();
                if s.identity != session.local {
                    return Err(Error::Identity);
                }
                bytes.push(PROOF);
                bytes.extend_from_slice(&s.index.to_be_bytes());
                bytes.extend_from_slice(&s.term.to_be_bytes());
                bytes.extend_from_slice(&s.digest);
                bytes.extend_from_slice(&s.state);
                return Ok((s.group, bytes));
            }
            Self::Offer(t) => (OFFER, t, false),
            Self::Pull(t, _) => (PULL, t, true),
            Self::Chunk(f) => (CHUNK, f.ticket, false),
            Self::Receipt(r) => (ACK, r.statement().0, true),
        };
        let endpoints = if returning {
            (t.target, t.leader)
        } else {
            (t.leader, t.target)
        };
        if endpoints != (session.local, session.source) {
            return Err(Error::Identity);
        }
        bytes.push(kind);
        write_ticket(&mut bytes, t);
        match self {
            Self::Pull(_, offset) => {
                extent(t, offset)?;
                bytes.extend_from_slice(&offset.to_be_bytes());
            }
            Self::Chunk(f) => {
                bytes.extend_from_slice(&f.offset.to_be_bytes());
                bytes.extend_from_slice(&f.checksum);
                bytes.extend_from_slice(f.bytes);
            }
            Self::Receipt(r) => {
                let p = r.statement().1;
                for n in [p.term, p.vote, p.commit, p.last_index, p.last_term] {
                    bytes.extend_from_slice(&n.to_be_bytes());
                }
                bytes.extend_from_slice(&p.digest);
            }
            _ => (),
        }
        Ok((t.group, bytes))
    }
}

fn take<const N: usize>(input: &mut &[u8]) -> Result<[u8; N]> {
    let (bytes, tail) = input.split_first_chunk().ok_or(Error::Protocol)?;
    *input = tail;
    Ok(*bytes)
}

fn integer(input: &mut &[u8]) -> Result<u64> {
    Ok(u64::from_be_bytes(take(input)?))
}

fn read_ticket(
    input: &mut &[u8],
    leader: Identity,
    target: Identity,
    group: Group,
) -> Result<Ticket> {
    let t = Ticket {
        leader,
        target,
        group,
        boot: Id::new(u128::from_be_bytes(take(input)?)).ok_or(Error::Protocol)?,
        sequence: integer(input)?,
        term: integer(input)?,
        index: integer(input)?,
        cut_term: integer(input)?,
        digest: take(input)?,
        state: take(input)?,
        length: u32::from_be_bytes(take(input)?),
    };
    if t.sequence == 0
        || !(1..u64::MAX - MAX_SLOTS).contains(&t.index)
        || t.cut_term == 0
        || t.term < t.cut_term
        || t.length as usize > MAX_SNAPSHOT_BYTES
    {
        return Err(Error::Protocol);
    }
    Ok(t)
}

pub(super) fn decode(session: PeerSession, binding: Binding, mut bytes: &[u8]) -> Result<Transfer> {
    let [kind] = take(&mut bytes)?;
    let (source, local, group) = (session.source, session.local, binding.group);
    let item = match kind {
        PROOF => {
            let s = Statement {
                identity: source,
                group,
                index: integer(&mut bytes)?,
                term: integer(&mut bytes)?,
                digest: take(&mut bytes)?,
                state: take(&mut bytes)?,
            };
            Transfer::Proof(Proof::authenticated(source, s).map_err(|_| Error::Protocol)?)
        }
        OFFER => Transfer::Offer(read_ticket(&mut bytes, source, local, group)?),
        PULL => {
            let ticket = read_ticket(&mut bytes, local, source, group)?;
            let offset = u32::from_be_bytes(take(&mut bytes)?);
            extent(ticket, offset)?;
            Transfer::Pull { ticket, offset }
        }
        CHUNK => {
            let ticket = read_ticket(&mut bytes, source, local, group)?;
            let offset = u32::from_be_bytes(take(&mut bytes)?);
            let checksum = take(&mut bytes)?;
            if extent(ticket, offset)? != bytes.len() {
                return Err(Error::Protocol);
            }
            // The installer verifies this checksum, each offset and the
            // whole image against the independently supplied certificate.
            return Ok(Transfer::Chunk(Chunk {
                ticket,
                offset,
                checksum,
                bytes: bytes.to_vec(),
            }));
        }
        ACK => {
            let t = read_ticket(&mut bytes, local, source, group)?;
            let p = Progress {
                term: integer(&mut bytes)?,
                vote: integer(&mut bytes)?,
                commit: integer(&mut bytes)?,
                last_index: integer(&mut bytes)?,
                last_term: integer(&mut bytes)?,
                digest: take(&mut bytes)?,
            };
            Transfer::Receipt(Receipt::authenticated(source, t, p).map_err(|_| Error::Protocol)?)
        }
        _ => return Err(Error::Protocol),
    };
    if !bytes.is_empty() {
        return Err(Error::Protocol);
    }
    Ok(item)
}
