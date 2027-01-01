//! Envelopes on this interface originate from authenticated, non-Byzantine
//! members. The transport must apply the wire cap before protobuf decoding.
use crate::*;
use protobuf::Message as _;
use raft::eraftpb::{EntryType, MessageType::*};

pub(super) fn host(identity: Identity, count: usize) -> Result<()> {
    if !matches!(identity.node.get(), 1..=3) {
        return Err(Error::Identity);
    }
    if !(1..=GROUP_LIMIT).contains(&count) {
        return Err(Error::Limit);
    }
    Ok(())
}

pub(super) fn entry(e: &Entry, floor: u64) -> Result<()> {
    if e.entry_type != EntryType::EntryNormal
        || !e.context.is_empty()
        || e.get_unknown_fields().iter().next().is_some()
    {
        return Err(Error::Invalid);
    }
    if e.data.len() > MAX_COMMAND
        || e.index == u64::MAX
        || e.index > floor.saturating_add(MAX_SLOTS)
    {
        return Err(Error::Limit);
    }
    Ok(())
}

/// Verify a bounded packet using an independently authenticated source.
pub fn envelope(identity: Identity, group: Group, from: u64, packet: &Packet) -> Result<()> {
    let m = &packet.message;
    let me = identity.node.get() as u64;
    if packet.deployment != identity.deployment
        || packet.group != group
        || !matches!(from, 1..=3)
        || m.from != from
        || from == me
        || m.to != me
    {
        return Err(Error::Identity);
    }
    if !matches!(
        m.msg_type,
        MsgAppend
            | MsgAppendResponse
            | MsgHeartbeat
            | MsgHeartbeatResponse
            | MsgRequestVote
            | MsgRequestVoteResponse
            | MsgRequestPreVote
            | MsgRequestPreVoteResponse
    ) || m.has_snapshot()
        || m.get_unknown_fields().iter().next().is_some()
        || m.request_snapshot != 0
    {
        return Err(Error::Invalid);
    }
    if m.entries.len() > MAX_SLOTS as usize || m.context.len() > MAX_WIRE_BYTES {
        return Err(Error::Limit);
    }
    if !m.entries.is_empty() && m.msg_type != MsgAppend {
        return Err(Error::Invalid);
    }
    let mut next = m.index;
    for e in &m.entries {
        entry(e, m.index)?;
        if next.checked_add(1) != Some(e.index) || e.term == 0 || e.term > m.term {
            return Err(Error::Invalid);
        }
        next = e.index;
    }
    if m.compute_size() as usize > MAX_WIRE_BYTES {
        return Err(Error::Limit);
    }
    Ok(())
}
