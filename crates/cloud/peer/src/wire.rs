//! The mTLS session supplies deployment, voter and group incarnation. A
//! second binding to the installed physical baseline is mandatory per packet.
use super::*;
use ahadb_consensus::{MAX_WIRE_BYTES, Message, verify_packet};
use ahadb_transaction::Packet;
use protobuf::Message as _;
use raft_proto::eraftpb::MessageType::*;

const MAGIC: &[u8; 8] = b"AHADBP01";

pub(super) fn group(g: Group) -> streams::Group {
    streams::Group {
        group: g.group,
        group_incarnation: g.group_incarnation,
    }
}

fn lane(m: &Message) -> Result<Lane> {
    match m.msg_type {
        MsgAppend | MsgAppendResponse => Ok(Lane::Replication),
        MsgHeartbeat
        | MsgHeartbeatResponse
        | MsgRequestVote
        | MsgRequestVoteResponse
        | MsgRequestPreVote
        | MsgRequestPreVoteResponse => Ok(Lane::Control),
        _ => Err(Error::Protocol),
    }
}

impl Route {
    pub(super) fn slot(&self, g: streams::Group) -> Result<usize> {
        self.bindings
            .iter()
            .position(|b| group(b.group) == g)
            .ok_or(Error::Identity)
    }

    pub(super) fn send(&self, envelope: &Envelope) -> Result<()> {
        let p = &envelope.packet;
        let m = &p.message;
        let g = group(p.group);
        if p.deployment != self.identity.deployment
            || u128::from(m.from) != self.identity.node.get()
            || self.bindings[self.slot(g)?].seed != envelope.seed
        {
            return Err(Error::Identity);
        }
        let lane = lane(m)?;
        self.channel(lane)
            .and_then(|c| c.enqueue(lane, g, &envelope.seed, m))
    }
}

impl Channel {
    fn enqueue(&self, lane: Lane, g: streams::Group, seed: &Digest, m: &Message) -> Result<()> {
        let size = m.compute_size() as usize;
        let total = MAGIC.len() + seed.len() + size;
        if size > MAX_WIRE_BYTES || total > lane.max_payload() {
            return Err(streams::Error::Size.into());
        }
        // Encoding must never bridge a disconnect and send on a new lane.
        let generation = self.generation().ok_or(streams::Error::Closed)?;
        let mut out = Vec::with_capacity(total);
        out.extend_from_slice(MAGIC);
        out.extend_from_slice(seed);
        m.write_to_vec(&mut out)
            .expect("bounded Raft message into Vec");
        self.send(generation, g, &out)
    }
}

impl Route {
    pub(super) fn decode(
        &self,
        source: streams::Group,
        physical: Lane,
        payload: &[u8],
    ) -> Result<(usize, Envelope)> {
        let position = self.slot(source)?;
        let Binding { group, seed } = self.bindings[position];
        let bytes = payload
            .strip_prefix(MAGIC)
            .ok_or(Error::Protocol)?
            .strip_prefix(&seed)
            .ok_or(Error::Identity)?;
        if bytes.len() > MAX_WIRE_BYTES || payload.len() > physical.max_payload() {
            return Err(streams::Error::Size.into());
        }
        let message = Message::parse_from_bytes(bytes).map_err(|_| Error::Protocol)?;
        if lane(&message)? != physical {
            return Err(Error::Protocol);
        }
        let packet = Packet {
            deployment: self.identity.deployment,
            group,
            message,
        };
        verify_packet(self.identity, group, self.remote, &packet).map_err(|_| Error::Protocol)?;
        Ok((position, Envelope { seed, packet }))
    }
}
