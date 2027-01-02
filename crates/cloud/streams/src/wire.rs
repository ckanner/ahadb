//! Each tonic message is a google.protobuf.BytesValue. The inner v1 header
//! has fixed offsets and integers in network byte order. Lengths are bounded
//! before Protobuf decoding and again on the selected lane.
use crate::{Error, Group, Lane, Link, MAX_GROUPS, Result};
use bytes::Bytes;
use std::sync::Arc;

const VERSION: u8 = 1;
const ROLLING: u8 = 2;
const OPEN: u8 = 1;
const DATA: u8 = 2;
const PREFIX: usize = 3 + 8 + 3 * 16;
const HEADER: usize = PREFIX + 32 + 8;
// Up to 2 MiB minus 4 bytes leaves at most three length bytes plus the tag.
pub(super) const OVERHEAD: usize = HEADER + 4;

#[derive(Clone)]
pub(super) struct Route {
    version: u8,
    pub link: Link,
    pub groups: Arc<[Group]>,
}

impl Route {
    pub fn new(link: Link, groups: &[Group]) -> Result<Self> {
        if link.local == link.remote || !(1..=MAX_GROUPS).contains(&groups.len()) {
            return Err(Error::Identity);
        }
        let mut sorted = groups.to_vec();
        sorted.sort_unstable();
        sorted.dedup();
        if sorted.len() != groups.len() {
            return Err(Error::Identity);
        }
        Ok(Self {
            version: VERSION,
            link,
            groups: sorted.into(),
        })
    }

    pub fn rolling(mut self) -> Self {
        self.version = ROLLING;
        self
    }

    pub fn bind(&self, lane: Lane, generation: u64) -> Binding {
        Binding {
            route: self.clone(),
            lane,
            generation,
        }
    }

    pub fn accept(&self, bytes: &[u8]) -> Result<Binding> {
        if bytes.len() < PREFIX {
            return Err(Error::Protocol);
        }
        let lane = match bytes[2] {
            1 => Lane::Control,
            2 => Lane::Replication,
            3 => Lane::CatchUp,
            _ => return Err(Error::Protocol),
        };
        let generation = u64::from_be_bytes(bytes[3..11].try_into().unwrap());
        let binding = self.bind(lane, generation);
        binding.check_hello(bytes)?;
        Ok(binding)
    }
}

fn group_tag(group: Group) -> [u8; 32] {
    let mut tag = [0; 32];
    tag[..16].copy_from_slice(&group.group.get().to_be_bytes());
    tag[16..].copy_from_slice(&group.group_incarnation.get().to_be_bytes());
    tag
}

#[derive(Clone)]
pub(super) struct Binding {
    pub route: Route,
    pub lane: Lane,
    pub generation: u64,
}

impl Binding {
    fn prefix(&self, kind: u8, inbound: bool) -> [u8; PREFIX] {
        let link = self.route.link;
        let (from, to) = if inbound {
            (link.remote, link.local)
        } else {
            (link.local, link.remote)
        };
        let mut prefix = [0; PREFIX];
        prefix[..3].copy_from_slice(&[self.route.version, kind, self.lane as u8]);
        prefix[3..11].copy_from_slice(&self.generation.to_be_bytes());
        prefix[11..27].copy_from_slice(&link.deployment.get().to_be_bytes());
        prefix[27..43].copy_from_slice(&from.get().to_be_bytes());
        prefix[43..].copy_from_slice(&to.get().to_be_bytes());
        prefix
    }

    pub fn hello(&self, inbound: bool) -> Bytes {
        let mut frame = Vec::with_capacity(PREFIX + self.route.groups.len() * 32);
        frame.extend_from_slice(&self.prefix(OPEN, inbound));
        for &group in self.route.groups.iter() {
            frame.extend_from_slice(&group_tag(group));
        }
        frame.into()
    }

    pub fn check_hello(&self, bytes: &[u8]) -> Result<()> {
        if self.hello(true) != bytes {
            return Err(Error::Protocol);
        }
        Ok(())
    }

    pub fn encode(&self, group: Group, seq: u64, payload: &[u8]) -> Bytes {
        let mut bytes = Vec::with_capacity(HEADER + payload.len());
        bytes.extend_from_slice(&self.prefix(DATA, false));
        bytes.extend_from_slice(&group_tag(group));
        bytes.extend_from_slice(&seq.to_be_bytes());
        bytes.extend_from_slice(payload);
        bytes.into()
    }

    pub fn decode(
        &self,
        mut bytes: Bytes,
        positions: &mut [u64; MAX_GROUPS],
    ) -> Result<(Group, u64, Bytes)> {
        if bytes.len() <= HEADER || bytes.len() > HEADER + self.lane.max_payload() {
            return Err(Error::Size);
        }
        if bytes[..PREFIX] != self.prefix(DATA, true) {
            return Err(Error::Protocol);
        }
        let slot = self
            .route
            .groups
            .iter()
            .position(|&group| group_tag(group) == bytes[PREFIX..PREFIX + 32])
            .ok_or(Error::Identity)?;
        let seq = u64::from_be_bytes(bytes[PREFIX + 32..HEADER].try_into().unwrap());
        if positions[slot].checked_add(1) != Some(seq) {
            return Err(Error::Stale);
        }
        positions[slot] = seq;
        Ok((self.route.groups[slot], seq, bytes.split_off(HEADER)))
    }
}
