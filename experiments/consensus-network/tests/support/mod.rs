//! Private control frames and verbatim Raft packets on different TCP sockets.
//! Only the production Host creates messages or decides which entries apply.
mod process;
mod router;

pub use process::run_if_child;
pub use router::{Cluster, Transit};

use ahadb_consensus::{
    Entry, Error, Event, Group, Host, Id, Identity, MAX_WIRE_BYTES, Machine, Message, Packet,
    ReadId,
};
use protobuf::Message as _;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::io::{Read, Write};
use std::net::TcpStream;
use std::time::Duration;

pub const X: usize = 0;
pub const Y: usize = 1;
pub const ALL: [u64; 3] = [1, 2, 3];
const DEPLOYMENT: Id = Id::new(1 << 117).unwrap();
const GROUPS: [Group; 2] = [
    Group {
        group: Id::new(31).unwrap(),
        group_incarnation: Id::new(8).unwrap(),
    },
    Group {
        group: Id::new(31).unwrap(),
        group_incarnation: Id::new((1 << 104) + 8).unwrap(),
    },
];
const ENVELOPE: usize = 3 * 16;
const DATA_CAP: usize = MAX_WIRE_BYTES + ENVELOPE;
const CONTROL_CAP: usize = 2 * 1024 * 1024;
const PACKET_CAP: usize = 64;
const IO_TIMEOUT: Duration = Duration::from_secs(10);

fn identity(node: u64) -> Identity {
    Identity {
        deployment: DEPLOYMENT,
        node: Id::new(node.into()).unwrap(),
        volume_incarnation: Id::new((1 << 90) + node as u128).unwrap(),
    }
}

#[derive(Serialize, Deserialize)]
pub enum Action {
    Inspect,
    Campaign,
    Tick,
    Read,
    Propose(Vec<u8>),
    Receive(u64),
}

#[derive(Serialize, Deserialize, Debug, PartialEq, Eq)]
pub enum Fault {
    Identity,
    Unavailable,
    Busy,
    Storage,
    Unexpected(String),
}

impl From<Error> for Fault {
    fn from(error: Error) -> Self {
        match error {
            Error::Identity => Self::Identity,
            Error::Unavailable => Self::Unavailable,
            Error::Busy => Self::Busy,
            Error::Storage(_) => Self::Storage,
            e => Self::Unexpected(format!("{e:?}")),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Tag {
    pub boot: u128,
    pub sequence: u64,
    pub term: u64,
}

impl From<ReadId> for Tag {
    fn from(id: ReadId) -> Self {
        Self {
            boot: id.boot.get(),
            sequence: id.sequence,
            term: id.term,
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Effect {
    count: usize,
    pub proposed: Option<u64>,
    pub read: Option<Tag>,
    pub barrier: Option<(Tag, u64)>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct View {
    pub leader: bool,
    pub ready: bool,
    pub applied: u64,
    pub term: u64,
    pub vote: u64,
    pub commit: u64,
    pub last_index: u64,
    pub last_term: u64,
    pub digest: [u8; 32],
    pub entries: Vec<Vec<u8>>,
}

#[derive(Debug, Serialize, Deserialize)]
enum Reply {
    Started { node: u64, boot: u64, pid: u32 },
    Failed(Fault),
    Status(View),
    Advanced(Effect),
}

fn configure(socket: &TcpStream, timeout: Duration) {
    // On some Unix systems an accepted socket inherits the listener's
    // nonblocking flag. Only accept is polled, the framed reads use deadlines.
    socket.set_nonblocking(false).unwrap();
    socket.set_nodelay(true).unwrap();
    socket.set_read_timeout(Some(timeout)).unwrap();
    socket.set_write_timeout(Some(IO_TIMEOUT)).unwrap();
}

fn write_frame(out: &mut TcpStream, payload: &[u8], cap: usize) {
    assert!(!payload.is_empty() && payload.len() <= cap);
    out.write_all(&(payload.len() as u32).to_be_bytes())
        .unwrap();
    out.write_all(payload).unwrap();
}

fn read_frame(input: &mut TcpStream, cap: usize) -> Vec<u8> {
    let mut prefix = [0; 4];
    input.read_exact(&mut prefix).unwrap();
    let size = u32::from_be_bytes(prefix) as usize;
    assert!(
        (1..=cap).contains(&size),
        "invalid test frame length {size}"
    );
    let mut bytes = vec![0; size];
    input.read_exact(&mut bytes).unwrap();
    bytes
}

fn send(out: &mut TcpStream, value: &impl Serialize) {
    write_frame(out, &serde_json::to_vec(value).unwrap(), CONTROL_CAP);
}

fn receive<T: DeserializeOwned>(input: &mut TcpStream) -> T {
    serde_json::from_slice(&read_frame(input, CONTROL_CAP)).unwrap()
}

fn encode(packet: Packet) -> Vec<u8> {
    let mut bytes = Vec::new();
    for word in [
        packet.deployment,
        packet.group.group,
        packet.group.group_incarnation,
    ] {
        bytes.extend_from_slice(&word.get().to_be_bytes());
    }
    packet.message.write_to_vec(&mut bytes).unwrap();
    bytes
}

fn decode(bytes: &[u8]) -> Packet {
    assert!(bytes.len() > ENVELOPE && bytes.len() <= DATA_CAP);
    let id = |at| Id::new(u128::from_be_bytes(bytes[at..at + 16].try_into().unwrap())).unwrap();
    Packet {
        deployment: id(0),
        group: Group {
            group: id(16),
            group_incarnation: id(32),
        },
        message: Message::parse_from_bytes(&bytes[ENVELOPE..]).unwrap(),
    }
}

#[derive(Default)]
struct Observer {
    entries: [Vec<Vec<u8>>; 2],
}

impl Machine for Observer {
    fn apply(&mut self, group: Group, entry: &Entry) -> ahadb_consensus::Result<()> {
        let slot = GROUPS
            .iter()
            .position(|&id| id == group)
            .ok_or(Error::Application)?;
        self.entries[slot].push(entry.write_to_bytes().map_err(|_| Error::Application)?);
        Ok(())
    }
}

fn serve(mut host: Host<Observer>, mut control: TcpStream, mut data: TcpStream) -> ! {
    loop {
        let (slot, action): (usize, Action) = receive(&mut control);
        let group = GROUPS[slot];
        let event = match action {
            Action::Inspect => {
                let status = host.status(group).unwrap();
                let p = status.progress;
                let view = View {
                    leader: status.leader,
                    ready: status.ready,
                    applied: status.applied,
                    term: p.term,
                    vote: p.vote,
                    commit: p.commit,
                    last_index: p.last_index,
                    last_term: p.last_term,
                    digest: p.digest,
                    entries: host.local().unwrap().entries[slot].clone(),
                };
                send(&mut control, &Reply::Status(view));
                continue;
            }
            Action::Campaign => Event::Campaign,
            Action::Tick => Event::Tick,
            Action::Propose(bytes) => Event::Propose(bytes),
            Action::Read => Event::Read,
            Action::Receive(from) => Event::Receive {
                from,
                packet: Box::new(decode(&read_frame(&mut data, DATA_CAP))),
            },
        };
        match host.drive(group, event) {
            Err(e) => send(&mut control, &Reply::Failed(e.into())),
            Ok(out) => {
                assert!(out.packets.len() <= PACKET_CAP);
                let effect = Effect {
                    count: out.packets.len(),
                    proposed: out.proposed,
                    read: out.read.map(Into::into),
                    barrier: out.barrier.map(|b| (b.read.into(), b.index)),
                };
                send(&mut control, &Reply::Advanced(effect));
                for packet in out.packets {
                    write_frame(&mut data, &encode(packet), DATA_CAP);
                }
            }
        }
    }
}
