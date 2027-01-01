//! Synthetic trusted test inputs. No credentials, business data or live endpoints.
pub mod cluster;
pub mod witness;
use ahadb_archive::{Create, Creation, Fault, Get, MAX_PAYLOAD, Stream};
use ahadb_catchup::{MARKER_BYTES, Window};
use ahadb_checkpoint::image_digest;
use ahadb_consensus::{Certificate, Entry};
use ahadb_transaction::*;
use std::{
    collections::BTreeMap,
    fs::{File, OpenOptions},
    io::{Read, Write},
    path::{Path, PathBuf},
};

pub fn id(n: u128) -> Id {
    Id::new(n).unwrap()
}
pub fn authority() -> Authority {
    Authority {
        scope: Scope {
            deployment: id(11),
            tenant: id(21),
            database: id(31),
            branch: id(41),
            incarnation: id(51),
            generation: id(61),
        },
        group: id(71),
        group_incarnation: id(81),
        owner: id(1),
        placement_epoch: 1,
        owner_epoch: 2,
        policy_epoch: 3,
        acl_version: 4,
        schema_version: 5,
    }
}

pub fn seed(origin: Option<Baseline>) -> Seed {
    let limits = Limits {
        max_members: 16.try_into().unwrap(),
        max_entries: 64.try_into().unwrap(),
        max_cancellations: 4.try_into().unwrap(),
        max_batch_bytes: 128 * 1024,
        max_retained_bytes: 1024 * 1024,
    };
    let windows = BTreeMap::from([(id(90), 1), (id(91), 2)]);
    match origin {
        None => Seed::new(authority(), windows, limits, 16),
        Some(base) => Seed::from_baseline(authority(), windows, limits, base),
    }
    .unwrap()
}

pub fn event(i: u16) -> EventWrite {
    let owner = if i == 2 { 91 } else { 90 };
    let key = Key {
        subject: id(owner),
        epoch: if owner == 91 { 2 } else { 1 },
        request: id(2000 + u128::from(i)),
    };
    let claim = Claim {
        task: i,
        expected: if i == 4 { 18 } else { 0 },
        operation: id(9000 + u128::from(i)),
    };
    let mut embedding = vec![0; 6144];
    embedding[..4].copy_from_slice(&f32::from(i).to_le_bytes());
    embedding[6140..].copy_from_slice(&(-1.0f32).to_le_bytes());
    let change = Change::Put {
        project: id(300),
        model: id(301),
        tag: id(302),
        content: format!("synthetic-event-{i}").into_bytes().into(),
        embedding: embedding.into(),
        payload: i.to_be_bytes().into(),
    };
    EventWrite::new(key, claim, change).unwrap()
}
pub fn lookup(i: u16) -> Lookup {
    let request = event(i).request();
    Lookup {
        scope: authority().scope,
        subject: request.key.subject,
        request,
    }
}

pub fn stream(seed: &Seed) -> Stream {
    Stream {
        scope: seed.baseline().scope,
        group: seed.group().group,
        incarnation: seed.group().group_incarnation,
        physical_generation: authority().scope.generation,
        profile: seed.digest(),
        key_version: 1.try_into().unwrap(),
    }
}

pub fn sandbox(seed: &Seed, trusted: Digest, w: Window) -> Replay {
    let mut replay = seed.clone().project(trusted).unwrap();
    let signed = w.base();
    replay.expect_snapshot(signed.index, signed.state).unwrap();
    replay
}

pub fn hex(bytes: Digest) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// A private, test-only immutable object fixture. All files are synthetic.
pub struct Files<'a> {
    pub dir: &'a Path,
    pub offline: bool,
    pub lose_reply: bool,
    pub calls: usize,
}
impl<'a> Files<'a> {
    pub fn new(dir: &'a Path) -> Self {
        Self {
            dir,
            offline: false,
            lose_reply: false,
            calls: 0,
        }
    }
    pub fn path(&self, key: &str) -> PathBuf {
        self.dir.join(hex(image_digest(key.as_bytes())))
    }
}

impl Create for Files<'_> {
    fn create_if_absent(
        &mut self,
        key: &str,
        bytes: &[u8],
    ) -> std::result::Result<Creation, Fault> {
        self.calls += 1;
        if self.offline {
            return Err(Fault::Unavailable);
        }
        assert!((1..=MAX_PAYLOAD).contains(&bytes.len()));
        let mut object = match OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(self.path(key))
        {
            Ok(file) => file,
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => return Ok(Creation::Exists),
            Err(e) => panic!("test volume {e}"),
        };
        object.write_all(bytes).unwrap();
        object.sync_all().unwrap();
        File::open(self.dir).unwrap().sync_all().unwrap();
        if std::mem::take(&mut self.lose_reply) {
            return Err(Fault::Timeout);
        }
        Ok(Creation::Created)
    }
}

impl Get for Files<'_> {
    fn get_exact(&mut self, key: &str, length: usize) -> std::result::Result<Vec<u8>, Fault> {
        self.calls += 1;
        if self.offline {
            return Err(Fault::Unavailable);
        }
        assert!((1..=MAX_PAYLOAD).contains(&length));
        let mut file = File::open(self.path(key)).map_err(|e| match e.kind() {
            std::io::ErrorKind::NotFound => Fault::Missing,
            _ => Fault::Unavailable,
        })?;
        if file.metadata().unwrap().len() != length as u64 {
            return Err(Fault::Unavailable);
        }
        let mut bytes = vec![0; length];
        file.read_exact(&mut bytes).unwrap();
        Ok(bytes)
    }
}
