//! Local TLS protocol contract. Synthetic inputs only.
#![forbid(unsafe_code)]
mod support;

use ahadb_archive::{
    Archive, Audit, Base, Create, Creation, Digest, Error, Fault, Get, Head, Kind, Prefix, Record,
    Recovery, Stream, Verified, Worker,
};
use ahadb_retention::{
    self as keep, Applied, Catalog, Command, Inventory, Profile, Request, Status, Target,
};
use sha2::{Digest as _, Sha256};
use std::{num::NonZeroU128, thread};
use support::{Action, SERVICES, ServiceStub};

fn id(v: u128) -> NonZeroU128 {
    v.try_into().unwrap()
}
fn hash(bytes: &[u8]) -> Digest {
    Sha256::digest(bytes).into()
}
fn stream() -> Stream {
    Stream {
        scope: [11; 32],
        group: id(14),
        incarnation: id(15),
        physical_generation: id(23),
        profile: [17; 32],
        key_version: 3.try_into().unwrap(),
    }
}

// An independent oracle for the expected T40 v1 physical prefix.
fn namespace() -> Digest {
    let s = stream();
    let expected: Digest = Sha256::new()
        .chain_update(b"ahadb/stream/1")
        .chain_update(s.scope)
        .chain_update(s.group.get().to_be_bytes())
        .chain_update(s.incarnation.get().to_be_bytes())
        .chain_update(s.physical_generation.get().to_be_bytes())
        .chain_update(s.profile)
        .chain_update(s.key_version.get().to_be_bytes())
        .finalize()
        .into();
    let actual = s.digest();
    assert_eq!(actual, expected);
    actual
}
fn key(bytes: &[u8]) -> String {
    let hex = |digest: Digest| {
        digest
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<String>()
    };
    format!(
        "ahadb/archive/1/{}/payload/{}",
        hex(namespace()),
        hex(hash(bytes))
    )
}

#[test]
fn real_tls_same_key_race_has_one_winner_and_no_replacement() {
    for provider in SERVICES {
        let server = ServiceStub::new(provider, namespace(), Some((id(2), id(3))));
        let ticket = format!("ahadb/backup/1/{:032x}/{:032x}", 2, 3);
        let mut a = server.writer();
        let mut b = server.writer();
        server.race();
        let (left, right) = thread::scope(|workers| {
            let x = workers.spawn(|| a.create_if_absent(&ticket, b"aaaa"));
            let y = workers.spawn(|| b.create_if_absent(&ticket, b"bbbb"));
            (x.join().unwrap().unwrap(), y.join().unwrap().unwrap())
        });
        let winner = match (left, right) {
            (Creation::Created, Creation::Exists) => b"aaaa",
            (Creation::Exists, Creation::Created) => b"bbbb",
            _ => panic!("expected a single conditional winner"),
        };
        let mut reader = server.reader();
        assert_eq!(reader.get_exact(&ticket, 4).unwrap(), winner);
        assert_eq!(a.create_if_absent(&ticket, b"cccc"), Ok(Creation::Exists));
        assert_eq!(reader.get_exact(&ticket, 4).unwrap(), winner);
        assert_eq!(server.len(), 1);
        assert_eq!(server.requests().len(), 5);
        println!("BUCKET_RACE provider={provider:?} overlap=2 created=1 replaced=0");
    }
}

#[test]
fn faults_never_trigger_fallback_retry_redirect_or_unverified_bytes() {
    for provider in SERVICES {
        let server = ServiceStub::new(provider, namespace(), None);
        let mut r = server.reader();
        let mut w = server.writer();
        let k = key(b"abc");
        assert_eq!(w.create_if_absent(&k, b"bad"), Err(Fault::Unavailable));
        assert_eq!(
            r.get_exact(&k.replace("archive/1", "archive/2"), 3),
            Err(Fault::Credentials)
        );
        assert!(server.requests().is_empty());
        assert_eq!(w.create_if_absent(&k, b"abc"), Ok(Creation::Created));
        for (action, fault) in [
            (Action::Corrupt, Fault::Unavailable),
            (Action::Truncate, Fault::Unavailable),
            (Action::Versioned, Fault::Unavailable),
            (Action::Redirect, Fault::Unavailable),
            (Action::Status(403), Fault::Credentials),
            (Action::Status(404), Fault::Missing),
            (Action::Status(503), Fault::Throttled),
            (Action::Status(206), Fault::Unavailable),
            (Action::Revoke, Fault::Credentials),
        ] {
            server.script("GET", action);
            let before = server.requests().len();
            assert_eq!(r.get_exact(&k, 3), Err(fault));
            assert_eq!(server.requests().len(), before + 1);
        }
        assert_eq!(w.create_if_absent(&k, b"abc"), Err(Fault::Credentials));
        assert_eq!(server.requests().len(), 10);
        println!("BUCKET_FAULTS provider={provider:?} actions=9 retries=0 grants=revoked");
    }
}

fn base() -> Base {
    Base {
        head: Head {
            index: 3,
            term: 2,
            cut: 0,
            root: hash(b"base"),
        },
        image: b"synthetic-archive-image".to_vec(),
        state: b"frozen-authority".to_vec(),
    }
}
fn segment() -> Record {
    Record {
        index: 4,
        term: 2,
        kind: Kind::Approved {
            previous: base().head.root,
            root: hash(b"approved"),
        },
        command: vec![42; 17000],
        outcome: b"exact-original".to_vec(),
    }
}
fn approved(records: &[Record]) -> Prefix {
    let decided = base().position(stream()).unwrap().advance(records).unwrap();
    Prefix {
        stream: stream(),
        committed: decided.head.index,
        decided,
    }
}
struct Oracle;
impl Audit for Oracle {
    fn accepts(&mut self, data: &Recovery) -> bool {
        data.stream == stream()
            && data.base == base()
            && (data.records.is_empty() || data.records == [segment()])
            && data.position == approved(&data.records).decided
    }
}
impl Profile for Oracle {
    fn inventory(&mut self, data: &Recovery) -> Inventory {
        assert!(self.accepts(data));
        Inventory {
            business: data.position.history,
            isolated: false,
        }
    }
    fn isolate(&mut self, _: &Recovery, _: Stream) -> Option<Base> {
        None
    }
}
fn upload(archive: &Archive, server: &ServiceStub) -> Result<Verified, Error> {
    let mut w = server.writer();
    let mut r = server.reader();
    archive.archive_base(
        &mut Worker {
            writer: &mut w,
            reader: &mut r,
            audit: &mut Oracle,
        },
        approved(&[]),
        &base(),
    )
}

#[test]
fn same_bytes_must_be_observed_after_ambiguous_create() {
    for provider in SERVICES {
        let server = ServiceStub::new(provider, namespace(), None);
        let mut archive = Archive::new(stream());
        server.script("PUT", Action::CloseBeforeStore);
        assert!(matches!(
            upload(&archive, &server),
            Err(Error::Unconfirmed(Fault::Missing))
        ));
        assert_eq!(server.len(), 0);
        assert_eq!(server.requests().len(), 2);
        server.script("PUT", Action::Status(409));
        assert!(matches!(
            upload(&archive, &server),
            Err(Error::Storage(Fault::Unavailable))
        ));
        assert_eq!(server.requests().len(), 3);
        server.script("PUT", Action::CloseAfterStore);
        server.script("GET", Action::Corrupt);
        assert!(matches!(
            upload(&archive, &server),
            Err(Error::Unconfirmed(Fault::Unavailable))
        ));
        assert_eq!(server.len(), 1);
        assert_eq!(server.requests().len(), 5);
        assert!(archive.checkpoint().is_none());
        server.script("PUT", Action::Normal);
        server.script("PUT", Action::CloseAfterStore);
        let proof = upload(&archive, &server).unwrap();
        let traffic = server.requests();
        for (i, j) in [(0, 1), (3, 4), (5, 6), (7, 8)] {
            assert_eq!(traffic[i].0, "PUT");
            assert_eq!(traffic[j].0, "GET");
            assert_eq!(traffic[i].1, traffic[j].1);
        }
        assert_eq!(traffic[0].1, traffic[5].1);
        assert_ne!(traffic[0].1, traffic[7].1);
        assert_eq!(server.len(), 2);
        assert!(archive.checkpoint().is_none());
        archive.install(approved(&[]), &proof).unwrap();
        let cp = archive.checkpoint().unwrap();
        let proof = upload(&Archive::new(stream()), &server).unwrap();
        let mut retry = Archive::new(stream());
        retry.install(approved(&[]), &proof).unwrap();
        assert_eq!(retry.checkpoint(), Some(cp));
        assert_eq!(server.len(), 2);
        println!("BUCKET_ACK provider={provider:?} unresolved=2 conflicts=1 exact_retry=verified");
    }
}

#[test]
fn independent_backup_reopens_verified_base_and_real_segment_after_primary_loss() {
    for provider in SERVICES {
        let primary = ServiceStub::new(provider, namespace(), None);
        let backup = ServiceStub::new(provider, namespace(), Some((id(2), id(3))));
        let mut archive = Archive::new(stream());
        archive
            .install(approved(&[]), &upload(&archive, &primary).unwrap())
            .unwrap();
        let p = approved(&[segment()]);
        let proof = archive
            .archive_segment(
                &mut Worker {
                    writer: &mut primary.writer(),
                    reader: &mut primary.reader(),
                    audit: &mut Oracle,
                },
                p,
                &[segment()],
            )
            .unwrap();
        archive.install(p, &proof).unwrap();
        let cp = archive.checkpoint().unwrap();
        let source = keep::inspect(
            cp,
            keep::Source {
                vault: id(1),
                reader: &mut primary.reader(),
            },
            &mut Oracle,
        )
        .unwrap();
        let mut catalog = Catalog::new(id(1), id(2), &source, 100).unwrap();
        let req = Request {
            id: id(3),
            source: source.root(),
            target: Target::Backup,
            retain_until: 100,
        };
        catalog.apply(Command::Start(&req)).unwrap();
        let copy = || {
            catalog.work(req.id).unwrap().execute(
                keep::Source {
                    vault: id(1),
                    reader: &mut primary.reader(),
                },
                keep::Destination {
                    vault: id(2),
                    writer: &mut backup.writer(),
                    reader: &mut backup.reader(),
                },
                &mut Oracle,
            )
        };
        backup.script("PUT", Action::CloseAfterStore);
        backup.script("GET", Action::Truncate);
        assert!(matches!(
            copy(),
            Err(keep::Error::Unconfirmed(Fault::Unavailable))
        ));
        assert_eq!(backup.len(), 1);
        backup.script("PUT", Action::Normal);
        backup.script("PUT", Action::CloseAfterStore);
        let saved = copy().unwrap();
        let Applied::Job(Status::Complete(root)) =
            catalog.apply(Command::Complete(&saved)).unwrap()
        else {
            panic!("backup not committed")
        };
        let Applied::Lease(lease) = catalog
            .apply(Command::Acquire {
                id: id(4),
                root,
                until: 90,
            })
            .unwrap()
        else {
            panic!("no backup lease")
        };
        let locator = catalog.resolve(lease).unwrap().backup.unwrap();
        assert_eq!(primary.len(), 4);
        assert_eq!(backup.len(), 5);
        drop(primary);
        drop(catalog);
        let open = || {
            keep::open_backup(
                locator,
                keep::Source {
                    vault: id(2),
                    reader: &mut backup.reader(),
                },
                &mut Oracle,
            )
        };
        backup.script("GET", Action::Corrupt);
        assert_eq!(open(), Err(keep::Error::Corrupt));
        let verified = open().unwrap();
        assert_eq!(verified.root(), root);
        let mut cold = Catalog::new(id(6), id(2), &verified, 0).unwrap();
        let Applied::Lease(lease) = cold
            .apply(Command::Acquire {
                id: id(5),
                root,
                until: 90,
            })
            .unwrap()
        else {
            panic!("no cold lease")
        };
        let restored = cold.resolve(lease).unwrap().checkpoint;
        assert_eq!(restored, cp);
        let recovery = Archive::resume(restored)
            .restore(&mut backup.reader(), &mut Oracle, p, &[])
            .unwrap();
        assert!(recovery.records == [segment()]);
        println!(
            "BUCKET_BACKUP provider={provider:?} primary=offline objects=5 cut=1 exact_original=verified"
        );
    }
}
