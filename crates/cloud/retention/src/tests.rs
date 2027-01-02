#![cfg(test)]

use super::*;
use ahadb_archive::{
    Archive, Audit, Base, Create, Creation, Get, Head, Kind, Prefix, Record, Recovery, Worker,
};
use std::{cell::RefCell, collections::btree_map::Entry as MapEntry, rc::Rc};

fn id(value: u128) -> Id {
    value.try_into().unwrap()
}

fn stream(n: u8) -> Stream {
    Stream {
        scope: [n; 32],
        group: id(44),
        incarnation: id(45),
        physical_generation: id(n.into()),
        profile: [7; 32],
        key_version: u32::from(n).try_into().unwrap(),
    }
}

fn base(s: Stream) -> Base {
    Base {
        head: Head {
            index: 40,
            term: 1,
            cut: 0,
            root: s.scope,
        },
        image: vec![42],
        state: vec![u8::from(s == stream(1))],
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Case {
    Good,
    ChangedSource,
    Refuse,
    OldCut,
    OldRoot,
    InvalidBase,
    Different,
    Outbox,
    RejectTarget,
    StoredOutbox,
    StoredDrift,
}

impl Audit for Case {
    fn accepts(&mut self, data: &Recovery) -> bool {
        *self != Self::RejectTarget || data.stream == stream(1)
    }
}

impl Profile for Case {
    fn inventory(&mut self, data: &Recovery) -> Inventory {
        let stored_copy = data.stream != stream(1) && !data.references.is_empty();
        Inventory {
            business: [data.base.image[0]
                + u8::from(
                    (data.stream == stream(1) && *self == Self::ChangedSource)
                        || (stored_copy && *self == Self::StoredDrift),
                ); 32],
            isolated: data.base.state == [0] && !(stored_copy && *self == Self::StoredOutbox),
        }
    }

    fn isolate(&mut self, data: &Recovery, target: Stream) -> Option<Base> {
        let mut next = base(target);
        match self {
            Self::Refuse => return None,
            Self::OldCut => next.head.cut = 3,
            Self::OldRoot => next.head.root = data.position.head.root,
            Self::InvalidBase => next.image.clear(),
            Self::Different => next.image[0] += 1,
            Self::Outbox => next.state = vec![1],
            _ => {}
        }
        Some(next)
    }
}

#[derive(Default)]
struct Bucket {
    objects: BTreeMap<String, Vec<u8>>,
    reads: usize,
    writes: usize,
    fail_read: usize,
    fail_create: Option<(usize, Fault, bool)>,
    short: usize,
}

#[derive(Clone)]
struct Port {
    vault: Id,
    data: Rc<RefCell<Bucket>>,
}

impl Create for Port {
    fn create_if_absent(
        &mut self,
        key: &str,
        bytes: &[u8],
    ) -> std::result::Result<Creation, Fault> {
        let mut b = self.data.borrow_mut();
        b.writes += 1;
        let fault = b.fail_create.filter(|&(n, _, _)| n == b.writes);
        if let Some((_, err, false)) = fault {
            return Err(err);
        }
        let state = match b.objects.entry(key.into()) {
            MapEntry::Vacant(empty) => {
                empty.insert(bytes.to_vec());
                Creation::Created
            }
            MapEntry::Occupied(_) => Creation::Exists,
        };
        fault.map_or(Ok(state), |(_, err, _)| Err(err))
    }
}

impl Get for Port {
    fn get_exact(&mut self, key: &str, length: usize) -> std::result::Result<Vec<u8>, Fault> {
        let mut b = self.data.borrow_mut();
        b.reads += 1;
        if b.reads == b.fail_read {
            return Err(Fault::Credentials);
        }
        let mut bytes = b.objects.get(key).cloned().ok_or(Fault::Missing)?;
        if b.reads == b.short {
            bytes.pop();
        }
        assert!(bytes.len() <= length);
        Ok(bytes)
    }
}

impl Port {
    fn new(n: u128) -> Self {
        Self {
            vault: id(n),
            data: Rc::default(),
        }
    }

    fn source(&mut self) -> Source<'_> {
        Source {
            vault: self.vault,
            reader: self,
        }
    }

    fn snapshot(&mut self, s: Stream, start: Base) -> Image {
        let mut a = Archive::new(s);
        let decided = start.position(s).unwrap();
        let p = Prefix {
            stream: s,
            committed: decided.head.index,
            decided,
        };
        let mut writer = self.clone();
        let mut audit = Case::Good;
        let mut w = Worker {
            writer: &mut writer,
            reader: self,
            audit: &mut audit,
        };
        let seal = a.archive_base(&mut w, p, &start).unwrap();
        a.install(p, &seal).unwrap();
        inspect(a.checkpoint().unwrap(), self.source(), &mut audit).unwrap()
    }

    fn extend(&mut self, old: &Image) -> Image {
        let cp = old.checkpoint;
        let mut a = Archive::resume(cp);
        let batch = [Record {
            index: cp.position().head.index + 1,
            term: 2,
            kind: Kind::Control,
            command: vec![4],
            outcome: vec![],
        }];
        let decided = cp.position().advance(&batch).unwrap();
        let p = Prefix {
            stream: cp.stream(),
            committed: decided.head.index,
            decided,
        };
        let mut writer = self.clone();
        let mut audit = Case::Good;
        let mut w = Worker {
            writer: &mut writer,
            reader: self,
            audit: &mut audit,
        };
        let seal = a.archive_segment(&mut w, p, &batch).unwrap();
        a.install(p, &seal).unwrap();
        inspect(a.checkpoint().unwrap(), self.source(), &mut audit).unwrap()
    }
}

struct Lab {
    primary: Port,
    vault: Port,
    initial: Image,
    catalog: Catalog,
}

impl Lab {
    fn new() -> Self {
        let mut primary = Port::new(1);
        let vault = Port::new(2);
        let initial = primary.snapshot(stream(1), base(stream(1)));
        let catalog = Catalog::new(id(1), id(2), &initial, 0).unwrap();
        Self {
            primary,
            vault,
            initial,
            catalog,
        }
    }

    fn request(&self, n: u128, target: Target) -> Request {
        Request {
            id: id(n),
            source: self.initial.root(),
            target,
            retain_until: 10,
        }
    }

    fn start(&mut self, r: Request) -> Work {
        assert_eq!(
            self.catalog.apply(Command::Start(&r)),
            Ok(Applied::Job(Status::Pending))
        );
        self.catalog.work(r.id).unwrap()
    }

    fn prepare(&self, work: Work, mut case: Case) -> Result<Prepared> {
        let port = |i| {
            if i == id(1) {
                self.primary.clone()
            } else {
                self.vault.clone()
            }
        };
        let mut source = port(work.request.source.vault);
        let mut output = port(work.destination);
        let mut input = output.clone();
        let dest = Destination {
            vault: output.vault,
            writer: &mut output,
            reader: &mut input,
        };
        work.execute(source.source(), dest, &mut case)
    }

    fn finish(&mut self, proof: &Prepared) -> Root {
        let key = proof.image.root();
        let applied = Applied::Job(Status::Complete(key));
        assert_eq!(self.catalog.apply(Command::Complete(proof)), Ok(applied));
        key
    }

    fn submit(&mut self, req: Request) -> Prepared {
        let work = self.start(req);
        let proof = self.prepare(work, Case::Good).unwrap();
        self.finish(&proof);
        proof
    }

    fn lease(&mut self, n: u128, root: Root, until: u64) -> Lease {
        let applied = self
            .catalog
            .apply(Command::Acquire {
                id: id(n),
                root,
                until,
            })
            .unwrap();
        let Applied::Lease(result) = applied else {
            panic!()
        };
        result
    }

    fn tick(&mut self, now: u64) {
        assert_eq!(self.catalog.apply(Command::Tick(now)), Ok(Applied::Changed));
    }

    fn advance(&mut self, previous: Root, next: &Image) {
        assert_eq!(
            self.catalog.apply(Command::Advance {
                previous,
                next,
                retain_until: 0
            }),
            Ok(Applied::Changed)
        );
    }

    fn claim(&mut self, key: Root) -> BTreeSet<String> {
        let plan = self.catalog.plan(key).unwrap();
        let Applied::Claimed(claim) = self.catalog.apply(Command::Claim(plan)).unwrap() else {
            panic!()
        };
        assert_eq!(claim.root, key);
        assert_eq!(claim.revision, plan.revision + 1);
        assert_eq!(self.catalog.plan(key), Err(Error::Protected));
        claim.keys
    }
}

#[test]
fn branch_freezes_the_old_position_and_survives_parent_retirement() {
    let mut lab = Lab::new();
    let original = lab.initial.root();
    let access = lab.lease(1, original, 30);
    let req = lab.request(2, Target::Branch(stream(2)));
    let work = lab.start(req);
    let version = lab.catalog.revision;
    assert_eq!(lab.start(req), work);
    assert_eq!(lab.catalog.revision, version);
    let newer = lab.primary.extend(&lab.initial);
    lab.advance(original, &newer);
    assert_eq!(lab.catalog.resolve(access).unwrap().mode, Mode::Historical);
    lab.catalog.apply(Command::Release(access)).unwrap();
    assert_eq!(lab.catalog.plan(original), Err(Error::Protected));
    let proof = lab.prepare(work, Case::Good).unwrap();
    assert_eq!(lab.prepare(work, Case::Good).unwrap(), proof);
    let branch = lab.finish(&proof);
    let version = lab.catalog.revision;
    assert_eq!(lab.finish(&proof), branch);
    assert_eq!(
        lab.catalog.apply(Command::Start(&req)),
        Ok(Applied::Job(Status::Complete(branch)))
    );
    assert_eq!(lab.catalog.revision, version);
    assert_eq!(lab.catalog.work(req.id), Err(Error::Stale));
    let lease = lab.lease(2, branch, 30);
    let view = lab.catalog.resolve(lease).unwrap();
    assert_eq!(view.mode, Mode::Sandbox);
    assert_eq!(view.parent, Some(original));
    assert_eq!(view.checkpoint.stream(), stream(2));
    assert!(view.backup.is_none());
    assert!(proof.image.inventory.isolated);
    assert!(lab.claim(original).is_empty());
    lab.catalog
        .apply(Command::Fence {
            root: newer.root(),
            retire: true,
        })
        .unwrap();
    let keys = lab.claim(newer.root());
    assert_eq!(keys, newer.keys);
    assert!(keys.is_disjoint(&proof.image.keys));
    assert_eq!(lab.catalog.resolve(lease).unwrap(), view);
    let mut later = lab.primary.extend(&proof.image);
    later.inventory.isolated = false;
    let update = |next| Command::Advance {
        previous: branch,
        next,
        retain_until: 0,
    };
    assert_eq!(lab.catalog.apply(update(&later)), Err(Error::Conflict));
    later.inventory.isolated = true;
    lab.advance(branch, &later);
    let child = lab.lease(3, later.root(), 15);
    assert_eq!(lab.catalog.resolve(child).unwrap().mode, Mode::Sandbox);
    assert_eq!(lab.catalog.resolve(child).unwrap().parent, Some(original));
}

#[test]
fn explicit_close_and_current_claim_prevent_the_check_delete_race() {
    let mut lab = Lab::new();
    let base = lab.initial.root();
    let newer = lab.primary.extend(&lab.initial);
    assert_eq!(lab.catalog.plan(base), Err(Error::Protected));
    lab.advance(base, &newer);
    let plan = lab.catalog.plan(base).unwrap();
    let lease = lab.lease(1, base, 5);
    assert_eq!(
        lab.catalog.apply(Command::Claim(plan)),
        Err(Error::Protected)
    );
    assert_eq!(
        lab.catalog.apply(Command::Renew(lease, 5)),
        Err(Error::Conflict)
    );
    let Applied::Lease(new) = lab.catalog.apply(Command::Renew(lease, 10)).unwrap() else {
        panic!()
    };
    assert_eq!(lab.catalog.resolve(lease), Err(Error::Stale));
    assert_eq!(
        lab.catalog.apply(Command::Release(lease)),
        Err(Error::Stale)
    );
    lab.tick(10);
    assert_eq!(lab.catalog.apply(Command::Tick(9)), Err(Error::Stale));
    assert_eq!(lab.catalog.resolve(new), Err(Error::Stale));
    assert_eq!(
        lab.catalog.apply(Command::Renew(new, 11)),
        Err(Error::Stale)
    );
    assert_eq!(lab.catalog.plan(base), Err(Error::Protected));
    lab.catalog.apply(Command::Release(new)).unwrap();
    assert_eq!(lab.catalog.apply(Command::Claim(plan)), Err(Error::Stale));
    assert!(lab.claim(base).is_empty());
    for (n, until, reason) in [
        (1, 12, Error::Conflict),
        (2, 10, Error::Conflict),
        (2, 12, Error::Stale),
    ] {
        assert_eq!(
            lab.catalog.apply(Command::Acquire {
                id: id(n),
                root: base,
                until
            }),
            Err(reason)
        );
    }
    let active = lab.lease(3, newer.root(), 15);
    lab.catalog
        .apply(Command::Fence {
            root: newer.root(),
            retire: false,
        })
        .unwrap();
    assert_eq!(lab.catalog.resolve(active), Err(Error::Stale));
    let next = lab.lease(4, newer.root(), 18);
    lab.catalog
        .apply(Command::Fence {
            root: newer.root(),
            retire: true,
        })
        .unwrap();
    assert_eq!(lab.catalog.resolve(next), Err(Error::Stale));
    assert_eq!(lab.catalog.plan(newer.root()), Err(Error::Protected));
    for old in [active, next] {
        lab.catalog.apply(Command::Release(old)).unwrap();
    }
    assert_eq!(lab.claim(newer.root()), newer.keys);
}

#[test]
fn fencing_or_cancelling_in_flight_copy_never_exposes_it() {
    for retire in [false, true] {
        let mut lab = Lab::new();
        let req = lab.request(100, Target::Branch(stream(2)));
        let work = lab.start(req);
        let sealed = lab.prepare(work, Case::Good).unwrap();
        let mut other = Lab::new();
        let different = other.request(100, Target::Branch(stream(3)));
        assert_eq!(
            other.catalog.apply(Command::Complete(&sealed)),
            Err(Error::Missing)
        );
        other.start(different);
        assert_eq!(
            other.catalog.apply(Command::Complete(&sealed)),
            Err(Error::Stale)
        );
        assert_eq!(
            lab.catalog.apply(Command::Start(&different)),
            Err(Error::Conflict)
        );
        assert_eq!(
            lab.catalog.apply(Command::ConfirmStopped(req.id)),
            Err(Error::Stale)
        );
        lab.catalog
            .apply(Command::Fence {
                root: req.source,
                retire,
            })
            .unwrap();
        assert_eq!(
            lab.catalog.apply(Command::Complete(&sealed)),
            Err(Error::Stale)
        );
        assert_eq!(
            lab.catalog.apply(Command::Stop(req.id)),
            Ok(Applied::Job(Status::Stopping))
        );
        assert_eq!(lab.catalog.plan(req.source), Err(Error::Protected));
        assert_eq!(
            lab.catalog.apply(Command::ConfirmStopped(req.id)),
            Ok(Applied::Job(Status::Cancelled))
        );
        assert_eq!(
            lab.catalog.apply(Command::Complete(&sealed)),
            Err(Error::Stale)
        );
        assert_eq!(
            lab.catalog.apply(Command::Start(&req)),
            Ok(Applied::Job(Status::Cancelled))
        );
        assert!(!lab.catalog.entries.contains_key(&sealed.image.root()));
        if retire {
            assert_eq!(lab.claim(req.source), lab.initial.keys);
        } else {
            let reuse = Request { id: id(101), ..req };
            assert_eq!(
                lab.catalog.apply(Command::Start(&reuse)),
                Err(Error::Conflict)
            );
        }
    }
}

#[test]
fn bad_inputs_projection_drift_and_inherited_outbox_cannot_activate() {
    let mut lab = Lab::new();
    for (n, case) in [
        Case::ChangedSource,
        Case::Refuse,
        Case::OldCut,
        Case::OldRoot,
        Case::InvalidBase,
        Case::Different,
        Case::Outbox,
        Case::RejectTarget,
        Case::StoredOutbox,
        Case::StoredDrift,
    ]
    .into_iter()
    .enumerate()
    {
        let req = lab.request(10 + n as u128, Target::Branch(stream(2 + n as u8)));
        let work = lab.start(req);
        let before = lab.primary.data.borrow().writes;
        let err = lab.prepare(work, case).unwrap_err();
        let staged = matches!(case, Case::StoredOutbox | Case::StoredDrift);
        assert_eq!(
            lab.primary.data.borrow().writes,
            before + if staged { 2 } else { 0 }
        );
        assert_eq!(
            err,
            match case {
                Case::InvalidBase => Error::Archive(ahadb_archive::Error::Source),
                Case::RejectTarget => Error::Archive(ahadb_archive::Error::Audit),
                _ => Error::Corrupt,
            }
        );
        assert_eq!(lab.catalog.work(req.id), Ok(work));
        assert_eq!(lab.catalog.entries.len(), 1);
    }
    let req = lab.request(30, Target::Branch(stream(30)));
    let work = lab.start(req);
    let next_write = lab.primary.data.borrow().writes + 1;
    lab.primary.data.borrow_mut().fail_create = Some((next_write, Fault::Credentials, false));
    assert_eq!(
        lab.prepare(work, Case::Good),
        Err(Error::Archive(ahadb_archive::Error::Storage(
            Fault::Credentials
        )))
    );
    assert_eq!(lab.catalog.work(req.id), Ok(work));
    let before = lab.primary.data.borrow().reads;
    // Two source reads, four destination preparation reads, then the
    // independent activation read. Fail only this final read.
    lab.primary.data.borrow_mut().fail_read = before + 7;
    assert_eq!(
        lab.prepare(work, Case::Good).unwrap_err(),
        Error::Archive(ahadb_archive::Error::Storage(Fault::Credentials))
    );
    let proof = lab.prepare(work, Case::Good).unwrap();
    lab.finish(&proof);
    for wrong_source in [true, false] {
        let mut reader = lab.primary.clone();
        let mut writer = lab.primary.clone();
        let mut source = lab.primary.clone();
        if wrong_source {
            source.vault = id(2);
        }
        let vault = if wrong_source { id(1) } else { id(2) };
        let dest = Destination {
            vault,
            writer: &mut writer,
            reader: &mut reader,
        };
        assert_eq!(
            work.execute(source.source(), dest, &mut Case::Good),
            Err(Error::Conflict)
        );
    }
}

#[test]
fn independent_backup_bootstraps_without_the_primary_and_cannot_enable_gc() {
    let mut lab = Lab::new();
    let request = lab.request(10, Target::Backup);
    let proof = lab.submit(request);
    let key = proof.image.root();
    let lease = lab.lease(42, key, 90);
    let view = lab.catalog.resolve(lease).unwrap();
    assert_eq!(view.mode, Mode::Backup);
    assert_eq!(view.checkpoint, lab.initial.checkpoint);
    let ticket = view.backup.unwrap();
    assert_eq!(ticket.operation, request.id);
    assert_eq!(ticket.vault, key.vault);
    let raw = lab.vault.data.borrow().objects[&ticket.key()].clone();
    assert_eq!(raw.len(), 368);
    for n in 0..raw.len() {
        assert_eq!(ticket.parse(&raw[..n]), None);
    }
    for i in [0, 23, 39, 110, 163, 190, 250] {
        let mut bad = raw.clone();
        bad[i] ^= 1;
        assert_eq!(ticket.parse(&bad), None);
    }
    let mut bad = raw.clone();
    bad[160..164].fill(0);
    assert_eq!(ticket.parse(&bad), None);
    assert!(matches!(
        open_backup(ticket, lab.primary.source(), &mut Case::Good),
        Err(Error::Conflict)
    ));
    let mut fake = ticket;
    fake.digest[0] ^= 1;
    assert_eq!(
        open_backup(fake, lab.vault.source(), &mut Case::Good),
        Err(Error::Corrupt)
    );
    lab.primary.data.borrow_mut().objects.clear();
    let verified = open_backup(ticket, lab.vault.source(), &mut Case::Good).unwrap();
    assert_eq!(verified, proof.image);
    lab.catalog = Catalog::new(id(1), id(2), &verified, 0).unwrap();
    lab.tick(1000);
    assert_eq!(lab.catalog.plan(key), Err(Error::Protected));
    let req = Request {
        id: id(55),
        source: key,
        target: Target::Restore(stream(11)),
        retain_until: 0,
    };
    let copy = lab.submit(req);
    let restored = lab.lease(1, copy.image.root(), 2000);
    assert_eq!(lab.catalog.resolve(restored).unwrap().mode, Mode::Sandbox);
    assert_eq!(copy.image.inventory.business, verified.inventory.business);
    assert!(copy.image.inventory.isolated);
    assert_eq!(copy.image.checkpoint.position().head.cut, 0);
    assert!(copy.image.keys.is_disjoint(&verified.keys));
    assert_eq!(copy.image.checkpoint.stream(), stream(11));
}

#[test]
fn older_backup_cannot_vacuum_the_descendant_or_a_copy_in_progress() {
    let mut lab = Lab::new();
    let base = lab.initial.root();
    let proof = lab.submit(lab.request(1, Target::Backup));
    let first = proof.image.root();
    let collision = lab.request(2, Target::Backup);
    assert_eq!(
        lab.catalog.apply(Command::Start(&collision)),
        Err(Error::Conflict)
    );
    lab.tick(9);
    assert_eq!(lab.catalog.plan(first), Err(Error::Protected));
    let next = lab.primary.extend(&lab.initial);
    lab.advance(base, &next);
    let work = lab.start(Request {
        id: id(3),
        source: next.root(),
        target: Target::Backup,
        retain_until: 40,
    });
    lab.tick(10);
    assert_eq!(lab.catalog.plan(first), Err(Error::Protected));
    let sealed = lab.prepare(work, Case::Good).unwrap();
    let key = lab.finish(&sealed);
    let old = lab.claim(first);
    assert_eq!(old, BTreeSet::from([proof.image.ticket.unwrap().key()]));
    for name in old {
        lab.vault.data.borrow_mut().objects.remove(&name).unwrap();
    }
    let ticket = sealed.image.ticket.unwrap();
    assert_eq!(
        open_backup(ticket, lab.vault.source(), &mut Case::Good).unwrap(),
        sealed.image
    );
    assert_eq!(lab.catalog.plan(key), Err(Error::Protected));
    lab.tick(41);
    assert_eq!(lab.claim(key), sealed.image.keys);
    let next_again = lab.primary.extend(&next);
    lab.advance(next.root(), &next_again);
    let req = Request {
        id: id(5),
        source: next_again.root(),
        target: Target::Backup,
        retain_until: 60,
    };
    assert_eq!(
        lab.catalog.apply(Command::Start(&req)),
        Err(Error::Conflict)
    );
    assert!(lab.claim(base).is_empty());
    assert!(lab.claim(next.root()).is_empty());
}

#[test]
fn backup_retries_are_exact_and_bootstrap_is_last() {
    for n in 1..=3 {
        for (fault, after, expected) in [
            (
                Fault::Credentials,
                false,
                Some(Error::Storage(Fault::Credentials)),
            ),
            (
                Fault::Timeout,
                false,
                Some(Error::Unconfirmed(Fault::Missing)),
            ),
            (Fault::Timeout, true, None),
        ] {
            let mut lab = Lab::new();
            let work = lab.start(lab.request(1, Target::Backup));
            lab.vault.data.borrow_mut().fail_create = Some((n, fault, after));
            let result = lab.prepare(work, Case::Good);
            assert_eq!(result.as_ref().err().copied(), expected);
            assert_eq!(lab.catalog.entries.len(), 1);
            if expected.is_some() {
                assert_eq!(lab.vault.data.borrow().objects.len(), n - 1);
                assert!(
                    !lab.vault
                        .data
                        .borrow()
                        .objects
                        .keys()
                        .any(|k| k.starts_with("ahadb/backup/"))
                );
            }
            let proof = lab.prepare(work, Case::Good).unwrap();
            if let Ok(first) = result {
                assert_eq!(first, proof);
            }
            assert_eq!(lab.vault.data.borrow().objects.len(), 3);
            let ticket = proof.image.ticket.unwrap();
            let key = ticket.key();
            let before = lab.vault.data.borrow().objects[&key].clone();
            lab.vault.data.borrow_mut().objects.get_mut(&key).unwrap()[0] ^= 1;
            assert_eq!(lab.prepare(work, Case::Good), Err(Error::Corrupt));
            assert_ne!(lab.vault.data.borrow().objects[&key], before);
        }
    }
    for n in 1..=6 {
        let mut lab = Lab::new();
        let work = lab.start(lab.request(1, Target::Backup));
        lab.vault.data.borrow_mut().fail_read = n;
        assert!(lab.prepare(work, Case::Good).is_err());
        assert_eq!(lab.catalog.entries.len(), 1);
        lab.prepare(work, Case::Good).unwrap();
    }
    let mut lab = Lab::new();
    let work = lab.start(lab.request(1, Target::Backup));
    let reads = lab.primary.data.borrow().reads;
    lab.primary.data.borrow_mut().short = reads + 1;
    assert_eq!(
        lab.prepare(work, Case::Good),
        Err(Error::Archive(ahadb_archive::Error::Storage(
            Fault::Unavailable
        )))
    );
    lab.primary.data.borrow_mut().fail_read = reads + 2;
    assert!(lab.prepare(work, Case::Good).is_err());
    assert!(lab.vault.data.borrow().objects.is_empty());
    let sealed = lab.prepare(work, Case::Good).unwrap();
    lab.tick(10);
    assert_eq!(
        lab.catalog.apply(Command::Complete(&sealed)),
        Err(Error::Stale)
    );
    let next_read = lab.vault.data.borrow().reads + 1;
    lab.vault.data.borrow_mut().short = next_read;
    let ticket = sealed.image.ticket.unwrap();
    assert_eq!(
        open_backup(ticket, lab.vault.source(), &mut Case::Good),
        Err(Error::Corrupt)
    );
    let key = ticket.key();
    let mut bad = ticket;
    let mut backend = lab.vault.data.borrow_mut();
    let raw = backend.objects.get_mut(&key).unwrap();
    raw[0] ^= 1;
    use sha2::{Digest as _, Sha256};
    bad.digest = Sha256::digest(raw).into();
    drop(backend);
    assert_eq!(
        open_backup(bad, lab.vault.source(), &mut Case::Good),
        Err(Error::Corrupt)
    );
}

#[test]
fn namespace_progress_and_role_mismatches_are_refused_without_mutation() {
    let mut lab = Lab::new();
    let here = lab.initial.root();
    assert!(matches!(
        Catalog::new(id(1), id(1), &lab.initial, 0),
        Err(Error::Conflict)
    ));
    assert!(matches!(
        Catalog::new(id(2), id(3), &lab.initial, 0),
        Err(Error::Conflict)
    ));
    let unknown = Root {
        vault: id(1),
        digest: [0; 32],
    };
    assert_eq!(lab.catalog.plan(unknown), Err(Error::Missing));
    assert_eq!(
        lab.catalog.apply(Command::Stop(id(55))),
        Err(Error::Missing)
    );
    assert_eq!(
        lab.catalog.apply(Command::Acquire {
            id: id(1),
            root: unknown,
            until: 2
        }),
        Err(Error::Missing)
    );
    assert_eq!(
        lab.catalog.apply(Command::Fence {
            root: unknown,
            retire: true
        }),
        Err(Error::Missing)
    );
    assert_eq!(
        lab.catalog.apply(Command::Start(&Request {
            source: unknown,
            ..lab.request(1, Target::Backup)
        })),
        Err(Error::Missing)
    );
    for n in 0..5 {
        let mut target = stream(2);
        match n {
            0 => target.scope = stream(1).scope,
            1 => target.physical_generation = stream(1).physical_generation,
            2 => target.profile[0] ^= 1,
            3 => target.key_version = stream(1).key_version,
            _ => {}
        }
        let kind = if n == 4 {
            Target::Restore(target)
        } else {
            Target::Branch(target)
        };
        let req = lab.request(2, kind);
        assert_eq!(
            lab.catalog.apply(Command::Start(&req)),
            Err(Error::Conflict)
        );
    }
    assert_eq!(lab.catalog.revision, 0);
    let backup = lab.submit(lab.request(2, Target::Backup));
    let key = backup.image.root();
    for target in [Target::Branch(stream(3)), Target::Backup] {
        let req = Request {
            source: key,
            ..lab.request(3, target)
        };
        assert_eq!(
            lab.catalog.apply(Command::Start(&req)),
            Err(Error::Conflict)
        );
    }
    let later = lab.primary.extend(&lab.initial);
    let mut unrelated = base(stream(1));
    unrelated.head.index += 1;
    let divergent = lab.primary.snapshot(stream(1), unrelated);
    let foreign = lab.primary.snapshot(stream(10), base(stream(10)));
    for (old, new, err) in [
        (unknown, &later, Error::Missing),
        (key, &later, Error::Conflict),
        (here, &backup.image, Error::Conflict),
        (here, &foreign, Error::Conflict),
        (here, &lab.initial, Error::Conflict),
        (here, &divergent, Error::Conflict),
    ] {
        assert_eq!(
            lab.catalog.apply(Command::Advance {
                previous: old,
                next: new,
                retain_until: 0
            }),
            Err(err)
        );
    }
    assert_eq!(lab.catalog.admit(&lab.initial), Err(Error::Conflict));
    let mut late = lab.start(Request {
        id: id(4),
        source: key,
        target: Target::Restore(stream(5)),
        retain_until: 10,
    });
    late.source = later.checkpoint;
    assert_eq!(lab.prepare(late, Case::Good), Err(Error::Corrupt));
    lab.tick(10);
    let req = lab.request(3, Target::Backup);
    assert_eq!(
        lab.catalog.apply(Command::Start(&req)),
        Err(Error::Conflict)
    );
}

#[test]
fn all_lifetime_quotas_fail_closed_with_no_id_reuse() {
    let mut lab = Lab::new();
    let here = lab.initial.root();
    for n in 1..=MAX_LEASES {
        let lease = lab.lease(n as u128, here, 50);
        lab.catalog.apply(Command::Release(lease)).unwrap();
    }
    assert_eq!(
        lab.catalog.apply(Command::Acquire {
            id: id(300),
            root: here,
            until: 50
        }),
        Err(Error::Limit)
    );
    for n in 1..MAX_ROOTS {
        lab.start(lab.request(n as u128, Target::Branch(stream(n as u8 + 1))));
    }
    let extra = lab.request(999, Target::Branch(stream(200)));
    assert_eq!(lab.catalog.apply(Command::Start(&extra)), Err(Error::Limit));
    let later = lab.primary.extend(&lab.initial);
    assert_eq!(
        lab.catalog.apply(Command::Advance {
            previous: here,
            next: &later,
            retain_until: 0
        }),
        Err(Error::Limit)
    );
    for n in 1..=MAX_JOBS {
        let op = id(n as u128);
        if n >= MAX_ROOTS {
            lab.start(lab.request(n as u128, Target::Branch(stream(n as u8 + 1))));
        }
        lab.catalog.apply(Command::Stop(op)).unwrap();
        lab.catalog.apply(Command::ConfirmStopped(op)).unwrap();
    }
    assert_eq!(lab.catalog.apply(Command::Start(&extra)), Err(Error::Limit));
    lab.catalog.revision = u64::MAX;
    assert_eq!(lab.catalog.apply(Command::Tick(1)), Err(Error::Limit));
    assert_eq!(lab.catalog.now, 0);
}

#[test]
fn a_previously_claimed_dependency_blocks_late_advance_and_install() {
    let mut lab = Lab::new();
    let previous = lab.initial.root();
    let next = lab.primary.extend(&lab.initial);
    let key = next
        .keys
        .difference(&lab.initial.keys)
        .next()
        .unwrap()
        .clone();
    // A replayed permanent claim can outlive the removed physical key.
    lab.catalog.claimed.insert((id(1), key));
    assert_eq!(
        lab.catalog.apply(Command::Advance {
            previous,
            next: &next,
            retain_until: 0
        }),
        Err(Error::Conflict)
    );
    let work = lab.start(lab.request(2, Target::Branch(stream(2))));
    let proof = lab.prepare(work, Case::Good).unwrap();
    lab.catalog
        .claimed
        .insert((id(1), proof.image.keys.first().unwrap().clone()));
    assert_eq!(
        lab.catalog.apply(Command::Complete(&proof)),
        Err(Error::Conflict)
    );
    assert_eq!(lab.catalog.entries.len(), 1);
    assert_eq!(lab.catalog.work(id(2)), Ok(work));
    let mut profile = Case::Good;
    let mut writer = lab.primary.clone();
    let mut reader = lab.primary.clone();
    let target = stream(3);
    let seed = base(target);
    let decided = seed.position(target).unwrap();
    let prefix = Prefix {
        stream: target,
        committed: 40,
        decided,
    };
    let mut worker = Worker {
        writer: &mut writer,
        reader: &mut reader,
        audit: &mut profile,
    };
    let raw = Archive::new(target)
        .archive_base(&mut worker, prefix, &seed)
        .unwrap();
    let mut dest = Destination {
        vault: id(1),
        writer: &mut writer,
        reader: &mut reader,
    };
    let wrong = Prefix {
        stream: stream(4),
        ..prefix
    };
    assert_eq!(
        dest.verify_base(wrong, &raw, &mut profile),
        Err(Error::Archive(ahadb_archive::Error::Conflict))
    );
}

#[test]
fn pending_branch_and_primary_revocation_do_not_own_independent_vault_keys() {
    let mut lab = Lab::new();
    let original = lab.initial.root();
    let copy = lab.submit(lab.request(10, Target::Backup));
    let key = copy.image.root();
    let backup_access = lab.lease(1, key, 20);
    let mut fetch = lab.start(Request {
        id: id(2),
        source: key,
        target: Target::Restore(stream(2)),
        retain_until: 0,
    });
    fetch.ticket.as_mut().unwrap().digest[0] ^= 1;
    assert_eq!(lab.prepare(fetch, Case::Good), Err(Error::Corrupt));
    lab.catalog.apply(Command::Stop(id(2))).unwrap();
    lab.catalog.apply(Command::ConfirmStopped(id(2))).unwrap();
    lab.catalog
        .apply(Command::Fence {
            root: original,
            retire: false,
        })
        .unwrap();
    assert_eq!(
        lab.catalog.resolve(backup_access).unwrap().mode,
        Mode::Backup
    );
    lab.catalog.apply(Command::Release(backup_access)).unwrap();
    let newer = lab.primary.extend(&lab.initial);
    lab.advance(original, &newer);
    lab.start(Request {
        id: id(3),
        source: newer.root(),
        target: Target::Branch(stream(3)),
        retain_until: 0,
    });
    lab.tick(12);
    assert!(lab.claim(original).is_empty());
    assert_eq!(lab.claim(key), copy.image.keys);
}
