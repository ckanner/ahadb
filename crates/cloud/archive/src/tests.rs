#![cfg(test)]

use super::*;
use std::{
    cell::RefCell,
    collections::{BTreeMap, btree_map::Entry},
    rc::Rc,
};

fn stream() -> Stream {
    Stream {
        scope: [1; 32],
        group: 2.try_into().unwrap(),
        incarnation: 3.try_into().unwrap(),
        physical_generation: 4.try_into().unwrap(),
        profile: [5; 32],
        key_version: 6.try_into().unwrap(),
    }
}

fn base() -> Base {
    Base {
        head: Head {
            index: 40,
            term: 7,
            cut: 3,
            root: [8; 32],
        },
        image: b"img".to_vec(),
        state: b"ctrl".to_vec(),
    }
}

fn approved() -> Record {
    Record {
        index: 41,
        term: 8,
        kind: Kind::Approved {
            previous: [8; 32],
            root: [9; 32],
        },
        command: b"delta".to_vec(),
        outcome: b"reply".to_vec(),
    }
}

fn record(index: u64, kind: Kind) -> Record {
    Record {
        index,
        term: 8,
        kind,
        command: vec![7; 32],
        outcome: if kind == Kind::Rejected {
            vec![8]
        } else {
            vec![]
        },
    }
}

fn sequence() -> Vec<Record> {
    vec![
        approved(),
        record(42, Kind::Rejected),
        record(43, Kind::Configuration),
        record(44, Kind::OtherScope),
        record(45, Kind::Control),
        record(46, Kind::ArchiveProgress),
        Record {
            index: 47,
            kind: Kind::Approved {
                previous: [9; 32],
                root: [10; 32],
            },
            ..approved()
        },
    ]
}

fn source(position: Position) -> Prefix {
    Prefix {
        stream: stream(),
        committed: u64::MAX,
        decided: position,
    }
}

type Objects = Rc<RefCell<BTreeMap<String, Vec<u8>>>>;

#[derive(Default)]
struct Writer {
    objects: Objects,
    attempts: Vec<String>,
    fail: Option<(usize, Fault, bool)>,
}

impl Create for Writer {
    fn create_if_absent(
        &mut self,
        key: &str,
        bytes: &[u8],
    ) -> std::result::Result<Creation, Fault> {
        self.attempts.push(key.into());
        let fault = self.fail.filter(|f| f.0 == self.attempts.len());
        if let Some((_, why, false)) = fault {
            return Err(why);
        }
        let result = match self.objects.borrow_mut().entry(key.into()) {
            Entry::Occupied(_) => Creation::Exists,
            Entry::Vacant(new) => {
                new.insert(bytes.to_vec());
                Creation::Created
            }
        };
        fault.map_or(Ok(result), |f| Err(f.1))
    }
}

#[derive(Default)]
struct Reader {
    objects: Objects,
    attempts: usize,
    fail: Option<(usize, Fault)>,
}

impl Get for Reader {
    fn get_exact(&mut self, key: &str, length: usize) -> std::result::Result<Vec<u8>, Fault> {
        assert!(length <= MAX_PAYLOAD);
        self.attempts += 1;
        if let Some((_, fault)) = self.fail.filter(|f| f.0 == self.attempts) {
            return Err(fault);
        }
        self.objects
            .borrow()
            .get(key)
            .cloned()
            .ok_or(Fault::Missing)
    }
}

#[derive(Default)]
struct Gate {
    reject: bool,
    calls: usize,
}

impl Audit for Gate {
    fn accepts(&mut self, recovered: &Recovery) -> bool {
        self.calls += 1;
        assert_eq!(
            recovered.base.head.index + recovered.records.len() as u64,
            recovered.position.head.index
        );
        !self.reject
    }
}

struct Store {
    writer: Writer,
    reader: Reader,
    gate: Gate,
}

impl Store {
    fn new() -> Self {
        let writer = Writer::default();
        let reader = Reader {
            objects: writer.objects.clone(),
            ..Reader::default()
        };
        Self {
            writer,
            reader,
            gate: Gate::default(),
        }
    }

    fn worker(&mut self) -> Worker<'_> {
        Worker {
            writer: &mut self.writer,
            reader: &mut self.reader,
            audit: &mut self.gate,
        }
    }

    fn begin(&mut self, a: &mut Archive, seed: &Base) -> Verified {
        let prefix = source(seed.position(stream()).unwrap());
        let proof = a.archive_base(&mut self.worker(), prefix, seed).unwrap();
        assert_eq!(a.checkpoint(), None);
        a.install(prefix, &proof).unwrap();
        assert_eq!(a.checkpoint(), Some(proof.next));
        proof
    }

    fn append(&mut self, a: &mut Archive, batch: &[Record]) -> Verified {
        let before = a.checkpoint().unwrap();
        let prefix = source(before.position().advance(batch).unwrap());
        let proof = a
            .archive_segment(&mut self.worker(), prefix, batch)
            .unwrap();
        assert_eq!(a.checkpoint(), Some(before));
        a.install(prefix, &proof).unwrap();
        assert_eq!(a.checkpoint(), Some(proof.next));
        proof
    }

    fn recover(&mut self, cp: Checkpoint) -> Result<Recovery> {
        Archive::resume(cp).restore(&mut self.reader, &mut self.gate, source(cp.position), &[])
    }

    fn data(&self, key: &str) -> Vec<u8> {
        self.writer.objects.borrow()[key].clone()
    }

    fn replace(&mut self, key: &str, bytes: Vec<u8>) {
        self.writer.objects.borrow_mut().insert(key.into(), bytes);
    }
}

#[test]
fn format_v1_matches_independently_encoded_bytes() {
    // Vectors calculated with a second implementation using Python struct.pack.
    let mut store = Store::new();
    let mut archive = Archive::new(stream());
    let first = store.begin(&mut archive, &base()).next;
    let second = store.append(&mut archive, &[approved()]).next;
    assert_eq!(
        hex(stream().digest()),
        "abc4dc99f843dacbf0cc316295ea055709a5064ac0df18641ae325691579e8ed"
    );
    assert_eq!(
        hex(first.digest()),
        "668c666baaa2e88581970bf9305e6eb7851c5dffe9abad8159cc89d530882560"
    );
    assert_eq!(
        hex(second.digest()),
        "d521b29f02c07581dbf38e99a4336d65f347e3cc55a8e8547df8ec69667d7bf2"
    );
    for (key, suffix) in store.writer.attempts.iter().zip([
        "payload/f438f1a4d16d21f16c654bdf933c3c3da00b445bd2bc43706633c2839801b3d5",
        "manifest/24f98a3973caeffb21a8f5ded267927c7976f22e98dd94bd069a066cd654c618",
        "payload/aa59158be7bb845d432f56a1c530da9d2d0af704fe4c132627bef976fdec5cb7",
        "manifest/a65818ec7a993789ffdbeceb59a11b307ba6ea04a9b8ee1c5499721429d5908a",
    ]) {
        assert_eq!(
            *key,
            format!("ahadb/archive/1/{}/{suffix}", hex(stream().digest()))
        );
    }
    let encoded = second.encode();
    assert_eq!(encoded.len(), 172);
    assert_eq!(
        Checkpoint::decode(stream(), second.digest(), &encoded),
        Ok(second)
    );
    for i in 0..encoded.len() {
        assert_eq!(
            Checkpoint::decode(stream(), second.digest(), &encoded[..i]),
            Err(Error::Corrupt)
        );
    }
    for i in 0..encoded.len() {
        let mut changed = encoded.clone();
        changed[i] ^= 1;
        assert!(Checkpoint::decode(stream(), second.digest(), &changed).is_err());
    }
    let mut extra = encoded;
    extra.push(0);
    assert_eq!(
        Checkpoint::decode(stream(), second.digest(), &extra),
        Err(Error::Corrupt)
    );
    assert_eq!(
        Checkpoint::decode(stream(), second.digest(), &first.encode()),
        Err(Error::Corrupt)
    );
    let raw = store.data(&first.directory().key);
    assert_eq!(raw.len(), 197);
    for n in 0..raw.len() {
        assert!(Manifest::decode(stream(), true, &raw[..n]).is_err());
    }
    let mut tail = raw;
    tail.push(1);
    assert!(Manifest::decode(stream(), true, &tail).is_err());
}

#[test]
fn physical_and_logical_progress_replay_and_pinned_prefixes_are_distinct() {
    let mut store = Store::new();
    let mut a = Archive::new(stream());
    let all = sequence();
    let initial = store.begin(&mut a, &base());
    let first = store.append(&mut a, &all[..5]);
    let pinned = first.next;
    assert_eq!(
        pinned.position().head,
        Head {
            index: 45,
            term: 8,
            cut: 4,
            root: [9; 32]
        }
    );
    let p = source(pinned.position().advance(&all[5..6]).unwrap());
    let writes = store.writer.attempts.len();
    assert_eq!(
        a.archive_segment(&mut store.worker(), p, &all[5..6]),
        Err(Error::ProgressOnly)
    );
    assert_eq!(
        a.archive_segment(&mut store.worker(), p, &[]),
        Err(Error::ProgressOnly)
    );
    assert_eq!(store.writer.attempts.len(), writes);
    assert_eq!(a.checkpoint(), Some(pinned));
    let with_progress = a
        .restore(&mut store.reader, &mut store.gate, p, &all[5..6])
        .unwrap();
    assert_eq!(with_progress.records, &all[..6]);
    let final_proof = store.append(&mut a, &all[5..]);
    let tip = final_proof.next;
    let end = initial.next.position().advance(&all).unwrap();
    assert_eq!(tip.position(), end);
    assert_eq!(
        end.head,
        Head {
            index: 47,
            term: 8,
            cut: 5,
            root: [10; 32]
        }
    );
    let prefix = source(end);
    assert_eq!(a.install(prefix, &final_proof), Ok(()));
    assert_eq!(
        a.install(source(pinned.position()), &first),
        Err(Error::Conflict)
    );
    assert_eq!(
        a.install(source(initial.next.position()), &initial),
        Err(Error::Conflict)
    );
    assert_eq!(a.checkpoint(), Some(tip));
    let recovered = store.recover(tip).unwrap();
    assert_eq!(tip.stream(), recovered.stream);
    assert_eq!(
        tip.object_bytes(),
        recovered.references.iter().map(|r| r.bytes).sum::<usize>()
    );
    assert_eq!(recovered.base, base());
    assert_eq!(recovered.position, end);
    assert_eq!(recovered.records, all);
    assert_eq!(recovered.references.len(), 6);
    for item in &recovered.references {
        assert_eq!(item.bytes, store.data(&item.key).len());
    }
    let snapshot = Checkpoint::decode(stream(), pinned.digest(), &pinned.encode()).unwrap();
    let frozen = store.recover(snapshot).unwrap();
    assert_eq!(frozen.records, &all[..5]);
    assert_eq!(frozen.references.len(), 4);
    let branch = Archive::resume(snapshot);
    let overshoot = [all[5].clone(), all[6].clone(), record(48, Kind::Control)];
    assert_eq!(
        branch.restore(&mut store.reader, &mut store.gate, prefix, &overshoot),
        Err(Error::Source)
    );
    let from_tail = branch
        .restore(&mut store.reader, &mut store.gate, prefix, &all[5..])
        .unwrap();
    assert_eq!(from_tail.records, recovered.records);
    assert_eq!(from_tail.position, recovered.position);
    assert_eq!(from_tail.references, frozen.references);
    assert_eq!(branch.checkpoint(), Some(pinned));
    let mut fork = Archive::resume(initial.next);
    assert_eq!(fork.install(prefix, &final_proof), Err(Error::Conflict));
    let alternate = store.append(&mut fork, &all);
    assert_eq!(alternate.next.position(), end);
    assert_ne!(alternate.next.manifest, tip.manifest);
    assert_eq!(a.install(prefix, &alternate), Err(Error::Conflict));
    assert_eq!(a.checkpoint(), Some(tip));
}

#[test]
fn receipts_are_bound_to_all_namespace_fields_and_the_decided_source() {
    let mut store = Store::new();
    let mut a = Archive::new(stream());
    let seed = base();
    let start = seed.position(stream()).unwrap();
    let prefix = source(start);
    assert_eq!(
        a.restore(&mut store.reader, &mut store.gate, prefix, &[]),
        Err(Error::Conflict)
    );
    assert_eq!(
        a.archive_segment(&mut store.worker(), prefix, &[approved()]),
        Err(Error::Conflict)
    );
    let proof = store.begin(&mut a, &seed);
    assert_eq!(
        a.archive_base(&mut store.worker(), prefix, &seed),
        Err(Error::Conflict)
    );
    for field in 0..6 {
        let mut other = stream();
        match field {
            0 => other.scope[2] += 1,
            1 => other.group = 22.try_into().unwrap(),
            2 => other.incarnation = 23.try_into().unwrap(),
            3 => other.physical_generation = 24.try_into().unwrap(),
            4 => other.profile[4] += 1,
            _ => other.key_version = 25.try_into().unwrap(),
        }
        let mut fork = Archive::new(other);
        assert_ne!(seed.position(other).unwrap(), start);
        assert_eq!(fork.install(prefix, &proof), Err(Error::Source));
        assert_eq!(
            fork.install(
                Prefix {
                    stream: other,
                    ..prefix
                },
                &proof
            ),
            Err(Error::Conflict)
        );
        assert_eq!(fork.checkpoint(), None);
        assert_eq!(
            Checkpoint::decode(other, proof.next.digest(), &proof.next.encode()),
            Err(Error::Corrupt)
        );
    }
    let all = sequence();
    let prefix = source(start.advance(&all).unwrap());
    for field in 0..5 {
        let mut wrong = prefix;
        match field {
            0 => wrong.committed = wrong.decided.head.index - 1,
            1 => wrong.decided.head.term += 1,
            2 => wrong.decided.head.root[0] ^= 1,
            3 => wrong.decided.head.cut -= 1,
            _ => wrong.decided.history[0] ^= 1,
        }
        assert_eq!(
            a.archive_segment(&mut store.worker(), wrong, &all),
            Err(Error::Source)
        );
    }
    for n in 0..all.len() {
        let mut changed = all.clone();
        changed[n].command[0] ^= 1;
        assert_eq!(
            a.archive_segment(&mut store.worker(), prefix, &changed),
            Err(Error::Source)
        );
    }
    let reads = store.reader.attempts;
    let mut changed = all.clone();
    changed[0].outcome[0] ^= 1;
    for tail in [&changed[..], &all[..6], &all[1..]] {
        assert_eq!(
            a.restore(&mut store.reader, &mut store.gate, prefix, tail),
            Err(Error::Source)
        );
    }
    assert_eq!(store.reader.attempts, reads);
    assert_eq!(store.writer.attempts.len(), 2);
    let proof = a
        .archive_segment(&mut store.worker(), prefix, &all)
        .unwrap();
    let old = a.checkpoint();
    assert_eq!(
        a.install(
            Prefix {
                committed: 46,
                ..prefix
            },
            &proof
        ),
        Err(Error::Source)
    );
    assert_eq!(a.checkpoint(), old);
    a.install(
        Prefix {
            committed: 47,
            ..prefix
        },
        &proof,
    )
    .unwrap();
    assert_eq!(
        a.restore(&mut store.reader, &mut store.gate, source(start), &[]),
        Err(Error::Source)
    );
}

#[test]
fn unknown_outcomes_are_resolved_in_place_and_failed_attempts_do_not_publish() {
    let seed = base();
    let prefix = source(seed.position(stream()).unwrap());
    for at in 1..=2 {
        for (fault, durable, expected) in [
            (
                Fault::Timeout,
                false,
                Some(Error::Unconfirmed(Fault::Missing)),
            ),
            (Fault::Timeout, true, None),
            (
                Fault::Credentials,
                false,
                Some(Error::Storage(Fault::Credentials)),
            ),
            (
                Fault::Throttled,
                false,
                Some(Error::Storage(Fault::Throttled)),
            ),
            (
                Fault::Unavailable,
                false,
                Some(Error::Storage(Fault::Unavailable)),
            ),
        ] {
            let mut store = Store::new();
            let mut a = Archive::new(stream());
            store.writer.fail = Some((at, fault, durable));
            let result = a.archive_base(&mut store.worker(), prefix, &seed);
            assert_eq!(result.as_ref().err().copied(), expected);
            assert_eq!(a.checkpoint(), None);
            let keys = store.writer.attempts.clone();
            if expected.is_some() {
                assert_eq!(keys.len(), at);
                assert_eq!(store.gate.calls, 0);
                assert_eq!(store.writer.objects.borrow().len(), at - 1);
            }
            let next = store.begin(&mut a, &seed);
            if let Ok(proof) = result {
                assert_eq!(next, proof);
            }
            assert_eq!(&store.writer.attempts[keys.len()..2 * keys.len()], &keys);
            assert_eq!(store.writer.objects.borrow().len(), 2);
            let key = &keys[at - 1];
            let mut bad = store.data(key);
            bad[0] ^= 1;
            store.replace(key, bad.clone());
            assert_eq!(
                Archive::new(stream()).archive_base(&mut store.worker(), prefix, &seed),
                Err(Error::Corrupt)
            );
            assert_eq!(store.data(key), bad);
        }
    }
    for read in 1..=4 {
        let mut store = Store::new();
        let a = Archive::new(stream());
        store.reader.fail = Some((read, Fault::Timeout));
        assert_eq!(
            a.archive_base(&mut store.worker(), prefix, &seed),
            Err(Error::Storage(Fault::Timeout))
        );
        assert_eq!(store.gate.calls, 0);
        assert_eq!(a.checkpoint(), None);
        assert_eq!(store.writer.attempts.len(), read.min(2));
        let proof = a.archive_base(&mut store.worker(), prefix, &seed).unwrap();
        assert_eq!(store.gate.calls, 1);
        assert_eq!(proof.next.position(), prefix.decided);
    }
    let mut store = Store::new();
    let mut a = Archive::new(stream());
    store.writer.fail = Some((1, Fault::Timeout, true));
    store.reader.fail = Some((1, Fault::Credentials));
    assert_eq!(
        a.archive_base(&mut store.worker(), prefix, &seed),
        Err(Error::Unconfirmed(Fault::Credentials))
    );
    store.gate.reject = true;
    assert_eq!(
        a.archive_base(&mut store.worker(), prefix, &seed),
        Err(Error::Audit)
    );
    assert_eq!(a.checkpoint(), None);
    store.gate.reject = false;
    let cp = store.begin(&mut a, &seed).next;
    store.gate.reject = true;
    let batch = [approved()];
    let end = source(cp.position().advance(&batch).unwrap());
    assert_eq!(
        a.archive_segment(&mut store.worker(), end, &batch),
        Err(Error::Audit)
    );
    assert_eq!(a.checkpoint(), Some(cp));
    assert_eq!(store.recover(cp), Err(Error::Audit));
}

#[test]
fn every_object_is_required_even_when_extending_a_known_prefix() {
    let mut store = Store::new();
    let mut a = Archive::new(stream());
    store.begin(&mut a, &base());
    let all = sequence();
    store.append(&mut a, &all[..3]);
    let cp = store.append(&mut a, &all[3..5]).next;
    let end = source(cp.position().advance(&all[5..]).unwrap());
    let calls = store.gate.calls;
    for key in store.writer.attempts.clone() {
        let bytes = store.writer.objects.borrow_mut().remove(&key).unwrap();
        assert_eq!(store.recover(cp), Err(Error::Storage(Fault::Missing)));
        assert_eq!(
            a.archive_segment(&mut store.worker(), end, &all[5..]),
            Err(Error::Storage(Fault::Missing))
        );
        let mut damaged = bytes.clone();
        damaged[0] ^= 1;
        store.replace(&key, damaged.clone());
        assert_eq!(store.recover(cp), Err(Error::Corrupt));
        assert_eq!(
            a.archive_segment(&mut store.worker(), end, &all[5..]),
            Err(Error::Corrupt)
        );
        damaged.push(0);
        store.replace(&key, damaged);
        assert_eq!(store.recover(cp), Err(Error::Corrupt));
        store.replace(&key, bytes);
        assert_eq!(a.checkpoint(), Some(cp));
    }
    assert_eq!(store.gate.calls, calls);
    let tip = store.append(&mut a, &all[5..]).next;
    assert_eq!(store.recover(tip).unwrap().records, all);
}

#[test]
fn invalid_inputs_cannot_reach_storage() {
    let mut store = Store::new();
    let mut a = Archive::new(stream());
    let start = base().position(stream()).unwrap();
    for n in 0..6 {
        let mut b = base();
        match n {
            0 => b.head.index = 0,
            1 => b.head.term = 0,
            2 => b.image.clear(),
            3 => b.state.clear(),
            4 => b.image.resize(MAX_PAYLOAD, 0),
            _ => b.state.resize(MAX_PAYLOAD, 0),
        }
        let error = if n < 4 { Error::Source } else { Error::Limit };
        assert_eq!(b.position(stream()), Err(error));
        assert_eq!(
            a.archive_base(&mut store.worker(), source(start), &b),
            Err(error)
        );
    }
    assert!(store.writer.attempts.is_empty());
    store.begin(&mut a, &base());
    for n in 0..12 {
        let mut r = approved();
        match n {
            0 => r.index = 42,
            1 => r.index = 40,
            2 => r.term = 6,
            3 => r.command.clear(),
            4 => r.outcome.clear(),
            5 => {
                r.kind = Kind::Approved {
                    previous: [1; 32],
                    root: [9; 32],
                }
            }
            6 => {
                r.kind = Kind::Approved {
                    previous: [8; 32],
                    root: [8; 32],
                }
            }
            7 => {
                r.kind = Kind::OtherScope;
                r.outcome.clear();
            }
            8 => {
                r.kind = Kind::OtherScope;
                r.command = vec![4; 32];
            }
            9 => {
                r.kind = Kind::Rejected;
                r.outcome.clear();
            }
            10 => r.command.resize(MAX_PAYLOAD, 0),
            _ => r.outcome.resize(MAX_PAYLOAD, 0),
        }
        // Isolate the record validator from the separate end-position check.
        let error = if n < 10 { Error::Source } else { Error::Limit };
        assert_eq!(start.advance(std::slice::from_ref(&r)), Err(error));
        assert_eq!(
            a.archive_segment(&mut store.worker(), source(start), &[r]),
            Err(error)
        );
    }
    let too_many = vec![approved(); MAX_BATCH + 1];
    assert_eq!(
        a.archive_segment(&mut store.worker(), source(start), &too_many),
        Err(Error::Limit)
    );
    assert_eq!(
        a.restore(&mut store.reader, &mut store.gate, source(start), &too_many),
        Err(Error::Limit)
    );
    let mut saturated = start;
    saturated.head.cut = u64::MAX;
    assert_eq!(saturated.advance(&[approved()]), Err(Error::Limit));
    saturated.head.index = u64::MAX;
    assert_eq!(
        saturated.advance(&[Record {
            index: 0,
            ..approved()
        }]),
        Err(Error::Source)
    );
    assert_eq!(store.writer.attempts.len(), 2);
}

#[test]
fn admission_is_bounded_before_creating_an_object_or_recovering_a_tail() {
    for (rounds, count, full) in [
        (MAX_ROUNDS, 1, false),
        (1 + MAX_RECORDS / MAX_BATCH, MAX_BATCH, false),
        (MAX_BYTES / MAX_PAYLOAD, 1, true),
    ] {
        let mut store = Store::new();
        let mut a = Archive::new(stream());
        let mut seed = base();
        if full {
            seed.image
                .resize(MAX_PAYLOAD - 41 - 56 - 8 - seed.state.len(), 1);
        }
        store.begin(&mut a, &seed);
        for _ in 1..rounds {
            let index = a.checkpoint().unwrap().position().head.index;
            let mut batch: Vec<_> = (1..=count)
                .map(|offset| record(index + offset as u64, Kind::Control))
                .collect();
            if full {
                batch[0].command.resize(MAX_PAYLOAD - 41 - 17 - 8, 1);
            }
            store.append(&mut a, &batch);
        }
        let cp = a.checkpoint().unwrap();
        let next = [record(cp.position.head.index + 1, Kind::Control)];
        let prefix = source(cp.position.advance(&next).unwrap());
        let before = store.reader.attempts;
        assert_eq!(
            a.archive_segment(&mut store.worker(), prefix, &next),
            Err(Error::Limit)
        );
        if rounds < MAX_ROUNDS {
            assert_eq!(
                a.restore(&mut store.reader, &mut store.gate, prefix, &next),
                Err(Error::Limit)
            );
        }
        assert_eq!(store.reader.attempts, before);
        assert_eq!(store.writer.attempts.len(), 2 * rounds);
        assert_eq!(a.checkpoint(), Some(cp));
        assert_eq!(store.recover(cp).unwrap().position, cp.position());
    }
}

// Rebuild all outer identifiers after corrupting an inner object. This
// exercises the parser and replay checks behind the first digest check.
fn reframe(
    store: &mut Store,
    mut cp: Checkpoint,
    change: impl FnOnce(&mut Manifest, &mut Vec<u8>),
) -> Checkpoint {
    let is_base = cp.usage.rounds == 1;
    let raw = store.data(&cp.directory().key);
    let mut m = Manifest::decode(stream(), is_base, &raw).unwrap();
    let mut payload = store.data(&stream().reference("payload", m.payload, m.bytes).key);
    cp.usage.bytes -= payload.len();
    change(&mut m, &mut payload);
    cp.usage.bytes += payload.len();
    m.bytes = payload.len();
    m.payload = digest(&[&payload]);
    store.replace(
        &stream().reference("payload", m.payload, m.bytes).key,
        payload,
    );
    let raw = m.encode(stream(), is_base);
    cp.manifest = digest(&[&raw]);
    store.replace(&cp.directory().key, raw);
    cp
}

#[test]
fn no_parser_accepts_truncation_renamed_payloads_or_foreign_versions() {
    let mut store = Store::new();
    let mut a = Archive::new(stream());
    let first = store.begin(&mut a, &base()).next;
    let last = store.append(&mut a, &[approved()]).next;
    let calls = store.gate.calls;
    for cp in [first, last] {
        let key = cp.directory().key;
        let bytes = store.data(&key);
        let frame = Manifest::decode(stream(), cp == first, &bytes).unwrap();
        for i in 0..frame.bytes {
            let malformed = reframe(&mut store, cp, |_, data| data.truncate(i));
            assert!(store.recover(malformed).is_err());
        }
        for i in [0, 7, 8, 39, 40] {
            let malformed = reframe(&mut store, cp, |_, data| data[i] ^= 1);
            assert_eq!(store.recover(malformed), Err(Error::Corrupt));
            let mut raw = bytes.clone();
            raw[i] ^= 1;
            let mut replaced = cp;
            replaced.manifest = digest(&[&raw]);
            store.replace(&replaced.directory().key, raw);
            assert_eq!(store.recover(replaced), Err(Error::Corrupt));
        }
        let extra = reframe(&mut store, cp, |_, data| data.push(0));
        assert_eq!(store.recover(extra), Err(Error::Corrupt));
        let moved = reframe(&mut store, cp, |m, _| m.position.head.index += 1);
        assert_eq!(store.recover(moved), Err(Error::Corrupt));
        let mut bad = cp;
        bad.position.history[0] ^= 1;
        assert_eq!(store.recover(bad), Err(Error::Corrupt));
    }
    let invalid = reframe(&mut store, first, |m, _| m.predecessor = [10; 32]);
    assert_eq!(store.recover(invalid), Err(Error::Corrupt));
    let invalid = reframe(&mut store, first, |_, bytes| bytes[41..49].fill(0));
    assert_eq!(store.recover(invalid), Err(Error::Source));
    let invalid = reframe(&mut store, first, |_, bytes| bytes[97..101].fill(0xff));
    assert_eq!(store.recover(invalid), Err(Error::Corrupt));
    for (i, error) in [(41 + 7, Error::Source), (41 + 16, Error::Corrupt)] {
        let invalid = reframe(&mut store, last, |_, bytes| bytes[i] = 0);
        assert_eq!(store.recover(invalid), Err(error));
    }
    let empty = reframe(&mut store, last, |_, bytes| {
        let progress = record(41, Kind::ArchiveProgress);
        *bytes = stream().payload(
            false,
            &encode_records(first.position, &[progress]).unwrap().1,
        );
    });
    assert_eq!(store.recover(empty), Err(Error::ProgressOnly));
    let too_many = reframe(&mut store, last, |_, bytes| {
        let one = bytes[41..].to_vec();
        for _ in 0..MAX_BATCH {
            bytes.extend_from_slice(&one);
        }
    });
    assert_eq!(store.recover(too_many), Err(Error::Limit));
    assert_eq!(store.gate.calls, calls);
}

#[test]
fn exact_sizes_and_record_totals_are_enforced_independently_of_the_pin() {
    let mut store = Store::new();
    let mut a = Archive::new(stream());
    store.begin(&mut a, &base());
    let cp = store.append(&mut a, &[approved()]).next;
    for n in 0..4 {
        let mut bad = cp;
        match n {
            0 => bad.usage.bytes -= 1,
            1 => bad.usage.bytes += 1,
            2 => bad.usage.records -= 1,
            _ => bad.usage.records += 1,
        }
        assert_eq!(store.recover(bad), Err(Error::Corrupt));
    }
    for n in 0..4 {
        let mut bad = cp;
        match n {
            0 => bad.usage.rounds = 0,
            1 => bad.usage.rounds = MAX_ROUNDS + 1,
            2 => bad.usage.records = MAX_RECORDS + 1,
            _ => bad.usage.bytes = MAX_BYTES + 1,
        }
        assert_eq!(
            Checkpoint::decode(stream(), bad.digest(), &bad.encode()),
            Err(Error::Limit)
        );
    }
    for n in 0..6 {
        let mut bad = cp;
        match n {
            0 => bad.usage.records = 0,
            1 => bad.usage.records = MAX_BATCH + 1,
            2 => bad.usage.bytes = 0,
            3 => bad.usage.bytes = MAX_PAYLOAD * 2 + 1,
            4 => bad.position.head.index = 1,
            _ => bad.position.head.term = 0,
        }
        assert_eq!(
            Checkpoint::decode(stream(), bad.digest(), &bad.encode()),
            Err(Error::Corrupt)
        );
    }
    assert_eq!(store.recover(cp).unwrap().records, [approved()]);
}

#[test]
fn shared_immutable_objects_keep_the_existing_namespace_and_validation() {
    let mut s = Store::new();
    let bytes = b"verified";
    let id = digest(&[bytes]);
    for len in [0, MAX_PAYLOAD + 1] {
        assert_eq!(
            stream().object(ObjectKind::Payload, id, len),
            Err(Error::Limit)
        );
    }
    for (kind, name) in [
        (ObjectKind::Payload, "payload"),
        (ObjectKind::Manifest, "manifest"),
    ] {
        let item = stream().object(kind, id, bytes.len()).unwrap();
        for bad in [b"changed!".as_slice(), b"short"] {
            assert_eq!(
                item.store(&mut s.writer, &mut s.reader, bad),
                Err(Error::Corrupt)
            );
        }
        assert_eq!(
            item.read(&mut s.reader),
            Err(Error::Storage(Fault::Missing))
        );
        let count = s.writer.attempts.len();
        s.writer.fail = Some((count + 1, Fault::Timeout, true));
        item.store(&mut s.writer, &mut s.reader, bytes).unwrap();
        item.store(&mut s.writer, &mut s.reader, bytes).unwrap();
        assert_eq!(item.read(&mut s.reader).unwrap(), bytes);
        assert_eq!(
            item.into_reference(),
            stream().reference(name, id, bytes.len())
        );
    }
    assert_eq!(s.writer.attempts.len(), 4);
}
