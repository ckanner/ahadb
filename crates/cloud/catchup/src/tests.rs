#![cfg(test)]

use super::*;
use ahadb_archive::{Creation, Error as Storage, Fault, MAX_PAYLOAD};
use ahadb_consensus::{Error as RaftError, Proof, Result as RaftResult, Statement};
use std::{
    cell::RefCell,
    collections::{BTreeMap, btree_map},
    rc::Rc,
};

fn id(n: u128) -> Id {
    Id::new(n).unwrap()
}
fn stream() -> Stream {
    Stream {
        scope: [5; 32],
        group: id(91),
        incarnation: id(7),
        physical_generation: id(17),
        profile: [6; 32],
        key_version: 3.try_into().unwrap(),
    }
}
fn members() -> [Identity; 3] {
    [1, 2, 3].map(|n| Identity {
        deployment: id(10),
        node: id(n),
        volume_incarnation: id(30 + n),
    })
}
fn group() -> Group {
    Group {
        group: stream().group,
        group_incarnation: stream().incarnation,
    }
}
fn start(image: &[u8]) -> Anchor {
    Anchor {
        index: 40,
        term: 6,
        digest: [4; 32],
        state: image_digest(image),
        voters: members().map(|m| m.volume_incarnation),
    }
}
fn certificate(cut: Anchor, roster: [Identity; 3], g: Group) -> Certificate {
    let proofs = roster.map(|identity| {
        Proof::authenticated(
            identity,
            Statement {
                identity,
                group: g,
                index: cut.index,
                term: cut.term,
                digest: cut.digest,
                state: cut.state,
            },
        )
        .unwrap()
    });
    Certificate::new(roster, &proofs[..2]).unwrap()
}
fn between(base: Anchor, tip: Anchor) -> Result<Window> {
    Window::new(
        stream(),
        members(),
        &certificate(base, members(), group()),
        &certificate(tip, members(), group()),
    )
}
fn entries(from: Anchor, count: usize, size: usize) -> Vec<Entry> {
    (1..=count)
        .map(|i| Entry {
            index: from.index + i as u64,
            term: from.term + 1,
            sync_log: i % 2 == 0,
            data: vec![i as u8; size].into(),
            ..Entry::default()
        })
        .collect()
}
fn next_state(state: &[u8], entry: &Entry) -> Vec<u8> {
    Sha256::new()
        .chain_update(state)
        .chain_update(entry.index.to_be_bytes())
        .chain_update(&entry.data)
        .finalize()
        .to_vec()
}
fn terminal(base: Anchor, image: &[u8], tail: &[Entry]) -> (Anchor, Vec<u8>) {
    let mut p = Progress {
        term: base.term + 1,
        last_index: base.index,
        last_term: base.term,
        digest: base.digest,
        ..Progress::default()
    };
    let mut state = image.to_vec();
    for e in tail {
        p = p.extend_verified(e).unwrap();
        state = next_state(&state, e);
    }
    (
        Anchor {
            index: p.last_index,
            term: p.last_term,
            digest: p.digest,
            state: image_digest(&state),
            ..base
        },
        state,
    )
}
fn fixture(image: &[u8], count: usize, size: usize) -> (Window, Vec<Entry>) {
    let base = start(image);
    let records = entries(base, count, size);
    let (tip, _) = terminal(base, image, &records);
    (between(base, tip).unwrap(), records)
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
enum Defect {
    #[default]
    None,
    Restore,
    BaseRead,
    BadBase,
    Apply,
    TipRead,
    EmptyTip,
    BadTip,
}
#[derive(Default)]
struct Sandbox {
    state: Vec<u8>,
    at: u64,
    applied: usize,
    fail: Defect,
}
impl Machine for Sandbox {
    fn restore(&mut self, g: Group, index: u64, bytes: &[u8]) -> RaftResult<()> {
        assert_eq!(g, group());
        assert!(self.state.is_empty());
        if self.fail == Defect::Restore {
            return Err(RaftError::Application);
        }
        self.at = index;
        self.state = bytes.to_vec();
        Ok(())
    }
    fn apply(&mut self, g: Group, e: &Entry) -> RaftResult<()> {
        assert_eq!(g, group());
        assert_eq!(e.index, self.at + 1);
        if self.fail == Defect::Apply {
            return Err(RaftError::Application);
        }
        self.applied += 1;
        self.at = e.index;
        self.state = next_state(&self.state, e);
        Ok(())
    }
    fn snapshot(&self, g: Group, index: u64) -> RaftResult<Vec<u8>> {
        assert_eq!(g, group());
        assert_eq!(self.at, index);
        match (self.fail, self.applied == 0) {
            (Defect::BaseRead, true) | (Defect::TipRead, false) => Err(RaftError::Application),
            (Defect::BadBase, true) | (Defect::BadTip, false) => Ok(vec![4, 5, 6]),
            (Defect::EmptyTip, false) => Ok(vec![]),
            _ => Ok(self.state.clone()),
        }
    }
}

#[derive(Default)]
struct Objects {
    entries: BTreeMap<String, Vec<u8>>,
    writes: usize,
    reads: usize,
    fail_at: usize,
    refuse_at: usize,
    lose_at: usize,
}
#[derive(Default, Clone)]
struct Vault(Rc<RefCell<Objects>>);
impl Create for Vault {
    fn create_if_absent(
        &mut self,
        key: &str,
        bytes: &[u8],
    ) -> std::result::Result<Creation, Fault> {
        assert!((1..=MAX_PAYLOAD).contains(&bytes.len()));
        let mut v = self.0.borrow_mut();
        v.writes += 1;
        if v.fail_at == v.writes {
            return Err(Fault::Throttled);
        }
        let creation = match v.entries.entry(key.into()) {
            btree_map::Entry::Occupied(_) => Creation::Exists,
            btree_map::Entry::Vacant(a) => {
                a.insert(bytes.to_vec());
                Creation::Created
            }
        };
        if v.lose_at == v.writes {
            return Err(Fault::Timeout);
        }
        Ok(creation)
    }
}
impl Get for Vault {
    fn get_exact(&mut self, key: &str, len: usize) -> std::result::Result<Vec<u8>, Fault> {
        assert!((1..=MAX_PAYLOAD).contains(&len));
        let mut v = self.0.borrow_mut();
        v.reads += 1;
        if v.refuse_at == v.reads {
            return Err(Fault::Credentials);
        }
        v.entries.get(key).cloned().ok_or(Fault::Missing)
    }
}
impl Vault {
    fn put(&self, window: Window, image: &[u8], tail: &[Entry]) -> Result<Verified> {
        window.archive(
            image,
            tail,
            &mut self.clone(),
            &mut self.clone(),
            Sandbox::default(),
        )
    }
    fn open(&self, proof: &Verified) -> Result<Recovered<Sandbox>> {
        proof.window().recover(
            &proof.encode(),
            proof.commitment(),
            &mut self.clone(),
            Sandbox::default(),
        )
    }
    fn inject(&self, kind: ObjectKind, bytes: &[u8]) -> Digest {
        let id = image_digest(bytes);
        let key = stream()
            .object(kind, id, bytes.len())
            .unwrap()
            .into_reference()
            .key;
        self.0.borrow_mut().entries.insert(key, bytes.to_vec());
        id
    }
}

#[test]
fn only_independent_same_roster_and_group_certificates_form_a_window() {
    let initial = start(b"image");
    let c = certificate(initial, members(), group());
    let mut others = members();
    others[2].volume_incarnation = id(104);
    let changed = certificate(initial, others, group());
    let other = certificate(
        initial,
        members(),
        Group {
            group_incarnation: id(18),
            ..group()
        },
    );
    for (a, b) in [(c, changed), (changed, c), (c, other), (other, c)] {
        assert_eq!(
            Window::new(stream(), members(), &a, &b),
            Err(Error::Identity)
        );
    }
    let normal = between(initial, initial).unwrap();
    assert_eq!(normal.stream(), stream());
    assert_eq!(normal.base(), initial);
    assert_eq!(normal.tip(), initial);
    for tip in [
        Anchor {
            index: 39,
            ..initial
        },
        Anchor {
            index: 41 + MAX_SLOTS,
            ..initial
        },
        Anchor {
            index: 41,
            term: 5,
            ..initial
        },
        Anchor {
            digest: [3; 32],
            ..initial
        },
        Anchor {
            state: [8; 32],
            ..initial
        },
    ] {
        assert_eq!(between(initial, tip), Err(Error::Range));
    }
}

#[test]
fn invalid_source_is_rejected_before_creating_even_one_page() {
    let db = Vault::default();
    let image = b"authority";
    let (w, records) = fixture(image, 1, 5);
    assert_eq!(db.put(w, &[], &records), Err(Error::Range));
    assert_eq!(
        db.put(w, &vec![0; MAX_SNAPSHOT_BYTES + 1], &records),
        Err(Error::Range)
    );
    assert_eq!(db.put(w, image, &[]), Err(Error::Range));
    assert_eq!(db.put(w, b"wrong", &records), Err(Error::Source));
    let edits: [fn(&mut Entry); 8] = [
        |e| e.index += 1,
        |e| e.term = 0,
        |e| e.sync_log = !e.sync_log,
        |e| e.data = vec![9; 5].into(),
        |e| e.data = vec![9; MAX_COMMAND + 1].into(),
        |e| e.context = vec![4].into(),
        |e| e.entry_type = protobuf::ProtobufEnum::from_i32(1).unwrap(),
        |e| e.unknown_fields.add_varint(251, 1),
    ];
    for edit in edits {
        let mut changed = records.clone();
        edit(&mut changed[0]);
        assert_eq!(db.put(w, image, &changed), Err(Error::Source));
    }
    let mut other = w;
    other.tip.term += 1;
    assert_eq!(db.put(other, image, &records), Err(Error::Source));
    assert_eq!(db.0.borrow().writes, 0);
}

#[test]
fn empty_suffix_fences_limits_and_exact_page_recovery() {
    let db = Vault::default();
    let image = vec![7; MAX_SNAPSHOT_BYTES];
    let (w, tail) = fixture(&image, 0, 0);
    let p = db.put(w, &image, &tail).unwrap();
    assert_eq!(p.references().len(), 9);
    assert_eq!(db.open(&p).unwrap().machine.state, image);
    let (w, tail) = fixture(b"state", MAX_SLOTS as usize, 0);
    let p = db.put(w, b"state", &tail).unwrap();
    let replay = db.open(&p).unwrap();
    assert_eq!(replay.machine.applied, MAX_SLOTS as usize);
    assert_eq!(replay.machine.at, w.tip().index);
    assert_eq!(replay.proof, p);

    let image = vec![9; MAX_PAYLOAD + 1];
    let (w, tail) = fixture(&image, 8, MAX_COMMAND);
    let p = db.put(w, &image, &tail).unwrap();
    let widths = p
        .references()
        .iter()
        .skip(1)
        .map(|r| r.bytes)
        .collect::<Vec<_>>();
    assert_eq!(
        widths,
        [MAX_PAYLOAD, 1, 7 * (MAX_COMMAND + 21), MAX_COMMAND + 21]
    );
    let replay = db.open(&p).unwrap();
    assert_eq!(replay.machine.applied, 8);
    assert_eq!(image_digest(&replay.machine.state), w.tip().state);
    assert_eq!(replay.proof, p);
}

#[test]
fn a_receipt_requires_independent_reopening_and_verified_replay() {
    let db = Vault::default();
    let (w, tail) = fixture(b"state", 1, 10);
    for fail in [
        Defect::Restore,
        Defect::BaseRead,
        Defect::BadBase,
        Defect::Apply,
        Defect::TipRead,
        Defect::BadTip,
        Defect::EmptyTip,
    ] {
        let machine = Sandbox {
            fail,
            ..Sandbox::default()
        };
        assert_eq!(
            w.archive(b"state", &tail, &mut db.clone(), &mut db.clone(), machine),
            Err(Error::Replay)
        );
    }
    let mut liar = w;
    liar.tip.state = [99; 32];
    assert_eq!(db.put(liar, b"state", &tail), Err(Error::Replay));
    let proof = db.put(w, b"state", &tail).unwrap();
    let ctx = db.0.borrow();
    let mut forged = proof.encode();
    forged[0] ^= 1;
    let mut rebound = proof.encode();
    rebound[8] ^= 1;
    let marker = proof.encode();
    for (bytes, expected) in [
        (&marker[..20], image_digest(&marker[..20])),
        (&marker[..], [1; 32]),
        (&forged[..], image_digest(&forged)),
        (&rebound[..], image_digest(&rebound)),
    ] {
        assert!(matches!(
            w.recover(bytes, expected, &mut db.clone(), Sandbox::default()),
            Err(Error::Commitment)
        ));
    }
    drop(ctx);
    let failed = Sandbox {
        fail: Defect::Apply,
        ..Sandbox::default()
    };
    assert!(matches!(
        w.recover(&marker, proof.commitment(), &mut db.clone(), failed),
        Err(Error::Replay)
    ));
}

#[test]
fn ordered_watermarks_accept_only_exact_duplicates_or_adjacent_anchors() {
    let db = Vault::default();
    let (first, tail) = fixture(b"state", 1, 4);
    let a = db.put(first, b"state", &tail).unwrap();
    let replay = db.open(&a).unwrap();
    assert!(replay.proof.follows(&a));
    let image = replay.machine.state;
    let suffix = entries(first.tip, 1, 3);
    let (end, _) = terminal(first.tip, &image, &suffix);
    let second = between(first.tip, end).unwrap();
    let b = db.put(second, &image, &suffix).unwrap();
    assert!(b.follows(&a));
    assert!(!a.follows(&b));
    let zero = between(first.tip, first.tip).unwrap();
    assert!(!db.put(zero, &image, &[]).unwrap().follows(&a));
    let mut changed = second;
    changed.stream.physical_generation = id(77);
    assert!(!db.put(changed, &image, &suffix).unwrap().follows(&a));
    let others = members().map(|m| Identity {
        deployment: id(11),
        ..m
    });
    let changed = Window::new(
        stream(),
        others,
        &certificate(first.tip, others, group()),
        &certificate(end, others, group()),
    )
    .unwrap();
    assert!(!db.put(changed, &image, &suffix).unwrap().follows(&a));
}

#[test]
fn each_page_and_manifest_requires_readback_and_full_reopen() {
    let (w, tail) = fixture(b"state", 8, MAX_COMMAND);
    for n in 1..=4 {
        let db = Vault::default();
        db.0.borrow_mut().fail_at = n;
        assert_eq!(
            db.put(w, b"state", &tail),
            Err(Error::Archive(Storage::Storage(Fault::Throttled)))
        );
        assert_eq!(db.0.borrow().writes, n);
        assert_eq!(db.0.borrow().entries.len(), n - 1);
    }
    let (w, tail) = fixture(b"state", 1, 7);
    for n in 1..=6 {
        let db = Vault::default();
        db.0.borrow_mut().refuse_at = n;
        assert_eq!(
            db.put(w, b"state", &tail),
            Err(Error::Archive(Storage::Storage(Fault::Credentials)))
        );
        assert_eq!(db.0.borrow().reads, n);
    }
    let db = Vault::default();
    db.0.borrow_mut().lose_at = 1;
    db.0.borrow_mut().refuse_at = 1;
    assert_eq!(
        db.put(w, b"state", &tail),
        Err(Error::Archive(Storage::Unconfirmed(Fault::Credentials)))
    );
    assert_eq!(db.0.borrow().entries.len(), 1);
    db.0.borrow_mut().lose_at = 4;
    let proof = db.put(w, b"state", &tail).unwrap();
    assert_eq!(db.put(w, b"state", &tail).unwrap(), proof);
    assert_eq!(db.0.borrow().entries.len(), 3);
    for r in proof.references() {
        let mut body = db.0.borrow_mut().entries.remove(&r.key).unwrap();
        assert!(matches!(
            db.open(&proof),
            Err(Error::Archive(Storage::Storage(Fault::Missing)))
        ));
        body[0] ^= 1;
        db.0.borrow_mut()
            .entries
            .insert(r.key.clone(), body.clone());
        assert!(matches!(
            db.open(&proof),
            Err(Error::Archive(Storage::Corrupt))
        ));
        body[0] ^= 1;
        db.0.borrow_mut().entries.insert(r.key.clone(), body);
    }
    assert_eq!(db.open(&proof).unwrap().proof, proof);
    let before = db.0.borrow().writes;
    assert_eq!(
        frame::store(
            stream(),
            ObjectKind::Payload,
            &[],
            &mut db.clone(),
            &mut db.clone()
        ),
        Err(Error::Archive(Storage::Limit))
    );
    assert_eq!(db.0.borrow().writes, before);
}

fn synthetic_manifest(db: &Vault, w: Window, size: usize, pages: &[&[u8]]) -> Vec<u8> {
    let mut bytes = b"AHACMF01".to_vec();
    bytes.extend(w.binding());
    bytes.extend((size as u32).to_be_bytes());
    for body in pages {
        bytes.extend((body.len() as u32).to_be_bytes());
        bytes.extend(db.inject(ObjectKind::Payload, body));
    }
    bytes
}
fn inspect(db: &Vault, w: Window, manifest: &[u8]) -> Result<Verified> {
    let digest = db.inject(ObjectKind::Manifest, manifest);
    w.read(
        digest,
        manifest.len(),
        &mut db.clone(),
        Sandbox::default(),
        None,
    )
    .map(|result| result.proof)
}

#[test]
fn unknown_malformed_incomplete_and_oversized_manifests_never_replay() {
    let db = Vault::default();
    let (w, _) = fixture(b"state", 0, 0);
    for n in [1, 79, 81, 1700] {
        assert_eq!(inspect(&db, w, &vec![8; n]), Err(Error::Invalid));
    }
    assert_eq!(db.0.borrow().reads, 0);
    let fresh = || synthetic_manifest(&db, w, 5, &[b"state"]);
    for index in [0, 8, 39] {
        let mut bad = fresh();
        bad[index] ^= 1;
        assert_eq!(inspect(&db, w, &bad), Err(Error::Invalid));
    }
    for size in [0, MAX_SNAPSHOT_BYTES + 1, 4, 6] {
        let bad = synthetic_manifest(&db, w, size, &[b"state"]);
        assert_eq!(inspect(&db, w, &bad), Err(Error::Invalid));
    }
    let short = synthetic_manifest(&db, w, MAX_PAYLOAD + 1, &[&vec![0; MAX_PAYLOAD]]);
    assert_eq!(inspect(&db, w, &short), Err(Error::Invalid));
    for n in [0, MAX_PAYLOAD + 1] {
        let mut oversized = fresh();
        oversized[44..48].copy_from_slice(&(n as u32).to_be_bytes());
        assert_eq!(
            inspect(&db, w, &oversized),
            Err(Error::Archive(Storage::Limit))
        );
    }
    let replaced = synthetic_manifest(&db, w, 5, &[b"other"]);
    assert_eq!(inspect(&db, w, &replaced), Err(Error::Source));
}

fn frame_for(e: &Entry) -> Vec<u8> {
    let mut bytes = e.index.to_be_bytes().to_vec();
    bytes.extend(e.term.to_be_bytes());
    bytes.push(u8::from(e.sync_log));
    bytes.extend((e.data.len() as u32).to_be_bytes());
    bytes.extend_from_slice(&e.data);
    bytes
}
#[test]
fn forged_descriptors_cannot_change_order_split_pages_or_rewrite_authenticated_commands() {
    let db = Vault::default();
    let (w, tail) = fixture(b"state", 2, 2);
    let a = frame_for(&tail[0]);
    let b = frame_for(&tail[1]);
    let valid = [&a[..], &b[..]].concat();
    let check = |pages: &[&[u8]]| {
        let mut data = vec![b"state".as_slice()];
        data.extend_from_slice(pages);
        inspect(&db, w, &synthetic_manifest(&db, w, 5, &data))
    };
    assert_eq!(
        check(&[&valid]).unwrap(),
        db.put(w, b"state", &tail).unwrap()
    );
    assert_eq!(check(&[&a, &b]), Err(Error::Invalid));
    assert_eq!(check(&[&a[..20]]), Err(Error::Invalid));
    assert_eq!(check(&[&a[..22]]), Err(Error::Invalid));
    assert_eq!(check(&[&a]), Err(Error::Range));
    assert_eq!(check(&[&[&valid[..], &a].concat()]), Err(Error::Invalid));
    assert_eq!(check(&[&[&b[..], &a].concat()]), Err(Error::Source));
    let mut corrupt = valid.clone();
    corrupt[16] = 2;
    assert_eq!(check(&[&corrupt]), Err(Error::Invalid));
    corrupt[16] = 0;
    corrupt[17..21].copy_from_slice(&((MAX_COMMAND + 1) as u32).to_be_bytes());
    assert_eq!(check(&[&corrupt]), Err(Error::Invalid));
    for index in [7, 15, 16, 21] {
        let mut changed = valid.clone();
        changed[index] ^= 1;
        assert_eq!(check(&[&changed]), Err(Error::Source));
    }
}

#[test]
fn an_authenticated_chain_does_not_authorize_a_different_entry_profile() {
    let db = Vault::default();
    let image = b"base";
    let base = start(image);
    for change in [0, 1, 2] {
        let mut tail = entries(base, 1, 1);
        match change {
            0 => tail[0].entry_type = protobuf::ProtobufEnum::from_i32(1).unwrap(),
            1 => tail[0].context = vec![1].into(),
            _ => tail[0].data = vec![1; MAX_COMMAND + 1].into(),
        }
        let (tip, _) = terminal(base, image, &tail);
        let w = between(base, tip).unwrap();
        assert_eq!(db.put(w, image, &tail), Err(Error::Source));
        if change == 2 {
            let bad = synthetic_manifest(&db, w, image.len(), &[image, &frame_for(&tail[0])]);
            assert_eq!(inspect(&db, w, &bad), Err(Error::Invalid));
        }
    }
    assert_eq!(db.0.borrow().writes, 0);
}

#[test]
fn marker_cannot_be_rebound_to_a_different_epoch_cut_or_machine() {
    let (w, tail) = fixture(b"image", 1, 5);
    let db = Vault::default();
    let token = db.put(w, b"image", &tail).unwrap();
    let before = db.0.borrow().reads;
    let changes: [fn(&mut Window); 5] = [
        |w| w.stream.profile[0] ^= 1,
        |w| w.stream.key_version = 2.try_into().unwrap(),
        |w| w.deployment = id(18),
        |w| w.base.digest[0] ^= 1,
        |w| w.tip.state[0] ^= 1,
    ];
    for change in changes {
        let mut rebinding = w;
        change(&mut rebinding);
        assert!(matches!(
            rebinding.recover(
                &token.encode(),
                token.commitment(),
                &mut db.clone(),
                Sandbox::default()
            ),
            Err(Error::Commitment)
        ));
    }
    assert_eq!(db.0.borrow().reads, before);
    let mut fork = w.tip;
    fork.digest[0] ^= 1;
    let (_, image) = terminal(w.base, b"image", &tail);
    for base in [
        fork,
        Anchor {
            index: fork.index + 1,
            ..w.tip
        },
    ] {
        let entries = entries(base, 1, 2);
        let (tip, _) = terminal(base, &image, &entries);
        let candidate = db
            .put(between(base, tip).unwrap(), &image, &entries)
            .unwrap();
        assert!(!candidate.follows(&token));
    }
}

#[test]
fn exact_boundary_fits_one_page_and_cannot_be_split_at_the_last_entry() {
    let (w, tail) = fixture(b"state", 8, MAX_COMMAND - 21);
    let db = Vault::default();
    let token = db.put(w, b"state", &tail).unwrap();
    assert_eq!(token.references().len(), 3);
    assert_eq!(token.references()[2].bytes, MAX_PAYLOAD);
    let a = tail[..7].iter().flat_map(frame_for).collect::<Vec<_>>();
    let bad = synthetic_manifest(&db, w, 5, &[b"state", &a, &frame_for(&tail[7])]);
    assert_eq!(inspect(&db, w, &bad), Err(Error::Invalid));
}

#[test]
fn linked_manifest_has_no_image_and_requires_the_exact_supplied_predecessor() {
    let db = Vault::default();
    let (first, tail) = fixture(b"origin", 1, 11);
    let stored = db.put(first, b"origin", &tail).unwrap();
    let image = db.open(&stored).unwrap().state;
    assert_eq!(stored.window().depth(), 0);
    assert_eq!(stored.window().predecessor(), None);
    let next = entries(first.tip(), 8, MAX_COMMAND);
    let (end, terminal) = terminal(first.tip(), &image, &next);
    let independent = between(first.tip(), end).unwrap();
    let prior = [22; 32];
    let delta = independent.after(first, &stored.encode(), prior).unwrap();
    assert_eq!(delta.depth(), 1);
    assert_eq!(delta.predecessor(), Some(prior));
    assert_eq!(delta.prior_commitment(), Some(stored.commitment()));
    let known = Inherited {
        pin: prior,
        image: &image,
    };
    let proof = db.put(delta, &image, &next).unwrap();
    assert_eq!(proof.references().len(), 3);
    assert_eq!(proof.references()[0].bytes, 77 + 2 * 36);
    let mut body = b"ahadb/linked-window/2\0".to_vec();
    body.extend(independent.binding());
    body.push(1);
    body.extend(prior);
    body.extend(stored.commitment());
    assert_eq!(proof.encode()[8..40], image_digest(&body));
    let bad = between(first.base(), end).unwrap();
    assert_eq!(
        bad.after(first, &stored.encode(), prior),
        Err(Error::Dependency)
    );
    assert!(!proof.follows(&stored));
    assert!(proof.follows_pin(&stored, prior));
    assert!(!proof.follows_pin(&stored, [0; 32]));
    assert!(!proof.follows_pin(&proof, prior));
    let standalone = db.put(independent, &image, &next).unwrap();
    assert_eq!(proof.references()[1..], standalone.references()[2..]);
    assert_eq!(&proof.encode()[..8], b"AHACMK02");
    assert_eq!(&standalone.encode()[..8], b"AHACMK01");
    assert_ne!(proof.commitment(), standalone.commitment());
    let alternate = independent
        .after(first, &stored.encode(), [23; 32])
        .unwrap();
    assert!(!alternate.accepts(&proof.encode()));
    assert!(!independent.accepts(&proof.encode()));
    assert!(!delta.accepts(&standalone.encode()));
    let mut changed = stored.encode();
    changed[40] ^= 1;
    let different = independent.after(first, &changed, prior).unwrap();
    let other = db.put(different, &image, &next).unwrap();
    assert!(!other.follows(&stored));
    assert!(!other.follows_pin(&stored, prior));
    assert!(!different.accepts(&proof.encode()));
    let seen = db.0.borrow().reads;
    let reopen = |parent| {
        delta.recover_from(
            &proof.encode(),
            proof.commitment(),
            &mut db.clone(),
            Sandbox::default(),
            parent,
        )
    };
    assert!(matches!(db.open(&proof), Err(Error::Dependency)));
    assert!(matches!(
        reopen(Some(Inherited {
            pin: [0; 32],
            ..known
        })),
        Err(Error::Dependency)
    ));
    assert!(matches!(
        first.recover_from(
            &stored.encode(),
            stored.commitment(),
            &mut db.clone(),
            Sandbox::default(),
            Some(known)
        ),
        Err(Error::Dependency)
    ));
    assert_eq!(db.0.borrow().reads, seen);
    for bytes in [&[0; 1][..], &[0; 32]] {
        assert!(matches!(
            reopen(Some(Inherited {
                image: bytes,
                ..known
            })),
            Err(Error::Source)
        ));
    }
    let verified = reopen(Some(known)).unwrap();
    assert_eq!(verified.proof, proof);
    assert_eq!(verified.state, terminal);
    assert_eq!(verified.machine.state, terminal);
    let c = proof.commitment();
    let mut bad_marker = proof.encode();
    bad_marker[75] ^= 1;
    assert!(!delta.accepts(&bad_marker));
    assert!(matches!(
        delta.recover_from(
            &bad_marker,
            c,
            &mut db.clone(),
            Sandbox::default(),
            Some(known)
        ),
        Err(Error::Commitment)
    ));
    let manifest = db.0.borrow().entries[&proof.references()[0].key].clone();
    assert_eq!(&manifest[..8], b"AHACMF02");
    assert_eq!(manifest[44..76], prior);
    assert_eq!(manifest[76], 1);
    for n in [7, 9, 44, 75, 76] {
        let mut damaged = manifest.clone();
        damaged[n] ^= 1;
        let digest = db.inject(ObjectKind::Manifest, &damaged);
        let mut claim = proof.encode();
        claim[40..72].copy_from_slice(&digest);
        assert!(matches!(
            delta.recover_from(
                &claim,
                image_digest(&claim),
                &mut db.clone(),
                Sandbox::default(),
                Some(known)
            ),
            Err(Error::Invalid)
        ));
    }
}

#[test]
fn no_cycle_gap_cross_scope_or_unbounded_nested_segment_is_accepted() {
    let db = Vault::default();
    let mut image = b"initial".to_vec();
    let (mut current, base) = fixture(&image, 0, 0);
    let mut proof = db.put(current, &image, &base).unwrap();
    assert!(!current.accepts(&[]));
    for depth in 1..MAX_WINDOWS {
        let next = entries(current.tip(), 1, 3);
        let (end, state) = terminal(current.tip(), &image, &next);
        let standalone = between(current.tip(), end).unwrap();
        let prior = [depth as u8; 32];
        assert_eq!(
            standalone.after(current, &[], prior),
            Err(Error::Dependency)
        );
        let mut wrong = current;
        wrong.tip.state[0] ^= 1;
        assert_eq!(
            standalone.after(wrong, &proof.encode(), prior),
            Err(Error::Dependency)
        );
        let next_plan = standalone.after(current, &proof.encode(), prior).unwrap();
        assert_eq!(
            next_plan.after(current, &proof.encode(), prior),
            Err(Error::Dependency)
        );
        let stored = db.put(next_plan, &image, &next).unwrap();
        assert!(!stored.follows(&proof));
        assert!(stored.follows_pin(&proof, prior));
        assert_eq!(usize::from(next_plan.depth()), depth);
        current = next_plan;
        image = state;
        proof = stored;
    }
    let tail = entries(current.tip(), 1, 3);
    let (end, _) = terminal(current.tip(), &image, &tail);
    let next = between(current.tip(), end).unwrap();
    assert_eq!(
        next.after(current, &proof.encode(), [1; 32]),
        Err(Error::Dependency)
    );
    assert!(db.put(next, &image, &tail).unwrap().follows(&proof));
}
