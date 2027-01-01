#![cfg(test)]

use super::*;
use std::ffi::OsStr;
use std::fs::{self, OpenOptions};
use std::io::{self, ErrorKind};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{FileExt, PermissionsExt, symlink};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::PathBuf;
use tempfile::{TempDir, tempdir};

const ID: Identity = Identity {
    deployment: Id::new(1).unwrap(),
    node: Id::new(2).unwrap(),
    volume_incarnation: Id::new(3).unwrap(),
};

const A: Group = Group {
    group: Id::new(44).unwrap(),
    group_incarnation: Id::new(1).unwrap(),
};
const B: Group = Group {
    group_incarnation: Id::new((1 << 100) + 1).unwrap(),
    ..A
};
const OTHER: Group = Group {
    group: Id::MAX,
    ..A
};
const LOG: &str = "log/0000000000000001.raftlog";

fn path() -> (TempDir, PathBuf) {
    let tmp = tempdir().unwrap();
    let path = tmp.path().join("volume");
    (tmp, path)
}

fn state(term: u64, commit: u64) -> HardState {
    HardState {
        term,
        vote: 42,
        commit,
        ..HardState::default()
    }
}

fn entry(index: u64, term: u64) -> Entry {
    Entry {
        term,
        index,
        data: vec![index as u8, 0, term as u8, 255].into(),
        context: vec![0, 255, 7].into(),
        ..Entry::default()
    }
}

fn rejected(root: &Path) {
    assert!(Volume::recover(root, ID, &[A, B]).is_err());
}

fn frozen(v: &mut Volume) {
    for g in [A, B] {
        assert!(matches!(v.progress(g), Err(Error::Quarantined)));
        assert!(matches!(v.entry(g, 1), Err(Error::Quarantined)));
        assert!(matches!(
            v.persist(g, &[], Some(&state(4, 0))),
            Err(Error::Quarantined)
        ));
    }
}

#[test]
fn private_fresh_directory_and_exact_roster_are_required() {
    let (_tmp, root) = path();
    for invalid in [
        PathBuf::from("relative"),
        PathBuf::from("/"),
        root.join(OsStr::from_bytes(b"\xff")),
    ] {
        assert!(matches!(
            Volume::create(&invalid, ID, &[A]),
            Err(Error::Path)
        ));
    }
    assert!(matches!(Volume::create(&root, ID, &[]), Err(Error::Roster)));
    assert!(matches!(
        Volume::create(&root, ID, &[A, A]),
        Err(Error::Roster)
    ));
    assert!(matches!(
        Volume::create(&root, ID, &[A; MAX_GROUPS + 1]),
        Err(Error::Capacity)
    ));
    rejected(&root);
    assert!(!root.exists());
    fs::create_dir(&root).unwrap();
    assert!(matches!(Volume::create(&root, ID, &[A]), Err(Error::Io(_))));
    rejected(&root);
    assert_eq!(fs::read_dir(&root).unwrap().count(), 0);
    fs::remove_dir(&root).unwrap();
    let active = Volume::create(&root, ID, &[B, A]).unwrap();
    assert_eq!(root.metadata().unwrap().permissions().mode() & 0o077, 0);
    let head = root.join("checkpoint");
    assert_eq!(head.metadata().unwrap().permissions().mode() & 0o077, 0);
    let bytes = fs::read(head).unwrap();
    assert_eq!(bytes.len(), 316);
    // Known answer for independently encoded, sorted empty slots A and B.
    assert_eq!(
        &bytes[284..],
        &[
            160, 215, 185, 238, 56, 159, 36, 53, 107, 48, 88, 217, 18, 37, 226, 223, 242, 102, 254,
            84, 29, 141, 201, 112, 96, 65, 40, 62, 208, 232, 65, 126
        ]
    );
    assert!(matches!(
        Volume::recover(&root, ID, &[A, B]),
        Err(Error::Io(e)) if e.kind() == ErrorKind::WouldBlock
    ));
    assert!(Volume::create(&root, ID, &[A, B]).is_err());
    drop(active);
    for wrong in [
        Identity {
            node: Id::MAX,
            ..ID
        },
        Identity {
            deployment: Id::MAX,
            ..ID
        },
        Identity {
            volume_incarnation: Id::MAX,
            ..ID
        },
    ] {
        assert!(matches!(
            Volume::recover(&root, wrong, &[A, B]),
            Err(Error::Mismatch)
        ));
    }
    for wrong in [&[A][..], &[B, OTHER], &[A, OTHER], &[A, A], &[A, B, OTHER]] {
        assert!(Volume::recover(&root, ID, wrong).is_err());
    }
    let again = Volume::recover(&root, ID, &[A, B]).unwrap();
    assert_eq!(again.progress(B).unwrap(), Progress::default());
}

#[test]
fn maximum_group_count_is_bounded_and_restorable() {
    let (_tmp, root) = path();
    let mut groups: Vec<_> = (1..=MAX_GROUPS)
        .map(|n| Group {
            group: Id::new(n as u128).unwrap(),
            ..A
        })
        .collect();
    let mut v = Volume::create(&root, ID, &groups).unwrap();
    let progress = v
        .persist(groups[MAX_GROUPS - 1], &[], Some(&state(1, 0)))
        .unwrap();
    drop(v);
    groups.reverse();
    let v = Volume::recover(&root, ID, &groups).unwrap();
    assert_eq!(v.progress(groups[0]).unwrap(), progress);
    assert_eq!(v.progress(groups[1]).unwrap(), Progress::default());
}

#[test]
fn independent_groups_preserve_hard_state_and_replace_only_an_uncommitted_suffix() {
    let (_tmp, root) = path();
    let mut v = Volume::create(&root, ID, &[B, A]).unwrap();
    let head = root.join("checkpoint");
    let initial_head = fs::read(&head).unwrap();
    assert!(matches!(v.progress(OTHER), Err(Error::UnknownGroup)));
    assert!(matches!(v.entry(OTHER, 1), Err(Error::UnknownGroup)));
    assert!(matches!(
        v.persist(OTHER, &[], None),
        Err(Error::UnknownGroup)
    ));
    assert!(matches!(v.persist(A, &[], None), Err(Error::Empty)));
    assert!(matches!(
        v.persist(A, &[entry(2, 1)], Some(&state(1, 0))),
        Err(Error::Entry)
    ));
    assert_eq!(fs::read(&head).unwrap(), initial_head);
    let a = v
        .persist(A, &[entry(1, 1), entry(2, 1)], Some(&state(1, 1)))
        .unwrap();
    let b = v.persist(B, &[entry(1, 2)], Some(&state(2, 0))).unwrap();
    assert_eq!(v.progress(A).unwrap(), a);
    assert_eq!(v.entry(B, 1).unwrap(), Some(entry(1, 2)));
    assert_eq!(b.commit, 0);
    assert_eq!(v.entry(B, 2).unwrap(), None);
    drop(v);
    let expected = [(B, b), (A, a)];
    let mut exact = Volume::recover_exact(&root, ID, &expected).unwrap();
    assert!(matches!(
        exact.persist(A, &[entry(1, 3)], Some(&state(3, 1))),
        Err(Error::Conflict)
    ));
    let a2 = exact
        .persist(A, &[entry(2, 3)], Some(&state(3, 1)))
        .unwrap();
    let b2 = exact.persist(B, &[], Some(&state(2, 1))).unwrap();
    assert_ne!(a2.digest, a.digest);
    assert_eq!(b2.digest, b.digest);
    drop(exact);
    assert!(matches!(
        Volume::recover_exact(&root, ID, &expected),
        Err(Error::Mismatch)
    ));
    let mut local = Volume::recover(&root, ID, &[A, B]).unwrap();
    assert_eq!(local.progress(A).unwrap(), a2);
    assert_eq!(local.progress(B).unwrap(), b2);
    assert_eq!(local.entry(A, 1).unwrap(), Some(entry(1, 1)));
    assert_eq!(local.entry(A, 2).unwrap(), Some(entry(2, 3)));
    assert_eq!(local.entry(B, 1).unwrap(), Some(entry(1, 2)));
}

#[test]
fn corrupt_even_when_the_witness_is_self_consistent() {
    let empty = Progress::default();
    let fresh = || Witness::new(ID, initial(&[A])).unwrap();
    let good = fresh().encode();
    for length in [0, 1, good.len() - 1] {
        assert!(matches!(
            fresh().restore(&good[..length], false),
            Err(Error::Mismatch)
        ));
    }
    for corrupt in [
        Progress { commit: 1, ..empty },
        Progress { vote: 1, ..empty },
    ] {
        let bytes = Witness::new(ID, [(A, corrupt)].into_iter())
            .unwrap()
            .encode();
        assert!(matches!(
            fresh().restore(&bytes, false),
            Err(Error::Mismatch)
        ));
    }
    let (_tmp, root) = path();
    drop(Volume::create(&root, ID, &[A, B]).unwrap());
    let head = root.join("checkpoint");
    let bytes = fs::read(&head).unwrap();
    for offset in [0, 20, 75, 76, 115, 171, 200, 315] {
        let mut corrupted = bytes.clone();
        corrupted[offset] ^= 1;
        fs::write(&head, &corrupted).unwrap();
        rejected(&root);
        assert_eq!(fs::read(&head).unwrap(), corrupted);
    }
    let mut forged = Witness::new(ID, initial(&[A, B])).unwrap();
    forged.slots.insert(B, Progress { term: 2, ..empty });
    fs::write(&head, forged.encode()).unwrap();
    rejected(&root);
    fs::write(&head, bytes).unwrap();
    Volume::recover(&root, ID, &[A, B]).unwrap();
}

#[test]
fn reject_aliases_residue_and_partial_files_without_repair() {
    let (tmp, root) = path();
    drop(Volume::create(&root, ID, &[A, B]).unwrap());
    let link = tmp.path().join("linked-volume");
    symlink(&root, &link).unwrap();
    rejected(&link);
    rejected(&link.join(""));
    rejected(&link.join("."));
    let head = root.join("checkpoint");
    let previous = tmp.path().join("previous");
    fs::rename(&head, &previous).unwrap();
    rejected(&root);
    assert!(!head.exists());
    symlink(&previous, &head).unwrap();
    rejected(&root);
    fs::remove_file(&head).unwrap();
    fs::hard_link(&previous, &head).unwrap();
    rejected(&root);
    fs::remove_file(&head).unwrap();
    fs::write(&head, b"short").unwrap();
    rejected(&root);
    let mut large = fs::read(&previous).unwrap();
    large.push(0);
    fs::write(&head, &large).unwrap();
    rejected(&root);
    fs::rename(previous, &head).unwrap();
    let offsite = tmp.path().join("other-log");
    let log = root.join("log");
    fs::rename(&log, &offsite).unwrap();
    rejected(&root);
    assert!(!log.exists());
    symlink(&offsite, &log).unwrap();
    rejected(&root);
    fs::remove_file(&log).unwrap();
    fs::rename(offsite, &log).unwrap();
    for extra in ["pending", "other", "checkpoint.bak"] {
        let name = root.join(extra);
        fs::write(&name, b"interrupted").unwrap();
        rejected(&root);
        assert_eq!(fs::read(&name).unwrap(), b"interrupted");
        fs::remove_file(name).unwrap();
    }
    Volume::recover(&root, ID, &[A, B]).unwrap();
}

#[test]
fn an_inner_read_error_also_fences_every_public_operation() {
    let (_tmp, root) = path();
    let mut v = Volume::create(&root, ID, &[A, B]).unwrap();
    let marker = b"unique entry byte string";
    let mut e = entry(1, 1);
    e.data = marker.to_vec().into();
    v.persist(B, &[e], Some(&state(1, 0))).unwrap();
    let log = root.join(LOG);
    let bytes = fs::read(&log).unwrap();
    let offset = bytes
        .windows(marker.len())
        .position(|s| s == marker)
        .unwrap();
    let file = OpenOptions::new().write(true).open(log).unwrap();
    file.write_all_at(b"X", offset as u64).unwrap();
    file.sync_all().unwrap();
    assert!(matches!(v.entry(B, 1), Err(Error::Engine(_))));
    frozen(&mut v);
    drop(v);
    rejected(&root);
}

#[test]
fn publication_uses_a_new_file_after_the_log_then_syncs_the_directory() {
    let (_tmp, root) = path();
    let mut v = Volume::create(&root, ID, &[A, B]).unwrap();
    let head = root.join("checkpoint");
    let pending = root.join("pending");
    let before = fs::read(&head).unwrap();
    let old_log = root.join(LOG).metadata().unwrap().len();
    let mut barriers = Vec::new();
    let mut written = Vec::new();
    let p = v
        .persist_with(A, &[entry(1, 1)], Some(&state(1, 0)), &mut |file| {
            let is_dir = file.metadata()?.is_dir();
            barriers.push(is_dir);
            assert!(root.join(LOG).metadata()?.len() > old_log);
            if is_dir {
                assert!(!pending.exists());
                assert_eq!(fs::read(&head)?, written);
            } else {
                assert_eq!(fs::read(&head)?, before);
                written = fs::read(&pending)?;
                assert_ne!(written, before);
            }
            file.sync_all()
        })
        .unwrap();
    assert_eq!(barriers, [false, true]);
    drop(v);
    let restored = Volume::recover_exact(&root, ID, &[(B, Progress::default()), (A, p)]).unwrap();
    assert_eq!(restored.progress(A).unwrap().commit, 0);
}

#[test]
fn failure_of_either_barrier_stops_the_entire_volume() {
    for fail_directory in [false, true] {
        let (_tmp, root) = path();
        let mut v = Volume::create(&root, ID, &[A, B]).unwrap();
        let head = root.join("checkpoint");
        let old = fs::read(&head).unwrap();
        let pending = root.join("pending");
        let outcome = v.persist_with(A, &[entry(1, 1)], Some(&state(1, 0)), &mut |file| {
            if file.metadata()?.is_dir() == fail_directory {
                Err(io::Error::other("forced sync failure"))
            } else {
                file.sync_all()
            }
        });
        assert!(matches!(outcome, Err(Error::Io(_))));
        frozen(&mut v);
        let new = v.log.progress(A).unwrap();
        assert_eq!(new.last_index, 1);
        drop(v);
        if fail_directory {
            assert!(!pending.exists());
            assert_ne!(fs::read(&head).unwrap(), old);
            let empty = Progress::default();
            assert!(Volume::recover_exact(&root, ID, &[(A, empty), (B, empty)]).is_err());
            let next = Volume::recover_exact(&root, ID, &[(A, new), (B, empty)]).unwrap();
            assert_eq!(next.progress(A).unwrap(), new);
        } else {
            assert!(pending.is_file());
            assert_eq!(fs::read(&head).unwrap(), old);
            rejected(&root);
            fs::remove_file(pending).unwrap();
            rejected(&root);
        }
    }
}

#[test]
fn failed_rename_or_publication_unwind_cannot_thaw_the_volume() {
    for unwind in [false, true] {
        let (_tmp, root) = path();
        let mut v = Volume::create(&root, ID, &[A, B]).unwrap();
        let before = fs::read(root.join("checkpoint")).unwrap();
        let result = catch_unwind(AssertUnwindSafe(|| {
            v.persist_with(B, &[], Some(&state(1, 0)), &mut |file| {
                file.sync_all()?;
                assert!(!unwind, "injected publication panic");
                fs::remove_file(root.join("pending"))
            })
        }));
        if unwind {
            assert!(result.is_err());
        } else {
            assert!(matches!(result, Ok(Err(Error::Io(_)))));
        }
        assert_eq!(fs::read(root.join("checkpoint")).unwrap(), before);
        frozen(&mut v);
        drop(v);
        rejected(&root);
    }
}

#[test]
fn publication_never_replaces_a_foreign_candidate_or_a_damaged_prior_witness() {
    let (_tmp, root) = path();
    let mut v = Volume::create(&root, ID, &[A, B]).unwrap();
    let pending = root.join("pending");
    fs::write(&pending, b"unexpected").unwrap();
    assert!(matches!(
        v.directory.publish(&v.witness.encode(), &mut File::sync_all),
        Err(Error::Io(e)) if e.kind() == ErrorKind::AlreadyExists
    ));
    assert_eq!(fs::read(&pending).unwrap(), b"unexpected");
    fs::remove_file(&pending).unwrap();
    let head = root.join("checkpoint");
    let mut old = fs::read(&head).unwrap();
    old[20] ^= 1;
    fs::write(&head, &old).unwrap();
    assert!(matches!(
        v.persist(A, &[], Some(&state(1, 0))),
        Err(Error::Mismatch)
    ));
    assert_eq!(fs::read(&head).unwrap(), old);
    assert_eq!(v.log.progress(A).unwrap(), Progress::default());
    frozen(&mut v);
    drop(v);
    rejected(&root);
}

#[test]
fn paired_rollback_needs_independent_progress() {
    let (_tmp, root) = path();
    let mut v = Volume::create(&root, ID, &[A, B]).unwrap();
    let a = v.persist(A, &[entry(1, 1)], Some(&state(1, 1))).unwrap();
    let head = root.join("checkpoint");
    let snapshot = fs::read(&head).unwrap();
    let log = root.join(LOG);
    let length = log.metadata().unwrap().len();
    let b = v.persist(B, &[], Some(&state(4, 0))).unwrap();
    drop(v);
    OpenOptions::new()
        .write(true)
        .open(&log)
        .unwrap()
        .set_len(length)
        .unwrap();
    rejected(&root);
    fs::write(&head, snapshot).unwrap();
    assert!(matches!(
        Volume::recover_exact(&root, ID, &[(A, a), (B, b)]),
        Err(Error::Mismatch)
    ));
    // Both local artifacts now consistently represent the same older image.
    let older = Volume::recover(&root, ID, &[B, A]).unwrap();
    assert_eq!(older.progress(A).unwrap(), a);
    assert_eq!(older.progress(B).unwrap(), Progress::default());
}

fn fail_at(which: usize) -> impl FnMut(&File) -> io::Result<()> {
    let mut number = 0;
    move |file| {
        number += 1;
        if number == which {
            Err(io::Error::other("injected sync error"))
        } else {
            file.sync_all()
        }
    }
}

#[test]
fn initial_install_and_recovery_propagate_every_sync_error() {
    for step in 1..=3 {
        let (_tmp, root) = path();
        let dir = Directory::acquire(&root, true).unwrap();
        let fresh = || Witness::new(ID, initial(&[A, B])).unwrap();
        assert!(matches!(
            Volume::install(dir, fresh(), &mut fail_at(step)),
            Err(Error::Io(_))
        ));
        assert!(Volume::create(&root, ID, &[A, B]).is_err());
        if step == 1 {
            assert!(root.join("pending").exists());
            rejected(&root);
        } else {
            // A renamed exact image still needs each recovery barrier.
            for phase in 1..=3 {
                assert!(matches!(
                    Volume::open(&root, fresh(), false, &mut fail_at(phase)),
                    Err(Error::Io(_))
                ));
            }
            Volume::recover(&root, ID, &[A, B]).unwrap();
        }
    }
    let (_tmp, root) = path();
    let dir = Directory::acquire(&root, true).unwrap();
    fs::create_dir(dir.log()).unwrap();
    let initial = Witness::new(ID, initial(&[A, B])).unwrap();
    assert!(matches!(
        Volume::install(dir, initial, &mut File::sync_all),
        Err(Error::Io(e)) if e.kind() == ErrorKind::AlreadyExists
    ));
    assert!(!root.join("checkpoint").exists());
    assert!(matches!(
        Volume::recover_exact(&root, ID, &[]),
        Err(Error::Roster)
    ));
}

#[test]
fn directory_io_failures_do_not_generate_a_witness() {
    let (tmp, root) = path();
    assert!(matches!(Directory::lock(root.clone()), Err(Error::Io(_))));
    let dir = Directory::acquire(&root, true).unwrap();
    assert!(matches!(
        dir.validate_names(&mut [Err(io::Error::other("failed listing item"))].into_iter()),
        Err(Error::Io(_))
    ));
    assert!(matches!(
        dir.validate_names(&mut [Ok("log".into()), Ok("checkpoint".into())].into_iter()),
        Err(Error::Io(_))
    ));
    let head = root.join("checkpoint");
    assert!(matches!(
        Directory::read_limited(&head, 10),
        Err(Error::Io(_))
    ));
    assert!(matches!(
        Directory::read_limited(&root, 10),
        Err(Error::Io(_))
    ));
    let pending = root.join("pending");
    fs::write(&pending, b"unchanged").unwrap();
    let read_only = File::open(&pending).unwrap();
    assert!(matches!(
        dir.replace(read_only, b"bytes", &mut File::sync_all),
        Err(Error::Io(_))
    ));
    assert_eq!(fs::read(&pending).unwrap(), b"unchanged");
    assert!(matches!(dir.seal(&mut File::sync_all), Err(Error::Io(_))));
    assert!(!head.exists());
    fs::rename(&root, tmp.path().join("moved")).unwrap();
    assert!(matches!(dir.check_layout(), Err(Error::Io(_))));
}

#[test]
fn missing_prior_or_foreign_path_during_publication_freezes_both_groups() {
    for missing in [true, false] {
        let (_tmp, root) = path();
        let mut v = Volume::create(&root, ID, &[A, B]).unwrap();
        let head = root.join("checkpoint");
        let prior = fs::read(&head).unwrap();
        if missing {
            fs::remove_file(&head).unwrap();
            assert!(matches!(
                v.persist(A, &[], Some(&state(2, 0))),
                Err(Error::Io(_))
            ));
            assert!(!head.exists());
            assert_eq!(v.log.progress(A).unwrap().term, 0);
        } else {
            fs::write(root.join("pending"), b"foreign").unwrap();
            assert!(matches!(
                v.persist(A, &[], Some(&state(2, 0))),
                Err(Error::Mismatch)
            ));
            assert_eq!(fs::read(&head).unwrap(), prior);
            assert_eq!(v.log.progress(A).unwrap().term, 2);
        }
        frozen(&mut v);
        drop(v);
        rejected(&root);
    }
}

fn cut(p: Progress, bytes: &[u8]) -> Anchor {
    Anchor {
        index: p.last_index,
        term: p.last_term,
        digest: p.digest,
        state: image_digest(bytes),
        voters: [ID.volume_incarnation; 3],
    }
}

fn next(v: &mut Volume, index: u64, bytes: &[u8]) -> (Progress, Anchor) {
    let p = v
        .persist(A, &[entry(index, index)], Some(&state(index, index)))
        .unwrap();
    (p, cut(p, bytes))
}

fn interrupt(v: &mut Volume, anchor: Anchor, image: &[u8], phase: RollPhase) {
    let mut observed = Vec::new();
    let result = catch_unwind(AssertUnwindSafe(|| {
        v.compact(A, anchor, image, &mut |s| {
            observed.push(s);
            assert_ne!(s, phase, "stop before returning");
        })
    }));
    assert!(result.is_err());
    assert_eq!(observed.last(), Some(&phase));
    frozen(v);
}

#[test]
fn old_and_new_witnesses_select_only_the_exact_durable_generation() {
    let first = b"snapshot 1";
    let second = b"snapshot 2";
    for rolled in [false, true] {
        for phase in [
            RollPhase::GenerationDurable,
            RollPhase::PointerStaged,
            RollPhase::PointerDurable,
        ] {
            let (_tmp, root) = path();
            let mut v = Volume::create(&root, ID, &[A]).unwrap();
            let (_, old) = next(&mut v, 1, first);
            let previous = rolled.then(|| {
                v.compact(A, old, first, &mut |_| {}).unwrap();
                old
            });
            let (_, a) = next(&mut v, 2, second);
            let (tip, _) = next(&mut v, 3, b"latest");
            interrupt(&mut v, a, second, phase);
            drop(v);
            assert!(Volume::recover_exact(&root, ID, &[(A, tip)]).is_err());
            assert!(Volume::recover_roll(&root, ID, (A, tip), a, Recovery::Strict).is_err());
            let mode = Recovery::Transition { previous };
            let after = phase == RollPhase::PointerDurable;
            let established = if after { Some(a) } else { previous };
            let stale = Progress {
                term: tip.term + 1,
                ..tip
            };
            assert!(Volume::recover_roll(&root, ID, (A, stale), a, mode).is_err());
            if phase == RollPhase::PointerStaged {
                // A torn, unreferenced file isn't an authoritative witness.
                fs::write(root.join("roll.pending"), b"short").unwrap();
            }
            let (mut ready, image) = Volume::recover_roll(&root, ID, (A, tip), a, mode).unwrap();
            assert_eq!(ready.anchor(), established);
            assert_eq!(image.as_ref().map(|i| i.anchor), established);
            assert_eq!(
                image.map(|i| i.bytes),
                established.map(|_| if after { second } else { first }.to_vec())
            );
            assert_eq!(ready.entry(A, 3).unwrap().unwrap(), entry(3, 3));
            assert_eq!(ready.progress(A).unwrap(), tip);
            let (current, latest) = next(&mut ready, 4, &[7]);
            ready.compact(A, latest, &[7], &mut |_| {}).unwrap();
            assert_eq!(ready.entry(A, 3).unwrap(), None);
            drop(ready);
            let (ready, _) =
                Volume::recover_roll(&root, ID, (A, current), latest, Recovery::Strict).unwrap();
            assert_eq!(ready.anchor(), Some(latest));
            assert_eq!(root.read_dir().unwrap().count(), 2);
        }
    }
}

#[test]
fn missing_or_damaged_selected_generation_never_falls_back() {
    let (_tmp, root) = path();
    let mut v = Volume::create(&root, ID, &[A]).unwrap();
    let (p, a) = next(&mut v, 1, b"abc");
    interrupt(&mut v, a, b"abc", RollPhase::PointerDurable);
    drop(v);
    let fresh = root.join("roll-0000000000000001");
    let file = fresh.join("image");
    let open = || {
        Volume::recover_roll(
            &root,
            ID,
            (A, p),
            a,
            Recovery::Transition { previous: None },
        )
    };
    fs::write(&file, b"wrong").unwrap();
    assert!(open().is_err());
    fs::remove_file(&file).unwrap();
    assert!(open().is_err());
    symlink(root.join("checkpoint"), &file).unwrap();
    assert!(open().is_err());
    fs::remove_file(&file).unwrap();
    fs::write(&file, b"abc").unwrap();
    // Put the alias outside the private root to exercise the inode check
    // independently of the unknown-name rejection.
    fs::hard_link(&file, root.with_extension("copy")).unwrap();
    assert!(open().is_err());
    fs::remove_file(root.with_extension("copy")).unwrap();
    OpenOptions::new()
        .write(true)
        .open(&file)
        .unwrap()
        .set_len(MAX_SNAPSHOT_BYTES as u64 + 1)
        .unwrap();
    assert!(open().is_err());
    fs::write(&file, b"abc").unwrap();
    let extra = fresh.join("unknown");
    fs::write(&extra, []).unwrap();
    assert!(open().is_err());
    fs::remove_file(extra).unwrap();
    fs::rename(fresh.join("log"), fresh.join("lost")).unwrap();
    fs::write(fresh.join("log"), []).unwrap();
    assert!(open().is_err());
    fs::remove_file(fresh.join("log")).unwrap();
    fs::rename(fresh.join("lost"), fresh.join("log")).unwrap();
    assert!(root.join("log").is_dir());
    assert!(open().is_ok());
    assert!(!root.join("log").exists());
}

#[test]
fn unknown_artifacts_are_never_interpreted_as_disposable_roll_files() {
    let (_tmp, root) = path();
    let mut v = Volume::create(&root, ID, &[A]).unwrap();
    let (p, a) = next(&mut v, 1, b"abc");
    interrupt(&mut v, a, b"abc", RollPhase::PointerStaged);
    drop(v);
    let fresh = root.join("roll-0000000000000001");
    let pending = root.join("roll.pending");
    let open = || {
        Volume::recover_roll(
            &root,
            ID,
            (A, p),
            a,
            Recovery::Transition { previous: None },
        )
    };
    for extra in [
        root.join("pending"),
        root.join("roll-00000000000000ff"),
        fresh.join("unknown"),
        fresh.join("log/unexpected"),
        fresh.join("log/1234567890123456.notraft"),
        fresh.join("log/123z567890123456.raftlog"),
    ] {
        fs::write(&extra, b"private").unwrap();
        assert!(open().is_err());
        assert_eq!(fs::read(&extra).unwrap(), b"private");
        assert!(pending.exists());
        fs::remove_file(extra).unwrap();
    }
    fs::remove_dir_all(fresh.join("log")).unwrap();
    fs::write(fresh.join("log"), b"wrong").unwrap();
    assert!(open().is_err());
    fs::remove_file(fresh.join("log")).unwrap();
    fs::remove_file(fresh.join("image")).unwrap();
    assert!(open().is_ok());
    assert!(!fresh.exists());
    assert!(!pending.exists());
    // An explicit retry after successful cleanup must also be harmless.
    assert!(open().is_ok());
}

#[test]
fn candidate_must_match_single_group_tip_and_image_before_io() {
    for groups in [&[A, B][..], &[A][..]] {
        let (_tmp, root) = path();
        let mut v = Volume::create(&root, ID, groups).unwrap();
        let (p, a) = next(&mut v, 1, b"abc");
        let mut install = |anchor, bytes: &[u8]| v.compact(A, anchor, bytes, &mut |_| {});
        if groups.len() > 1 {
            assert!(matches!(install(a, b"abc"), Err(Error::Roster)));
            continue;
        }
        assert!(matches!(
            install(Anchor { index: 0, ..a }, b"abc"),
            Err(Error::Mismatch)
        ));
        assert!(matches!(
            install(Anchor { index: 2, ..a }, b"abc"),
            Err(Error::Mismatch)
        ));
        assert!(matches!(install(a, b"a"), Err(Error::Mismatch)));
        assert!(matches!(
            install(a, &vec![0; MAX_SNAPSHOT_BYTES + 1]),
            Err(Error::Capacity)
        ));
        install(a, b"abc").unwrap();
        assert_eq!(v.progress(A).unwrap(), p);
        assert!(v.compact(A, a, b"abc", &mut |_| {}).is_err());
        let (_, new) = next(&mut v, 2, b"after");
        let base = root.join("roll-0000000000000001");
        let check = || v.directory.check_layout();
        fs::write(base.join("extra"), []).unwrap();
        assert!(check().is_err());
        fs::remove_file(base.join("extra")).unwrap();
        fs::rename(base.join("log"), root.with_extension("moved")).unwrap();
        fs::write(base.join("log"), []).unwrap();
        assert!(check().is_err());
        fs::remove_file(base.join("log")).unwrap();
        fs::rename(root.with_extension("moved"), base.join("log")).unwrap();
        fs::write(base.join("image"), b"abc!").unwrap();
        assert!(v.compact(A, new, b"after", &mut |_| {}).is_err());
        frozen(&mut v);
    }
}

#[test]
fn every_roll_and_recovery_sync_is_a_fail_stop_boundary() {
    for stop in 1..=6 {
        let (_tmp, root) = path();
        let mut v = Volume::create(&root, ID, &[A]).unwrap();
        let (p, a) = next(&mut v, 1, b"x");
        let mut calls = 0;
        let result = v.compact_with(A, a, b"x", &mut |_| {}, &mut |file| {
            calls += 1;
            if calls == stop {
                return Err(io::Error::other("media barrier failed"));
            }
            file.sync_all()
        });
        assert!(
            matches!(result, Err(Error::Io(_))),
            "sync {stop} of {calls}"
        );
        assert_eq!(calls, stop);
        frozen(&mut v);
        drop(v);
        let mode = Recovery::Transition { previous: None };
        assert!(
            Volume::recover_with(&root, ID, (A, p), a, mode, &mut |_| Err(io::Error::other(
                "seal failed"
            )))
            .is_err()
        );
        let (v, image) = Volume::recover_roll(&root, ID, (A, p), a, mode).unwrap();
        assert_eq!(v.progress(A).unwrap(), p);
        assert_eq!(image.is_some(), stop >= 5);
    }
}

#[test]
fn prior_damage_reread_failures_and_retirement_errors_isolate_the_handle() {
    for problem in [
        "layout",
        "old head",
        "chain",
        "image",
        "log",
        "staged",
        "bad staged",
        "rename",
        "unexpected",
        "root alias",
        "retired",
        "late image",
        "late log",
        "bad head",
    ] {
        let (_tmp, root) = path();
        let mut v = Volume::create(&root, ID, &[A]).unwrap();
        let (_, mut a) = next(&mut v, 1, b"x");
        assert!(matches!(
            v.compact(B, a, b"x", &mut |_| {}),
            Err(Error::UnknownGroup)
        ));
        let head = root.join("checkpoint");
        let pending = root.join("roll.pending");
        let base = root.join("roll-0000000000000001");
        let backup = root.with_extension("backup");
        match problem {
            "layout" => fs::write(root.join("extra"), []).unwrap(),
            "old head" => fs::write(&head, b"torn").unwrap(),
            "chain" => a.digest = [0; 32],
            _ => {}
        }
        let mut count = 0;
        let result = v.compact_with(
            A,
            a,
            b"x",
            &mut |phase| match (problem, phase) {
                ("staged", RollPhase::GenerationDurable) => {
                    fs::write(&pending, b"occupied").unwrap()
                }
                ("bad staged", RollPhase::PointerStaged) => fs::write(&pending, b"torn").unwrap(),
                ("rename", RollPhase::PointerStaged) => {
                    fs::remove_file(&head).unwrap();
                    fs::create_dir(&head).unwrap();
                }
                ("unexpected", RollPhase::PointerStaged) => {
                    fs::write(root.join("extra"), []).unwrap()
                }
                ("root alias", RollPhase::PointerStaged) => {
                    fs::rename(&root, &backup).unwrap();
                    symlink(&backup, &root).unwrap();
                }
                ("bad head", RollPhase::PointerDurable) => fs::write(&head, b"torn").unwrap(),
                ("retired", RollPhase::PointerDurable) => {
                    fs::write(root.join("log/unowned"), []).unwrap()
                }
                ("late image", RollPhase::PointerDurable) => {
                    fs::write(base.join("image"), b"z").unwrap()
                }
                ("late log", RollPhase::PointerDurable) => {
                    fs::remove_file(base.join("log/LOCK")).unwrap()
                }
                _ => {}
            },
            &mut |file| {
                count += 1;
                file.sync_all()?;
                match (problem, count) {
                    ("image", 3) => fs::write(base.join("image"), b"torn")?,
                    ("log", 3) => fs::remove_file(base.join("log/LOCK"))?,
                    _ => {}
                }
                Ok(())
            },
        );
        assert!(result.is_err(), "{problem}");
        frozen(&mut v);
    }
}

#[test]
fn reconciliation_checks_expected_paths_before_removing_any_artifacts() {
    let (_tmp, root) = path();
    let mut v = Volume::create(&root, ID, &[A]).unwrap();
    let (p, a) = next(&mut v, 1, b"x");
    let mode = Recovery::Transition { previous: None };
    let open = || Volume::recover_roll(&root, ID, (A, p), a, mode);
    assert!(open().is_err()); // exclusive root
    interrupt(&mut v, a, b"x", RollPhase::PointerStaged);
    drop(v);
    let pending = root.join("roll.pending");
    let head = root.join("checkpoint");
    let fresh = root.join("roll-0000000000000001");
    let parked = root.with_extension("parked");
    fs::rename(&head, &parked).unwrap();
    assert!(open().is_err());
    fs::rename(&parked, &head).unwrap();
    assert!(
        Volume::recover_roll(
            &root,
            ID,
            (A, p),
            a,
            Recovery::Transition { previous: Some(a) }
        )
        .is_err()
    );
    for file in [
        fresh.clone(),
        fresh.join("image"),
        fresh.join("log/LOCK"),
        pending.clone(),
    ] {
        fs::rename(&file, &parked).unwrap();
        symlink(&parked, &file).unwrap();
        assert!(open().is_err(), "{}", file.display());
        fs::remove_file(&file).unwrap();
        fs::rename(&parked, &file).unwrap();
        assert!(fresh.exists());
        assert!(pending.exists());
    }
    fs::rename(root.join("log/LOCK"), &parked).unwrap();
    assert!(open().is_err());
    fs::rename(&parked, root.join("log/LOCK")).unwrap();
    let mut count = 0;
    assert!(
        Volume::recover_with(&root, ID, (A, p), a, mode, &mut |file| {
            count += 1;
            if count == 3 {
                fs::remove_file(&pending)?;
            }
            file.sync_all()
        })
        .is_err()
    );
    assert!(fresh.exists());
    assert!(!pending.exists());
    let (mut v, _) = open().unwrap();
    v.compact(A, a, b"x", &mut |_| {}).unwrap();
    let backup = root.with_extension("prev");
    fs::rename(&root, &backup).unwrap();
    assert!(v.directory.check_layout().is_err());
    fs::rename(&backup, &root).unwrap();
    fs::rename(&fresh, &parked).unwrap();
    symlink(&parked, &fresh).unwrap();
    assert!(v.directory.check_layout().is_err());
    fs::remove_file(&fresh).unwrap();
    fs::rename(&parked, &fresh).unwrap();
    drop(v);
    fs::remove_file(fresh.join("log/LOCK")).unwrap();
    assert!(Volume::recover_roll(&root, ID, (A, p), a, Recovery::Strict).is_err());
}

#[test]
fn candidate_basis_requires_an_intact_root_and_exact_local_prefix() {
    for damage in [false, true] {
        let (_tmp, root) = path();
        let mut v = Volume::create(&root, ID, &[A]).unwrap();
        let (_, first) = next(&mut v, 1, b"first");
        assert!(v.basis(A, first).unwrap().is_none());
        v.compact(A, first, b"first", &mut |_| {}).unwrap();
        let (_, mut second) = next(&mut v, 2, b"second");
        let (tip, _) = next(&mut v, 3, b"third");
        let basis = v.basis(A, second).unwrap().unwrap();
        assert_eq!(basis.anchor, first);
        assert_eq!(basis.bytes, b"first");
        assert_eq!(v.progress(A).unwrap(), tip);
        if damage {
            fs::write(root.join("checkpoint"), b"torn").unwrap();
        } else {
            second.digest = [0; 32];
        }
        assert!(v.basis(A, second).is_err());
        assert!(matches!(v.basis(A, second), Err(Error::Quarantined)));
        frozen(&mut v);
    }
}

#[test]
fn interruption_while_retiring_old_generation_requires_another_verified_open() {
    let (_tmp, root) = path();
    let mut v = Volume::create(&root, ID, &[A]).unwrap();
    let (p, a) = next(&mut v, 1, b"x");
    interrupt(&mut v, a, b"x", RollPhase::PointerDurable);
    drop(v);
    let mode = Recovery::Transition { previous: None };
    let mut calls = 0;
    assert!(
        Volume::recover_with(&root, ID, (A, p), a, mode, &mut |file| {
            calls += 1;
            if calls == 3 {
                fs::remove_dir_all(root.join("log"))?;
            }
            file.sync_all()
        })
        .is_err()
    );
    let (v, image) = Volume::recover_roll(&root, ID, (A, p), a, mode).unwrap();
    assert_eq!(v.progress(A).unwrap(), p);
    assert_eq!(image.unwrap().bytes, b"x");
}

fn replacement(prior: Progress, previous: Option<Anchor>) -> Replacement {
    let mut tail = prior;
    for index in prior.last_index + 1..=7 {
        tail = tail.extend_verified(&entry(index, 3)).unwrap();
    }
    Replacement {
        prior,
        previous,
        next: cut(tail, b"replacement"),
        leader_term: 4,
    }
}

fn install_fixture(root: &Path, rolled: bool) -> (Volume, Replacement) {
    let mut v = Volume::create(root, ID, &[A]).unwrap();
    let hard = HardState {
        term: 4,
        vote: 2,
        commit: 1,
        ..Default::default()
    };
    let prefix = v.persist(A, &[entry(1, 1)], Some(&hard)).unwrap();
    let prev = rolled.then(|| {
        let c = cut(prefix, b"first");
        v.compact(A, c, b"first", &mut |_| {}).unwrap();
        c
    });
    let prior = v.persist(A, &[entry(2, 2)], None).unwrap();
    let change = replacement(prior, prev);
    (v, change)
}

#[test]
fn remote_replacement_cannot_skip_an_old_vote_or_an_ambiguous_tail() {
    let (_tmp, root) = path();
    let (mut v, p) = install_fixture(&root, true);
    let old = p.prior;
    let c = p.next;
    let prev = p.previous.unwrap();
    let expected = p.progress().unwrap();
    assert_eq!((expected.term, expected.vote, expected.commit), (4, 2, 7));
    let raised = Replacement {
        leader_term: 5,
        ..p
    }
    .progress()
    .unwrap();
    assert_eq!((raised.term, raised.vote), (5, 0));
    for wrong in [
        Replacement {
            prior: Progress { commit: 3, ..old },
            ..p
        },
        Replacement {
            prior: Progress { vote: 4, ..old },
            ..p
        },
        Replacement {
            prior: Progress {
                last_term: 5,
                ..old
            },
            ..p
        },
        Replacement {
            leader_term: 3,
            ..p
        },
        Replacement {
            next: Anchor { term: 5, ..c },
            ..p
        },
        Replacement {
            next: Anchor { index: 2, ..c },
            ..p
        },
        Replacement {
            next: Anchor {
                index: u64::MAX,
                ..c
            },
            ..p
        },
        Replacement {
            next: Anchor { term: 0, ..c },
            ..p
        },
        Replacement {
            next: Anchor { term: 1, ..c },
            ..p
        },
        Replacement {
            previous: Some(Anchor { index: 2, ..prev }),
            ..p
        },
        Replacement {
            previous: Some(Anchor {
                voters: [ID.deployment; 3],
                ..prev
            }),
            ..p
        },
    ] {
        assert!(wrong.progress().is_err(), "{wrong:?}");
        assert!(v.replace(A, wrong, b"replacement", &mut |_| {}).is_err());
        assert!(Volume::recover_replacement(&root, ID, A, wrong).is_err());
        assert_eq!(v.progress(A).unwrap(), old);
    }
    assert!(v.export(B, prev).is_err());
    assert!(v.export(A, c).is_err());
    assert_eq!(v.export(A, prev).unwrap().bytes, b"first");
    assert!(v.replace(B, p, b"replacement", &mut |_| {}).is_err());
    assert!(v.replace(A, p, b"short", &mut |_| {}).is_err());
    assert!(
        v.replace(
            A,
            Replacement {
                previous: None,
                ..p
            },
            b"replacement",
            &mut |_| {}
        )
        .is_err()
    );
    v.replace(A, p, b"replacement", &mut |_| {}).unwrap();
    assert_eq!(v.progress(A).unwrap(), expected);
    assert_eq!(v.entry(A, 2).unwrap(), None);
    assert_eq!(v.export(A, c).unwrap().bytes, b"replacement");
    fs::write(root.join("roll-0000000000000007/image"), b"torn").unwrap();
    assert!(v.export(A, c).is_err());
    frozen(&mut v);
    let (_tmp, root) = path();
    let mut multi = Volume::create(&root, ID, &[A, B]).unwrap();
    assert!(
        multi
            .replace(
                A,
                Replacement {
                    prior: Progress::default(),
                    previous: None,
                    ..p
                },
                b"replacement",
                &mut |_| {}
            )
            .is_err()
    );
}

#[test]
fn replacement_recovery_matches_both_different_progress_records() {
    for rolled in [false, true] {
        for phase in [
            RollPhase::GenerationDurable,
            RollPhase::PointerStaged,
            RollPhase::PointerDurable,
        ] {
            let (_tmp, root) = path();
            let (mut v, p) = install_fixture(&root, rolled);
            let fail = catch_unwind(AssertUnwindSafe(|| {
                v.replace(A, p, b"replacement", &mut |s| assert_ne!(s, phase))
            }));
            assert!(fail.is_err());
            frozen(&mut v);
            drop(v);
            let (mut v, image) = Volume::recover_replacement(&root, ID, A, p).unwrap();
            if phase == RollPhase::PointerDurable {
                assert_eq!(image.unwrap().anchor, p.next);
                assert_eq!(v.progress(A).unwrap(), p.progress().unwrap());
            } else {
                assert_eq!(image.map(|i| i.anchor), p.previous);
                assert_eq!(v.progress(A).unwrap(), p.prior);
                assert_eq!(v.entry(A, 2).unwrap(), Some(entry(2, 2)));
            }
        }
    }
}

#[test]
fn active_snapshot_export_rechecks_the_matching_log() {
    let (_tmp, root) = path();
    let (mut v, p) = install_fixture(&root, true);
    fs::remove_file(root.join("roll-0000000000000001/log/LOCK")).unwrap();
    assert!(v.export(A, p.previous.unwrap()).is_err());
    frozen(&mut v);
}
