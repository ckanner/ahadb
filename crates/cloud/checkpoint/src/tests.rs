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
