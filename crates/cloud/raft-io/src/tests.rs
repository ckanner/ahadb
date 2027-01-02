#![cfg(test)]

use super::*;
use protobuf::Message;
use raft::eraftpb::EntryType;
use raft_engine::Command;
use raft_engine::env::{Handle, Permission, WriteExt};
use std::io::{Seek, SeekFrom, Write};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::symlink;
use std::path::PathBuf;
use std::sync::Mutex;
use tempfile::{TempDir, tempdir};

const APPEND: &str = "0000000000000001.raftlog";
const GROUP: Group = Group {
    group: Id::new((1 << 96) + 1).unwrap(),
    group_incarnation: Id::new(3).unwrap(),
};
const NEXT: Group = Group {
    group_incarnation: Id::new((1 << 96) + 3).unwrap(),
    ..GROUP
};
const THIRD: Group = Group {
    group: Id::new(1).unwrap(),
    ..GROUP
};
const ID: Identity = Identity {
    deployment: Id::new(5).unwrap(),
    node: Id::new(9).unwrap(),
    volume_incarnation: Id::new(11).unwrap(),
};

fn path() -> (TempDir, PathBuf) {
    let temp = tempdir().unwrap();
    let dir = temp.path().join("volume");
    (temp, dir)
}

// Construct through raft-rs to prove it shares the adapter's generated types.
fn entry(index: u64, term: u64) -> raft::eraftpb::Entry {
    Entry {
        index,
        term,
        data: vec![0, 255, 0, 1].into(),
        context: vec![7, 0, 8].into(),
        ..Entry::default()
    }
}
fn hard(term: u64, vote: u64, commit: u64) -> raft::eraftpb::HardState {
    HardState {
        term,
        vote,
        commit,
        ..HardState::default()
    }
}

#[test]
fn explicit_fresh_volume_and_exact_roster_only() {
    let (_temp, dir) = path();
    let empty = Progress::default();
    let expected = [(GROUP, empty), (NEXT, empty)];
    assert!(matches!(
        Volume::create(Path::new("relative"), ID, &[GROUP]),
        Err(Error::Path)
    ));
    assert!(matches!(
        Volume::create(Path::new("/"), ID, &[GROUP]),
        Err(Error::Path)
    ));
    let invalid = dir.join(OsStr::from_bytes(b"\xff"));
    assert!(matches!(
        Volume::create(&invalid, ID, &[GROUP]),
        Err(Error::Path)
    ));
    assert!(matches!(Volume::create(&dir, ID, &[]), Err(Error::Roster)));
    assert!(matches!(
        Volume::create(&dir, ID, &[GROUP, GROUP]),
        Err(Error::Roster)
    ));
    assert!(matches!(
        Volume::create(&dir, ID, &[GROUP; MAX_GROUPS + 1]),
        Err(Error::Capacity)
    ));
    assert!(matches!(
        Volume::recover(&dir, ID, &expected),
        Err(Error::Io(_))
    ));
    assert!(!dir.exists());
    fs::create_dir(&dir).unwrap();
    assert!(matches!(
        Volume::create(&dir, ID, &[GROUP]),
        Err(Error::Io(_))
    ));
    assert!(matches!(
        Volume::recover(&dir, ID, &expected),
        Err(Error::Mismatch)
    ));
    fs::remove_dir(&dir).unwrap();
    let active = Volume::create(&dir, ID, &[NEXT, GROUP]).unwrap();
    assert!(matches!(
        Volume::create(&dir, ID, &[GROUP]),
        Err(Error::Io(_))
    ));
    assert!(matches!(
        Volume::recover(&dir, ID, &expected),
        Err(Error::Engine(_))
    ));
    assert!(matches!(active.progress(THIRD), Err(Error::UnknownGroup)));
    drop(active);
    assert!(matches!(
        Volume::recover(&dir, ID, &[(NEXT, empty)]),
        Err(Error::Mismatch)
    ));
    assert!(matches!(
        Volume::recover(&dir, ID, &[(GROUP, empty), (THIRD, empty)]),
        Err(Error::Mismatch)
    ));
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
            Volume::recover(&dir, wrong, &expected),
            Err(Error::Mismatch)
        ));
    }
    let restored = Volume::recover(&dir, ID, &expected).unwrap();
    assert_eq!(restored.progress(NEXT).unwrap(), empty);
}

#[test]
fn groups_preserve_bytes_and_progress_without_promoting_uncommitted_logs() {
    let (_temp, dir) = path();
    let mut v = Volume::create(&dir, ID, &[NEXT, THIRD, GROUP]).unwrap();
    let one = entry(1, 1);
    let mut two = entry(2, 1);
    two.sync_log = true;
    two.entry_type = EntryType::EntryConfChangeV2;
    let p = v
        .persist(GROUP, std::slice::from_ref(&one), Some(&hard(1, 7, 0)))
        .unwrap();
    assert_eq!(
        p.digest,
        [
            192, 151, 145, 64, 208, 57, 188, 70, 58, 249, 213, 212, 2, 105, 50, 203, 61, 5, 110, 5,
            82, 238, 211, 18, 98, 202, 144, 131, 10, 184, 91, 153
        ]
    );
    let appended = v.persist(GROUP, std::slice::from_ref(&two), None).unwrap();
    assert_eq!((appended.commit, appended.last_index), (0, 2));
    let old = v.persist(GROUP, &[], Some(&hard(1, 7, 1))).unwrap();
    assert_eq!(appended.digest, old.digest);
    let new = v
        .persist(NEXT, &[entry(1, 2)], Some(&hard(2, 0, 1)))
        .unwrap();
    let voted = v.persist(THIRD, &[], Some(&hard(3, 12, 0))).unwrap();
    assert_eq!(
        v.engine
            .get(v.slot(GROUP).unwrap().number, HEADER_KEY)
            .unwrap()
            .len(),
        152
    );
    assert!(matches!(
        v.persist(THIRD, &[], Some(&hard(3, 12, 0))),
        Err(Error::Empty)
    ));
    assert_eq!(v.entry(GROUP, 0).unwrap(), None);
    assert_eq!(v.entry(GROUP, 3).unwrap(), None);
    drop(v);

    let mut expected = [(GROUP, old), (THIRD, voted), (NEXT, new)];
    for stale in [
        p,
        appended,
        Progress {
            last_index: 3,
            ..old
        },
    ] {
        expected[0].1 = stale;
        assert!(matches!(
            Volume::recover(&dir, ID, &expected),
            Err(Error::Mismatch)
        ));
    }
    expected[0].1 = old;
    let mut v = Volume::recover(&dir, ID, &expected).unwrap();
    assert_eq!(v.progress(GROUP).unwrap().hard_state(), hard(1, 7, 1));
    assert_eq!(v.entry(GROUP, 1).unwrap(), Some(one));
    assert_eq!(v.entry(GROUP, 2).unwrap(), Some(two));
    assert_eq!(v.entry(NEXT, 1).unwrap(), Some(entry(1, 2)));
    assert_eq!(v.progress(THIRD).unwrap().hard_state(), hard(3, 12, 0));
}

#[test]
fn reject_invalid_transitions_without_destroying_good_state() {
    let (_temp, dir) = path();
    let mut v = Volume::create(&dir, ID, &[GROUP]).unwrap();
    assert!(matches!(v.persist(GROUP, &[], None), Err(Error::Empty)));
    assert!(matches!(
        sync(&v.engine, &mut LogBatch::default()),
        Err(Error::Empty)
    ));
    assert!(matches!(
        v.persist(GROUP, &[], Some(&hard(0, 1, 0))),
        Err(Error::HardState)
    ));
    let p = v
        .persist(GROUP, &[entry(1, 2)], Some(&hard(2, 4, 1)))
        .unwrap();
    let mut unknown_state = hard(3, 0, 1);
    unknown_state.mut_unknown_fields().add_varint(99, 1);
    for bad in [
        hard(1, 4, 1),
        hard(2, 4, 0),
        hard(2, 5, 1),
        hard(2, 0, 1),
        hard(3, 0, 2),
        unknown_state,
    ] {
        assert!(matches!(
            v.persist(GROUP, &[], Some(&bad)),
            Err(Error::HardState)
        ));
    }
    let mut unknown = entry(2, 2);
    unknown.mut_unknown_fields().add_varint(99, 1);
    for bad in [entry(3, 2), entry(2, 0), entry(2, 1), entry(2, 3), unknown] {
        assert!(matches!(v.persist(GROUP, &[bad], None), Err(Error::Entry)));
    }
    assert!(matches!(
        v.persist(GROUP, &[entry(2, 2), entry(4, 2)], None),
        Err(Error::Entry)
    ));
    assert!(matches!(
        Progress {
            last_index: u64::MAX - 1,
            ..p
        }
        .extend(&entry(u64::MAX, 2)),
        Err(Error::Entry)
    ));
    assert_eq!(v.progress(GROUP).unwrap(), p);
    assert_eq!(v.entry(GROUP, 2).unwrap(), None);
    assert_eq!(v.persist(GROUP, &[], Some(&hard(3, 0, 1))).unwrap().term, 3);
    assert_eq!(
        v.persist(GROUP, &[], Some(&hard(3, 17, 1))).unwrap().vote,
        17
    );
}

#[test]
fn only_a_different_uncommitted_suffix_can_replace_the_tail() {
    let (_temp, dir) = path();
    let mut v = Volume::create(&dir, ID, &[GROUP, NEXT]).unwrap();
    let log = [entry(1, 1), entry(2, 2), entry(3, 2), entry(4, 3)];
    let p = v.persist(GROUP, &log, Some(&hard(3, 4, 1))).unwrap();
    assert!(matches!(
        v.persist(GROUP, &[entry(1, 4)], Some(&hard(4, 0, 1))),
        Err(Error::Conflict)
    ));
    let mut counterfeit = entry(2, 2);
    counterfeit.data = b"other".to_vec().into();
    assert!(matches!(
        v.persist(GROUP, &[counterfeit], None),
        Err(Error::Conflict)
    ));
    assert_eq!(v.progress(GROUP).unwrap(), p);
    let replacement = v
        .persist(GROUP, &[entry(2, 4)], Some(&hard(4, 0, 2)))
        .unwrap();
    let straight = v
        .persist(NEXT, &[entry(1, 1), entry(2, 4)], Some(&hard(4, 0, 2)))
        .unwrap();
    assert_eq!(replacement, straight);
    drop(v);
    let mut v = Volume::recover(&dir, ID, &[(GROUP, replacement), (NEXT, straight)]).unwrap();
    assert_eq!(v.entry(GROUP, 2).unwrap(), Some(entry(2, 4)));
    assert!(v.entry(GROUP, 3).unwrap().is_none());
    assert_eq!(v.engine.last_index(v.slot(GROUP).unwrap().number), Some(2));
}

#[test]
fn native_write_bounds_include_envelope_bytes() {
    let (_temp, dir) = path();
    let mut v = Volume::create(&dir, ID, &[GROUP]).unwrap();
    let hs = hard(1, 2, 0);
    assert!(matches!(
        v.persist(GROUP, &vec![entry(1, 1); MAX_BATCH_ENTRIES + 1], Some(&hs)),
        Err(Error::Capacity)
    ));
    let mut e = entry(1, 1);
    e.data = vec![7; MAX_ENTRY_BYTES].into();
    assert!(matches!(
        v.persist(GROUP, &[e.clone()], Some(&hs)),
        Err(Error::Capacity)
    ));
    e.context.clear();
    assert!(matches!(
        v.persist(GROUP, &[e.clone()], Some(&hs)),
        Err(Error::Capacity)
    ));
    e.data.truncate(MAX_ENTRY_BYTES - 8);
    assert_eq!(e.compute_size() as usize, MAX_ENTRY_BYTES);
    let mut full = vec![e.clone(); 8];
    for (i, ent) in full.iter_mut().enumerate() {
        ent.index = 1 + i as u64;
    }
    assert!(matches!(
        v.persist(GROUP, &full, Some(&hs)),
        Err(Error::Capacity)
    ));
    assert_eq!(v.progress(GROUP).unwrap(), Progress::default());
    v.persist(GROUP, std::slice::from_ref(&e), Some(&hs))
        .unwrap();
    assert_eq!(v.entry(GROUP, 1).unwrap(), Some(e));
}

#[test]
fn preflight_refuses_unsafe_or_incomplete_layout_before_engine_open() {
    let (temp, dir) = path();
    drop(Volume::create(&dir, ID, &[GROUP]).unwrap());
    preflight(&dir).unwrap();
    let original = dir.join(APPEND);
    let copy = temp.path().join("copy");
    let lock = dir.join("LOCK");
    let rewrite = dir.join(REWRITE);
    let expected = [(GROUP, Progress::default())];
    let reject = || {
        assert!(matches!(
            Volume::recover(&dir, ID, &expected),
            Err(Error::Mismatch)
        ))
    };
    symlink(&dir, &copy).unwrap();
    assert!(matches!(preflight(&copy), Err(Error::Mismatch)));
    fs::remove_file(&copy).unwrap();
    let alias = dir.join("extra");
    symlink(&original, &alias).unwrap();
    reject();
    fs::remove_file(&alias).unwrap();
    fs::hard_link(&original, &copy).unwrap();
    reject();
    fs::remove_file(&copy).unwrap();
    fs::write(&lock, b"must not truncate").unwrap();
    reject();
    assert_eq!(fs::read(&lock).unwrap(), b"must not truncate");
    fs::write(&lock, []).unwrap();
    for file in [&lock, &rewrite, &original] {
        fs::rename(file, &copy).unwrap();
        reject();
        assert!(!file.exists());
        fs::rename(&copy, file).unwrap();
    }
    let gap = dir.join("0000000000000003.raftlog");
    fs::copy(&original, &gap).unwrap();
    reject();
    fs::remove_file(gap).unwrap();
    fs::write(&rewrite, [0; V2_HEADER.len()]).unwrap();
    reject();
    fs::write(&rewrite, [V2_HEADER, b"extra"].concat()).unwrap();
    reject();
    fs::write(&rewrite, [0; 2]).unwrap();
    assert!(matches!(
        Volume::recover(&dir, ID, &expected),
        Err(Error::Io(_))
    ));
    assert_eq!(fs::read(&rewrite).unwrap(), [0; 2]);
    fs::write(&rewrite, V2_HEADER).unwrap();
    drop(Volume::recover(&dir, ID, &expected).unwrap());
}

#[test]
fn reject_lost_progress_wrong_entries_and_boundary_mismatches_even_with_valid_crc() {
    for damage in ["lost", "first", "last", "bytes", "0-old-key", "z-unknown"] {
        let (_temp, dir) = path();
        let mut v = Volume::create(&dir, ID, &[GROUP]).unwrap();
        let p = v
            .persist(GROUP, &[entry(1, 1), entry(2, 1)], Some(&hard(1, 7, 2)))
            .unwrap();
        let slot = v.slot(GROUP).unwrap();
        let mut batch = LogBatch::default();
        match damage {
            "0-old-key" | "z-unknown" => batch
                .put(slot.number, damage.as_bytes().to_vec(), b"unknown".to_vec())
                .unwrap(),
            "lost" => batch.delete(slot.number, HEADER_KEY.to_vec()),
            "first" => batch.add_command(slot.number, Command::Compact { index: 2 }),
            "last" => batch
                .add_entries::<Record>(slot.number, &[entry(3, 1)])
                .unwrap(),
            _ => {
                let mut other = entry(2, 1);
                other.data = vec![0, 255, 0].into();
                other.context = vec![1, 7, 0, 8].into();
                batch.add_entries::<Record>(slot.number, &[other]).unwrap();
            }
        }
        sync(&v.engine, &mut batch).unwrap();
        drop(v);
        assert!(
            matches!(
                Volume::recover(&dir, ID, &[(GROUP, p)]),
                Err(Error::Mismatch)
            ),
            "{damage}"
        );
    }
}

#[test]
fn zero_tail_and_media_damage_are_never_auto_repaired() {
    let (_temp, dir) = path();
    let mut v = Volume::create(&dir, ID, &[GROUP]).unwrap();
    let p = v
        .persist(GROUP, &[entry(1, 1)], Some(&hard(1, 1, 1)))
        .unwrap();
    drop(v);
    let log = dir.join(APPEND);
    let mut bytes = fs::read(&log).unwrap();
    let len = bytes.len();
    bytes.resize(len + 64, 0);
    fs::write(&log, &bytes).unwrap();
    assert!(matches!(
        Volume::recover(&dir, ID, &[(GROUP, p)]),
        Err(Error::Engine(_))
    ));
    assert_eq!(fs::read(&log).unwrap(), bytes);
    bytes.truncate(len);
    bytes[len - 1] ^= 1;
    fs::write(&log, &bytes).unwrap();
    assert!(matches!(
        Volume::recover(&dir, ID, &[(GROUP, p)]),
        Err(Error::Engine(_))
    ));
    assert_eq!(fs::read(log).unwrap(), bytes);
}

fn quarantined<F: FileSystem + 'static>(v: &mut Volume<F>) {
    for g in [GROUP, NEXT] {
        assert!(matches!(v.progress(g), Err(Error::Quarantined)));
        assert!(matches!(v.entry(g, 1), Err(Error::Quarantined)));
        assert!(matches!(
            v.persist(g, &[entry(2, 2)], Some(&hard(2, 2, 0))),
            Err(Error::Quarantined)
        ));
    }
}

#[test]
fn missing_promised_entry_freezes_the_entire_volume() {
    let (_temp, dir) = path();
    let mut v = Volume::create(&dir, ID, &[GROUP, NEXT]).unwrap();
    v.persist(GROUP, &[entry(1, 1)], Some(&hard(1, 0, 1)))
        .unwrap();
    let mut batch = LogBatch::default();
    batch.add_command(v.slot(GROUP).unwrap().number, Command::Clean);
    sync(&v.engine, &mut batch).unwrap();
    assert!(matches!(v.entry(GROUP, 1), Err(Error::Mismatch)));
    quarantined(&mut v);
}

// File-system fault injection is local to one volume. A sync is counted
// only after the real handle succeeds. No process-wide failpoints.
#[derive(Default, Clone)]
struct Observer(Arc<Mutex<Trace>>);
#[derive(Default)]
struct Trace {
    fail_create: bool,
    remove_rewrite: bool,
    fail_write: bool,
    fail_sync: bool,
    events: Vec<&'static str>,
}
struct Observed {
    file: Arc<<DefaultFileSystem as FileSystem>::Handle>,
    observer: Observer,
}
impl Observer {
    fn wrap(&self, file: <DefaultFileSystem as FileSystem>::Handle) -> Observed {
        Observed {
            file: Arc::new(file),
            observer: self.clone(),
        }
    }
    fn events(&self) -> Vec<&'static str> {
        std::mem::take(&mut self.0.lock().unwrap().events)
    }
}
impl Handle for Observed {
    fn truncate(&self, offset: usize) -> io::Result<()> {
        self.file.truncate(offset)
    }
    fn file_size(&self) -> io::Result<usize> {
        self.file.file_size()
    }
    fn sync(&self) -> io::Result<()> {
        let mut trace = self.observer.0.lock().unwrap();
        if std::mem::take(&mut trace.fail_sync) {
            trace.events.push("sync-failed");
            return Err(io::Error::other("injected raft-io sync failure"));
        }
        self.file.sync()?;
        trace.events.push("synced");
        Ok(())
    }
}
struct Writer(<DefaultFileSystem as FileSystem>::Writer, Observer);
impl Write for Writer {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let mut trace = self.1.0.lock().unwrap();
        if bytes != V2_HEADER && std::mem::take(&mut trace.fail_write) {
            trace.events.push("write-failed");
            return Err(io::Error::other("injected raft-io write failure"));
        }
        let n = self.0.write(bytes)?;
        trace.events.push("wrote");
        Ok(n)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.0.flush()
    }
}
impl Seek for Writer {
    fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
        self.0.seek(pos)
    }
}
impl WriteExt for Writer {
    fn truncate(&mut self, offset: usize) -> io::Result<()> {
        self.0.truncate(offset)
    }
    fn allocate(&mut self, offset: usize, size: usize) -> io::Result<()> {
        self.0.allocate(offset, size)
    }
}
impl FileSystem for Observer {
    type Handle = Observed;
    type Reader = <DefaultFileSystem as FileSystem>::Reader;
    type Writer = Writer;
    fn create<P: AsRef<Path>>(&self, path: P) -> io::Result<Observed> {
        let path = path.as_ref();
        let trace = self.0.lock().unwrap();
        if trace.fail_create {
            return Err(io::Error::other("injected create failure"));
        }
        let file = DefaultFileSystem.create(path)?;
        if trace.remove_rewrite && path.file_name() == Some(OsStr::new(REWRITE)) {
            fs::remove_file(path)?;
        }
        Ok(self.wrap(file))
    }
    fn open<P: AsRef<Path>>(&self, path: P, perm: Permission) -> io::Result<Observed> {
        Ok(self.wrap(DefaultFileSystem.open(path, perm)?))
    }
    fn delete<P: AsRef<Path>>(&self, path: P) -> io::Result<()> {
        DefaultFileSystem.delete(path)
    }
    fn rename<P: AsRef<Path>>(&self, src: P, dst: P) -> io::Result<()> {
        DefaultFileSystem.rename(src, dst)
    }
    fn new_reader(&self, handle: Arc<Observed>) -> io::Result<Self::Reader> {
        DefaultFileSystem.new_reader(handle.file.clone())
    }
    fn new_writer(&self, handle: Arc<Observed>) -> io::Result<Self::Writer> {
        Ok(Writer(
            DefaultFileSystem.new_writer(handle.file.clone())?,
            self.clone(),
        ))
    }
}

#[test]
fn each_accepted_batch_syncs_and_an_append_error_stops_all_groups() {
    let (_temp, dir) = path();
    let observer = Observer::default();
    let mut v = Volume::initialize(&dir, ID, &[GROUP, NEXT], observer.clone()).unwrap();
    assert_eq!(observer.events().last(), Some(&"synced"));
    assert!(matches!(v.persist(GROUP, &[], None), Err(Error::Empty)));
    assert!(matches!(
        v.persist(GROUP, &[entry(2, 1)], Some(&hard(1, 0, 0))),
        Err(Error::Entry)
    ));
    assert!(observer.events().is_empty());
    v.persist(GROUP, &[entry(1, 1), entry(2, 1)], Some(&hard(1, 1, 0)))
        .unwrap();
    assert_eq!(observer.events(), ["wrote", "synced"]);
    let p = v.persist(GROUP, &[], Some(&hard(1, 1, 1))).unwrap();
    assert_eq!(observer.events(), ["wrote", "synced"]);
    observer.0.lock().unwrap().fail_write = true;
    let e = v.persist(GROUP, &[entry(3, 1)], None).unwrap_err();
    assert!(
        e.to_string().contains("injected raft-io write failure"),
        "{e}"
    );
    assert!(observer.events().contains(&"write-failed"));
    quarantined(&mut v);
    assert!(observer.events().is_empty());
    drop(v);
    let mut restored =
        Volume::recover(&dir, ID, &[(GROUP, p), (NEXT, Progress::default())]).unwrap();
    assert_eq!(restored.entry(GROUP, 3).unwrap(), None);
}

#[test]
fn a_storage_sync_panic_cannot_be_followed_by_another_write_or_read() {
    let (_temp, dir) = path();
    let observer = Observer::default();
    let mut v = Volume::initialize(&dir, ID, &[GROUP, NEXT], observer.clone()).unwrap();
    observer.events();
    observer.0.lock().unwrap().fail_sync = true;
    let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        v.persist(GROUP, &[entry(1, 1)], Some(&hard(1, 1, 0)))
    }))
    .expect_err("sync failure must not be reported as a normal completion");
    assert!(
        panic
            .downcast_ref::<String>()
            .unwrap()
            .contains("injected raft-io sync failure")
    );
    assert_eq!(observer.events(), ["wrote", "sync-failed"]);
    quarantined(&mut v);
    assert!(observer.events().is_empty());
    drop(v);
    // The bytes may have reached media despite the failure. Old progress
    // cannot authorize automatic adoption of an uncertain longer tail.
    assert!(matches!(
        Volume::recover(
            &dir,
            ID,
            &[(GROUP, Progress::default()), (NEXT, Progress::default())]
        ),
        Err(Error::Mismatch)
    ));
}

#[test]
fn preflight_propagates_listing_and_metadata_errors() {
    let (_temp, dir) = path();
    assert!(matches!(
        check_directory(fs::read_dir(&dir)),
        Err(Error::Io(_))
    ));
    let fault = io::Error::other("listing interrupted");
    assert!(matches!(checked_name(Err(fault)), Err(Error::Io(_))));
    fs::create_dir(&dir).unwrap();
    let file = dir.join(APPEND);
    fs::write(&file, V2_HEADER).unwrap();
    let stale = fs::read_dir(&dir).unwrap().next().unwrap();
    fs::remove_file(file).unwrap();
    assert!(matches!(checked_name(stale), Err(Error::Io(_))));
    assert!(matches!(
        publish_directory(Path::new("/")),
        Err(Error::Path)
    ));
}

#[test]
fn invalid_recovery_inputs_or_empty_native_progress_fail_closed() {
    let (_temp, dir) = path();
    let slots = [(GROUP, Progress::default())];
    assert!(matches!(
        Volume::recover(Path::new("relative"), ID, &slots),
        Err(Error::Path)
    ));
    assert!(matches!(Volume::recover(&dir, ID, &[]), Err(Error::Roster)));
    assert!(matches!(
        Volume::recover(&dir, ID, &[slots[0], slots[0]]),
        Err(Error::Roster)
    ));
    assert!(!dir.exists());
    assert!(matches!(completion(Ok(0)), Err(Error::Mismatch)));

    let mut v = Volume::create(&dir, ID, &[GROUP]).unwrap();
    let mut frame = v.slot(GROUP).unwrap().frame(ID, GROUP, &[]);
    frame.key = b"__\x01"; // Raft Engine reserves the atomic-group key.
    assert!(matches!(
        write_frames(&v.engine, [frame]),
        Err(Error::Engine(raft_engine::Error::InvalidArgument(_)))
    ));
    assert!(matches!(
        v.persist(GROUP, &[], Some(&HardState::default())),
        Err(Error::Empty)
    ));
}

#[test]
fn partial_creation_never_yields_a_usable_handle_or_automatic_repair() {
    let root = tempdir().unwrap();
    assert!(matches!(
        Volume::initialize(root.path(), ID, &[], Observer::default()),
        Err(Error::Roster)
    ));
    assert!(matches!(
        Volume::initialize(Path::new("relative"), ID, &[GROUP], Observer::default()),
        Err(Error::Path)
    ));
    assert!(matches!(
        Volume::initialize(root.path(), ID, &[GROUP], Observer::default()),
        Err(Error::Io(_))
    ));
    for phase in ["open", "write", "publish"] {
        let (_temp, dir) = path();
        let observer = Observer::default();
        {
            let mut trace = observer.0.lock().unwrap();
            match phase {
                "open" => trace.fail_create = true,
                "write" => trace.fail_write = true,
                _ => trace.remove_rewrite = true,
            }
        }
        let e = Volume::initialize(&dir, ID, &[GROUP], observer)
            .err()
            .expect("injected failure");
        match phase {
            "open" => assert!(e.to_string().contains("injected create failure"), "{e:?}"),
            "write" => assert!(
                e.to_string().contains("injected raft-io write failure"),
                "{e:?}"
            ),
            _ => assert!(matches!(e, Error::Io(_))),
        }
        assert!(dir.exists());
        assert!(matches!(
            Volume::create(&dir, ID, &[GROUP]),
            Err(Error::Io(_))
        ));
        assert!(Volume::recover(&dir, ID, &[(GROUP, Progress::default())]).is_err());
    }
}

#[test]
fn damaged_or_missing_prefix_cannot_be_reblessed_by_an_overwrite() {
    for mode in ["missing", "term", "content"] {
        let (_temp, dir) = path();
        let mut v = Volume::create(&dir, ID, &[GROUP, NEXT]).unwrap();
        let p = v
            .persist(GROUP, &[entry(1, 1), entry(2, 2)], Some(&hard(2, 1, 1)))
            .unwrap();
        let slot = v.slot(GROUP).unwrap();
        let mut batch = LogBatch::default();
        if mode == "missing" {
            batch.add_command(slot.number, Command::Compact { index: 2 });
        } else {
            let mut first = entry(1, if mode == "term" { 4 } else { 1 });
            first.data = b"other".to_vec().into();
            batch
                .add_entries::<Record>(slot.number, &[first, entry(2, 2)])
                .unwrap();
        }
        sync(&v.engine, &mut batch).unwrap();
        let e = v
            .persist(GROUP, &[entry(2, 3)], Some(&hard(3, 2, 1)))
            .unwrap_err();
        if mode == "term" {
            assert!(matches!(e, Error::Entry));
        } else {
            assert!(matches!(e, Error::Mismatch));
        }
        quarantined(&mut v);
        drop(v);
        assert!(Volume::recover(&dir, ID, &[(GROUP, p), (NEXT, Progress::default())]).is_err());
    }
}

#[test]
fn rejected_reconvergence_of_a_conflicting_log_does_not_change_progress() {
    let (_temp, dir) = path();
    let mut v = Volume::create(&dir, ID, &[GROUP]).unwrap();
    let p = v
        .persist(GROUP, &[entry(1, 1), entry(2, 3)], Some(&hard(3, 1, 0)))
        .unwrap();
    assert!(matches!(
        v.persist(GROUP, &[entry(1, 2), entry(2, 3)], None),
        Err(Error::Conflict)
    ));
    assert_eq!(v.progress(GROUP).unwrap(), p);
}

#[test]
fn media_checksum_error_in_a_promised_entry_stops_all_groups() {
    let (_temp, dir) = path();
    let mut v = Volume::create(&dir, ID, &[GROUP, NEXT]).unwrap();
    let marker = b"ahadb media test unique record";
    let mut first = entry(1, 1);
    first.data = marker.to_vec().into();
    v.persist(GROUP, &[first], Some(&hard(1, 1, 0))).unwrap();
    let log = dir.join(APPEND);
    let all = fs::read(&log).unwrap();
    let at = all.windows(marker.len()).position(|w| w == marker).unwrap();
    let mut writer = fs::OpenOptions::new().write(true).open(log).unwrap();
    writer.seek(SeekFrom::Start(at as u64)).unwrap();
    writer.write_all(b"X").unwrap();
    writer.sync_all().unwrap();
    assert!(matches!(v.entry(GROUP, 1), Err(Error::Engine(_))));
    quarantined(&mut v);
}

#[test]
fn real_segment_rotation_cannot_hide_a_gap_or_rollback_to_a_valid_prefix() {
    let (temp, dir) = path();
    let v = Volume::create(&dir, ID, &[GROUP]).unwrap();
    let mut slot = v.slot(GROUP).unwrap();
    drop(v);
    // Force actual native rotations without allocating hundreds of MiB.
    let mut cfg = config(&dir).unwrap();
    cfg.target_file_size = ReadableSize(1);
    let engine = Engine::open(cfg).unwrap();
    for idx in 1..=2 {
        let entries = [entry(idx, 1)];
        slot.progress = slot
            .progress
            .advance(&entries, Some(&hard(1, 0, idx)))
            .unwrap();
        write_frames(&engine, [slot.frame(ID, GROUP, &entries)]).unwrap();
    }
    drop(engine);
    let expected = [(GROUP, slot.progress)];
    let mut v = Volume::recover(&dir, ID, &expected).unwrap();
    assert_eq!(v.entry(GROUP, 1).unwrap(), Some(entry(1, 1)));
    assert_eq!(v.entry(GROUP, 2).unwrap(), Some(entry(2, 1)));
    drop(v);
    for n in [2, 3] {
        let src = dir.join(format!("{n:016}.raftlog"));
        let lost = temp.path().join("missing");
        fs::rename(&src, &lost).unwrap();
        assert!(matches!(
            Volume::recover(&dir, ID, &expected),
            Err(Error::Mismatch)
        ));
        assert!(!src.exists());
        fs::rename(lost, src).unwrap();
    }
    drop(Volume::recover(&dir, ID, &expected).unwrap());
}

fn anchor(progress: Progress) -> Anchor {
    Anchor {
        index: progress.last_index,
        term: progress.last_term,
        digest: progress.digest,
        state: [8; 32],
        voters: [ID.volume_incarnation; 3],
    }
}

#[test]
fn rolled_engine_retains_entire_suffix_and_original_chain() {
    for (end, commit) in [(1, 1), (3, 1), (8, 6), (15, 1), (16, 16)] {
        let (tmp, old_path) = path();
        let path = tmp.path().join("rolled");
        let mut old = Volume::create(&old_path, ID, &[GROUP]).unwrap();
        let cut = anchor(
            old.persist(GROUP, &[entry(1, 1)], Some(&hard(1, 2, 1)))
                .unwrap(),
        );
        let suffix: Vec<_> = (2..=end).map(|i| entry(i, 2)).collect();
        let original = old
            .persist(GROUP, &suffix, Some(&hard(3, 1, commit)))
            .unwrap();
        let mut next = old.roll(&path, GROUP, cut).unwrap();
        assert_eq!(next.progress(GROUP).unwrap(), original);
        assert_eq!(next.entry(GROUP, 1).unwrap(), None);
        assert_eq!(old.entry(GROUP, 1).unwrap().unwrap(), entry(1, 1));
        for e in suffix {
            assert_eq!(next.entry(GROUP, e.index).unwrap().unwrap(), e);
        }
        assert!(matches!(
            next.persist(GROUP, &[entry(1, 3)], None),
            Err(Error::Conflict)
        ));
        assert!(next.roll(&tmp.path().join("bad"), GROUP, cut).is_err());
        drop(next);
        assert!(Volume::recover(&path, ID, &[(GROUP, original)]).is_err());
        for wrong in [
            Anchor {
                state: [0; 32],
                ..cut
            },
            Anchor {
                voters: [ID.node; 3],
                ..cut
            },
            Anchor {
                digest: [0; 32],
                ..cut
            },
        ] {
            assert!(Volume::recover_compacted(&path, ID, GROUP, original, wrong).is_err());
        }
        let mut next = Volume::recover_compacted(&path, ID, GROUP, original, cut).unwrap();
        let replace = [entry(commit + 1, 4)];
        let hs = hard(4, 3, commit + 1);
        let progress = next.persist(GROUP, &replace, Some(&hs)).unwrap();
        assert_eq!(old.persist(GROUP, &replace, Some(&hs)).unwrap(), progress);
        let cut2 = anchor(progress);
        let path2 = tmp.path().join("latest");
        let v = next.roll(&path2, GROUP, cut2).unwrap();
        assert_eq!(v.progress(GROUP).unwrap(), progress);
        drop(v);
        let mut v = Volume::recover_compacted(&path2, ID, GROUP, progress, cut2).unwrap();
        assert_eq!(v.entry(GROUP, commit + 1).unwrap(), None);
        assert_eq!(v.progress(GROUP).unwrap(), progress);
    }
}

#[test]
fn only_a_fresh_path_and_genuine_committed_cut_may_roll() {
    let (tmp, old_path) = path();
    let bad = tmp.path().join("unused");
    let mut old = Volume::create(&old_path, ID, &[GROUP, NEXT]).unwrap();
    let log = [entry(1, 1), entry(2, 2)];
    let hs = hard(2, 2, 1);
    let cut = anchor(old.persist(GROUP, &log, Some(&hs)).unwrap());
    assert!(matches!(old.roll(&bad, GROUP, cut), Err(Error::Mismatch)));
    assert!(matches!(
        old.roll(&bad, THIRD, cut),
        Err(Error::UnknownGroup)
    ));
    assert!(!bad.exists());

    let mut old = Volume::create(&tmp.path().join("solo"), ID, &[GROUP]).unwrap();
    let p = old.persist(GROUP, &log, Some(&hs)).unwrap();
    assert!(old.roll(&bad, GROUP, cut).is_err());
    let c = Anchor {
        index: 1,
        term: 1,
        ..cut
    };
    for (a, tip) in [
        (Anchor { index: 0, ..c }, p),
        (c, Progress { commit: 3, ..p }),
        (
            c,
            Progress {
                last_index: u64::MAX,
                ..p
            },
        ),
        (Anchor { term: 0, ..c }, p),
        (Anchor { term: 3, ..c }, p),
    ] {
        assert!(a.prefix(tip).is_err());
    }
    assert!(old.roll(&bad, GROUP, c).is_err());
    assert!(matches!(old.progress(GROUP), Err(Error::Quarantined)));
    assert!(!bad.exists());
}

#[test]
fn roll_never_publishes_a_short_or_mixed_generation_after_source_failure() {
    for case in ["header", "missing", "collision"] {
        let (tmp, old_path) = path();
        let fresh = tmp.path().join("fresh");
        let mut old = Volume::create(&old_path, ID, &[GROUP]).unwrap();
        let cut = anchor(
            old.persist(GROUP, &[entry(1, 1)], Some(&hard(1, 2, 1)))
                .unwrap(),
        );
        match case {
            "header" => old.slots.get_mut(&GROUP).unwrap().progress.vote = 3,
            "missing" => {
                let mut batch = LogBatch::default();
                batch.add_command(1, Command::Compact { index: 2 });
                sync(&old.engine, &mut batch).unwrap();
            }
            _ => fs::create_dir(&fresh).unwrap(),
        }
        assert!(old.roll(&fresh, GROUP, cut).is_err(), "{case}");
        assert!(matches!(old.progress(GROUP), Err(Error::Quarantined)));
        assert!(!fresh.join("LOCK").exists());
    }
}

#[test]
fn suffix_transfer_aborts_on_broken_chain_read_failure_or_rejected_write() {
    let (tmp, old_path) = path();
    let mut source = Volume::create(&old_path, ID, &[GROUP]).unwrap();
    let mut target = Volume::create(&tmp.path().join("foreign"), ID, &[NEXT]).unwrap();
    let tip = source
        .persist(GROUP, &[entry(1, 1)], Some(&hard(1, 1, 1)))
        .unwrap();
    let mut slot = source.slot(GROUP).unwrap();
    slot.anchor = Some(Anchor {
        index: 2,
        ..anchor(tip)
    });
    assert!(matches!(source.inspect(slot, 1, &[]), Err(Error::Mismatch)));
    slot = source.slot(GROUP).unwrap();
    assert!(matches!(
        source.copy_suffix(slot, GROUP, 0, &mut target),
        Err(Error::UnknownGroup)
    ));
    slot.progress.last_index = 2;
    assert!(matches!(
        source.copy_suffix(slot, GROUP, 0, &mut target),
        Err(Error::Mismatch)
    ));
    source
        .persist(
            GROUP,
            &(2..=9).map(|i| entry(i, 1)).collect::<Vec<_>>(),
            None,
        )
        .unwrap();
    let slot = source.slot(GROUP).unwrap();
    assert!(matches!(
        source.copy_suffix(slot, GROUP, 0, &mut target),
        Err(Error::UnknownGroup)
    ));
}

#[test]
fn certified_cut_verification_alone_cannot_advance_the_volume() {
    let (_tmp, dir) = path();
    let mut v = Volume::create(&dir, ID, &[GROUP]).unwrap();
    let a = anchor(
        v.persist(GROUP, &[entry(1, 1)], Some(&hard(1, 2, 1)))
            .unwrap(),
    );
    let latest = v.persist(GROUP, &[entry(2, 1)], None).unwrap();
    v.verify_cut(GROUP, a).unwrap();
    assert_eq!(latest, v.progress(GROUP).unwrap());
    assert_eq!(v.entry(GROUP, 2).unwrap(), Some(entry(2, 1)));
    assert!(
        v.verify_cut(
            GROUP,
            Anchor {
                digest: [0; 32],
                ..a
            }
        )
        .is_err()
    );
    assert!(matches!(v.progress(GROUP), Err(Error::Quarantined)));
}

#[test]
fn detached_steps_and_empty_replacement_suffix_share_the_same_entry_chain() {
    let (tmp, source) = path();
    let mut v = Volume::create(&source, ID, &[GROUP]).unwrap();
    let input: Vec<_> = (1..=8).map(|i| entry(i, i)).collect();
    let p = v.persist(GROUP, &input, Some(&hard(8, 2, 8))).unwrap();
    let mut detached = Progress {
        term: p.term,
        vote: p.vote,
        ..Progress::default()
    };
    for item in &input {
        detached = detached.extend_verified(item).unwrap();
    }
    assert_eq!(detached.digest, p.digest);
    assert_eq!(detached.commit, 0);
    assert!(detached.extend_verified(&entry(10, 8)).is_err());
    let cut = anchor(p);
    let installed = tmp.path().join("installed");
    assert!(Volume::create_compacted(&installed, ID, GROUP, p, Anchor { term: 9, ..cut }).is_err());
    assert!(
        Volume::create_compacted(
            &installed,
            ID,
            GROUP,
            p,
            Anchor {
                digest: [0; 32],
                ..cut
            }
        )
        .is_err()
    );
    assert!(!installed.exists());
    let mut v = Volume::create_compacted(&installed, ID, GROUP, p, cut).unwrap();
    assert!(v.entry(GROUP, p.commit).unwrap().is_none());
    let after = v
        .persist(GROUP, &[entry(9, 9)], Some(&hard(9, 1, 9)))
        .unwrap();
    drop(v);
    let mut v = Volume::recover_compacted(&installed, ID, GROUP, after, cut).unwrap();
    assert_eq!(v.entry(GROUP, 9).unwrap(), Some(entry(9, 9)));
}

#[test]
fn active_generation_reverification_rejects_missing_live_file_names() {
    let (_tmp, path) = path();
    let mut v = Volume::create(&path, ID, &[GROUP]).unwrap();
    v.verify_live().unwrap();
    fs::remove_file(path.join("LOCK")).unwrap();
    assert!(v.verify_live().is_err());
    assert!(matches!(v.verify_live(), Err(Error::Quarantined)));
}

#[test]
fn prepared_roll_uses_current_term_vote_and_exact_retained_suffix() {
    for (end, commit) in [(1, 1), (2, 1), (12, 9), (17, 17)] {
        let (tmp, source) = path();
        let dest = tmp.path().join("staged");
        let mut v = Volume::create(&source, ID, &[GROUP]).unwrap();
        let base = v
            .persist(GROUP, &[entry(1, 1)], Some(&hard(1, 2, 1)))
            .unwrap();
        let cut = anchor(base);
        let target = Volume::create_compacted(&dest, ID, GROUP, base, cut).unwrap();
        let suffix: Vec<_> = (2..=end).map(|i| entry(i, 2)).collect();
        let tip = if end == 1 {
            base
        } else {
            v.persist(GROUP, &suffix, Some(&hard(4, 1, commit)))
                .unwrap()
        };
        v.finish_roll(GROUP, cut, target).unwrap();
        assert_eq!(v.progress(GROUP).unwrap(), tip);
        let mut new = Volume::recover_compacted(&dest, ID, GROUP, tip, cut).unwrap();
        assert_eq!(new.entry(GROUP, 1).unwrap(), None);
        for log in suffix {
            assert_eq!(new.entry(GROUP, log.index).unwrap(), Some(log));
        }
    }
}

#[test]
fn prepared_target_is_never_a_source_of_votes_entries_or_authority() {
    for case in [
        "unknown",
        "identity",
        "digest",
        "target-cut",
        "tail",
        "future",
        "target-file",
        "source-file",
    ] {
        let (tmp, source) = path();
        let dest = tmp.path().join("staged");
        let mut v = Volume::create(&source, ID, &[GROUP]).unwrap();
        let mut prefix = v
            .persist(GROUP, &[entry(1, 1)], Some(&hard(1, 2, 1)))
            .unwrap();
        let mut cut = anchor(prefix);
        let mut other = cut;
        let mut identity = ID;
        match case {
            "identity" => identity.node = Id::MAX,
            "target-cut" => other.state[0] ^= 1,
            "digest" => {
                prefix.digest[0] ^= 1;
                cut.digest = prefix.digest;
                other = cut;
            }
            "future" => prefix.term += 1,
            _ => {}
        }
        let mut staged = Volume::create_compacted(&dest, identity, GROUP, prefix, other).unwrap();
        match case {
            "tail" => {
                staged.persist(GROUP, &[entry(2, 1)], None).unwrap();
            }
            "target-file" => fs::remove_file(dest.join(APPEND)).unwrap(),
            "source-file" => fs::remove_file(source.join(APPEND)).unwrap(),
            _ => {}
        }
        let group = if case == "unknown" { NEXT } else { GROUP };
        assert!(v.finish_roll(group, cut, staged).is_err(), "{case}");
        if matches!(case, "source-file" | "digest") {
            quarantined(&mut v);
        } else {
            assert_eq!(v.entry(GROUP, 1).unwrap(), Some(entry(1, 1)));
        }
    }
}
