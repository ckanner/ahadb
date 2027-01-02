//! Crash tests over an exclusively owned real checkpoint volume. The
//! parent independently computes both exact progress records and all bytes.
use ahadb_checkpoint::{
    Anchor, Entry, Error, Group, Id, Identity, Progress, Recovery, RollPhase, Volume, image_digest,
};
use std::{
    fs,
    io::{BufRead, BufReader, ErrorKind, Write},
    os::unix::{fs::FileExt, process::ExitStatusExt},
    path::Path,
    process::{Child, Command, Stdio},
    sync::mpsc,
    thread,
    time::Duration,
};

const ID: Identity = Identity {
    deployment: Id::new(11).unwrap(),
    node: Id::new(1).unwrap(),
    volume_incarnation: Id::new(101).unwrap(),
};
const G: Group = Group {
    group: Id::new(22).unwrap(),
    group_incarnation: Id::new(33).unwrap(),
};
const STOP: &str = "AHADB_CHECKPOINT_PAUSE";
const ROOT: &str = "AHADB_CHECKPOINT_TEST_ROOT";

fn entry(i: u64) -> Entry {
    Entry {
        term: 1,
        index: i,
        data: vec![i as u8, 0, 255].into(),
        ..Entry::default()
    }
}

fn progress(i: u64) -> Progress {
    let mut p = Progress {
        term: 1,
        vote: 1,
        commit: i,
        ..Progress::default()
    };
    for j in 1..=i {
        p = p.extend_verified(&entry(j)).unwrap();
    }
    p
}

fn image(i: u64) -> Vec<u8> {
    let mut bytes = vec![0; 3 * 1024 * 1024 + 128 * i as usize];
    for (j, block) in bytes.chunks_mut(4096).enumerate() {
        block.fill((j % 251) as u8);
    }
    bytes[0] = i as u8;
    *bytes.last_mut().unwrap() = i as u8;
    bytes
}

fn cut(i: u64) -> Anchor {
    Anchor {
        index: i,
        term: 1,
        digest: progress(i).digest,
        state: image_digest(&image(i)),
        voters: [101, 102, 103].map(|n| Id::new(n).unwrap()),
    }
}

fn stage(root: &Path) {
    let mut v = Volume::create(root, ID, &[G]).unwrap();
    for i in 1..=2 {
        let tip = progress(i);
        assert_eq!(
            v.persist(G, &[entry(i)], Some(&tip.hard_state())).unwrap(),
            tip
        );
        if i == 1 {
            v.compact(G, cut(i), &image(i), &mut |_| {}).unwrap();
        }
    }
}

fn pause() -> ! {
    println!("\nready-for-kill");
    std::io::stdout().flush().unwrap();
    thread::park_timeout(Duration::from_secs(60));
    std::process::exit(92);
}

fn later() -> Progress {
    Progress {
        commit: 3,
        ..progress(4)
    }
}

fn child(root: &Path, stop: &str) {
    let (mut v, previous) =
        Volume::recover_roll(root, ID, (G, progress(2)), cut(1), Recovery::Strict).unwrap();
    assert_eq!(previous.unwrap().bytes, image(1));
    if let Some(point) = stop.strip_prefix("prepared/") {
        let job = v.prepare_roll(G, cut(2), image(2)).unwrap();
        if point == "Reserved" {
            pause()
        }
        let ready = thread::spawn(move || job.run()).join().unwrap().unwrap();
        if point == "Detached" {
            drop(v);
            pause()
        }
        let tip = later();
        assert_eq!(
            v.persist(G, &[entry(3), entry(4)], Some(&tip.hard_state()))
                .unwrap(),
            tip
        );
        if point == "Appended" {
            pause()
        }
        v.publish_prepared(ready, &mut |phase| {
            if format!("{phase:?}") == point {
                pause()
            }
        })
        .unwrap();
    } else {
        v.compact(G, cut(2), &image(2), &mut |phase| {
            if format!("{phase:?}") == stop {
                pause()
            }
        })
        .unwrap();
    }
    panic!("missing barrier")
}

struct Guard(Child);

impl Drop for Guard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn recover(root: &Path) -> ahadb_checkpoint::Result<(Volume, Option<ahadb_checkpoint::Image>)> {
    recover_at(root, progress(2))
}

fn recover_at(
    root: &Path,
    tip: Progress,
) -> ahadb_checkpoint::Result<(Volume, Option<ahadb_checkpoint::Image>)> {
    Volume::recover_roll(
        root,
        ID,
        (G, tip),
        cut(2),
        Recovery::Transition {
            previous: Some(cut(1)),
        },
    )
}

fn interrupt(root: &Path, phase: RollPhase) {
    interrupt_at(root, &format!("{phase:?}"))
}

fn interrupt_at(root: &Path, phase: &str) {
    let mut child = Guard(
        Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "kill_at_each_certified_volume_boundary",
                "--nocapture",
            ])
            .env(STOP, phase)
            .env(ROOT, root)
            .stdout(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let out = child.0.stdout.take().unwrap();
    let (tx, rx) = mpsc::sync_channel(1);
    let reader = thread::spawn(move || {
        for line in BufReader::new(out).lines() {
            if line.unwrap() == "ready-for-kill" {
                tx.send(()).unwrap();
                return;
            }
        }
    });
    rx.recv_timeout(Duration::from_secs(45))
        .expect("barrier not reached");
    reader.join().unwrap();
    assert!(child.0.try_wait().unwrap().is_none());
    assert!(
        matches!(recover(root), Err(Error::Io(error)) if error.kind() == ErrorKind::WouldBlock)
    );
    child.0.kill().unwrap();
    assert_eq!(child.0.wait().unwrap().signal(), Some(9));
}

#[test]
fn kill_at_each_certified_volume_boundary() {
    if let Ok(stop) = std::env::var(STOP) {
        return child(Path::new(&std::env::var_os(ROOT).unwrap()), &stop);
    }
    for phase in [
        RollPhase::GenerationDurable,
        RollPhase::PointerStaged,
        RollPhase::PointerDurable,
    ] {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("volume");
        stage(&root);
        interrupt(&root, phase);
        let selected = if phase == RollPhase::PointerDurable {
            2
        } else {
            1
        };
        let (mut v, restored) = recover(&root).unwrap();
        assert_eq!(restored.unwrap().bytes, image(selected));
        assert_eq!(v.anchor(), Some(cut(selected)));
        assert_eq!(v.progress(G).unwrap(), progress(2));
        if selected == 1 {
            assert_eq!(v.entry(G, 2).unwrap(), Some(entry(2)));
            v.compact(G, cut(2), &image(2), &mut |_| {}).unwrap();
        }
        assert_eq!(v.export(G, cut(2)).unwrap().bytes, image(2));
        drop(v);
        let (_, again) =
            Volume::recover_roll(&root, ID, (G, progress(2)), cut(2), Recovery::Strict).unwrap();
        assert_eq!(again.unwrap().bytes, image(2));
        println!("PAGES,kill,{phase:?},selected={selected}");
    }
}

#[test]
fn damaged_selected_image_never_rolls_back_after_kill() {
    for (phase, selected) in [
        (RollPhase::PointerStaged, 1u64),
        (RollPhase::PointerDurable, 2),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("volume");
        stage(&root);
        interrupt(&root, phase);
        let live = root.join(format!("roll-{selected:016x}"));
        let primary = if live.join("page-00").is_file() {
            live.join("page-00")
        } else {
            live.join("image")
        };
        let bad = fs::OpenOptions::new().write(true).open(primary).unwrap();
        bad.write_all_at(&[99], 0).unwrap();
        bad.sync_all().unwrap();
        drop(bad);
        let before = fs::read(root.join("checkpoint")).unwrap();
        assert!(matches!(recover(&root), Err(Error::Mismatch)));
        assert_eq!(fs::read(root.join("checkpoint")).unwrap(), before);
        for index in 1..=2 {
            assert!(root.join(format!("roll-{index:016x}")).is_dir());
        }
        println!("PAGES,no_fallback,{phase:?},selected={selected}");
    }
}

#[test]
fn kill_background_roll_with_a_live_append_and_uncommitted_tail() {
    for boundary in [
        "Reserved",
        "Detached",
        "Appended",
        "GenerationDurable",
        "PointerStaged",
        "PointerDurable",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("volume");
        stage(&root);
        interrupt_at(&root, &format!("prepared/{boundary}"));
        let selected = if boundary == "PointerDurable" { 2 } else { 1 };
        let tip = if matches!(boundary, "Reserved" | "Detached") {
            progress(2)
        } else {
            assert!(recover(&root).is_err(), "stale tip at {boundary}");
            later()
        };
        assert!(
            Volume::recover_roll(&root, ID, (G, tip), cut(selected), Recovery::Strict).is_err()
        );
        for index in 1..=2 {
            assert!(root.join(format!("roll-{index:016x}")).is_dir());
        }
        let (mut v, actual) = recover_at(&root, tip).unwrap();
        assert_eq!(actual.unwrap().bytes, image(selected));
        assert_eq!(v.anchor(), Some(cut(selected)));
        assert_eq!(v.progress(G).unwrap(), tip);
        for index in selected + 1..=tip.last_index {
            assert_eq!(v.entry(G, index).unwrap(), Some(entry(index)));
        }
        if selected == 1 {
            let staged = v.prepare_roll(G, cut(2), image(2)).unwrap().run().unwrap();
            v.publish_prepared(staged, &mut |_| {}).unwrap();
        }
        drop(v);
        let (mut v, image2) =
            Volume::recover_roll(&root, ID, (G, tip), cut(2), Recovery::Strict).unwrap();
        assert_eq!(image2.unwrap().bytes, image(2));
        assert_eq!(v.progress(G).unwrap(), tip);
        if tip == later() {
            assert_eq!(v.entry(G, 4).unwrap(), Some(entry(4)));
        }
        println!(
            "PREPARE,kill,{boundary},selected={selected},commit={},last={}",
            tip.commit, tip.last_index
        );
    }
}
