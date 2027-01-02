//! End-to-end local checkpoint cost. The fixed synthetic image has the byte
//! growth of single-claim AHATXS02, but is opaque to this layer. This is a
//! real Volume transition, with no SQL, quorum or simulated client ACK.
use ahadb_checkpoint::{
    Anchor, Entry, Group, HardState, Id, Identity, Progress, Recovery, RollPhase, Volume,
    image_digest,
};
use nix::sys::resource::{UsageWho, getrusage};
use std::io::Write;
use std::{
    collections::BTreeSet,
    fs,
    os::unix::fs::MetadataExt,
    path::Path,
    time::{Duration, Instant},
};

const ID: Identity = Identity {
    deployment: Id::new(11).unwrap(),
    node: Id::new(1).unwrap(),
    volume_incarnation: Id::new(101).unwrap(),
};
const GROUP: Group = Group {
    group: Id::new(55).unwrap(),
    group_incarnation: Id::new(66).unwrap(),
};
const AUDIT_ROWS: usize = 57_600;
const WIDTH: usize = 64;
const HEADER: usize = 152;
const TAIL: usize = 16_684;
const ROW: usize = 116;

fn body() -> Vec<u8> {
    // Deterministic nonconstant input. Repeated zero-filled pages would
    // distort both filesystem compression and page-sharing measurements.
    let mut image = vec![0; HEADER + ROW * AUDIT_ROWS + TAIL];
    let mut state = 0xab12_7645_1afa_f977u64;
    for chunk in image.chunks_mut(8) {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        chunk.copy_from_slice(&state.to_be_bytes()[..chunk.len()]);
    }
    image
}

fn anchor(p: Progress, state: [u8; 32]) -> Anchor {
    Anchor {
        index: p.last_index,
        term: p.last_term,
        digest: p.digest,
        state,
        voters: [101, 102, 103].map(|n| Id::new(n).unwrap()),
    }
}

type Files = BTreeSet<(u64, u64)>;

// The old generation stays live until publication. The identity of a
// newly created file cannot equal a previous live inode. This measures
// submitted image bytes, not NAND writes, engine metadata or journal I/O.
fn submitted(root: &Path, index: u64, previous: &Files, length: usize) -> (Files, usize) {
    let base = root.join(format!("roll-{index:016x}"));
    let files = fs::read_dir(&base)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.file_name().unwrap() != "log")
        .collect::<Vec<_>>();
    let mut identities = Files::new();
    let mut written = 0;
    let mut total = 0;
    for file in files {
        let name = file.file_name().unwrap().to_str().unwrap();
        assert!(name == "image" || name.starts_with("page-"));
        let meta = file.symlink_metadata().unwrap();
        assert!(meta.is_file());
        assert_eq!(meta.nlink(), 1);
        let key = (meta.dev(), meta.ino());
        assert!(identities.insert(key));
        total += meta.len() as usize;
        if !previous.contains(&key) {
            written += meta.len() as usize;
        }
    }
    assert_eq!(total, length);
    (identities, written)
}

fn p(times: &[u128], percent: usize) -> u128 {
    let mut values = times.to_vec();
    values.sort_unstable();
    values[(values.len() * percent).div_ceil(100) - 1]
}

#[test]
fn committed_volume_rolls() {
    // Start the requested number of rolls before 57,600, including an
    // externally seeded immutable prefix if fewer than 900 are requested.
    let rounds: usize = std::env::var("AHADB_PAGE_ROUNDS")
        .unwrap_or_else(|_| "4".into())
        .parse()
        .unwrap();
    assert!((1..=AUDIT_ROWS / WIDTH).contains(&rounds));
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("voter");
    let mut volume = Volume::create(&root, ID, &[GROUP]).unwrap();
    let mut image = body();
    let initial = AUDIT_ROWS - rounds * WIDTH;
    let mut files = Files::new();
    let mut total = 0usize;
    let mut submitted_bytes = 0usize;
    let mut latencies = Vec::new();
    let mut appends = Vec::new();
    let mut proof = Vec::new();
    let mut writes = Vec::new();
    let mut out_blocks = 0i64;
    let mut phases = [Vec::new(), Vec::new(), Vec::new(), Vec::new()];
    let started = Instant::now();
    println!(
        "round,bytes,submitted,hash_us,persist_us,stage_us,pointer_us,rename_us,retire_us,compact_us,out_blocks"
    );
    for round in 1..=rounds {
        assert!(started.elapsed() < Duration::from_secs(900));
        let high = (round * WIDTH) as u64;
        let rows = initial + round * WIDTH;
        let entries = (high - (WIDTH as u64) + 1..=high)
            .map(|index| {
                let start = HEADER + (initial + index as usize - 1) * ROW;
                Entry {
                    index,
                    term: 1,
                    data: image[start..start + ROW].to_vec().into(),
                    ..Entry::default()
                }
            })
            .collect::<Vec<_>>();
        let begin = Instant::now();
        let committed = volume
            .persist(
                GROUP,
                &entries,
                Some(&HardState {
                    term: 1,
                    vote: 1,
                    commit: high,
                    ..HardState::default()
                }),
            )
            .unwrap();
        assert_eq!(committed.commit, high);
        let append = begin.elapsed().as_micros();
        appends.push(append);
        let bytes = &mut image[..HEADER + rows * ROW + TAIL];
        bytes[..8].copy_from_slice(&high.to_be_bytes());
        let original_tail = bytes[HEADER + rows * ROW..].to_vec();
        for b in &mut bytes[HEADER + rows * ROW..] {
            *b ^= 1 + (round % 254) as u8;
        }
        let begin = Instant::now();
        let cut = anchor(committed, image_digest(bytes));
        let hash = begin.elapsed().as_micros();
        proof.push(hash);
        let before = getrusage(UsageWho::RUSAGE_SELF).unwrap();
        let mut clock = Instant::now();
        let start = clock;
        let mut segments = Vec::new();
        volume
            .compact(GROUP, cut, bytes, &mut |phase| {
                let t = Instant::now();
                segments.push(t.duration_since(clock).as_micros());
                clock = t;
                assert_eq!(
                    phase,
                    [
                        RollPhase::GenerationDurable,
                        RollPhase::PointerStaged,
                        RollPhase::PointerDurable
                    ][segments.len() - 1]
                );
            })
            .unwrap();
        let end = Instant::now();
        let blocks =
            getrusage(UsageWho::RUSAGE_SELF).unwrap().block_writes() - before.block_writes();
        out_blocks += blocks;
        let elapsed = end.duration_since(start).as_micros();
        latencies.push(elapsed);
        segments.push(end.duration_since(clock).as_micros());
        assert_eq!(segments.len(), 4);
        for (i, &v) in segments.iter().enumerate() {
            phases[i].push(v);
        }
        assert_eq!(volume.progress(GROUP).unwrap(), committed);
        assert_eq!(volume.anchor(), Some(cut));
        let (active, written) = submitted(&root, high, &files, bytes.len());
        files = active;
        total += bytes.len();
        submitted_bytes += written;
        println!(
            "{round},{},{written},{hash},{append},{},{},{},{},{elapsed},{blocks}",
            bytes.len(),
            segments[0],
            segments[1],
            segments[2],
            segments[3]
        );
        if round.is_multiple_of(16) || round == rounds {
            let probe = temp.path().join("sync.probe");
            let start = Instant::now();
            let mut f = fs::File::create_new(&probe).unwrap();
            f.write_all(bytes).unwrap();
            f.sync_all().unwrap();
            writes.push(start.elapsed().as_micros());
            drop(f);
            fs::remove_file(probe).unwrap();
        }
        if round == rounds {
            assert_eq!(volume.export(GROUP, cut).unwrap().bytes, bytes);
            drop(volume);
            let (opened, restored) =
                Volume::recover_roll(&root, ID, (GROUP, committed), cut, Recovery::Strict).unwrap();
            assert_eq!(restored.unwrap().bytes, bytes);
            assert_eq!(opened.progress(GROUP).unwrap(), committed);
            volume = opened;
        }
        bytes[HEADER + rows * ROW..].copy_from_slice(&original_tail);
    }
    println!(
        "SYNC,samples={},direct_file_p50_us={},direct_file_p95_us={},roll_out_blocks={out_blocks}",
        writes.len(),
        p(&writes, 50),
        p(&writes, 95)
    );
    println!(
        "COST,rounds={rounds},logical_bytes={total},image_submitted={submitted_bytes},hash_p50_us={},append_p50_us={},compact_p50_us={},p95_us={},p99_us={},stage_p50_us={},pointer_p50_us={},rename_p50_us={},retire_p50_us={}",
        p(&proof, 50),
        p(&appends, 50),
        p(&latencies, 50),
        p(&latencies, 95),
        p(&latencies, 99),
        p(&phases[0], 50),
        p(&phases[1], 50),
        p(&phases[2], 50),
        p(&phases[3], 50)
    );
}
