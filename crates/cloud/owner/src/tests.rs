#![cfg(test)]

use super::*;
use std::num::NonZeroU128;

fn claim(task: u16, expected: u32) -> Claim {
    Claim {
        token: NonZeroU128::new(task.into()).unwrap(),
        task,
        expected,
    }
}

#[test]
fn adopts_and_recovers_multiple_groups() {
    let mut owner = Owner::bootstrap([7; 32], 16).unwrap();
    let initial = owner.baseline().clone();
    let claims: Vec<_> = (1..=16).map(|i| claim(i, 0)).collect();
    let first = owner.prepare(&claims).unwrap();
    let approved = first.commitment().unwrap();
    assert!(owner.rows().unwrap().iter().all(|row| row.version == 0));
    owner.apply(&first, approved).unwrap();
    assert!(owner.rows().unwrap().iter().all(|row| row.version == 1));
    let second = owner.prepare(&[claim(1, 1), claim(2, 0)]).unwrap();
    let final_head = second.commitment().unwrap();
    owner.apply(&second, final_head).unwrap();
    let fresh = Owner::recover(initial, &[first, second], final_head).unwrap();
    assert_eq!(fresh.rows().unwrap(), owner.rows().unwrap());
}

fn base() -> Owner {
    Owner::bootstrap([4; 32], 2).unwrap()
}

fn follower(owner: &Owner) -> Owner {
    let seed = owner.baseline().clone();
    let head = seed.head().unwrap();
    Owner::recover(seed, &[], head).unwrap()
}

fn failed<T>(result: Result<T>, error: Error) {
    assert_eq!(result.err(), Some(error));
}

#[test]
fn independent_writers_hold_real_uncommitted_rows_before_any_local_commit() {
    use std::{
        collections::HashSet,
        sync::{Arc, Mutex},
        thread,
    };
    let seen = Arc::new(Mutex::new(HashSet::new()));
    let observed = seen.clone();
    let runtime = Runtime::new(move || {
        observed.lock().unwrap().insert(thread::current().id());
        false
    });
    let owner = runtime.bootstrap([2; 32], MAX_MEMBERS as u16).unwrap();
    let db = Engine::restore(&owner.runtime, owner.baseline(), &[], owner.rows().unwrap()).unwrap();
    let claims: Vec<_> = (1..=MAX_MEMBERS as u16)
        .rev()
        .map(|n| claim(n, 0))
        .collect();
    let prepared = db.stage(&claims).unwrap();
    let mut threads = seen.lock().unwrap().clone();
    assert!(threads.remove(&thread::current().id()));
    assert_eq!(threads.len(), MAX_MEMBERS);
    assert_eq!(prepared.len(), MAX_MEMBERS);
    for (held, claim) in prepared.iter().zip(&claims) {
        assert!(!held.conn.get_auto_commit());
        let dirty = owner
            .runtime
            .integers::<1>(&held.conn, "SELECT id FROM tasks WHERE revision=1")
            .unwrap();
        assert_eq!(dirty, [[i64::from(claim.task)]]);
    }
    db.verify(owner.rows().unwrap(), 0).unwrap();
    let members = db.seal(&[], prepared).unwrap().members;
    let mut offset = 0;
    for (member, claim) in members.iter().zip(&claims) {
        assert_eq!(member.claim, *claim);
        assert_eq!(member.offset, offset);
        assert!(!member.delta.is_empty());
        offset += member.delta.len() as u64;
    }
}

#[test]
fn zero_frame_candidate_keeps_random_reply_and_advances_the_cut() {
    let mut owner = base();
    let before = owner.head().unwrap();
    let rows = owner.rows().unwrap().to_vec();
    let group = owner.prepare(&[claim(2, 5)]).unwrap();
    let member = &group.members[0];
    assert_eq!(member.offset, 0);
    assert!(member.delta.is_empty());
    let Reply::Miss(nonce) = member.reply else {
        panic!("false positive")
    };
    let mut expected = vec![0];
    expected.extend(nonce.to_be_bytes());
    assert_eq!(member.reply.bytes(), expected);
    let after = group.commitment().unwrap();
    assert_ne!(after.root, before.root);
    assert_eq!(after.cut, 1);
    owner.apply(&group, after).unwrap();
    assert_eq!(owner.rows().unwrap(), rows.as_slice());
    let mut wrong = group.clone();
    wrong.members[0].reply = Reply::Miss(nonce ^ 1);
    failed(
        Owner::recover(owner.baseline().clone(), &[wrong], after),
        Error::Inconsistent,
    );
    let fresh = Owner::recover(owner.baseline().clone(), &[group], after).unwrap();
    assert_eq!(fresh.head().unwrap(), after);
    assert_eq!(fresh.rows().unwrap(), rows.as_slice());
}

#[test]
fn no_private_state_survives_rejection_or_local_failure() {
    let mut owner = base();
    let before = owner.head().unwrap();
    let proposal = owner.prepare(&[claim(1, 0)]).unwrap();
    let candidate = proposal.commitment().unwrap();
    failed(owner.prepare(&[claim(2, 0)]), Error::Pending);
    failed(owner.discard_rejected(before), Error::Inconsistent);
    assert_eq!(owner.head().unwrap(), before);
    assert!(owner.rows().unwrap().iter().all(|r| r.version == 0));
    owner.discard_rejected(candidate).unwrap();
    failed(owner.discard_rejected(candidate), Error::Inconsistent);
    let group = owner.prepare(&[claim(2, 0)]).unwrap();
    let head = group.commitment().unwrap();
    owner.apply(&group, head).unwrap();
    let rows = owner.rows().unwrap();
    assert_eq!(rows[0].version, 0);
    assert_eq!(rows[1].version, 1);
    assert_eq!(group.members[0].reply, Reply::Updated(rows[1]));
    let mut bytes = vec![1, 0, 2, 0, 0, 0, 1];
    bytes.extend(rows[1].stamp.to_be_bytes());
    assert_eq!(group.members[0].reply.bytes(), bytes);
    assert_eq!(owner.log.as_slice(), group.members[0].delta.as_ref());
    failed(owner.apply(&group, head), Error::Inconsistent);
    failed(owner.rows(), Error::Isolated);
    failed(owner.head(), Error::Isolated);
    failed(owner.prepare(&[claim(1, 0)]), Error::Isolated);
    failed(owner.discard_rejected(head), Error::Isolated);
    failed(owner.apply(&group, head), Error::Isolated);
}

#[test]
fn approved_prefix_must_be_exact_and_match_the_pending_command() {
    let mut source = base();
    let seed = source.baseline().clone();
    let first = source.prepare(&[claim(1, 0)]).unwrap();
    let h = first.commitment().unwrap();
    source.apply(&first, h).unwrap();
    let next = source.prepare(&[claim(2, 0)]).unwrap();
    let after = next.commitment().unwrap();
    for (commands, target) in [
        (vec![], h),
        (vec![first.clone(), next.clone()], h),
        (vec![next.clone()], after),
        (vec![first.clone(), first.clone()], after),
        (vec![first.clone()], after),
    ] {
        failed(
            Owner::recover(seed.clone(), &commands, target),
            Error::Inconsistent,
        );
    }
    let mut foreign = seed;
    foreign.scope[0] ^= 1;
    failed(
        Owner::recover(foreign, std::slice::from_ref(&first), h),
        Error::Inconsistent,
    );
    let mut other = follower(&source);
    other.prepare(&[claim(2, 0)]).unwrap();
    failed(other.apply(&first, h), Error::Inconsistent);
    failed(other.rows(), Error::Isolated);
    for mut group in [first.clone(), first.clone(), first.clone()]
        .into_iter()
        .enumerate()
    {
        let member = &mut group.1.members[0];
        match group.0 {
            0 => member.delta = member.delta[..member.delta.len() - 1].into(),
            1 => member.delta[0] ^= 1,
            _ => {
                member.delta = [member.delta.as_ref(), next.members[0].delta.as_ref()]
                    .concat()
                    .into()
            }
        }
        let mut replica = follower(&source);
        failed(replica.apply(&group.1, h), Error::Inconsistent);
        failed(replica.head(), Error::Isolated);
    }
}

#[test]
fn limits_and_non_unique_claims_reject_before_writing() {
    failed(Owner::bootstrap([0; 32], 0), Error::Limit);
    failed(Owner::bootstrap([0; 32], MAX_TASKS + 1), Error::Limit);
    let mut owner = base();
    let h = owner.head().unwrap();
    failed(owner.prepare(&[]), Error::Limit);
    failed(owner.prepare(&[claim(1, 0); MAX_MEMBERS + 1]), Error::Limit);
    for invalid in [
        vec![Claim {
            task: 0,
            ..claim(1, 0)
        }],
        vec![claim(3, 0)],
        vec![
            claim(1, 0),
            Claim {
                task: 2,
                ..claim(1, 0)
            },
        ],
        vec![
            claim(1, 0),
            Claim {
                task: 1,
                ..claim(2, 1)
            },
        ],
    ] {
        failed(owner.prepare(&invalid), Error::InvalidClaim);
    }
    assert_eq!(owner.head().unwrap(), h);
    let mut seed = owner.baseline().clone();
    for n in [0, MAX_BASE_BYTES + 1] {
        seed.image = vec![1; n].into();
        failed(Owner::recover(seed.clone(), &[], h), Error::Limit);
    }
    let mut entry = owner.prepare(&[claim(1, 0)]).unwrap();
    let mut full = follower(&owner);
    full.head.cut = MAX_CUT;
    failed(full.prepare(&[claim(1, 0)]), Error::Limit);
    full.head.cut = 0;
    full.charged = MAX_RETAINED_BYTES;
    failed(full.prepare(&[claim(1, 0)]), Error::Limit);
    failed(
        full.apply(&entry, entry.commitment().unwrap()),
        Error::Limit,
    );
    entry.base.cut = u64::MAX;
    failed(entry.commitment(), Error::Limit);
    entry.base.cut = 0;
    entry.members[0].delta = vec![1; MAX_BATCH_BYTES - 224].into();
    assert_eq!(entry.charge().unwrap(), MAX_BATCH_BYTES);
    let mut large = Vec::new();
    for _ in 0..17 {
        let head = entry.commitment().unwrap();
        large.push(entry.clone());
        entry.base = head;
    }
    failed(
        Owner::recover(owner.baseline().clone(), &large, entry.base),
        Error::Limit,
    );
    entry.base = h;
    entry.members[0].delta = vec![1; MAX_BATCH_BYTES - 223].into();
    failed(entry.commitment(), Error::Limit);
    failed(follower(&owner).apply(&entry, h), Error::Limit);
    failed(
        Owner::recover(owner.baseline().clone(), &[entry], h),
        Error::Limit,
    );
    let empty = Candidate {
        base: h,
        members: Box::default(),
    };
    failed(empty.commitment(), Error::Limit);
}

#[test]
fn invalid_envelopes_with_valid_digests_never_install_a_prefix() {
    let mut owner = base();
    let group = owner.prepare(&[claim(1, 0), claim(2, 0)]).unwrap();
    let alter = |modify: fn(&mut Member)| {
        let mut wrong = group.clone();
        modify(&mut wrong.members[1]);
        let h = wrong.commitment().unwrap();
        let mut fresh = follower(&owner);
        assert!(fresh.apply(&wrong, h).is_err());
        failed(fresh.rows(), Error::Isolated);
        assert!(fresh.rows.iter().all(|r| r.version == 0));
        assert!(fresh.log.is_empty());
    };
    alter(|m| m.claim.task = 1);
    alter(|m| m.offset += 1);
    alter(|m| m.delta = Box::default());
    alter(|m| m.claim.expected = 1);
    alter(|m| {
        m.reply = Reply::Updated(Row {
            task: 1,
            version: 1,
            stamp: 7,
        })
    });
    alter(|m| {
        m.reply = Reply::Updated(Row {
            task: 2,
            version: 2,
            stamp: 7,
        })
    });
    alter(|m| m.reply = Reply::Miss(9));
    alter(|m| {
        m.reply = Reply::Miss(9);
        m.delta = Box::default();
    });
    alter(|m| {
        if let Reply::Updated(ref mut row) = m.reply {
            row.stamp ^= 1
        }
    });
    let mut wrong = group.clone();
    wrong.members.swap(0, 1);
    wrong.members[0].offset = 0;
    wrong.members[1].offset = wrong.members[0].delta.len() as u64;
    let h = wrong.commitment().unwrap();
    assert!(Owner::recover(owner.baseline().clone(), &[wrong], h).is_err());
}

#[test]
fn interruption_at_every_external_call_discards_private_progress() {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    for scenario in 0..4 {
        for fail_at in 0..200 {
            let calls = Arc::new(AtomicUsize::new(0));
            let shared = calls.clone();
            let runtime = Runtime::new(move || shared.fetch_add(1, Ordering::SeqCst) == fail_at);
            let result = match scenario {
                0 => runtime.bootstrap([7; 32], 1).map(drop),
                1 | 2 => {
                    let mut owner = base();
                    owner.runtime = runtime;
                    let before = owner.head().unwrap();
                    let attempt = owner.prepare(&[claim(1, scenario - 1)]);
                    assert_eq!(owner.head().unwrap(), before);
                    assert_eq!(owner.rows().unwrap()[0].version, 0);
                    attempt.map(drop)
                }
                _ => {
                    let mut owner = base();
                    let candidate = owner.prepare(&[claim(1, 0)]).unwrap();
                    let head = candidate.commitment().unwrap();
                    runtime
                        .recover(owner.baseline().clone(), &[candidate], head)
                        .map(drop)
                }
            };
            if calls.load(Ordering::SeqCst) == fail_at {
                result.unwrap();
                break;
            }
            assert_eq!(
                result,
                Err(Error::Interrupted),
                "scenario={scenario} checkpoint={fail_at}"
            );
            assert!(fail_at < 199);
        }
    }
}

#[test]
fn rejects_unexpected_engine_shapes_and_non_mvcc_files() {
    let owner = base();
    let runtime = &owner.runtime;
    let db = Engine::restore(runtime, owner.baseline(), &[], owner.rows().unwrap()).unwrap();
    failed(
        runtime.integers::<1>(&db.reader, "SELECT 1,2"),
        Error::Inconsistent,
    );
    failed(
        runtime.integers::<1>(&db.reader, "SELECT 'wrong type'"),
        Error::Inconsistent,
    );
    failed(
        runtime.integers::<1>(&db.reader, "SELECT nonexistent FROM anchor"),
        Error::Engine,
    );
    failed(runtime.anchor(&db.reader, 1), Error::Inconsistent);
    for sql in ["SELECT 1,2", "SELECT 1,2,NULL"] {
        failed(runtime.integers::<3>(&db.reader, sql), Error::Inconsistent);
    }
    failed(db.verify(owner.rows().unwrap(), 1), Error::Inconsistent);
    db.reader
        .execute("UPDATE tasks SET revision=-1 WHERE id=1")
        .unwrap();
    failed(db.verify(owner.rows().unwrap(), 0), Error::Inconsistent);
    for rows in [vec![[-1, 1, 1]], vec![[1, -1, 1]], vec![[1, 1, 1]; 2]] {
        failed(execution::parse(&rows, &[]), Error::Inconsistent);
    }
    failed(execution::parse(&[], &[]), Error::Inconsistent);
    failed(execution::parse(&[[1, 1, 2]], &[[3]]), Error::Inconsistent);
    let mut invalid = owner.baseline().clone();
    invalid.tasks = 0;
    failed(invalid.head(), Error::Limit);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("not-mvcc.db");
    {
        let raw = runtime.open(&path).unwrap();
        let conn = raw.connect().unwrap();
        conn.execute("CREATE TABLE stub(id INTEGER PRIMARY KEY)")
            .unwrap();
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").unwrap();
        conn.close().unwrap();
    }
    invalid.image = std::fs::read(path).unwrap().into();
    failed(
        Engine::restore(runtime, &invalid, &[], &[]),
        Error::Inconsistent,
    );
    #[cfg(unix)]
    {
        use std::{ffi::OsStr, os::unix::ffi::OsStrExt, path::Path};
        failed(
            runtime.open(Path::new(OsStr::from_bytes(&[255]))),
            Error::Inconsistent,
        );
    }
}

#[test]
fn checks_the_physical_tail_and_every_exclusive_span() {
    use std::fs;
    let runtime = Runtime::default();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("private.db-log");
    let read = |prev: &[u8], end| {
        runtime.read_members(&path, prev, end, vec![(claim(1, 0), Reply::Miss(2), 1, 3)])
    };
    failed(read(&[], 0), Error::Storage(std::io::ErrorKind::NotFound));
    fs::write(&path, vec![0; MAX_BATCH_BYTES + 1]).unwrap();
    failed(read(&[], 0), Error::Limit);
    fs::write(&path, [1, 2]).unwrap();
    failed(read(&[2], 2), Error::Inconsistent);
    failed(read(&[1], 1), Error::Inconsistent);
    failed(read(&[1], 2), Error::Inconsistent);
    let mut owner = base();
    let db = Engine::restore(&runtime, owner.baseline(), &[], owner.rows().unwrap()).unwrap();
    let prepared = db.stage(&[claim(1, 0)]).unwrap();
    prepared[0].conn.execute("ROLLBACK").unwrap();
    failed(db.seal(&[], prepared), Error::Inconsistent);
    fs::write(&path, []).unwrap();
    let invalid = runtime
        .read_members(&path, &[], 0, vec![(claim(1, 0), Reply::Miss(1), 0, 0)])
        .unwrap();
    failed(owner.finish(db, invalid), Error::Inconsistent);
    let empty = Candidate {
        base: owner.head().unwrap(),
        members: Box::default(),
    };
    failed(charge(0, &empty), Error::Limit);
}

#[test]
fn local_success_cannot_seal_a_corrupt_capture() {
    let mut owner = base();
    let head = owner.head().unwrap();
    let db = Engine::restore(&owner.runtime, owner.baseline(), &[], owner.rows().unwrap()).unwrap();
    let staged = db.stage(&[claim(1, 0)]).unwrap();
    let captured = db.seal(&[], staged).unwrap();
    let m = &captured.members[0];
    // Corrupt the physical capture *before* the export builds its slices.
    // The proposal and the read-back bytes agree but do not replay.
    let mut bytes = std::fs::read(db.log_path()).unwrap();
    *bytes.last_mut().unwrap() ^= 1;
    let scratch = tempfile::tempdir().unwrap();
    let path = scratch.path().join("torn.db-log");
    std::fs::write(&path, &bytes).unwrap();
    let end = bytes.len() as u64;
    let bad = owner
        .runtime
        .read_members(&path, &[], end, vec![(m.claim, m.reply, 0, end)])
        .unwrap();
    assert!(owner.finish(db, bad).is_err());
    assert_eq!(owner.head().unwrap(), head);
    assert_eq!(owner.rows().unwrap()[0].version, 0);
    assert!(owner.prepare(&[claim(1, 0)]).is_ok());
}

fn move_frame_boundary(members: &mut [Member]) {
    let original: Vec<_> = members
        .iter()
        .flat_map(|m| m.delta.iter().copied())
        .collect();
    let split = members[0].delta.len() - 1;
    assert!(split > 0);
    members[0].delta = original[..split].into();
    members[1].delta = original[split..].into();
    members[1].offset -= 1;
    assert_eq!(
        members
            .iter()
            .flat_map(|m| m.delta.iter().copied())
            .collect::<Vec<_>>(),
        original
    );
}

#[test]
fn unchanged_log_and_rows_cannot_hide_a_shifted_member_boundary() {
    let mut owner = base();
    let head = owner.head().unwrap();
    let db = Engine::restore(&owner.runtime, owner.baseline(), &[], owner.rows().unwrap()).unwrap();
    let held = db.stage(&[claim(1, 0), claim(2, 0)]).unwrap();
    let mut capture = db.seal(&[], held).unwrap();
    move_frame_boundary(&mut capture.members);
    let candidate = Candidate {
        base: head,
        members: capture.members.clone(),
    };
    let fake_approval = candidate.commitment().unwrap();
    let mut outside = follower(&owner);
    assert!(outside.apply(&candidate, fake_approval).is_err());
    failed(outside.rows(), Error::Isolated);
    failed(owner.finish(db, capture), Error::Inconsistent);
    assert_eq!(owner.head().unwrap(), head);
}

#[test]
fn captured_ends_bind_original_tokens_results_and_lengths() {
    let owner = base();
    let db = Engine::restore(&owner.runtime, owner.baseline(), &[], owner.rows().unwrap()).unwrap();
    let held = db.stage(&[claim(1, 0), claim(2, 0)]).unwrap();
    let captured = db.seal(&[], held).unwrap();
    let end = db.log_path().metadata().unwrap().len();
    let spans = captured
        .members
        .iter()
        .map(|m| (m.claim, m.reply, m.offset, m.offset + m.delta.len() as u64))
        .collect::<Vec<_>>();
    for field in 0..5 {
        let mut copy = owner
            .runtime
            .read_members(&db.log_path(), &[], end, spans.clone())
            .unwrap();
        match field {
            0 => copy.members = Box::default(),
            1 => copy.members[0].claim.token = NonZeroU128::new(99).unwrap(),
            2 => copy.members[0].reply = Reply::Miss(8),
            3 => copy.members[0].offset += 1,
            _ => copy.members[0].delta[0] ^= 1,
        }
        failed(copy.checked(owner.head().unwrap()), Error::Inconsistent);
    }
}

#[test]
fn only_the_exact_local_proposal_adopts_without_reading_the_engine_again() {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    let calls = Arc::new(AtomicUsize::new(0));
    let shared = calls.clone();
    let runtime = Runtime::new(move || {
        shared.fetch_add(1, Ordering::SeqCst);
        false
    });
    let mut local = runtime.clone().bootstrap([7; 32], 2).unwrap();
    let group = local.prepare(&[claim(1, 0), claim(2, 1)]).unwrap();
    let approved = group.commitment().unwrap();
    let before = calls.load(Ordering::SeqCst);
    assert!(local.rows().unwrap().iter().all(|row| row.version == 0));
    local.apply(&group, approved).unwrap();
    assert_eq!(before, calls.load(Ordering::SeqCst));

    let mut outside = follower(&local);
    outside.runtime = Runtime::new(|| true);
    failed(outside.apply(&group, approved), Error::Interrupted);
    failed(outside.rows(), Error::Isolated);
    let other = runtime
        .recover(local.baseline().clone(), &[group], approved)
        .unwrap();
    assert!(calls.load(Ordering::SeqCst) > before);
    assert_eq!(other.rows().unwrap(), local.rows().unwrap());
    assert_eq!(other.log, local.log);

    for rehash in [false, true] {
        let mut local = base();
        let mut pending = local.prepare(&[claim(1, 0), claim(2, 0)]).unwrap();
        let sealed = pending.commitment().unwrap();
        move_frame_boundary(&mut pending.members);
        let approval = if rehash {
            pending.commitment().unwrap()
        } else {
            sealed
        };
        failed(local.apply(&pending, approval), Error::Inconsistent);
        failed(local.rows(), Error::Isolated);
    }
}

#[test]
fn portable_reader_does_not_supply_frame_ends_for_default_nonportable_logs() {
    use std::sync::Arc;
    use turso_core::{
        IO, IOExt, PlatformIO, mvcc::persistent_storage::logical_log::StreamingLogicalLogReader,
    };
    let owner = base();
    let db = Engine::restore(&owner.runtime, owner.baseline(), &[], owner.rows().unwrap()).unwrap();
    let prepared = db.stage(&[claim(1, 0), claim(2, 0)]).unwrap();
    let capture = db.seal(&[], prepared).unwrap();
    let bytes = std::fs::read(db.log_path()).unwrap();
    assert_eq!(bytes[..4], 0x4c4d4c32_u32.to_le_bytes());
    let store = db.reader.mv_store();
    let mvcc = store.as_ref().unwrap();
    let io: Arc<dyn IO> = Arc::new(PlatformIO::new().unwrap());
    let mut scan = StreamingLogicalLogReader::new(mvcc.get_logical_log_file(), None);
    scan.read_header(&io).unwrap();
    let header = scan.last_valid_offset();
    assert!(capture.members[0].delta.len() > header);
    assert_eq!(mvcc.logical_log_offset(), bytes.len() as u64);
    assert!(
        io.block(|| scan.next_portable_change_frame())
            .unwrap()
            .is_none()
    );
    assert_eq!(scan.last_valid_offset(), header);
}

#[test]
fn committed_native_checkpoint_is_byte_stable_and_accepts_an_exact_cross_replica_tail() {
    let mut leader = Owner::bootstrap([3; 32], 16).unwrap();
    for revision in 0..3 {
        let claims: Vec<_> = (1..=16).rev().map(|n| claim(n, revision)).collect();
        let (group, h) = leader.prepare_sealed(&claims).unwrap();
        leader.apply(&group, h).unwrap();
    }
    let materialize = || {
        let engine = Engine::restore(
            &leader.runtime,
            leader.baseline(),
            &leader.log,
            &leader.rows,
        )
        .unwrap();
        Baseline {
            image: engine.checkpoint().unwrap(),
            ..leader.baseline().clone()
        }
    };
    let a = materialize();
    let b = materialize();
    assert_eq!(a.head().unwrap(), b.head().unwrap());
    assert_eq!(a.image, b.image);
    let writer = Engine::restore(&leader.runtime, &a, &[], &leader.rows).unwrap();
    let pending = writer.stage(&[claim(16, 3), claim(1, 2)]).unwrap();
    let (proposal, tail) = writer
        .seal(&[], pending)
        .unwrap()
        .checked(leader.head)
        .unwrap();
    let mut after = leader.rows.clone();
    let Reply::Updated(row) = proposal.members[0].reply else {
        panic!()
    };
    after[15] = row;
    assert_eq!(
        Engine::restore(&leader.runtime, &b, &tail, &after)
            .unwrap()
            .recovered,
        after
    );
}

fn reopen(seed: &Baseline, bytes: &[u8]) -> Result<Owner> {
    Runtime::default().restore(seed.clone(), bytes, ahadb_snapshot::digest(bytes))
}

#[test]
fn physical_generations_advance_after_sixty_four_cuts_without_resetting_offsets() {
    let mut writer = base();
    let mut follower = follower(&writer);
    let seed = writer.baseline().clone();
    let mut groups = Vec::new();
    let mut offset = 0;
    for n in 0..=MAX_CUT {
        let (proposal, target) = writer
            .prepare_sealed(&[claim(1, n as u32), claim(2, 99)])
            .unwrap();
        assert_eq!(proposal.members[0].offset, offset);
        offset += proposal.members[0].delta.len() as u64;
        assert_eq!(proposal.members[1].offset, offset);
        assert!(matches!(proposal.members[1].reply, Reply::Miss(_)));
        assert_eq!(target.cut, n + 1);
        failed(writer.snapshot(), Error::Pending);
        writer.apply(&proposal, target).unwrap();
        follower.apply(&proposal, target).unwrap();
        assert_eq!(writer.offset().unwrap(), offset);
        assert_eq!(writer.rows().unwrap(), follower.rows().unwrap());
        assert_eq!(writer.snapshot().unwrap(), follower.snapshot().unwrap());
        if target.cut == MAX_CUT {
            assert_eq!(writer.materialized().unwrap(), (MAX_CUT, offset));
            assert_eq!(writer.generation_bytes(), Ok(0));
            assert!(writer.log.is_empty());
            assert_eq!(writer.charged, 0);
            follower = reopen(&seed, &follower.snapshot().unwrap()).unwrap();
        }
        groups.push(proposal);
    }
    let tip = writer.head().unwrap();
    failed(Owner::recover(seed.clone(), &groups, tip), Error::Limit);
    let bytes = writer.snapshot().unwrap();
    let mut fresh = reopen(&seed, &bytes).unwrap();
    assert_eq!(fresh.head(), Ok(tip));
    assert_eq!(fresh.offset(), Ok(offset));
    assert_eq!(fresh.snapshot().unwrap(), bytes);
    assert_eq!(fresh.rows().unwrap()[0].version, (MAX_CUT + 1) as u32);
    assert_eq!(fresh.baseline().image, seed.image);
    let (next, head) = fresh
        .prepare_sealed(&[claim(1, (MAX_CUT + 1) as u32)])
        .unwrap();
    fresh.apply(&next, head).unwrap();
    writer.apply(&next, head).unwrap();
    assert_eq!(writer.snapshot().unwrap(), fresh.snapshot().unwrap());
    let mut wrong = next;
    wrong.members[0].offset -= fresh.origin;
    failed(
        follower.apply(&wrong, wrong.commitment().unwrap()),
        Error::Inconsistent,
    );
    failed(follower.snapshot(), Error::Isolated);
    failed(follower.materialized(), Error::Isolated);
    failed(follower.generation_bytes(), Error::Isolated);
    failed(follower.offset(), Error::Isolated);
}

#[test]
fn materialization_also_closes_an_all_miss_generation_or_an_early_byte_boundary() {
    for do_write in [false, true] {
        let mut writer = base();
        writer.charged = MAX_RETAINED_BYTES - MAX_BATCH_BYTES;
        let expected = u32::from(!do_write);
        let (group, next) = writer.prepare_sealed(&[claim(1, expected)]).unwrap();
        let len = group.members[0].delta.len() as u64;
        writer.apply(&group, next).unwrap();
        assert_eq!(writer.materialized(), Ok((1, len)));
        assert_eq!(writer.charged, 0);
        assert!(writer.log.is_empty());
        assert_eq!(writer.rows().unwrap()[0].version, u32::from(do_write));
        // Fake prior charge cannot explain an early rotation in a real image.
        failed(
            reopen(writer.baseline(), &writer.snapshot().unwrap()),
            Error::Inconsistent,
        );
    }
}

#[test]
fn inherited_offsets_and_counter_exhaustion_cannot_wrap_or_mutate_a_cut() {
    let mut writer = base();
    writer.head.cut = u64::MAX;
    failed(writer.prepare(&[claim(1, 0)]), Error::Limit);
    writer.head.cut = 0;
    writer.origin = u64::MAX;
    failed(writer.prepare(&[claim(1, 0)]), Error::Limit);
    assert_eq!(writer.rows().unwrap()[0].version, 0);
    writer.origin = 0;
    let (group, next) = writer.prepare_sealed(&[claim(1, 0)]).unwrap();
    writer.apply(&group, next).unwrap();
    writer.origin = u64::MAX;
    failed(writer.prepare(&[claim(1, 1)]), Error::Limit);
    assert_eq!(writer.head(), Ok(next));
}

#[test]
fn malformed_physical_state_cannot_bypass_certificate_or_native_verification() {
    const CUT: usize = 40;
    const ROOT: usize = 48;
    const CLOSED: usize = 80;
    const ORIGIN: usize = 88;
    const CHARGE: usize = 96;
    const BASE: usize = 104;
    let mut owner = base();
    let seed = owner.baseline().clone();
    let genesis = owner.snapshot().unwrap();
    let mut other = seed.clone();
    other.scope[9] ^= 1;
    failed(reopen(&other, &genesis), Error::Inconsistent);
    failed(
        Runtime::default().restore(seed.clone(), &genesis, [0; 32]),
        Error::Inconsistent,
    );
    failed(
        Runtime::default().restore(
            seed.clone(),
            &vec![0; ahadb_snapshot::MAX_BYTES + 1],
            [0; 32],
        ),
        Error::Limit,
    );
    assert_eq!(
        reopen(&seed, &genesis).unwrap().snapshot().unwrap(),
        genesis
    );
    for at in [
        ROOT,
        BASE,
        CLOSED + 7,
        ORIGIN + 7,
        CHARGE + 3,
        genesis.len() - 1,
        genesis.len() - 12,
    ] {
        let mut bytes = genesis.clone();
        bytes[at] ^= 1;
        failed(reopen(&seed, &bytes), Error::Inconsistent);
    }
    let mut b = genesis.clone();
    b[CHARGE + 3] = 96;
    failed(reopen(&seed, &b), Error::Inconsistent);
    let mut b = genesis.clone();
    b[CUT + 7] = MAX_CUT as u8;
    failed(reopen(&seed, &b), Error::Limit);
    let mut b = genesis.clone();
    b[CHARGE] = 1;
    failed(reopen(&seed, &b), Error::Limit);
    let mut b = genesis.clone();
    b.push(0);
    failed(reopen(&seed, &b), Error::Inconsistent);
    for n in (0..BASE).chain(genesis.len() - 28..genesis.len()) {
        assert!(reopen(&seed, &genesis[..n]).is_err());
    }
    let (group, h) = owner.prepare_sealed(&[claim(1, 0)]).unwrap();
    owner.apply(&group, h).unwrap();
    let mut b = owner.snapshot().unwrap();
    let last = b.len();
    b[last - 13] ^= 1;
    failed(reopen(&seed, &b), Error::Inconsistent);
    let mut b = owner.snapshot().unwrap();
    b[CUT..ROOT].copy_from_slice(&u64::MAX.to_be_bytes());
    b[CLOSED..ORIGIN].copy_from_slice(&(u64::MAX - 1).to_be_bytes());
    b[ORIGIN..CHARGE].copy_from_slice(&u64::MAX.to_be_bytes());
    failed(reopen(&seed, &b), Error::Inconsistent);
    let mut b = genesis;
    b[CUT + 7] = MAX_CUT as u8 - 1;
    b[CLOSED + 7] = MAX_CUT as u8 - 1;
    b[ORIGIN..CHARGE].copy_from_slice(&(MAX_RETAINED_BYTES as u64).to_be_bytes());
    b.drain(BASE..BASE + seed.image.len());
    b[BASE - 4..BASE].fill(0);
    failed(reopen(&seed, &b), Error::Limit);
    owner.charged = 0;
    failed(
        reopen(&seed, &owner.snapshot().unwrap()),
        Error::Inconsistent,
    );
    owner.log.resize(MAX_BATCH_BYTES, 0);
    owner.charged = MAX_BATCH_BYTES + 224;
    failed(
        reopen(&seed, &owner.snapshot().unwrap()),
        Error::Inconsistent,
    );
    owner.log.resize(ahadb_snapshot::MAX_BYTES, 0);
    failed(owner.snapshot(), Error::Limit);
    owner.baseline.tasks = 0;
    failed(owner.snapshot(), Error::Limit);
    failed(reopen(owner.baseline(), &b), Error::Limit);
}

#[test]
fn failure_at_any_rotation_step_quarantines_an_approved_but_uninstalled_update() {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    let mut leader = base();
    let (group, approved) = leader.prepare_sealed(&[claim(1, 0)]).unwrap();
    for fail_at in 0..150 {
        let mut replica = follower(&leader);
        replica.charged = MAX_RETAINED_BYTES - MAX_BATCH_BYTES;
        let calls = Arc::new(AtomicUsize::new(0));
        let observed = calls.clone();
        replica.runtime = Runtime::new(move || observed.fetch_add(1, Ordering::SeqCst) == fail_at);
        let result = replica.apply(&group, approved);
        if calls.load(Ordering::SeqCst) == fail_at {
            result.unwrap();
            assert_eq!(replica.materialized().unwrap().0, approved.cut);
            return;
        }
        failed(result, Error::Interrupted);
        failed(replica.rows(), Error::Isolated);
        failed(replica.snapshot(), Error::Isolated);
    }
    panic!("no successful rotation");
}

#[test]
fn zero_frame_rotation_preserves_the_initial_image_and_cumulative_cut() {
    let mut s = base();
    for _ in 0..MAX_CUT {
        let (miss, head) = s.prepare_sealed(&[claim(1, 99)]).unwrap();
        s.apply(&miss, head).unwrap();
    }
    assert_eq!(s.materialized(), Ok((MAX_CUT, 0)));
    let bytes = s.snapshot().unwrap();
    assert_eq!(bytes.len(), 108 + 12 * 2 + s.baseline().image.len());
    assert!(bytes.len() <= MAX_IMAGE_BYTES);
    let mut restored = reopen(s.baseline(), &bytes).unwrap();
    assert_eq!(restored.snapshot().unwrap(), bytes);
    let (change, head) = restored.prepare_sealed(&[claim(1, 0)]).unwrap();
    assert_eq!(change.members[0].offset, 0);
    restored.apply(&change, head).unwrap();
    assert_eq!(restored.rows().unwrap()[0].version, 1);
}
