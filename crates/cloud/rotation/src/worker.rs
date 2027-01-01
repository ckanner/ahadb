//! One isolated replay machine per attached database. The job and result
//! mailboxes each hold at most one item. No socket or bucket is needed.
use super::*;
use raft::Machine;
use std::sync::mpsc::{Receiver, SyncSender, TryRecvError, sync_channel};
use std::thread::{self, JoinHandle};

pub(super) struct Worker {
    input: Option<SyncSender<raft::Segment>>,
    output: Receiver<Result<raft::Prepared>>,
    handle: Option<JoinHandle<()>>,
}

fn replay(
    seed: Seed,
    expected: Digest,
    base: Option<(Certificate, Vec<u8>)>,
) -> Result<tx::Replay> {
    let mut state = seed.project(expected)?;
    if let Some((votes, image)) = base {
        state
            .expect_snapshot(votes.index(), votes.anchor().state)
            .and_then(|()| state.restore(votes.group(), votes.index(), &image))?;
    }
    Ok(state)
}

impl Worker {
    pub fn start(
        seed: Seed,
        expected: Digest,
        base: Option<(Certificate, Vec<u8>)>,
        wake: Arc<Notify>,
    ) -> std::io::Result<Self> {
        let (send, jobs) = sync_channel::<raft::Segment>(1);
        let (results, output) = sync_channel(1);
        thread::Builder::new()
            .name("ahadb-rotation".into())
            .spawn(move || {
                let mut state = match replay(seed, expected, base) {
                    Ok(state) => state,
                    Err(e) => {
                        let _ = results.try_send(Err(e));
                        wake.notify_one();
                        return;
                    }
                };
                while let Ok(job) = jobs.recv() {
                    let result = job.replay(&mut state).map_err(Error::from);
                    let stop = result.is_err();
                    let _ = results.try_send(result);
                    wake.notify_one();
                    if stop {
                        break;
                    }
                }
            })
            .map(|handle| Self {
                input: Some(send),
                output,
                handle: Some(handle),
            })
    }

    pub fn submit(&self, job: raft::Segment) -> Result<()> {
        self.input
            .as_ref()
            .expect("worker sender")
            .try_send(job)
            .map_err(|_| Error::Stopped)
    }

    pub fn poll(&self) -> Result<Option<raft::Prepared>> {
        match self.output.try_recv() {
            Ok(result) => result.map(Some),
            Err(TryRecvError::Empty) => Ok(None),
            Err(TryRecvError::Disconnected) => Err(Error::Stopped),
        }
    }
}

impl Drop for Worker {
    fn drop(&mut self) {
        self.input.take();
        let _ = self.handle.take().expect("worker handle").join();
    }
}
