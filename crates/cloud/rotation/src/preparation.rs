//! One outstanding permit per group. No allocation or file can be reused
//! until the old owner has joined the worker and released its generation.
use super::*;
use std::time::{Duration, Instant};

pub(super) struct Preparation {
    limit: Duration,
    submitted: Option<Instant>,
    token: Option<Box<raft::PreparedRoll>>,
}

impl Preparation {
    pub fn new(timeout_ms: NonZeroU32) -> Self {
        Self {
            limit: Duration::from_millis(timeout_ms.get().into()),
            submitted: None,
            token: None,
        }
    }

    pub fn expired(&self) -> bool {
        self.submitted
            .is_some_and(|start| start.elapsed() >= self.limit)
    }

    pub fn accept(&mut self, token: Box<raft::PreparedRoll>) -> Result<()> {
        self.submitted.take().ok_or(Error::Invalid)?;
        self.token = Some(token);
        Ok(())
    }

    pub fn advance(
        &mut self,
        node: &mut Node,
        worker: &worker::Worker,
        votes: &Certificate,
    ) -> Result<bool> {
        if let Some(token) = self.token.take() {
            self.token = node.try_publish(*token)?.map(Box::new);
            return Ok(self.token.is_none());
        }
        if self.submitted.is_none() {
            let job = node.prepare_certified(votes)?;
            worker.send(worker::Job::Prepare(job))?;
            self.submitted = Some(Instant::now());
        }
        Ok(false)
    }
}
