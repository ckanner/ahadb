//! Bounded sender queues per group, one frame per turn. A held Delivery
//! keeps its receive slot and generation lease until the consumer drops it.
use crate::{
    Error, Group, Lane, Link, MAX_GROUPS, Result,
    rpc::Task,
    wire::{Binding, OVERHEAD},
};
use bytes::Bytes;
use std::pin::Pin;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::task::{Context, Poll};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc};
use tokio_stream::Stream;
use tonic::Streaming;

pub const INBOUND_SLOTS: usize = 4;

pub struct Session {
    pub sender: Sender,
    pub receiver: Receiver,
}

impl Session {
    pub fn lane(&self) -> Lane {
        self.sender.binding.lane
    }
    pub fn generation(&self) -> u64 {
        self.sender.binding.generation
    }
    pub fn link(&self) -> Link {
        self.sender.binding.route.link
    }
}

struct Pending {
    bytes: Bytes,
    _credit: OwnedSemaphorePermit,
}

pub(super) struct Slot {
    queue: mpsc::Sender<Pending>,
    bytes: Arc<Semaphore>,
    pub(super) sequence: u64,
}

pub struct Sender {
    binding: Binding,
    pub(super) slots: Vec<Slot>,
    closed: Arc<AtomicBool>,
}

pub(super) struct Outbound {
    hello: Option<Bytes>,
    queues: Vec<mpsc::Receiver<Pending>>,
    cursor: usize,
    _lease: Arc<AtomicBool>,
}

impl Sender {
    pub(super) fn open(binding: Binding, closed: Arc<AtomicBool>) -> (Self, Outbound) {
        let mut slots = Vec::new();
        let mut queues = Vec::new();
        for _ in binding.route.groups.iter() {
            let (tx, rx) = mpsc::channel(binding.lane.queue_slots());
            slots.push(Slot {
                queue: tx,
                bytes: Arc::new(Semaphore::new(binding.lane.queue_bytes())),
                sequence: 0,
            });
            queues.push(rx);
        }
        let hello = Some(binding.hello(false));
        (
            Self {
                binding,
                slots,
                closed: closed.clone(),
            },
            Outbound {
                hello,
                queues,
                cursor: 0,
                _lease: closed,
            },
        )
    }

    /// Copy only after reserving both the count and byte budgets. On Full
    /// nothing was queued. The returned sequence is diagnostic, per group.
    pub fn try_send(&mut self, group: Group, payload: &[u8]) -> Result<u64> {
        if self.closed.load(Ordering::Acquire) {
            return Err(Error::Closed);
        }
        if payload.is_empty() || payload.len() > self.binding.lane.max_payload() {
            return Err(Error::Size);
        }
        let position = self
            .binding
            .route
            .groups
            .binary_search(&group)
            .map_err(|_| Error::Identity)?;
        let slot = &mut self.slots[position];
        let next = slot.sequence.checked_add(1).ok_or(Error::Stale)?;
        let permit = slot.queue.try_reserve().map_err(|failure| match failure {
            mpsc::error::TrySendError::Full(()) => Error::Full,
            mpsc::error::TrySendError::Closed(()) => Error::Closed,
        })?;
        let charge = (payload.len() + OVERHEAD) as u32;
        let credit = slot
            .bytes
            .clone()
            .try_acquire_many_owned(charge)
            .map_err(|_| Error::Full)?;
        let bytes = self.binding.encode(group, next, payload);
        permit.send(Pending {
            bytes,
            _credit: credit,
        });
        slot.sequence = next;
        Ok(next)
    }
}

impl Stream for Outbound {
    type Item = Bytes;
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if let Some(hello) = self.hello.take() {
            return Poll::Ready(Some(hello));
        }
        let mut pending = false;
        for _ in 0..self.queues.len() {
            let current = self.cursor;
            self.cursor = (current + 1) % self.queues.len();
            match self.queues[current].poll_recv(cx) {
                Poll::Ready(Some(frame)) => return Poll::Ready(Some(frame.bytes)),
                Poll::Ready(None) => (),
                Poll::Pending => pending = true,
            }
        }
        if pending {
            Poll::Pending
        } else {
            Poll::Ready(None)
        }
    }
}

/// A validated incoming frame. Metadata is captured from the authenticated
/// local binding so split readers need no caller-supplied peer identity.
pub struct Delivery {
    pub link: Link,
    pub lane: Lane,
    pub generation: u64,
    pub group: Group,
    pub sequence: u64,
    bytes: Bytes,
    _credit: OwnedSemaphorePermit,
    _lease: Arc<AtomicBool>,
}

impl Delivery {
    pub fn payload(&self) -> &[u8] {
        &self.bytes
    }
}

pub struct Receiver {
    binding: Binding,
    positions: [u64; MAX_GROUPS],
    input: Streaming<Bytes>,
    credit: Arc<Semaphore>,
    closed: Arc<AtomicBool>,
    task: Task,
}

impl Receiver {
    pub(super) fn open(
        binding: Binding,
        input: Streaming<Bytes>,
        closed: Arc<AtomicBool>,
        task: Task,
    ) -> Self {
        Self {
            binding,
            positions: [0; MAX_GROUPS],
            input,
            credit: Arc::new(Semaphore::new(INBOUND_SLOTS)),
            closed,
            task,
        }
    }

    /// Reserve one worst-case decode slot before polling the network. Full
    /// leaves the stream untouched. Protocol or I/O errors close both halves.
    pub async fn recv(&mut self) -> Result<Delivery> {
        if self.closed.load(Ordering::Acquire) {
            return Err(Error::Closed);
        }
        let credit = self
            .credit
            .clone()
            .try_acquire_owned()
            .map_err(|_| Error::Full)?;
        let next = self
            .input
            .message()
            .await
            .map_err(|_| Error::Closed)
            .and_then(|frame| frame.ok_or(Error::Eof))
            .and_then(|bytes| self.binding.decode(bytes, &mut self.positions));
        match next {
            Ok((group, sequence, bytes)) => Ok(Delivery {
                link: self.binding.route.link,
                lane: self.binding.lane,
                generation: self.binding.generation,
                group,
                sequence,
                bytes,
                _credit: credit,
                _lease: self.closed.clone(),
            }),
            Err(error) => {
                self.close();
                Err(error)
            }
        }
    }

    fn close(&self) {
        self.closed.store(true, Ordering::Release);
        self.task.abort();
    }
}

impl Drop for Receiver {
    fn drop(&mut self) {
        self.close();
    }
}
