//! One independent mailbox per physical lane. A generation owns both
//! directions. Retiring it removes even the already decoded inbound packets.
use super::*;
use std::{collections::VecDeque, sync::Mutex};
use tokio::sync::oneshot;

struct Inbox<T> {
    bytes: usize,
    items: VecDeque<(usize, T)>,
}

struct Active<T> {
    generation: u64,
    sender: streams::Sender,
    groups: Vec<Inbox<T>>,
    cursor: usize,
    _cancel: oneshot::Sender<()>,
}

struct State<T> {
    active: Option<Active<T>>,
    dropped: u64,
}

impl<T> State<T> {
    fn retire(&mut self) {
        if let Some(old) = self.active.take() {
            for group in old.groups {
                self.dropped = self.dropped.saturating_add(group.items.len() as u64);
            }
        }
    }
}

pub(super) struct Channel<T = Envelope>(Mutex<State<T>>);

impl<T> Default for Channel<T> {
    fn default() -> Self {
        Self(Mutex::new(State {
            active: None,
            dropped: 0,
        }))
    }
}

pub(super) struct Lease<'a, T = Envelope> {
    channel: &'a Channel<T>,
    generation: u64,
}

impl<T> Drop for Lease<'_, T> {
    fn drop(&mut self) {
        let mut state = self.channel.0.lock().unwrap();
        if state
            .active
            .as_ref()
            .is_some_and(|live| live.generation == self.generation)
        {
            state.retire();
        }
    }
}

impl<T> Channel<T> {
    pub fn install(
        &self,
        generation: u64,
        sender: streams::Sender,
        groups: usize,
    ) -> (Lease<'_, T>, oneshot::Receiver<()>) {
        // The underlying Peer excludes competing owners of the same lane.
        let (cancel, wait) = oneshot::channel();
        let mut state = self.0.lock().unwrap();
        state.retire();
        state.active = Some(Active {
            generation,
            sender,
            groups: (0..groups)
                .map(|_| Inbox {
                    bytes: 0,
                    items: VecDeque::new(),
                })
                .collect(),
            cursor: 0,
            _cancel: cancel,
        });
        (
            Lease {
                channel: self,
                generation,
            },
            wait,
        )
    }

    pub fn reset(&self) {
        self.0.lock().unwrap().retire()
    }

    pub fn generation(&self) -> Option<u64> {
        self.0.lock().unwrap().active.as_ref().map(|a| a.generation)
    }

    pub fn dropped(&self) -> u64 {
        self.0.lock().unwrap().dropped
    }

    pub fn send(&self, generation: u64, group: streams::Group, bytes: &[u8]) -> Result<()> {
        let mut state = self.0.lock().unwrap();
        let active = state
            .active
            .as_mut()
            .filter(|a| a.generation == generation)
            .ok_or(streams::Error::Stale)?;
        active.sender.try_send(group, bytes)?;
        Ok(())
    }

    pub fn pop(&self) -> Option<T> {
        let mut state = self.0.lock().unwrap();
        let active = state.active.as_mut()?;
        for _ in 0..active.groups.len() {
            let position = active.cursor;
            active.cursor = (position + 1) % active.groups.len();
            let queue = &mut active.groups[position];
            if let Some((size, envelope)) = queue.items.pop_front() {
                queue.bytes -= size;
                return Some(envelope);
            }
        }
        None
    }
}

impl<T> Lease<'_, T> {
    /// Decoding runs before taking this lock. Reset may race with decode,
    /// so compare the lease a second time before making anything visible.
    pub fn push(
        &self,
        lane: Lane,
        position: usize,
        size: usize,
        envelope: T,
        notify: &Notify,
    ) -> Result<()> {
        let mut state = self.channel.0.lock().unwrap();
        let active = state
            .active
            .as_mut()
            .filter(|a| a.generation == self.generation)
            .ok_or(streams::Error::Stale)?;
        let queue = &mut active.groups[position];
        if queue.items.len() >= lane.queue_slots() || queue.bytes + size > lane.queue_bytes() {
            state.dropped = state.dropped.saturating_add(1);
            // Drop the latest frame. Other groups must keep making progress.
            return Ok(());
        }
        queue.items.push_back((size, envelope));
        queue.bytes += size;
        drop(state);
        notify.notify_one();
        Ok(())
    }
}
