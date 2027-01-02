//! Tasks own all asynchronous I/O. Never wait on the network with a channel
//! lock held. Listener admission counts both handshakes and live sessions.
use super::*;
use futures_util::{Stream, StreamExt, future::select};
use startup::Destination;
use std::{io, pin::pin, time::Duration};
use tokio::{
    net::TcpStream,
    time::{sleep, timeout},
};
use tokio_stream::wrappers::TcpListenerStream;

const CONNECT: Duration = Duration::from_secs(3);
const IDLE: Duration = Duration::from_secs(60);
const RETRY: Duration = Duration::from_millis(25);
const BACKOFF: Duration = Duration::from_secs(1);

pub(super) fn retry_after(previous: Duration, admitted: bool) -> Duration {
    if admitted {
        RETRY
    } else {
        (previous * 2).clamp(RETRY, BACKOFF)
    }
}

pub(super) fn spawn(tasks: &mut JoinSet<()>, route: &Arc<Route>, endpoint: Endpoint) {
    match endpoint {
        Endpoint::Dial(addr) => {
            let mut lanes = vec![Lane::Control, Lane::Replication];
            if route.roster.is_some() {
                lanes.push(Lane::CatchUp);
            }
            for lane in lanes {
                let route = route.clone();
                tasks.spawn(async move {
                    route
                        .dial(lane, |attempt| {
                            route.connect(TcpStream::connect(addr), lane, attempt)
                        })
                        .await;
                });
            }
        }
        Endpoint::Listen(listener) => {
            tasks.spawn(
                route
                    .clone()
                    .listen(TcpListenerStream::new(listener).map(socket)),
            );
        }
    }
}

pub(super) fn socket(tcp: io::Result<TcpStream>) -> io::Result<TcpStream> {
    configure(tcp, |stream| stream.set_nodelay(true))
}

pub(super) fn configure<S>(
    tcp: io::Result<S>,
    options: impl FnOnce(&S) -> io::Result<()>,
) -> io::Result<S> {
    let stream = tcp?;
    options(&stream)?;
    Ok(stream)
}

impl Route {
    pub(super) async fn connect(
        &self,
        open: impl Future<Output = io::Result<TcpStream>>,
        lane: Lane,
        attempt: u32,
    ) -> Option<streams::Session> {
        let generation = (u64::from(self.epoch) << 32) | u64::from(attempt);
        let tcp = timeout(CONNECT, open).await.ok()?;
        self.transport
            .connect(socket(tcp).ok()?, lane, generation)
            .await
            .ok()
    }

    pub(super) async fn dial<F: Future<Output = Option<streams::Session>>>(
        &self,
        lane: Lane,
        mut open: impl FnMut(u32) -> F,
    ) {
        let mut delay = Duration::ZERO;
        // A restarted supervisor cannot reuse a generation, even when the
        // earlier handshake failed. Exhaustion retires this dialer.
        let mut last = self.transport.occupancy(lane).0 as u32;
        while let Some(attempt) = last.checked_add(1) {
            last = attempt;
            delay = retry_after(delay, self.serve(open(attempt).await).await);
            sleep(delay).await;
        }
    }

    pub(super) async fn listen<
        S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
    >(
        self: Arc<Self>,
        incoming: impl Stream<Item = io::Result<S>>,
    ) {
        let limit = streams::MAX_HANDSHAKES + self.lanes.len() + usize::from(self.roster.is_some());
        let route = &self;
        incoming
            .for_each_concurrent(limit, |tcp| async move {
                match tcp {
                    Ok(tcp) => {
                        route.serve(route.transport.accept(tcp).await.ok()).await;
                    }
                    Err(_) => sleep(RETRY).await,
                }
            })
            .await;
    }

    /// Only an admitted session can reset a dialer's retry delay.
    pub(super) async fn serve(&self, opened: Option<streams::Session>) -> bool {
        let Some(mut session) = opened else {
            return false;
        };
        let Ok(Ok(launch)) = timeout(CONNECT, self.negotiate(&mut session)).await else {
            return false;
        };
        let generation = session.generation();
        let lane = session.lane();
        let streams::Session { sender, receiver } = session;
        let Ok((lease, stop)) = self.admit(launch, lane, generation, sender) else {
            return false;
        };
        // An EOF, bad packet, timeout, explicit reset or task cancellation
        // retires both halves. No undelivered packet crosses this boundary.
        let _ = select(stop, pin!(self.receive(lease, receiver))).await;
        true
    }

    pub(super) async fn receive(
        &self,
        lease: Destination<'_>,
        mut receiver: streams::Receiver,
    ) -> Result<()> {
        while let Ok(Ok(frame)) = timeout(IDLE, receiver.recv()).await {
            let payload = frame.payload();
            match &lease {
                Destination::Packet(q) => {
                    let (slot, envelope) = self.decode(frame.group, frame.lane, payload)?;
                    q.push(frame.lane, slot, payload.len(), envelope, &self.wake)?;
                }
                Destination::CatchUp(q, session) => {
                    let slot = self.slot(frame.group)?;
                    let event = codec::decode(*session, self.bindings[slot], payload)?;
                    q.push(
                        frame.lane,
                        slot,
                        payload.len(),
                        Arrival {
                            session: *session,
                            event,
                        },
                        &self.wake,
                    )?;
                }
            }
        }
        Ok(())
    }
}
