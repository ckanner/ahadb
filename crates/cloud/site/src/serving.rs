use super::*;
use futures_util::{Stream, StreamExt};
use std::io;
use tokio::{net::TcpStream, task::JoinSet};

type Api = Arc<Gateway<Router<Verify>>>;

// Never queue unbounded connection futures on the storage thread. A declined
// socket is dropped before reading any TLS bytes. Completed tasks are reaped
// ahead of further accepts, including under a sustained listener flood.
pub(super) async fn accept(
    api: Api,
    mut incoming: impl Stream<Item = io::Result<TcpStream>> + Unpin,
    mut stop: oneshot::Receiver<()>,
) {
    let mut clients = JoinSet::new();
    loop {
        tokio::select! {
            biased;
            _ = &mut stop => break,
            _ = clients.join_next(), if !clients.is_empty() => {},
            next = incoming.next() => {
                let Some(Ok(socket)) = next else { break };
                let Some(slot) = api.reserve() else {continue};
                let _ = socket.set_nodelay(true);
                clients.spawn(slot.serve(socket));
            }
        }
    }
    api.begin_drain();
    // Handshake and graceful stream shutdown have their own finite deadlines.
    while clients.join_next().await.is_some() {}
}

pub(super) async fn run(
    host: Host,
    wire: Network,
    catalog: Arc<Catalog>,
    api: Api,
    incoming: impl Stream<Item = io::Result<TcpStream>> + Unpin + Send + 'static,
    stop: oneshot::Receiver<()>,
) -> Result<Activity> {
    let (drain, done) = oneshot::channel();
    let mut workers = JoinSet::new();
    workers.spawn(accept(api, incoming, done));
    let outcome = tokio::select! {
        biased;
        _ = workers.join_next() => Err(Error::Listener),
        result = host.run(wire, stop, |approved| catalog.confirm_local(approved).is_ok()) => {
            result.map_err(Error::Storage)
        }
    };
    catalog.invalidate();
    drop(drain);
    workers.join_next().await;
    outcome
}
