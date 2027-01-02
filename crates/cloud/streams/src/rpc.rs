//! Bind exactly one gRPC stream to one authenticated HTTP/2 connection.
//! Hyper owns the socket. Tonic supplies framing, size limits and trailers.
use crate::{
    Error, Lane, MAX_RPC_BYTES, Peer, Result, Session,
    queue::{Outbound, Receiver, Sender},
    security::Socket,
    wire::Binding,
};
use bytes::Bytes;
use hyper::{body::Incoming, http};
use hyper_util::rt::{TokioExecutor, TokioIo};
use std::convert::Infallible;
use std::sync::{Arc, Mutex, atomic::AtomicBool};
use tokio::sync::oneshot;
use tokio_stream::StreamExt;
use tonic::{Request, Response, Status, Streaming, body::Body};
use tonic_prost::ProstCodec;

const PATH: &str = "/ahadb.v1.Peer/Exchange";
const HEADERS: u32 = 16 * 1024;
const WINDOW: u32 = 2 * 1024 * 1024;
const BUFFER: usize = 256 * 1024;
type Codec = ProstCodec<Bytes, Bytes>;
type Input = Streaming<Bytes>;

pub(super) struct Task(pub tokio::task::JoinHandle<()>);

impl Task {
    pub fn abort(&self) {
        self.0.abort();
    }
}

impl Drop for Task {
    fn drop(&mut self) {
        self.abort();
    }
}

struct Open {
    binding: Binding,
    sender: Sender,
    input: Input,
    lease: Arc<AtomicBool>,
}

impl Open {
    fn finish(self, task: Task) -> Session {
        Session {
            sender: self.sender,
            receiver: Receiver::open(self.binding, self.input, self.lease, task),
        }
    }
}

pub(super) async fn dial(
    peer: &Peer,
    socket: Socket,
    lane: Lane,
    generation: u64,
    lease: Arc<AtomicBool>,
) -> Result<Session> {
    let secure = peer.0.auth.handshake(socket, true).await?;
    let binding = peer.0.route.bind(lane, generation);
    let (sender, output) = Sender::open(binding.clone(), lease.clone());
    let (mut input, task) =
        client(Box::new(secure), output, peer.0.route.link.remote_name()).await?;
    let hello = first(&mut input).await?;
    binding.check_hello(&hello)?;
    Ok(Open {
        binding,
        sender,
        input,
        lease,
    }
    .finish(task))
}

async fn first(input: &mut Input) -> Result<Bytes> {
    input
        .message()
        .await
        .map_err(|_| Error::Closed)?
        .ok_or(Error::Eof)
}

pub(super) async fn client(
    socket: Socket,
    output: Outbound,
    authority: String,
) -> Result<(Input, Task)> {
    let (sender, connection) = hyper::client::conn::http2::Builder::new(TokioExecutor::new())
        .initial_stream_window_size(WINDOW)
        .initial_connection_window_size(2 * WINDOW)
        .adaptive_window(false)
        .max_header_list_size(HEADERS)
        .max_send_buf_size(BUFFER)
        .max_frame_size(16384)
        .max_concurrent_reset_streams(8)
        .max_local_error_reset_streams(8)
        .initial_max_send_streams(1)
        .handshake(TokioIo::new(socket))
        .await
        .map_err(|_| Error::Closed)?;
    let task = Task(tokio::spawn(async move {
        let _ = connection.await;
    }));
    let h2 = tower::service_fn(move |req| {
        let mut client = sender.clone();
        async move { client.send_request(req).await }
    });
    let mut grpc = tonic::client::Grpc::with_origin(
        h2,
        http::Uri::builder()
            .scheme("https")
            .authority(authority)
            .path_and_query("/")
            .build()
            .expect("fixed node authority"),
    )
    .max_encoding_message_size(MAX_RPC_BYTES)
    .max_decoding_message_size(MAX_RPC_BYTES);
    let path = http::uri::PathAndQuery::from_static(PATH);
    let response = grpc
        .streaming(Request::new(output), path, Codec::new())
        .await
        .map_err(|_| Error::Closed)?;
    Ok((response.into_inner(), task))
}

type Offer = oneshot::Sender<Result<Open>>;

pub(super) async fn accept(peer: &Peer, socket: Socket) -> Result<Session> {
    let secure = peer.0.auth.handshake(socket, false).await?;
    let (tx, rx) = oneshot::channel();
    let single = Mutex::new(Some((peer.clone(), tx)));
    let service = hyper::service::service_fn(move |request| {
        let offer = single.lock().unwrap().take();
        async move { Ok::<_, Infallible>(respond(request, offer).await) }
    });
    let task = Task(tokio::spawn(async move {
        let _ = hyper::server::conn::http2::Builder::new(TokioExecutor::new())
            .initial_stream_window_size(WINDOW)
            .initial_connection_window_size(2 * WINDOW)
            .adaptive_window(false)
            .max_header_list_size(HEADERS)
            .max_send_buf_size(BUFFER)
            .max_frame_size(16384)
            .max_pending_accept_reset_streams(8)
            .max_local_error_reset_streams(8)
            .max_concurrent_streams(1)
            .serve_connection(TokioIo::new(secure), service)
            .await;
    }));
    let open = rx.await.map_err(|_| Error::Closed)??;
    Ok(open.finish(task))
}

pub(super) fn valid<B>(request: &http::Request<B>, authority: &str) -> bool {
    request.method() == http::Method::POST
        && request.uri().authority().is_some_and(|a| a == authority)
        && request.uri().path_and_query().is_some_and(|p| p == PATH)
        && request
            .headers()
            .get(http::header::CONTENT_TYPE)
            .is_some_and(|v| v == "application/grpc")
}

async fn respond(
    request: http::Request<Incoming>,
    offer: Option<(Peer, Offer)>,
) -> http::Response<Body> {
    let Some((peer, tx)) =
        offer.filter(|(peer, _)| valid(&request, &peer.0.route.link.server_name()))
    else {
        return Status::unimplemented("expected one peer exchange").into_http();
    };
    let mut offer = Some(tx);
    let rpc = tower::service_fn(move |request: Request<Input>| {
        let tx = offer.take().expect("one call per gRPC request");
        let peer = peer.clone();
        async move {
            match incoming(&peer, request.into_inner()).await {
                Ok((open, outbound)) => {
                    let _ = tx.send(Ok(open));
                    Ok(Response::new(outbound.map(Ok::<_, Status>)))
                }
                Err(error) => {
                    let _ = tx.send(Err(error));
                    Err(Status::failed_precondition("peer exchange rejected"))
                }
            }
        }
    });
    tonic::server::Grpc::new(Codec::new())
        .max_encoding_message_size(MAX_RPC_BYTES)
        .max_decoding_message_size(MAX_RPC_BYTES)
        .streaming(rpc, request)
        .await
}

async fn incoming(peer: &Peer, mut input: Input) -> Result<(Open, Outbound)> {
    let hello = first(&mut input).await?;
    let binding = peer.0.route.accept(&hello)?;
    let lease = peer.claim(binding.lane, binding.generation)?;
    let (sender, output) = Sender::open(binding.clone(), lease.clone());
    Ok((
        Open {
            binding,
            sender,
            input,
            lease,
        },
        output,
    ))
}
