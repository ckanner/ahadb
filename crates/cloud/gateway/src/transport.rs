//! Connection reservations precede task creation and the TLS handshake.
use std::pin::pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::{Router, extract::Request, routing::any};
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use hyper_util::server::conn::auto::Builder;
use hyper_util::service::TowerToHyperService;
use rustls::ProtocolVersion;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::{OwnedSemaphorePermit, watch};
use tokio::time::{Instant, sleep_until, timeout};

use crate::{
    Action, Backend, Gateway, HEADER_BYTES, MAX_STREAMS, QUERY_RESULT_BYTES, duration, wire,
};

#[derive(Debug, PartialEq, Eq)]
pub enum TransportError {
    Handshake,
    Protocol,
    Http,
    DrainTimeout,
}

pub struct Connection<B> {
    gateway: Arc<Gateway<B>>,
    _permit: OwnedSemaphorePermit,
    draining: watch::Receiver<()>,
}

impl<B: Backend> Gateway<B> {
    /// Reject immediately on overload. Never create a waiting task per socket.
    pub fn reserve(self: &Arc<Self>) -> Option<Connection<B>> {
        let draining = self.draining.subscribe();
        let permit = self.connections.clone().try_acquire_owned().ok()?;
        Some(Connection {
            gateway: self.clone(),
            _permit: permit,
            draining,
        })
    }

    fn routes(self: &Arc<Self>, idle_until: Arc<Mutex<Instant>>) -> Router {
        let route = |action| {
            let gateway = self.clone();
            let expiry = idle_until.clone();
            any(move |request: Request| {
                let gateway = gateway.clone();
                *expiry.lock().expect("connection activity") =
                    Instant::now() + duration(gateway.limits.idle_ms);
                async move { wire::respond(gateway.handle(action, request).await) }
            })
        };
        Router::new()
            .route("/v1/transaction", route(Action::Transaction))
            .route("/v1/query", route(Action::Query))
            .route("/v1/lookup", route(Action::Lookup))
            .route("/v1/cancel", route(Action::Cancel))
            .fallback(|| async { wire::respond(Err(wire::Failure::Path)) })
    }
}

fn protocol(
    version: Option<ProtocolVersion>,
    alpn: Option<&[u8]>,
) -> Result<Builder<TokioExecutor>, TransportError> {
    let mut builder = Builder::new(TokioExecutor::new());
    match (version, alpn) {
        (Some(ProtocolVersion::TLSv1_3), Some(b"h2")) => {
            builder
                .http2()
                .timer(TokioTimer::new())
                .max_concurrent_streams(MAX_STREAMS)
                .max_header_list_size(HEADER_BYTES as u32)
                .max_pending_accept_reset_streams(32)
                .max_local_error_reset_streams(32)
                .max_send_buf_size(QUERY_RESULT_BYTES)
                .adaptive_window(false)
                .initial_stream_window_size(64 * 1024)
                .initial_connection_window_size(1024 * 1024);
            Ok(builder.http2_only())
        }
        (Some(ProtocolVersion::TLSv1_3), Some(b"http/1.1")) => {
            builder
                .http1()
                .timer(TokioTimer::new())
                .header_read_timeout(Duration::from_secs(5))
                .max_buf_size(HEADER_BYTES)
                .max_headers(64)
                .keep_alive(true);
            Ok(builder.http1_only())
        }
        _ => Err(TransportError::Protocol),
    }
}

impl<B: Backend> Connection<B> {
    /// Serve one already accepted socket. No TCP listener, restart loop or
    /// unbounded spawn is hidden here. The owner selects and binds the endpoint.
    pub async fn serve<I>(mut self, socket: I) -> Result<(), TransportError>
    where
        I: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        let tls = timeout(Duration::from_secs(5), self.gateway.tls.accept(socket))
            .await
            .map_err(|_| TransportError::Handshake)?
            .map_err(|_| TransportError::Handshake)?;
        let negotiated = tls.get_ref().1;
        let builder = protocol(negotiated.protocol_version(), negotiated.alpn_protocol())?;
        let now = Instant::now();
        let lifetime = now + duration(self.gateway.limits.lifetime_ms);
        let first_header = duration(self.gateway.limits.idle_ms).min(Duration::from_secs(5));
        let idle_until = Arc::new(Mutex::new(now + first_header));
        let routes = self.gateway.routes(idle_until.clone());
        let service = TowerToHyperService::new(routes);
        let mut connection = pin!(builder.serve_connection(TokioIo::new(tls), service));
        // PINGs do not count as requests. An active sibling cannot keep a
        // zero-window stream and its output reservation alive indefinitely.
        loop {
            let until = lifetime.min(*idle_until.lock().expect("connection activity"));
            tokio::select! {
                biased;
                _ = self.draining.changed() => break,
                result = &mut connection => return result.map_err(|_| TransportError::Http),
                _ = sleep_until(until) => {
                    if lifetime <= Instant::now() || *idle_until.lock().expect("connection activity") <= Instant::now() {
                        break;
                    }
                }
            }
        }
        connection.as_mut().graceful_shutdown();
        timeout(duration(self.gateway.limits.drain_ms), connection)
            .await
            .map_err(|_| TransportError::DrainTimeout)?
            .map_err(|_| TransportError::Http)
    }
}
