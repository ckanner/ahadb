//! Bounded, TLS-only request transport. This crate has no commit authority.
//! A backend must validate the typed command, recompute its canonical fingerprint,
//! recheck authorization and prove the original result before returning success.

mod admission;
mod transport;
mod wire;

use std::num::{NonZeroU16, NonZeroU32};
use std::sync::Arc;
use std::time::Duration;

use ahadb_decision::{Id, Key, Request, Scope};
use axum::{body::Body, http};
use bytes::Bytes;
use rustls::ServerConfig;
use tokio::sync::{Semaphore, watch};
use tokio::time::{Instant, timeout_at};
use tokio_rustls::TlsAcceptor;

pub use admission::Capacity;
use admission::{Pool, Ticket};
pub use transport::{Connection, TransportError};
use wire::Failure;

pub const BODY_BYTES: usize = 64 * 1024;
pub const RESULT_BYTES: usize = 16 * 1024;
/// Exact JSON envelope, including twice the maximum 1,536-dimensional
/// search input. A page returns at most one attachment plus signed cursor.
pub const QUERY_BODY_BYTES: usize = 18 + 2 * (1 + 16 + 16 + 16 + 2 + 6144);
pub const QUERY_RESULT_BYTES: usize = 17 * 1024;
pub const HEADER_BYTES: usize = 16 * 1024;
pub const MAX_STREAMS: u32 = 32;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Action {
    Transaction,
    Query,
    Lookup,
    Cancel,
}

#[derive(Clone, Copy)]
pub struct Target {
    pub database: Id,
    pub branch: Id,
    pub incarnation: Id,
    pub generation: Id,
}

/// Trusted facts from the authenticator, never inferred from connection history.
pub struct Grant<P> {
    pub deployment: Id,
    pub tenant: Id,
    pub subject: Id,
    pub proof: P,
}

pub struct Command {
    pub action: Action,
    pub scope: Scope,
    pub request: Request,
    pub deadline: Instant,
    /// Exact transaction envelope. Resolution may carry the original body as evidence.
    pub body: Box<[u8]>,
}

/// The backend may assert NotAdmitted only for a provably unsent attempt.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    Denied,
    NotAdmitted,
    Unknown,
    Cancelled,
    IdentityMismatch,
    CursorInvalid,
    QueryInvalid,
    Retired,
}

/// Authorization is side-effect free and cancellation safe. Dispatch runs once
/// in a separately tracked task. Never spawn unaccounted work behind this API.
pub trait Backend: Send + Sync + 'static {
    type Proof: Send + 'static;

    fn authorize(
        &self,
        bearer: &str,
        target: Target,
        action: Action,
        deadline: Instant,
    ) -> impl Future<Output = Option<Grant<Self::Proof>>> + Send;

    /// Return the exact nonempty JSON (QUERY_RESULT_BYTES for queries,
    /// RESULT_BYTES for transactions and identity resolution) only after
    /// satisfying the requested operation's durability and visibility contract.
    fn dispatch(
        &self,
        command: Command,
        proof: Self::Proof,
    ) -> impl Future<Output = Result<Box<[u8]>, Outcome>> + Send;
}

#[derive(Clone, Copy)]
pub struct Limits {
    pub connections: NonZeroU16,
    pub authentication: NonZeroU16,
    pub transactions: Capacity,
    pub resolution: Capacity,
    pub request_ms: NonZeroU32,
    pub idle_ms: NonZeroU32,
    pub lifetime_ms: NonZeroU32,
    pub drain_ms: NonZeroU32,
}

fn duration(ms: NonZeroU32) -> Duration {
    Duration::from_millis(ms.get().into())
}

pub struct Gateway<B> {
    backend: Arc<B>,
    tls: TlsAcceptor,
    limits: Limits,
    connections: Arc<Semaphore>,
    draining: watch::Sender<()>,
    authentication: Semaphore,
    transactions: Arc<Pool>,
    queries: Arc<Pool>,
    resolution: Arc<Pool>,
}

fn accepting(gate: &Semaphore, deadline: Instant) -> Result<(), Failure> {
    if gate.is_closed() || Instant::now() >= deadline {
        return Err(Failure::Expired);
    }
    Ok(())
}

struct Retained {
    data: Box<[u8]>,
    _ticket: Ticket,
}

impl AsRef<[u8]> for Retained {
    fn as_ref(&self) -> &[u8] {
        &self.data
    }
}

impl<B: Backend> Gateway<B> {
    /// Caller supplies the certificate chain, key and TLS provider. We pin ALPN
    /// preference and disable early data. The connection also checks TLS 1.3.
    pub fn new(backend: Arc<B>, mut tls: ServerConfig, limits: Limits) -> Arc<Self> {
        tls.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
        tls.max_early_data_size = 0;
        Arc::new(Self {
            backend,
            tls: TlsAcceptor::from(Arc::new(tls)),
            limits,
            connections: Arc::new(Semaphore::new(limits.connections.get().into())),
            draining: watch::channel(()).0,
            authentication: Semaphore::new(limits.authentication.get().into()),
            transactions: Pool::new(limits.transactions),
            queries: Pool::new(limits.transactions),
            resolution: Pool::new(limits.resolution),
        })
    }

    /// Live transaction and resolution reservations. Diagnostic only, never a
    /// write barrier. Includes detached work and retained output buffers.
    pub fn in_flight(&self) -> (u16, u16) {
        (self.transactions.used(), self.resolution.used())
    }

    /// Independent pool with the transaction pool's node/tenant/database
    /// dimensions. A query never spends a receipt or transaction slot.
    pub fn queries_in_flight(&self) -> u16 {
        self.queries.used()
    }

    pub fn begin_drain(&self) {
        self.connections.close();
        self.draining.send_replace(());
    }

    async fn prepare(
        &self,
        head: wire::Head<'_>,
        body: Body,
        deadline: Instant,
    ) -> Result<(Command, B::Proof, Ticket), Failure> {
        let auth = self
            .authentication
            .try_acquire()
            .map_err(|_| Failure::Busy)?;
        let grant = self
            .backend
            .authorize(head.bearer, head.target, head.action, deadline)
            .await
            .ok_or(Failure::Backend(Outcome::Denied))?;
        drop(auth);
        let scope = Scope {
            deployment: grant.deployment,
            tenant: grant.tenant,
            database: head.target.database,
            branch: head.target.branch,
            incarnation: head.target.incarnation,
            generation: head.target.generation,
        };
        let pool = match head.action {
            Action::Transaction => &self.transactions,
            Action::Query => &self.queries,
            Action::Lookup | Action::Cancel => &self.resolution,
        };
        let ticket = pool.reserve(scope).ok_or(Failure::Busy)?;
        let command = Command {
            scope,
            action: head.action,
            deadline,
            request: Request {
                key: Key {
                    subject: grant.subject,
                    epoch: head.epoch,
                    request: head.id,
                },
                fingerprint: head.fingerprint,
            },
            body: wire::body(head.action, body, head.length).await?,
        };
        Ok((command, grant.proof, ticket))
    }

    async fn handle(&self, action: Action, request: http::Request<Body>) -> Result<Bytes, Failure> {
        let start = Instant::now();
        let (parts, body) = request.into_parts();
        let head = wire::parse(action, &parts)?;
        let deadline = start + duration(head.timeout_ms.min(self.limits.request_ms));
        let (command, proof, ticket) = timeout_at(deadline, self.prepare(head, body, deadline))
            .await
            .map_err(|_| Failure::Expired)??;
        accepting(&self.connections, deadline)?;

        // Dropping the waiter never cancels work that could already have been
        // proposed. The worker owns the reservation through its actual return.
        let backend = self.backend.clone();
        let gate = self.connections.clone();
        let task = tokio::spawn(async move {
            // Time and drain state can change while this task awaits its first poll.
            accepting(&gate, deadline)?;
            let data = backend
                .dispatch(command, proof)
                .await
                .map_err(Failure::Backend)?;
            let limit = if action == Action::Query {
                QUERY_RESULT_BYTES
            } else {
                RESULT_BYTES
            };
            if data.is_empty() || data.len() > limit {
                return Err(Failure::Backend(Outcome::Unknown));
            }
            Ok(Bytes::from_owner(Retained {
                data,
                _ticket: ticket,
            }))
        });
        match timeout_at(deadline, task).await {
            Ok(Ok(value)) if Instant::now() < deadline => value,
            _ => Err(Failure::Backend(Outcome::Unknown)),
        }
    }
}

mod tests;
