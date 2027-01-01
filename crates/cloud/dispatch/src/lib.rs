//! One authenticated and budgeted request crosses from each HTTP stream to
//! one replica group. The synchronous owner retains the Work until completion.
mod queue;
mod tests;

use ahadb_catalog::{Access, Catalog, Credential, Permit, Reject, Work};
use ahadb_gateway::{Action, Backend, Command, Grant, Outcome, Target};
use ahadb_transaction::{
    Answer, Authority, Claim, Decision, EventWrite, Group, Id, Query, Reject as Reason, Request,
    Scope, Write,
};
pub use queue::{Inbox, Item};
use std::collections::BTreeMap;
use std::num::{NonZeroU8, NonZeroU16};
use std::sync::Arc;
use tokio::sync::{Notify, mpsc, oneshot};
use tokio::time::Instant;

type Reply = Result<Box<[u8]>, Outcome>;
type ProjectPolicy = dyn Fn(Authority, Id, Id, Access) -> bool + Send + Sync;

enum Payload {
    Plain(Claim),
    Event(EventWrite),
}

fn nibble(b: u8) -> Result<u8, Outcome> {
    match b {
        b'0'..=b'9' => Ok(b - b'0'),
        b'a'..=b'f' => Ok(b - b'a' + 10),
        _ => Err(Outcome::NotAdmitted),
    }
}

fn binary(hex: &[u8]) -> Result<Vec<u8>, Outcome> {
    let (pairs, odd) = hex.as_chunks::<2>();
    if !odd.is_empty() || pairs.len() > EventWrite::MAX_BYTES {
        return Err(Outcome::NotAdmitted);
    }
    pairs
        .iter()
        .map(|&[a, b]| Ok(nibble(a)? << 4 | nibble(b)?))
        .collect()
}

impl Payload {
    fn parse(request: Request, bytes: &[u8]) -> Result<Self, Outcome> {
        let (payload, digest) = if let Some(encoded) = bytes.strip_prefix(br#"{"event_claim":""#) {
            let hex = encoded.strip_suffix(br#""}"#).ok_or(Outcome::NotAdmitted)?;
            let event =
                EventWrite::parse(request.key, &binary(hex)?).map_err(|_| Outcome::NotAdmitted)?;
            let digest = event.request().fingerprint;
            (Self::Event(event), digest)
        } else {
            let claim = Claim::parse(bytes).map_err(|_| Outcome::NotAdmitted)?;
            (Self::Plain(claim), claim.fingerprint())
        };
        if request.fingerprint != digest {
            return Err(Outcome::IdentityMismatch);
        }
        Ok(payload)
    }

    fn claim(&self) -> Claim {
        match self {
            Self::Plain(claim) => *claim,
            Self::Event(event) => event.claim(),
        }
    }

    fn event(&self) -> Option<&EventWrite> {
        match self {
            Self::Plain(_) => None,
            Self::Event(e) => Some(e),
        }
    }
}

fn action(kind: Action) -> Access {
    match kind {
        Action::Transaction => Access::Write,
        Action::Lookup => Access::Lookup,
        Action::Cancel => Access::Cancel,
    }
}

fn before(error: Reject) -> Outcome {
    match error {
        Reject::Denied => Outcome::Denied,
        _ => Outcome::NotAdmitted,
    }
}

struct Port {
    scope: Scope,
    tasks: u16,
    writes: mpsc::Sender<Item>,
    control: mpsc::Sender<Item>,
    ready: Arc<Notify>,
}

/// Trusted, short, nonblocking credential verifier. It must verify issuer,
/// deployment, subject, grant epochs, revocation and expiry on every call.
pub struct Router<V> {
    verify: V,
    projects: Arc<ProjectPolicy>,
    catalog: Arc<Catalog>,
    ports: BTreeMap<Group, Port>,
}

impl<V: Fn(&str) -> Option<Credential> + Send + Sync + 'static> Router<V> {
    pub fn new(catalog: Arc<Catalog>, verify: V) -> Self {
        Self {
            verify,
            projects: Arc::new(|_, _, _, _| false),
            catalog,
            ports: BTreeMap::new(),
        }
    }

    /// Opt in using a trusted, fresh, nonblocking project authorization
    /// check. Arguments are authority, subject, project and required right.
    /// The decision must be bound to this exact policy and ACL generation.
    pub fn with_projects(
        mut self,
        allow: impl Fn(Authority, Id, Id, Access) -> bool + Send + Sync + 'static,
    ) -> Self {
        self.projects = Arc::new(allow);
        self
    }

    /// The trusted installer registers one database per group. Replacing the
    /// installation requires draining the router, not editing a live binding.
    pub fn register(
        &mut self,
        group: Group,
        scope: Scope,
        tasks: NonZeroU16,
        writes: NonZeroU16,
        control: NonZeroU16,
    ) -> Option<Inbox> {
        if tasks.get() > ahadb_owner::MAX_TASKS || self.ports.contains_key(&group) {
            return None;
        }
        let (writes, data) = mpsc::channel(usize::from(writes.get()));
        let (control, resolutions) = mpsc::channel(usize::from(control.get()));
        let ready = Arc::new(Notify::new());
        self.ports.insert(
            group,
            Port {
                scope,
                tasks: tasks.get(),
                writes,
                control,
                ready: ready.clone(),
            },
        );
        Some(Inbox::new(data, resolutions, ready))
    }
}

impl<V: Fn(&str) -> Option<Credential> + Send + Sync + 'static> Backend for Router<V> {
    type Proof = Permit;

    async fn authorize(
        &self,
        bearer: &str,
        target: Target,
        kind: Action,
        deadline: Instant,
    ) -> Option<Grant<Permit>> {
        let credential = (self.verify)(bearer)?;
        let scope = Scope {
            database: target.database,
            branch: target.branch,
            generation: target.generation,
            incarnation: target.incarnation,
            ..credential.scope
        };
        let proof = self
            .catalog
            .authorize(credential, scope, action(kind), deadline)
            .ok()?;
        Some(Grant {
            tenant: scope.tenant,
            deployment: scope.deployment,
            subject: credential.subject,
            proof,
        })
    }

    async fn dispatch(&self, command: Command, proof: Permit) -> Reply {
        let Command {
            action: kind,
            request,
            deadline,
            scope,
            body,
        } = command;
        let payload = if kind == Action::Transaction || !body.is_empty() {
            Some(Payload::parse(request, &body)?)
        } else {
            None
        };
        // A valid transaction is bounded by the canonical codec. Charge the
        // wire size, including hexadecimal expansion, to the tenant scheduler.
        let units = body.len().div_ceil(1024).max(1);
        let cost = NonZeroU8::new(u8::try_from(units).expect("bounded request size"))
            .expect("nonzero cost");
        drop(body);
        let work = proof
            .admit(scope, request, action(kind), cost)
            .await
            .map_err(before)?;
        self.route(work, payload, scope, deadline).await
    }
}

impl<V> Router<V> {
    async fn route(
        &self,
        work: Work,
        payload: Option<Payload>,
        scope: Scope,
        deadline: Instant,
    ) -> Reply {
        let route = work.current().map_err(before)?;
        let group = Group {
            group: route.group,
            group_incarnation: route.group_incarnation,
        };
        let port = self.ports.get(&group).ok_or(Outcome::NotAdmitted)?;
        if port.scope != route.scope
            || scope != route.scope
            || work.deadline() != deadline
            || payload
                .as_ref()
                .is_some_and(|p| p.claim().task > port.tasks)
        {
            return Err(Outcome::NotAdmitted);
        }
        let sender = if work.action() == Access::Write {
            &port.writes
        } else {
            &port.control
        };
        let (reply, receive) = oneshot::channel();
        let item = Item {
            route,
            work,
            payload,
            projects: self.projects.clone(),
            reply,
        };
        item.current().map_err(before)?;
        sender.try_send(item).map_err(|_| Outcome::NotAdmitted)?;
        port.ready.notify_one();
        receive.await.unwrap_or(Err(Outcome::Unknown))
    }
}
