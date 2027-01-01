//! One authenticated and budgeted request crosses from each HTTP stream to
//! one replica group. The synchronous owner retains the Work until completion.
mod queue;
mod tests;

use ahadb_catalog::{Access, Catalog, Credential, Permit, Reject, Work};
use ahadb_gateway::{Action, Backend, Command, Grant, Outcome, Target};
use ahadb_transaction::{Answer, Authority, Claim, Group, Query, Reject as Reason, Scope, Write};
pub use queue::{Inbox, Item};
use std::collections::BTreeMap;
use std::num::{NonZeroU8, NonZeroU16};
use std::sync::Arc;
use tokio::sync::{Notify, mpsc, oneshot};
use tokio::time::Instant;

type Reply = Result<Box<[u8]>, Outcome>;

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
    catalog: Arc<Catalog>,
    ports: BTreeMap<Group, Port>,
}

impl<V: Fn(&str) -> Option<Credential> + Send + Sync + 'static> Router<V> {
    pub fn new(catalog: Arc<Catalog>, verify: V) -> Self {
        Self {
            verify,
            catalog,
            ports: BTreeMap::new(),
        }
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
        let claim = match kind {
            Action::Transaction => {
                let claim = Claim::parse(&body).map_err(|_| Outcome::NotAdmitted)?;
                if claim.fingerprint() != request.fingerprint {
                    return Err(Outcome::IdentityMismatch);
                }
                Some(claim)
            }
            _ if body.is_empty() => None,
            _ => return Err(Outcome::NotAdmitted),
        };
        let work = proof
            .admit(scope, request, action(kind), NonZeroU8::MIN)
            .await
            .map_err(before)?;
        self.route(work, claim, scope, deadline).await
    }
}

impl<V> Router<V> {
    async fn route(
        &self,
        work: Work,
        claim: Option<Claim>,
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
            || claim.is_some_and(|c| c.task > port.tasks)
        {
            return Err(Outcome::NotAdmitted);
        }
        let sender = if claim.is_some() {
            &port.writes
        } else {
            &port.control
        };
        let (reply, receive) = oneshot::channel();
        sender
            .try_send(Item {
                route,
                work,
                claim,
                reply,
            })
            .map_err(|_| Outcome::NotAdmitted)?;
        port.ready.notify_one();
        receive.await.unwrap_or(Err(Outcome::Unknown))
    }
}
