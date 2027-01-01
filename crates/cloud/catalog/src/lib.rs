//! In-process projection of authenticated directory facts and bounded admission.
//! It can reject stale work. Only the data group may authorize a durable decision.
mod pool;
mod projection;

use std::num::{NonZeroU8, NonZeroU16, NonZeroU64};
use std::sync::{Arc, RwLock};

use ahadb_decision::{Authority, Id, Request, Scope};
use tokio::time::{Instant, timeout_at};

pub use pool::{Budget, Capacity, Usage};
use pool::{Pool, Ticket};
use projection::View;
pub use projection::{
    Fact, Group, Mount, Movement, Plan, Rights, Transfer, Transition, validate_handoff,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Access {
    Write,
    Query,
    Lookup,
    Cancel,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reject {
    History,
    Stale,
    Denied,
    Invalid,
    Full,
    Expired,
}

/// Supplied by a trusted verifier after issuer, token, time and revocation
/// checks. Never construct from unsigned wire fields or cached connection state.
#[derive(Clone, Copy)]
pub struct Credential {
    pub scope: Scope,
    pub subject: Id,
    pub policy_epoch: u64,
    pub acl_version: u64,
    pub request_epoch: NonZeroU64,
    pub expires_at: Instant,
}

pub struct Limits {
    /// Includes disabled tenants retained to prevent identity reuse.
    pub tenants: NonZeroU16,
    pub write: Budget,
    pub query: Budget,
    pub resolution: Budget,
}

pub struct Catalog {
    view: RwLock<View>,
    write: Arc<Pool>,
    query: Arc<Pool>,
    resolution: Arc<Pool>,
}

impl Catalog {
    /// Rebuild from the beginning. Serving is blocked through the externally
    /// supplied high water mark, including a gap observed during replay.
    pub fn new(deployment: Id, required: u64, limits: Limits) -> Result<Arc<Self>, Reject> {
        Ok(Arc::new(Self {
            view: RwLock::new(View::new(deployment, required, limits.tenants)),
            write: Pool::new(limits.write)?,
            query: Pool::new(limits.query)?,
            resolution: Pool::new(limits.resolution)?,
        }))
    }

    /// Static membership only. A failed installation cannot expose a partial
    /// view. Subject rights and windows stay fixed for this installation.
    pub fn fixed(
        deployment: Id,
        local: Id,
        limits: Limits,
        mounts: &[Mount<'_>],
    ) -> Result<Arc<Self>, Reject> {
        let catalog = Self::new(deployment, 0, limits)?;
        catalog
            .view
            .write()
            .expect("catalog view")
            .install(local, mounts)?;
        Ok(catalog)
    }

    /// For the trusted local owner's callback only, after a verified active
    /// quorum view. A redirect, credential, follower or timer is insufficient.
    /// This is not a read barrier and may never authorize a response on its own.
    pub fn confirm_local(&self, approved: Authority) -> Result<(), Reject> {
        self.view.write().expect("catalog view").confirm(approved)
    }

    /// Install a monotone lower bound before consuming a new batch of receipts.
    pub fn require(&self, minimum: u64) {
        self.view.write().expect("catalog view").require(minimum);
    }

    /// Permanently close this view, including existing work, when decommissioning
    /// it or losing the proof of its freshness. Rebuild a new view to recover.
    pub fn invalidate(&self) {
        self.view.write().expect("catalog view").invalidate();
    }

    /// Only for the trusted replay driver. The projection cannot establish
    /// consensus, authenticate a fact, or turn a routing hint into write access.
    pub fn observe(&self, index: NonZeroU64, fact: Fact) -> Result<(), Reject> {
        self.view
            .write()
            .expect("catalog view")
            .observe(index, fact)
    }

    /// None means enabled. Some(0) means all required group receipts have
    /// been projected. This counter is not itself a global revocation receipt.
    pub fn pending_barriers(&self, tenant: Id) -> Result<Option<usize>, Reject> {
        self.view.read().expect("catalog view").pending(tenant)
    }

    fn pool(&self, action: Access) -> &Arc<Pool> {
        match action {
            Access::Write => &self.write,
            Access::Query => &self.query,
            Access::Lookup | Access::Cancel => &self.resolution,
        }
    }

    pub fn usage(&self, action: Access) -> Usage {
        self.pool(action).usage()
    }

    /// Suitable as the proof inside a gateway grant. The requested scope is
    /// independent of the subject's authenticated scope and must match exactly.
    pub fn authorize(
        self: &Arc<Self>,
        credential: Credential,
        requested: Scope,
        action: Access,
        deadline: Instant,
    ) -> Result<Permit, Reject> {
        if credential.scope != requested || deadline >= credential.expires_at {
            return Err(Reject::Denied);
        }
        let (route, weight) = self
            .view
            .read()
            .expect("catalog view")
            .resolve(credential, action)?;
        if Instant::now() >= deadline {
            return Err(Reject::Expired);
        }
        Ok(Permit {
            catalog: self.clone(),
            credential,
            action,
            deadline,
            route,
            weight,
        })
    }
}

/// One non-cloneable preauthorization. It does not hold an execution slot.
pub struct Permit {
    catalog: Arc<Catalog>,
    credential: Credential,
    action: Access,
    deadline: Instant,
    route: Authority,
    weight: NonZeroU8,
}

impl Permit {
    fn current(&self) -> Result<Authority, Reject> {
        self.current_for(self.action)
    }

    fn current_for(&self, extra: Access) -> Result<Authority, Reject> {
        let view = self.catalog.view.read().expect("catalog view");
        let (current, _) = view.resolve(self.credential, self.action)?;
        if extra != self.action {
            view.resolve(self.credential, extra)?;
        }
        if Instant::now() >= self.deadline {
            return Err(Reject::Expired);
        }
        if current != self.route {
            return Err(Reject::Stale);
        }
        Ok(current)
    }

    /// Acquire after decoding and cost classification. Dropping this future
    /// cancels only the local wait. No database proposal or cancel is generated.
    pub async fn admit(
        self,
        scope: Scope,
        request: Request,
        action: Access,
        cost: NonZeroU8,
    ) -> Result<Work, Reject> {
        if action != self.action
            || scope != self.credential.scope
            || request.key.subject != self.credential.subject
            || request.key.epoch != self.credential.request_epoch.get()
        {
            return Err(Reject::Denied);
        }
        self.current()?;
        let ticket =
            self.catalog
                .pool(action)
                .enqueue(scope.tenant, scope.database, self.weight, cost)?;
        timeout_at(self.deadline, ticket.wake.notified())
            .await
            .map_err(|_| Reject::Expired)?;
        self.current()?;
        Ok(Work {
            permit: self,
            request,
            _ticket: ticket,
        })
    }
}

/// Hold through actual execution and output checks, even if the client leaves.
/// The execution layer must independently fence against its own committed view.
pub struct Work {
    permit: Permit,
    request: Request,
    _ticket: Ticket,
}

impl Work {
    /// Revalidate before proposal and again before disclosure. A failure after
    /// dispatch is not evidence that the operation failed to commit.
    pub fn current(&self) -> Result<Authority, Reject> {
        self.permit.current()
    }

    /// Check both the admitted right and an additional disclosure right
    /// against the same live view. Does not acquire or transfer a new slot.
    pub fn current_for(&self, extra: Access) -> Result<Authority, Reject> {
        self.permit.current_for(extra)
    }

    pub fn request(&self) -> Request {
        self.request
    }

    pub fn action(&self) -> Access {
        self.permit.action
    }

    pub fn deadline(&self) -> Instant {
        self.permit.deadline
    }
}

mod tests;
