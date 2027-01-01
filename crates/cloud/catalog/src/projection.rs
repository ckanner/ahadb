//! Deterministic projection of a verified, contiguous administrative feed.
//! Facts are receipts already validated by the caller, never user commands.
use std::collections::{BTreeMap, BTreeSet};
use std::num::{NonZeroU8, NonZeroU16, NonZeroU64};

use ahadb_decision::{Authority, Digest, Id, Scope};

use crate::{Access, Credential, Reject};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Plan {
    pub weight: NonZeroU8,
    /// Retired identities still count. Never silently reuse one for capacity.
    pub scopes: NonZeroU16,
    pub subjects_per_scope: NonZeroU16,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Rights {
    pub write: bool,
    pub query: bool,
    pub lookup: bool,
    pub cancel: bool,
}

impl Rights {
    fn allows(self, access: Access) -> bool {
        match access {
            Access::Write => self.write,
            Access::Query => self.query,
            Access::Lookup => self.lookup,
            Access::Cancel => self.cancel,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Group {
    pub id: Id,
    pub incarnation: Id,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Movement {
    /// Strictly increasing for this scope, including abandoned moves.
    pub serial: Id,
    pub destination: Group,
    pub owner: Id,
    pub placement_epoch: u64,
    pub owner_epoch: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Transfer {
    pub movement: Movement,
    pub cut: u64,
    pub root: Digest,
    /// Exact, externally verified dependency manifest including the frozen
    /// source, grants, idempotency windows, events and retention obligations.
    pub manifest: Digest,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Transition {
    CreatedInactive(Id),
    Activated(Id),
    Granted {
        subject: Id,
        window: NonZeroU64,
        rights: Rights,
    },
    Revoked(Id),
    Fenced(Id),
    Recovered,
    Prepared(Movement),
    Abandoned(Movement),
    Frozen(Transfer),
    Imported(Transfer),
    TargetActivated(Transfer),
    Published(Transfer),
    Retired,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fact {
    Tenant {
        tenant: Id,
        policy: NonZeroU64,
        plan: Plan,
    },
    Reserved {
        authority: Authority,
        operation: Id,
    },
    Changed {
        expected: Authority,
        transition: Transition,
    },
    Disabling {
        tenant: Id,
        policy: NonZeroU64,
    },
    PolicyApplied {
        tenant: Id,
        policy: NonZeroU64,
        group: Group,
    },
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Phase {
    Reserved,
    Inactive,
    Active,
    Fenced,
    Preparing(Movement),
    Frozen(Transfer),
    Imported(Transfer),
    Publishing { source: Group, transfer: Transfer },
    Retired,
}

struct Row {
    authority: Authority,
    creation: Id,
    phase: Phase,
    last_move: Option<Id>,
    members: BTreeMap<Id, Option<(NonZeroU64, Rights)>>,
}

fn next(epoch: u64) -> Result<u64, Reject> {
    epoch.checked_add(1).ok_or(Reject::Invalid)
}

impl Row {
    fn group(&self) -> Group {
        Group {
            id: self.authority.group,
            incarnation: self.authority.group_incarnation,
        }
    }

    fn groups(&self, target: &mut BTreeSet<Group>) {
        target.insert(self.group());
        let other = match self.phase {
            Phase::Preparing(plan) => plan.destination,
            Phase::Frozen(transfer) | Phase::Imported(transfer) => transfer.movement.destination,
            Phase::Publishing { source, .. } => source,
            _ => return,
        };
        target.insert(other);
    }

    fn change(&mut self, transition: Transition, limit: NonZeroU16) -> Result<(), Reject> {
        use Transition::*;
        let prev = self.authority;
        match (self.phase, transition) {
            (Phase::Reserved, CreatedInactive(op)) if op == self.creation => {
                self.phase = Phase::Inactive
            }
            (Phase::Inactive, Activated(op)) if op == self.creation => self.phase = Phase::Active,
            (
                Phase::Active,
                Granted {
                    subject,
                    window,
                    rights,
                },
            ) => {
                if self.members.contains_key(&subject)
                    || self.members.len() >= usize::from(limit.get())
                {
                    return Err(Reject::Invalid);
                }
                self.authority.acl_version = next(prev.acl_version)?;
                self.members.insert(subject, Some((window, rights)));
            }
            (Phase::Retired, _) => return Err(Reject::Stale),
            (_, Revoked(subject)) => {
                let entry = self
                    .members
                    .get_mut(&subject)
                    .filter(|x| x.is_some())
                    .ok_or(Reject::Stale)?;
                self.authority.acl_version = next(prev.acl_version)?;
                *entry = None;
                // Import at an older ACL is insufficient even after the copy.
                if let Phase::Imported(transfer) = self.phase {
                    self.phase = Phase::Frozen(transfer);
                }
            }
            (Phase::Active, Fenced(owner)) if owner != prev.owner => {
                self.authority.owner_epoch = next(prev.owner_epoch)?;
                self.authority.owner = owner;
                self.phase = Phase::Fenced;
            }
            (Phase::Fenced, Recovered) => self.phase = Phase::Active,
            (Phase::Active, Prepared(plan)) => {
                if self.last_move.is_some_and(|id| plan.serial <= id)
                    || plan.destination.id == prev.group
                    || plan.placement_epoch != next(prev.placement_epoch)?
                    || plan.owner_epoch != next(prev.owner_epoch)?
                {
                    return Err(Reject::Invalid);
                }
                self.last_move = Some(plan.serial);
                self.phase = Phase::Preparing(plan);
            }
            (Phase::Preparing(plan), Abandoned(actual)) if plan == actual => {
                self.phase = Phase::Active
            }
            (Phase::Preparing(plan), Frozen(transfer)) if plan == transfer.movement => {
                self.phase = Phase::Frozen(transfer)
            }
            (Phase::Frozen(source), Imported(transfer)) if source == transfer => {
                self.phase = Phase::Imported(transfer)
            }
            (Phase::Imported(source), TargetActivated(transfer)) if source == transfer => {
                let plan = transfer.movement;
                self.phase = Phase::Publishing {
                    source: self.group(),
                    transfer,
                };
                self.authority = Authority {
                    group: plan.destination.id,
                    group_incarnation: plan.destination.incarnation,
                    placement_epoch: plan.placement_epoch,
                    owner: plan.owner,
                    owner_epoch: plan.owner_epoch,
                    ..prev
                };
            }
            // Route publication must name the new owner, group incarnation and
            // current ACL. Between activation and publication neither route opens.
            (Phase::Publishing { transfer, .. }, Published(actual)) if transfer == actual => {
                self.phase = Phase::Active;
            }
            (Phase::Active, Retired) => self.phase = Phase::Retired,
            _ => return Err(Reject::Invalid),
        }
        Ok(())
    }
}

struct Tenant {
    plan: Plan,
    policy: NonZeroU64,
    disabling: Option<BTreeSet<Group>>,
    rows: BTreeMap<(Id, Id), Row>,
}

impl Tenant {
    fn reserve(&mut self, authority: Authority, operation: Id) -> Result<(), Reject> {
        let key = (authority.scope.database, authority.scope.branch);
        if self.rows.contains_key(&key)
            || self.rows.len() >= usize::from(self.plan.scopes.get())
            || self.rows.values().any(|row| row.creation == operation)
            || authority.policy_epoch != self.policy.get()
            || authority.placement_epoch == 0
            || authority.owner_epoch == 0
        {
            return Err(Reject::Invalid);
        }
        self.rows.insert(
            key,
            Row {
                authority,
                creation: operation,
                phase: Phase::Reserved,
                last_move: None,
                members: BTreeMap::new(),
            },
        );
        Ok(())
    }
}

pub(crate) struct View {
    local: Option<Id>,
    deployment: Id,
    revision: u64,
    required: u64,
    previous: Option<Fact>,
    invalidated: bool,
    capacity: NonZeroU16,
    tenants: BTreeMap<Id, Tenant>,
}

impl View {
    pub(crate) fn new(deployment: Id, required: u64, capacity: NonZeroU16) -> Self {
        Self {
            deployment,
            revision: 0,
            local: None,
            required,
            previous: None,
            invalidated: false,
            capacity,
            tenants: BTreeMap::new(),
        }
    }

    pub(crate) fn require(&mut self, minimum: u64) {
        self.required = self.required.max(minimum);
    }

    pub(crate) fn invalidate(&mut self) {
        self.invalidated = true;
    }

    pub(crate) fn observe(&mut self, index: NonZeroU64, fact: Fact) -> Result<(), Reject> {
        if self.local.is_some() {
            return Err(Reject::History);
        }
        let index = index.get();
        self.require(index);
        if self.invalidated {
            return Err(Reject::History);
        }
        if index == self.revision {
            if self.previous == Some(fact) {
                return Ok(());
            }
            self.invalidate();
            return Err(Reject::History);
        }
        if self.revision.checked_add(1) != Some(index) {
            return Err(Reject::History);
        }
        self.apply(fact)?;
        self.revision = index;
        self.previous = Some(fact);
        Ok(())
    }

    fn active_tenant(&mut self, scope: Scope) -> Result<&mut Tenant, Reject> {
        if scope.deployment != self.deployment {
            return Err(Reject::Stale);
        }
        self.tenants
            .get_mut(&scope.tenant)
            .filter(|t| t.disabling.is_none())
            .ok_or(Reject::Denied)
    }

    fn apply(&mut self, fact: Fact) -> Result<(), Reject> {
        match fact {
            Fact::Tenant {
                tenant,
                policy,
                plan,
            } => {
                if self.tenants.contains_key(&tenant) {
                    return Err(Reject::Invalid);
                }
                if self.tenants.len() >= usize::from(self.capacity.get()) {
                    return Err(Reject::Full);
                }
                self.tenants.insert(
                    tenant,
                    Tenant {
                        plan,
                        policy,
                        disabling: None,
                        rows: BTreeMap::new(),
                    },
                );
            }
            Fact::Reserved {
                authority,
                operation,
            } => {
                self.active_tenant(authority.scope)?
                    .reserve(authority, operation)?;
            }
            Fact::Changed {
                expected,
                transition,
            } => {
                let tenant = self.active_tenant(expected.scope)?;
                let row = tenant
                    .rows
                    .get_mut(&(expected.scope.database, expected.scope.branch))
                    .filter(|row| row.authority == expected)
                    .ok_or(Reject::Stale)?;
                row.change(transition, tenant.plan.subjects_per_scope)?;
            }
            Fact::Disabling { tenant, policy } => {
                let tenant = self.tenants.get_mut(&tenant).ok_or(Reject::Stale)?;
                if tenant.disabling.is_some() || policy.get() != next(tenant.policy.get())? {
                    return Err(Reject::Stale);
                }
                let mut pending = BTreeSet::new();
                for row in tenant.rows.values() {
                    row.groups(&mut pending);
                }
                tenant.policy = policy;
                tenant.disabling = Some(pending);
            }
            Fact::PolicyApplied {
                tenant,
                policy,
                group,
            } => {
                let pending = self
                    .tenants
                    .get_mut(&tenant)
                    .filter(|t| t.policy == policy)
                    .and_then(|t| t.disabling.as_mut())
                    .ok_or(Reject::Stale)?;
                if !pending.remove(&group) {
                    return Err(Reject::Stale);
                }
            }
        }
        Ok(())
    }

    fn ready(&self) -> Result<(), Reject> {
        if self.invalidated || self.revision < self.required {
            return Err(Reject::History);
        }
        Ok(())
    }

    pub(crate) fn pending(&self, tenant: Id) -> Result<Option<usize>, Reject> {
        self.ready()?;
        let t = self.tenants.get(&tenant).ok_or(Reject::Denied)?;
        Ok(t.disabling.as_ref().map(BTreeSet::len))
    }

    pub(crate) fn resolve(
        &self,
        c: Credential,
        access: Access,
    ) -> Result<(Authority, NonZeroU8), Reject> {
        self.ready()?;
        let scope = c.scope;
        let tenant = self
            .tenants
            .get(&scope.tenant)
            .filter(|t| t.disabling.is_none())
            .ok_or(Reject::Denied)?;
        let row = tenant
            .rows
            .get(&(scope.database, scope.branch))
            .filter(|r| r.phase == Phase::Active && r.authority.scope == scope)
            .ok_or(Reject::Stale)?;
        let (epoch, rights) = row
            .members
            .get(&c.subject)
            .copied()
            .flatten()
            .ok_or(Reject::Denied)?;
        if row.authority.policy_epoch != c.policy_epoch
            || row.authority.acl_version != c.acl_version
            || epoch != c.request_epoch
            || !rights.allows(access)
        {
            return Err(Reject::Denied);
        }
        Ok((row.authority, tenant.plan.weight))
    }
}

/// A trusted fixed installation, including the rights of every live subject.
/// The installer must authenticate this structure and the SQL installation
/// together. Feed-based catalogs and fixed installations are disjoint.
#[derive(Clone, Copy)]
pub struct Mount<'a> {
    pub authority: Authority,
    pub creation: Id,
    pub plan: Plan,
    pub subjects: &'a BTreeMap<Id, (NonZeroU64, Rights)>,
}

impl View {
    pub(crate) fn install(&mut self, local: Id, mounts: &[Mount<'_>]) -> Result<(), Reject> {
        if !matches!(local.get(), 1..=3) || mounts.is_empty() {
            return Err(Reject::Invalid);
        }
        let mut groups = BTreeSet::new();
        for &Mount {
            authority,
            creation,
            plan,
            subjects,
        } in mounts
        {
            let group = Group {
                id: authority.group,
                incarnation: authority.group_incarnation,
            };
            if !groups.insert(group)
                || !matches!(authority.owner.get(), 1..=3)
                || subjects.is_empty()
                || subjects.len() > usize::from(plan.subjects_per_scope.get())
                || authority.acl_version != subjects.len() as u64
            {
                return Err(Reject::Invalid);
            }
            let tenant = authority.scope.tenant;
            let policy = NonZeroU64::new(authority.policy_epoch).ok_or(Reject::Invalid)?;
            match self.tenants.get(&tenant) {
                Some(t) if t.plan != plan => return Err(Reject::Invalid),
                Some(_) => {}
                None => self.apply(Fact::Tenant {
                    tenant,
                    policy,
                    plan,
                })?,
            }
            let t = self.active_tenant(authority.scope)?;
            t.reserve(authority, creation)?;
            let key = (authority.scope.database, authority.scope.branch);
            let row = t.rows.get_mut(&key).expect("just reserved");
            row.members = subjects
                .iter()
                .map(|(&id, &grant)| (id, Some(grant)))
                .collect();
            // No admission before the first approved view from the local replica.
            row.phase = Phase::Inactive;
        }
        self.local = Some(local);
        Ok(())
    }

    pub(crate) fn confirm(&mut self, approved: Authority) -> Result<(), Reject> {
        self.ready()?;
        if self.local != Some(approved.owner) {
            return Err(Reject::Denied);
        }
        let scope = approved.scope;
        let tenant = self.active_tenant(scope)?;
        let row = tenant
            .rows
            .get_mut(&(scope.database, scope.branch))
            .ok_or(Reject::Stale)?;
        let previous = row.authority;
        validate_handoff(previous, approved)?;
        row.authority = approved;
        row.phase = Phase::Active;
        Ok(())
    }
}

/// Check the immutable installation and legal owner-epoch relation only.
/// This does not prove quorum, leadership, freshness, or access. Callers
/// still require an active view, fresh credentials and the read/write fence.
pub fn validate_handoff(previous: Authority, approved: Authority) -> Result<(), Reject> {
    // The replica may have been offline during several successful handoffs.
    // An activated owner cannot change without advancing the epoch, nor
    // return to the same node after just one fence.
    let advance = approved
        .owner_epoch
        .checked_sub(previous.owner_epoch)
        .ok_or(Reject::Stale)?;
    if (advance == 0 && approved.owner != previous.owner)
        || (advance == 1 && approved.owner == previous.owner)
        || (Authority {
            owner: approved.owner,
            owner_epoch: approved.owner_epoch,
            ..previous
        }) != approved
    {
        return Err(Reject::Stale);
    }
    Ok(())
}
