//! Local installation facts and real gateway backend commands.
use super::*;
use ahadb_catalog::{
    Budget, Capacity, Catalog, Credential, Fact, Limits as BudgetLimits, Plan as Quota, Rights,
    Transition,
};
use ahadb_dispatch::{Inbox, Router};
use ahadb_gateway::{Action, Backend, Command as Request, Target};
use std::{
    num::{NonZeroU8, NonZeroU16, NonZeroU64},
    sync::Arc,
    time::Duration,
};
use tokio::time::Instant;

pub(super) type Service = Router<fn(&str) -> Option<Credential>>;

fn n(v: u16) -> NonZeroU16 {
    v.try_into().unwrap()
}

fn token(_: &str) -> Option<Credential> {
    Some(Credential {
        scope: authority(1).scope,
        subject: SUBJECT,
        policy_epoch: 1,
        acl_version: 1,
        request_epoch: NonZeroU64::MIN,
        expires_at: Instant::now() + Duration::from_secs(120),
    })
}

pub(super) fn installed(owner: u64) -> (Arc<Catalog>, Arc<Service>, Inbox) {
    let cap = Capacity {
        node: n(32),
        tenant: n(32),
        database: n(32),
    };
    let budget = Budget {
        running: cap,
        outstanding: cap,
    };
    let cat = Catalog::new(
        identity(1).deployment,
        0,
        BudgetLimits {
            tenants: n(1),
            write: budget,
            query: budget,
            resolution: budget,
        },
    )
    .unwrap();
    let mut a = authority(owner);
    a.acl_version = 0;
    let change = |transition| Fact::Changed {
        expected: a,
        transition,
    };
    let operation = id(11);
    for (index, fact) in [
        Fact::Tenant {
            tenant: id(2),
            policy: NonZeroU64::MIN,
            plan: Quota {
                weight: NonZeroU8::MIN,
                scopes: n(1),
                subjects_per_scope: n(1),
            },
        },
        Fact::Reserved {
            authority: a,
            operation,
        },
        change(Transition::CreatedInactive(operation)),
        change(Transition::Activated(operation)),
        change(Transition::Granted {
            subject: SUBJECT,
            window: NonZeroU64::MIN,
            rights: Rights {
                write: true,
                lookup: true,
                cancel: true,
                query: true,
            },
        }),
    ]
    .into_iter()
    .enumerate()
    {
        cat.observe(((index + 1) as u64).try_into().unwrap(), fact)
            .unwrap();
    }
    let mut router = Service::new(cat.clone(), token);
    let inbox = router
        .register(
            Group {
                group: a.group,
                group_incarnation: a.group_incarnation,
            },
            a.scope,
            n(16),
            n(16),
            n(16),
        )
        .unwrap();
    (cat, Arc::new(router), inbox)
}

pub(super) fn publish(cat: &Catalog, prior: &mut Authority, new: Authority) {
    if *prior == new {
        return;
    }
    assert_eq!(
        new,
        Authority {
            owner: new.owner,
            owner_epoch: prior.owner_epoch + 1,
            ..*prior
        }
    );
    assert_eq!(new.owner_epoch, 2);
    for (index, expected, transition) in [
        (6u64, *prior, Transition::Fenced(new.owner)),
        (7, new, Transition::Recovered),
    ] {
        cat.observe(
            index.try_into().unwrap(),
            Fact::Changed {
                expected,
                transition,
            },
        )
        .unwrap();
    }
    *prior = new;
}

async fn submit(router: &Service, ordinal: u32, lookup: bool) -> String {
    let action = if lookup {
        Action::Lookup
    } else {
        Action::Transaction
    };
    let scope = authority(1).scope;
    let target = Target {
        database: scope.database,
        branch: scope.branch,
        incarnation: scope.incarnation,
        generation: scope.generation,
    };
    let deadline = Instant::now() + Duration::from_secs(30);
    let permit = router
        .authorize("fixture", target, action, deadline)
        .await
        .unwrap()
        .proof;
    let write = operation(ordinal);
    let request = Request {
        scope,
        action,
        request: write.request,
        deadline,
        body: if lookup {
            Box::new([])
        } else {
            write.claim.bytes().into()
        },
    };
    let reply = router
        .dispatch(request, permit)
        .await
        .unwrap_or_else(|err| panic!("operation {ordinal} lookup={lookup} returned {err:?}"));
    let wire = String::from_utf8(reply.into_vec()).unwrap();
    let value: serde_json::Value = serde_json::from_str(&wire).unwrap();
    let result = value["result"].as_str().unwrap();
    assert_eq!(result.len(), 30);
    assert_eq!(
        &result[..14],
        format!("01{:04x}{:08x}", write.claim.task, write.claim.expected + 1)
    );
    wire
}

pub(super) async fn issue(
    service: &Arc<Service>,
    first: u32,
    width: u32,
    lookup: bool,
) -> Vec<String> {
    let mut inflight = Vec::new();
    for i in first..first + width {
        let router = service.clone();
        inflight.push(tokio::spawn(
            async move { submit(&router, i, lookup).await },
        ));
    }
    let mut replies = Vec::new();
    for call in inflight {
        replies.push(call.await.unwrap());
    }
    replies
}
