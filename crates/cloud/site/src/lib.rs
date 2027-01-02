//! One fixed deployment with a single storage thread, bounded client TLS
//! admissions and separate authenticated control and replication streams.
//! A trusted installer provisions the same definitions on all three voters.

mod serving;
mod tests;

use ahadb_catalog::{Catalog, Credential, Mount, Plan, Rights};
use ahadb_dispatch::Router;
use ahadb_gateway::Gateway;
use ahadb_host::Host;
use ahadb_peer::{Binding, Network, Remote};
use ahadb_replica::{Attestor, Installation, Ownership, Replica, Workspace};
use ahadb_transaction::{Authority, Baseline, Digest, Id, Identity, Limits, Open, Seed};
use sha2::{Digest as _, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    num::{NonZeroU8, NonZeroU16, NonZeroU64},
    path::{Path, PathBuf},
    sync::Arc,
};
use tokio::{net::TcpListener, sync::oneshot};

pub use ahadb_host::Activity;
pub use ahadb_replica::{Boundary, Coordinator};

/// Only the trusted, process-local migration supervisor may receive these handles.
pub type Controls = BTreeMap<ahadb_transaction::Group, Coordinator>;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("invalid or inconsistent installation")]
    Configuration,
    #[error("client listener stopped")]
    Listener,
    #[error("catalog rejected the installation: {0:?}")]
    Directory(ahadb_catalog::Reject),
    #[error(transparent)]
    Database(#[from] ahadb_transaction::Error),
    #[error(transparent)]
    Network(#[from] ahadb_peer::Error),
    #[error(transparent)]
    Storage(#[from] ahadb_host::Error),
}

pub type Result<T> = std::result::Result<T, Error>;

/// Verification runs for every request and must check expiration, revocation,
/// scope and subject against the same trusted deployment. It may not block.
pub type Verify = Box<dyn Fn(&str) -> Option<Credential> + Send + Sync>;

#[derive(Clone)]
pub struct Definition {
    pub authority: Authority,
    pub creation: Id,
    pub projects: BTreeSet<(Id, Id)>,
    /// Non-vector writes require a separately provisioned installation.
    pub content: bool,
    pub plan: Plan,
    pub subjects: BTreeMap<Id, (NonZeroU64, Rights)>,
    pub ownership: Ownership,
    pub limits: Limits,
    pub baseline: Baseline,
}

impl Definition {
    fn mount(&self) -> Mount<'_> {
        Mount {
            authority: self.authority,
            creation: self.creation,
            plan: self.plan,
            subjects: &self.subjects,
        }
    }

    /// The digest extends the transaction seed with every immutable grant and
    /// the owner policy. Physical volume, boot and network addresses stay local.
    fn seed(&self) -> Result<Seed> {
        let version = match (self.content, self.projects.is_empty()) {
            (false, true) => b"ahadb/installation/1\0",
            (false, false) => b"ahadb/installation/2\0",
            (true, false) => b"ahadb/installation/3\0",
            (true, true) => return Err(Error::Configuration),
        };
        let mut hash = Sha256::new()
            .chain_update(version)
            .chain_update(self.creation.get().to_be_bytes())
            .chain_update([
                u8::from(self.ownership == Ownership::Election),
                self.plan.weight.get(),
            ])
            .chain_update(self.plan.scopes.get().to_be_bytes())
            .chain_update(self.plan.subjects_per_scope.get().to_be_bytes());
        if !self.projects.is_empty() {
            hash.update((self.subjects.len() as u64).to_be_bytes());
            hash.update((self.projects.len() as u64).to_be_bytes());
        }
        let mut windows = BTreeMap::new();
        for (&id, &(epoch, rights)) in &self.subjects {
            windows.insert(id, epoch.get());
            hash.update(id.get().to_be_bytes());
            hash.update([
                rights.write as u8,
                rights.query as u8,
                rights.lookup as u8,
                rights.cancel as u8,
            ]);
        }
        if !self.projects.is_empty() {
            if self.projects.len() > MAX_PROJECTS {
                return Err(Error::Configuration);
            }
            for (subject, project) in &self.projects {
                if !self.subjects.contains_key(subject) {
                    return Err(Error::Configuration);
                }
                hash.update(subject.get().to_be_bytes());
                hash.update(project.get().to_be_bytes());
            }
        }
        let seed =
            Seed::from_baseline(self.authority, windows, self.limits, self.baseline.clone())?;
        Ok(seed.with_policy(hash.finalize().into()))
    }

    /// Used by the installer. An opener must independently obtain the
    /// approved digest; computing it from the input alone is not verification.
    pub fn digest(&self) -> Result<Digest> {
        self.seed().map(|s| s.digest())
    }
}

// Empty logs cannot prove which protocol initialized them. Reserve the
// group directory exclusively, even before the first proposal. A legacy
// reader rejects a nested directory and a controlled opener requires it.
fn controlled_path(group: &Path, open: Open) -> Result<PathBuf> {
    if !group.is_absolute() || group.file_name().is_none() {
        return Err(Error::Configuration);
    }
    if matches!(open, Open::Create) {
        std::fs::create_dir(group)
            .and_then(|()| std::fs::File::open(group.parent().unwrap()))
            .and_then(|parent| parent.sync_all())
            .map_err(|_| Error::Configuration)?;
    } else if !group.symlink_metadata().is_ok_and(|m| m.is_dir()) {
        return Err(Error::Configuration);
    }
    Ok(group.join("controlled-1"))
}

pub struct Database {
    pub definition: Definition,
    pub expected: Digest,
    pub path: PathBuf,
    pub open: Open,
    pub width: NonZeroU8,
}

/// Maximum number of explicit (subject, project) grants per database.
pub const MAX_PROJECTS: usize = 4096;

type Projects = BTreeMap<(Id, Id), (Authority, BTreeSet<(Id, Id)>)>;

fn project_check(policy: Projects) -> impl Fn(Authority, Id, Id, ahadb_catalog::Access) -> bool {
    // Catalog checks the operation-specific right independently. Static
    // project grants follow a fenced handoff, never a change in policy.
    move |authority, subject, project, _| {
        policy
            .get(&(authority.group, authority.group_incarnation))
            .is_some_and(|(route, grants)| {
                ahadb_catalog::validate_handoff(*route, authority).is_ok()
                    && grants.contains(&(subject, project))
            })
    }
}

pub struct Settings {
    pub cursor_key: Option<zeroize::Zeroizing<Digest>>,
    pub identity: Identity,
    pub boot: Id,
    pub tick_ms: NonZeroU16,
    pub limits: ahadb_catalog::Limits,
}

pub struct Connections {
    pub listener: TcpListener,
    pub tls: rustls::ServerConfig,
    pub limits: ahadb_gateway::Limits,
    pub peers: [Remote; 2],
    /// None only for the original fixed-pair epoch profile.
    pub roster: Option<ahadb_peer::Roster>,
}

pub struct Site {
    identity: Identity,
    attestation: Option<Digest>,
    catalog: Arc<Catalog>,
    bindings: Vec<Binding>,
    host: Host,
    router: Arc<Router<Verify>>,
}

pub enum Rotation<'a> {
    Local(&'a Path, [Identity; 3]),
    Attested(&'a Path, Attestor),
}

impl Rotation<'_> {
    fn workspace(&self, a: Authority) -> Workspace {
        let dir = format!("{}-{}", a.group, a.group_incarnation);
        match self {
            Self::Local(parent, roster) => Workspace::local(parent.join(dir), *roster),
            Self::Attested(parent, signer) => Workspace::attested(parent.join(dir), signer.clone()),
        }
    }
}

impl Site {
    /// Validate all logical bindings before opening the first physical
    /// replica. Creation can still fail after a prior directory is durable.
    /// Do not turn such a failure into an automatic re-create.
    pub fn open(settings: Settings, databases: Vec<Database>, verify: Verify) -> Result<Self> {
        Self::install(settings, databases, verify, None, None)
    }

    /// Each database requires a separate monotonic witness. The installer
    /// supplies a private parent independent of all database volumes, and
    /// exactly the same approved membership used by Network::start_rolling.
    pub fn open_rotating(
        settings: Settings,
        databases: Vec<Database>,
        verify: Verify,
        progress: &std::path::Path,
        members: [Identity; 3],
    ) -> Result<Self> {
        Self::install(
            settings,
            databases,
            verify,
            Some(Rotation::Local(progress, members)),
            None,
        )
    }

    /// The trusted installer unlocks one node key bound to the approved
    /// bundle and all three voters. Every mounted group and every physical
    /// peer stream must use this exact binding, including on restart.
    pub fn open_attested(
        settings: Settings,
        databases: Vec<Database>,
        verify: Verify,
        progress: &Path,
        signer: Attestor,
    ) -> Result<Self> {
        Self::install(
            settings,
            databases,
            verify,
            Some(Rotation::Attested(progress, signer)),
            None,
        )
    }

    /// The operator has explicitly selected the irreversible freeze protocol
    /// at initial installation. It may never share a voter with the old seed.
    pub fn open_controlled(
        settings: Settings,
        databases: Vec<Database>,
        verify: Verify,
        rotation: Option<Rotation<'_>>,
    ) -> Result<(Self, Controls)> {
        let mut controls = Controls::new();
        let site = Self::install(settings, databases, verify, rotation, Some(&mut controls))?;
        Ok((site, controls))
    }

    fn install(
        settings: Settings,
        databases: Vec<Database>,
        verify: Verify,
        rotation: Option<Rotation<'_>>,
        mut controls: Option<&mut Controls>,
    ) -> Result<Self> {
        if !(1..=ahadb_consensus::GROUP_LIMIT).contains(&databases.len()) {
            return Err(Error::Configuration);
        }
        let Settings {
            cursor_key,
            identity,
            boot,
            tick_ms,
            limits,
        } = settings;
        let mut policy = Projects::new();
        let mut seeds = Vec::new();
        let mut content = Vec::new();
        let mut bindings = Vec::new();
        let mut mounts = Vec::new();
        for db in &databases {
            let seed = db.definition.seed()?;
            if db.expected != seed.digest()
                || usize::from(db.width.get()) > ahadb_owner::MAX_MEMBERS
                || u32::from(db.width.get()) > db.definition.limits.max_members.get()
            {
                return Err(Error::Configuration);
            }
            let seed = if controls.is_some() {
                seed.with_policy(Sha256::digest(b"ahadb/controlled/1\0").into())
            } else {
                seed
            };
            if db.definition.content {
                content.push(seed.group());
            }
            let a = db.definition.authority;
            if !db.definition.projects.is_empty() {
                policy.insert(
                    (a.group, a.group_incarnation),
                    (a, db.definition.projects.clone()),
                );
            }
            mounts.push(db.definition.mount());
            bindings.push(Binding {
                group: seed.group(),
                seed: seed.digest(),
            });
            seeds.push(seed);
        }
        let writes = limits.write.outstanding.database;
        let control = limits.resolution.outstanding.database;
        let catalog = Catalog::fixed(identity.deployment, identity.node, limits, &mounts)
            .map_err(Error::Directory)?;
        let mut router = Router::new(catalog.clone(), verify);
        match (policy.is_empty(), cursor_key) {
            (true, None) => {}
            (false, Some(key)) => {
                router = router
                    .with_projects(project_check(policy))
                    .with_content(content)
                    .with_cursor_key(*key)
                    .ok_or(Error::Configuration)?;
            }
            _ => return Err(Error::Configuration),
        }
        let mut replicas = Vec::new();
        for (mut db, seed) in databases.into_iter().zip(seeds) {
            if controls.is_some() {
                db.path = controlled_path(&db.path, db.open)?;
            }
            let tasks = NonZeroU16::new(seed.baseline().tasks).expect("checked baseline");
            let inbox = router
                .register(
                    seed.group(),
                    db.definition.authority.scope,
                    tasks,
                    writes,
                    control,
                )
                .expect("validated unique group and task count");
            let install = Installation {
                identity,
                boot,
                expected: seed.digest(),
                seed,
                open: db.open,
                ownership: db.definition.ownership,
                width: db.width,
            };
            let replica = match &rotation {
                None => Replica::open(&db.path, install, inbox)?,
                Some(policy) => Replica::open_rotating(
                    &db.path,
                    install,
                    inbox,
                    policy.workspace(db.definition.authority),
                )
                .map_err(|_| Error::Configuration)?,
            };
            if let Some(directory) = &mut controls {
                directory.insert(replica.group(), replica.coordinator());
            }
            replicas.push(replica);
        }
        Ok(Self {
            identity,
            attestation: match rotation {
                Some(Rotation::Attested(_, signer)) => Some(signer.binding()),
                _ => None,
            },
            catalog,
            bindings,
            host: Host::new(replicas, tick_ms).expect("checked group count and unique mounts"),
            router: Arc::new(router),
        })
    }

    /// Run this future on the storage thread via a multi-threaded Tokio
    /// runtime's block_on. Only TLS, network and request tasks use workers.
    pub async fn run(
        self,
        connections: Connections,
        stop: oneshot::Receiver<()>,
    ) -> Result<Activity> {
        let Connections {
            listener,
            tls,
            limits,
            peers,
            roster,
        } = connections;
        let wire = match (self.attestation, roster) {
            (Some(digest), Some(roster)) => {
                Network::start_attested(self.identity, &self.bindings, peers, roster, digest)
            }
            (Some(_), None) => return Err(Error::Configuration),
            (None, Some(roster)) => {
                Network::start_rolling(self.identity, &self.bindings, peers, roster)
            }
            (None, None) => Network::start(self.identity, &self.bindings, peers),
        }?;
        let api = Gateway::new(self.router, tls, limits);
        serving::run(
            self.host,
            wire,
            self.catalog,
            api,
            Box::pin(tokio_stream::wrappers::TcpListenerStream::new(listener)),
            stop,
        )
        .await
    }
}
