//! Trusted, immutable per-boot mount. Data and the optional witness have distinct writable roots.
//! The operator supplies a new launch and boot ID after fencing an old process.
use super::*;
use ahadb_peer::{Credentials, Endpoint, PrivateKeyDer, Remote, Roster};
use ahadb_provision::{Attestor, Cluster, MAX_BUNDLE, MAX_GRANTS, access_limits};
use ahadb_site::{Connections, Settings, Site};
use ahadb_transaction::{Id, Identity, Open};
use serde::Deserialize;
use std::{
    fs,
    net::SocketAddr,
    num::{NonZeroU8, NonZeroU16, NonZeroU32},
    os::unix::fs::DirBuilderExt,
    path::PathBuf,
};
use tokio::net::TcpListener;

pub(super) mod signing;

const MAX_CONFIG: usize = 65536;
const MAX_DER: usize = 65536;

#[derive(Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub(super) enum Mode {
    Create,
    Fenced,
    Install(PathBuf),
    Resume(PathBuf),
    InstallAttested(Admission),
    ResumeAttested(Admission),
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Admission {
    progress: PathBuf,
    approved_sha256: String,
}

fn absent(file: &Path) -> bool {
    matches!(file.symlink_metadata(), Err(e) if e.kind() == std::io::ErrorKind::NotFound)
}

// A rolling volume never has the original top-level database layout.
// A missing witness must not silently downgrade even before the first cut.
pub(super) struct Mount {
    data: PathBuf,
    open: Open,
    progress: Option<PathBuf>,
}

// Keep the empty-witness check and durable layout creation together. A
// partial installation remains visible and cannot be retried as a fresh one.
fn install_root(parent: &Path, rotated: &Path, progress: &Path) -> std::io::Result<()> {
    if progress.read_dir()?.next().is_some() {
        return Err(std::io::ErrorKind::InvalidInput.into());
    }
    fs::DirBuilder::new()
        .mode(0o700)
        .create(rotated)
        .and_then(|()| File::open(parent))
        .and_then(|dir| dir.sync_all())
}

impl Mode {
    pub(super) fn mount(self, data: &Path) -> std::io::Result<Mount> {
        let invalid = std::io::ErrorKind::InvalidInput;
        if !data.is_absolute() {
            return Err(invalid.into());
        }
        let parent = data.canonicalize()?;
        let attested = matches!(self, Self::InstallAttested(_) | Self::ResumeAttested(_));
        let create = matches!(
            self,
            Self::Create | Self::Install(_) | Self::InstallAttested(_)
        );
        if create && parent.read_dir()?.next().is_some() {
            return Err(invalid.into());
        }
        let open = if create { Open::Create } else { Open::Fenced };
        let signed = parent.join("rolling-v3");
        let legacy = parent.join("rolling-v1");
        let rotated = if attested {
            // A signed restart accepts only its one top-level directory.
            if parent.read_dir()?.nth(1).is_some() {
                return Err(invalid.into());
            }
            signed
        } else {
            if !absent(&signed) {
                return Err(invalid.into());
            }
            legacy
        };
        let progress = match self {
            Self::Create | Self::Fenced => {
                if !absent(&rotated) {
                    return Err(invalid.into());
                }
                return Ok(Mount {
                    data: parent,
                    open,
                    progress: None,
                });
            }
            Self::Install(p) | Self::Resume(p) => p,
            Self::InstallAttested(a) | Self::ResumeAttested(a) => a.progress,
        };
        if !progress.is_absolute() {
            return Err(invalid.into());
        }
        let progress = progress.canonicalize()?;
        if progress.starts_with(&parent) || parent.starts_with(&progress) {
            return Err(invalid.into());
        }
        if create {
            install_root(&parent, &rotated, &progress)?;
        } else if !rotated.symlink_metadata()?.is_dir() {
            return Err(invalid.into());
        }
        Ok(Mount {
            data: rotated,
            open,
            progress: Some(progress),
        })
    }
}

#[derive(Deserialize)]
enum Format {
    #[serde(rename = "ahadb.boot.1")]
    V1,
    #[serde(rename = "ahadb.boot.3")]
    V3,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Boot {
    format: Format,
    bundle_sha256: String,
    node: NonZeroU8,
    boot: Id,
    volumes: [Id; 3],
    launches: [NonZeroU32; 3],
    mode: Mode,
    tick_ms: NonZeroU16,
    client: SocketAddr,
    peers: [SocketAddr; 2],
}

fn limits() -> ahadb_gateway::Limits {
    let cap = |n, t, d| ahadb_gateway::Capacity {
        node: NonZeroU16::new(n).unwrap(),
        tenant: NonZeroU16::new(t).unwrap(),
        database: NonZeroU16::new(d).unwrap(),
    };
    let ms = |n| NonZeroU32::new(n).unwrap();
    ahadb_gateway::Limits {
        connections: NonZeroU16::new(256).unwrap(),
        authentication: NonZeroU16::new(128).unwrap(),
        transactions: cap(512, 256, 128),
        resolution: cap(256, 128, 64),
        request_ms: ms(5000),
        idle_ms: ms(30000),
        lifetime_ms: ms(300000),
        drain_ms: ms(5000),
    }
}

fn key(bytes: Vec<u8>) -> PrivateKeyDer<'static> {
    PrivateKeyDer::Pkcs8(bytes.into())
}

fn https(root: &Path) -> Result<rustls::ServerConfig> {
    let cert = load(&root.join("client.der"), MAX_DER)?;
    let private = load(&root.join("client.key"), MAX_DER)?;
    let mut tls = rustls::ServerConfig::builder_with_provider(
        rustls::crypto::aws_lc_rs::default_provider().into(),
    )
    .with_protocol_versions(&[&rustls::version::TLS13])
    .expect("AWS-LC TLS 1.3")
    .with_no_client_auth()
    .with_single_cert(vec![cert.into()], key(private))
    .map_err(|_| Error::Tls)?;
    tls.send_tls13_tickets = 0;
    Ok(tls)
}

impl Boot {
    fn roster(&self, deployment: Id) -> Result<(Settings, Roster)> {
        if self.node.get() > 3 {
            return Err(Error::Document);
        }
        let [a, b, c] = self.volumes;
        if a == b || b == c || a == c {
            return Err(Error::Document);
        }
        let members = std::array::from_fn(|i| Identity {
            deployment,
            node: Id::new(i as u128 + 1).expect("fixed voter"),
            volume_incarnation: self.volumes[i],
        });
        let local = usize::from(self.node.get() - 1);
        Ok((
            Settings {
                cursor_key: None,
                identity: members[local],
                boot: self.boot,
                tick_ms: self.tick_ms,
                limits: access_limits(),
            },
            Roster {
                members,
                launch: self.launches[local],
            },
        ))
    }

    async fn connections(&self, root: &Path, roster: Roster) -> Result<Connections> {
        let tls = https(root)?;
        let ca = load(&root.join("authority.der"), MAX_DER)?;
        let ours = load(&root.join(format!("peer-{}.der", self.node)), MAX_DER)?;
        let private = key(load(&root.join("peer.key"), MAX_DER)?);
        let mut peers = Vec::new();
        let targets = (1..=3u8).filter(|&n| n != self.node.get());
        for (node, address) in targets.zip(self.peers) {
            let peer = load(&root.join(format!("peer-{node}.der")), MAX_DER)?;
            let endpoint = if self.node.get() < node {
                Endpoint::Dial(address)
            } else {
                Endpoint::Listen(bind(address).await?)
            };
            peers.push(Remote {
                node: node.into(),
                endpoint,
                epoch: self.launches[usize::from(node - 1)],
                credentials: Credentials {
                    authority: ca.clone().into(),
                    certificate: ours.clone().into(),
                    key: private.clone_key(),
                    peer: peer.into(),
                },
            });
        }
        let second = peers.pop().expect("second remote");
        let first = peers.pop().expect("first remote");
        Ok(Connections {
            listener: bind(self.client).await?,
            tls,
            limits: limits(),
            roster: Some(roster),
            peers: [first, second],
        })
    }
}

async fn bind(address: SocketAddr) -> Result<TcpListener> {
    TcpListener::bind(address).await.map_err(|_| Error::Bind)
}

fn cursor_key(root: &Path, expected: [u8; 32]) -> Result<zeroize::Zeroizing<[u8; 32]>> {
    let mut file = File::open(root.join("cursor.key")).map_err(|_| Error::File)?;
    let mut key = zeroize::Zeroizing::new([0u8; 32]);
    file.read_exact(&mut *key).map_err(|_| Error::File)?;
    let mut extra = zeroize::Zeroizing::new([0u8; 1]);
    if !matches!(file.read(&mut *extra), Ok(0)) || pin(&*key) != expected || *key == [0; 32] {
        return Err(Error::Document);
    }
    Ok(key)
}

pub(super) async fn open(
    root: &Path,
    data: &Path,
    socket: Option<&Path>,
) -> Result<(Site, Connections, Option<control::Control>)> {
    let config = load(&root.join("boot.json"), MAX_CONFIG)?;
    let boot: Boot = serde_json::from_slice(&config).map_err(|_| Error::Document)?;
    let mut expected = [0; 32];
    hex::decode_to_slice(&boot.bundle_sha256, &mut expected).map_err(|_| Error::Document)?;
    let bytes = load(&root.join("bundle.json"), MAX_BUNDLE)?;
    let installation = Cluster::open(&bytes, expected).map_err(|_| Error::Document)?;
    let (mut settings, roster) = boot.roster(installation.deployment())?;
    let signer = boot.authorize(root, data, &installation, settings.identity, roster.members)?;
    settings.cursor_key = installation
        .cursor_pin()
        .map(|expected| cursor_key(root, expected))
        .transpose()?;
    let grants = load(&root.join("grants.json"), MAX_GRANTS)?;
    let verify = installation
        .verifier(&grants)
        .map_err(|_| Error::Document)?;
    let members = roster.members;
    let connections = boot.connections(root, roster).await?;
    let listener = if let Some(socket) = socket {
        let mut roots = vec![root, data];
        match &boot.mode {
            Mode::Create | Mode::Fenced => {}
            Mode::Install(path) | Mode::Resume(path) => roots.push(path),
            Mode::InstallAttested(a) | Mode::ResumeAttested(a) => roots.push(&a.progress),
        }
        Some(control::bind(socket, &roots).map_err(|_| Error::Bind)?)
    } else {
        None
    };
    let mount = boot.mode.mount(data).map_err(|_| Error::Startup)?;
    if let Some(listener) = listener {
        use ahadb_site::Rotation;
        let databases = if signer.is_some() {
            installation.into_attested_databases(&mount.data, mount.open)
        } else {
            installation.into_databases(&mount.data, mount.open)
        };
        let rotation = match signer {
            Some(signer) => Some(Rotation::Attested(
                mount
                    .progress
                    .as_deref()
                    .expect("attested volume requires witness"),
                signer,
            )),
            None => mount
                .progress
                .as_deref()
                .map(|path| Rotation::Local(path, members)),
        };
        let (site, ports) = Site::open_controlled(settings, databases, verify, rotation)
            .map_err(|_| Error::Startup)?;
        return Ok((site, connections, Some((listener, ports))));
    }
    let site = if let Some(signer) = signer {
        let progress = mount
            .progress
            .expect("both attested modes require a witness");
        let databases = installation.into_attested_databases(&mount.data, mount.open);
        Site::open_attested(settings, databases, verify, &progress, signer)
    } else {
        let databases = installation.into_databases(&mount.data, mount.open);
        match mount.progress {
            None => Site::open(settings, databases, verify),
            Some(root) => Site::open_rotating(settings, databases, verify, &root, members),
        }
    }
    .map_err(|_| Error::Startup)?;
    Ok((site, connections, None))
}
