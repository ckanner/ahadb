//! A private Unix socket grants the process owner an irreversible, local
//! migration capability. No public SQL request, proxy header or token can
//! obtain this authority.
use super::*;
use ahadb_site::{Boundary, Controls};
use ahadb_transaction::{Group, Id, Scope};
use serde::Deserialize;
use std::{
    fs, io,
    os::unix::fs::{MetadataExt, PermissionsExt},
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{UnixListener, UnixStream},
    time::timeout,
};

const REQUEST_BYTES: u64 = 1024;
const DEADLINE: Duration = Duration::from_secs(5);

#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum Op {
    Inspect,
    Freeze,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Request {
    op: Op,
    deployment: Id,
    group: Id,
    group_incarnation: Id,
    tenant: Id,
    database: Id,
    branch: Id,
    incarnation: Id,
    generation: Id,
    freeze_id: Id,
}

impl Request {
    pub(super) fn parse(raw: &[u8]) -> Option<Self> {
        if raw.len() as u64 > REQUEST_BYTES {
            return None;
        }
        let line = raw.strip_suffix(b"\n")?;
        if !line.trim_ascii_start().starts_with(b"{")
            || line.contains(&b'\n')
            || line.contains(&b'\r')
        {
            return None;
        }
        serde_json::from_slice(line).ok()
    }

    fn scope(&self) -> Scope {
        Scope {
            deployment: self.deployment,
            tenant: self.tenant,
            database: self.database,
            branch: self.branch,
            incarnation: self.incarnation,
            generation: self.generation,
        }
    }

    pub(super) async fn execute(&self, ports: &Controls) -> Option<Boundary> {
        let group = Group {
            group: self.group,
            group_incarnation: self.group_incarnation,
        };
        let desired = match self.op {
            Op::Inspect => None,
            Op::Freeze => Some(self.freeze_id),
        };
        ports.get(&group)?.submit(self.scope(), desired)?.await.ok()
    }

    pub(super) fn response(&self, reply: Option<Boundary>) -> String {
        let Some(boundary) = reply else {
            return r#"{"code":"UNKNOWN"}"#.into();
        };
        match boundary {
            Boundary::Open => r#"{"code":"OPEN"}"#.into(),
            Boundary::Frozen { decision, .. } if decision.id != self.freeze_id => {
                r#"{"code":"CONFLICT"}"#.into()
            }
            Boundary::Frozen {
                decision,
                cut,
                root,
            } => format!(
                concat!(
                    r#"{{"code":"FROZEN","deployment":{},"group":{},"group_incarnation":{},"tenant":{},"database":{},"branch":{},"#,
                    r#""incarnation":{},"generation":{},"freeze_id":{},"index":{},"cut":{},"root":"{}"}}"#
                ),
                self.deployment,
                self.group,
                self.group_incarnation,
                self.tenant,
                self.database,
                self.branch,
                self.incarnation,
                self.generation,
                decision.id,
                decision.index,
                cut,
                hex::encode(root)
            ),
        }
    }
}

pub(super) fn owner() -> u32 {
    rustix::process::geteuid().as_raw()
}

pub(super) fn private(meta: &fs::Metadata, uid: u32) -> bool {
    meta.is_dir() && meta.uid() == uid && meta.mode() & 0o7777 == 0o700
}

// The operator supplies a stable directory with trusted parents. Never
// unlink a previous socket or take over a name that the operator reused.
pub(super) fn bind(path: &Path, roots: &[&Path]) -> io::Result<UnixListener> {
    let invalid = io::ErrorKind::InvalidInput;
    if !path.is_absolute() || path.file_name().is_none() {
        return Err(invalid.into());
    }
    let directory = path.parent().expect("absolute socket path with name");
    if !private(&directory.symlink_metadata()?, owner()) {
        return Err(io::ErrorKind::PermissionDenied.into());
    }
    disjoint(directory, roots)?;
    secure(path, UnixListener::bind(path)?)
}

pub(super) fn disjoint(directory: &Path, roots: &[&Path]) -> io::Result<()> {
    let dir = directory.canonicalize()?;
    for root in roots {
        let root = root.canonicalize()?;
        if dir.starts_with(&root) || root.starts_with(&dir) {
            return Err(io::ErrorKind::InvalidInput.into());
        }
    }
    Ok(())
}

pub(super) fn secure(path: &Path, listener: UnixListener) -> io::Result<UnixListener> {
    fs::set_permissions(path, fs::Permissions::from_mode(0o600))?;
    Ok(listener)
}

pub(super) async fn read(
    stream: &mut (dyn tokio::io::AsyncRead + Unpin + Send),
    peer: io::Result<u32>,
) -> Option<Request> {
    if peer.ok()? != owner() {
        return None;
    }
    let mut bytes = Vec::new();
    stream
        .take(REQUEST_BYTES + 1)
        .read_to_end(&mut bytes)
        .await
        .ok()?;
    Request::parse(&bytes)
}

async fn respond(mut stream: UnixStream, ports: &Controls) {
    let peer = stream.peer_cred().map(|cred| cred.uid());
    let Some(request) = read(&mut stream, peer).await else {
        return;
    };
    let response = request.response(request.execute(ports).await);
    let _ = stream.write_all(format!("{response}\n").as_bytes()).await;
}

pub(super) async fn turn(accepted: io::Result<UnixStream>, ports: &Controls) {
    match accepted {
        Ok(stream) => {
            let _ = timeout(DEADLINE, respond(stream, ports)).await;
        }
        Err(_) => tokio::time::sleep(Duration::from_millis(50)).await,
    }
}

pub(super) type Control = (UnixListener, Controls);

// Drive the storage loop even while waiting for a quorum answer. Bound the
// management side to one connection and cancel it at node shutdown.
pub(super) async fn drive<T>(node: impl Future<Output = T>, endpoint: Option<Control>) -> T {
    let Some((listener, ports)) = endpoint else {
        return node.await;
    };
    tokio::pin!(node);
    loop {
        tokio::select! {
            biased;
            result=&mut node=>return result,
            ()=async {
                let accepted=listener.accept().await.map(|(stream,_)|stream);
                turn(accepted,&ports).await;
            }=>{}
        }
    }
}
