//! Trusted installation files. Nothing in this crate is a client protocol.
//! The digest is issued independently and checked before parsing any images.
mod credentials;
mod layout;
mod tests;

use ahadb_catalog::{Budget, Capacity, Catalog, Limits as AccessLimits, Mount, Plan, Rights};
use ahadb_replica::Ownership;
pub use ahadb_replica::{Attestor, Enrollment};
use ahadb_site::{Database, Definition};
use ahadb_transaction::{Authority, Baseline, Digest, Id, Identity, Limits, Open, Scope, Seed};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use std::{
    collections::BTreeMap,
    num::{NonZeroU8, NonZeroU16, NonZeroU32, NonZeroU64},
    path::Path,
};

pub const MAX_SPEC: usize = 1024 * 1024;
pub const MAX_BUNDLE: usize = 8 * 1024 * 1024;
pub const MAX_GRANTS: usize = 2 * 1024 * 1024;
pub const MAX_ENROLLMENT: usize = 4096;

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum Error {
    #[error("invalid installation document")]
    Document,
    #[error("installation does not match the approved digest")]
    Mismatch,
    #[error("invalid database identity or policy")]
    Definition,
    #[error("failed to generate or verify a physical baseline")]
    Baseline,
    #[error("invalid credential mapping")]
    Grant,
}
pub type Result<T> = std::result::Result<T, Error>;

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Bundle {
    spec: layout::Spec,
    images: Vec<Image>,
}
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Image {
    scope: Digest,
    data: String,
    expected: Digest,
}

pub struct Cluster {
    bundle: Digest,
    cursor: Option<Digest>,
    deployment: Id,
    entries: Vec<(Definition, Digest, NonZeroU8)>,
}

#[derive(Deserialize)]
enum KeyFormat {
    #[serde(rename = "ahadb.attestation.3")]
    V3,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Voter {
    node: Id,
    volume_incarnation: Id,
    public_key: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Registry {
    #[serde(rename = "format")]
    _format: KeyFormat,
    revision: Id,
    deployment: Id,
    bundle_sha256: String,
    members: [Voter; 3],
}

pub fn pin(input: &[u8]) -> Digest {
    Sha256::digest(input).into()
}

fn parse<T: serde::de::DeserializeOwned>(bytes: &[u8], limit: usize) -> Result<T> {
    if bytes.len() > limit {
        return Err(Error::Document);
    }
    serde_json::from_slice(bytes).map_err(|_| Error::Document)
}

/// Run once on the installer. Each voter must receive the resulting bytes,
/// not separately bootstrapped copies of the same logical schema.
pub fn prepare(spec: &[u8]) -> Result<Vec<u8>> {
    assemble(spec, &layout::Entry::bootstrap)
}

fn assemble(
    spec: &[u8],
    bootstrap: &dyn Fn(&layout::Entry) -> Result<Baseline>,
) -> Result<Vec<u8>> {
    let spec: layout::Spec = parse(spec, MAX_SPEC)?;
    let (entries, _) = spec.layout()?;
    let mut images = Vec::new();
    for entry in entries {
        let initial = bootstrap(&entry)?;
        images.push(Image::encode(entry, initial)?);
    }
    Bundle { spec, images }.issue()
}

impl Image {
    fn encode(entry: layout::Entry, initial: Baseline) -> Result<Self> {
        let (definition, expected, _) = entry.finish(initial)?;
        Ok(Self {
            scope: definition.baseline.scope,
            data: hex::encode(&definition.baseline.image),
            expected,
        })
    }
}

impl Bundle {
    fn issue(&self) -> Result<Vec<u8>> {
        let bytes = serde_json::to_vec(self).expect("string and integer fields");
        // Verify the exact issued representation through the normal opener.
        Cluster::open(&bytes, pin(&bytes))?;
        Ok(bytes)
    }
}

impl Cluster {
    pub fn open(bytes: &[u8], expected: Digest) -> Result<Self> {
        if pin(bytes) != expected {
            return Err(Error::Mismatch);
        }
        let Bundle { spec, images } = parse(bytes, MAX_BUNDLE)?;
        let (layout, cursor) = spec.layout()?;
        if images.len() != layout.len() {
            return Err(Error::Mismatch);
        }
        let mut entries = Vec::new();
        for (entry, image) in layout.into_iter().zip(images) {
            let base = Baseline {
                scope: image.scope,
                tasks: entry.tasks,
                image: hex::decode(image.data)
                    .map_err(|_| Error::Baseline)?
                    .into_boxed_slice(),
            };
            let ready = entry.finish(base)?;
            if ready.1 != image.expected {
                return Err(Error::Mismatch);
            }
            entries.push(ready);
        }
        Ok(Self {
            bundle: expected,
            cursor,
            deployment: spec.deployment,
            entries,
        })
    }
    /// Digest pinned by the independently approved installation document.
    pub fn cursor_pin(&self) -> Option<Digest> {
        self.cursor
    }
    pub fn deployment(&self) -> Id {
        self.deployment
    }

    /// Check the public document against this exact installation and the
    /// roster assigned by the operator. Parsing alone grants no authority.
    /// The operator approves Enrollment::digest independently. Every boot
    /// must call Enrollment::unlock with that value and its own private key.
    pub fn enrollment(&self, bytes: &[u8], roster: [Identity; 3]) -> Result<Enrollment> {
        let registry: Registry = parse(bytes, MAX_ENROLLMENT)?;
        if registry.deployment != self.deployment
            || registry.bundle_sha256 != hex::encode(self.bundle)
        {
            return Err(Error::Mismatch);
        }
        let mut keys = [[0; 32]; 3];
        for (i, voter) in registry.members.iter().enumerate() {
            let identity = Identity {
                deployment: registry.deployment,
                node: voter.node,
                volume_incarnation: voter.volume_incarnation,
            };
            if identity != roster[i]
                || roster[..i]
                    .iter()
                    .any(|m| m.volume_incarnation == identity.volume_incarnation)
            {
                return Err(Error::Mismatch);
            }
            hex::decode_to_slice(&voter.public_key, &mut keys[i]).map_err(|_| Error::Document)?;
        }
        let enrollment = Enrollment {
            revision: registry.revision,
            bundle: self.bundle,
            members: roster,
            public_keys: keys,
        };
        enrollment.digest().map_err(|_| Error::Definition)?;
        Ok(enrollment)
    }

    /// All paths are derived from validated numeric identities. No paths
    /// or arbitrary SQL are accepted from the installation document.
    pub fn into_databases(self, root: &Path, mode: Open) -> Vec<Database> {
        self.databases(root, mode, "")
    }

    /// Keep names disjoint even when a legacy opener is pointed directly at
    /// the nested attested data directory. No implicit in-place upgrade.
    pub fn into_attested_databases(self, root: &Path, mode: Open) -> Vec<Database> {
        self.databases(root, mode, "attested-")
    }

    fn databases(self, root: &Path, mode: Open, prefix: &str) -> Vec<Database> {
        self.entries
            .into_iter()
            .map(|(definition, expected, width)| {
                let a = definition.authority;
                // A different approved policy alone must never reopen the old
                // layout under a wider decoder, including an empty log.
                let suffix = if definition.content { "-content-3" } else { "" };
                let path = root.join(format!(
                    "{prefix}{}-{}{suffix}",
                    a.group, a.group_incarnation
                ));
                Database {
                    definition,
                    expected,
                    width,
                    open: mode,
                    path,
                }
            })
            .collect()
    }
}

/// Bounded process admission for this fixed pilot. Resolution has a separate
/// capacity pool so a saturated write lane cannot take all its slots.
pub fn access_limits() -> AccessLimits {
    let n = |v: u16| NonZeroU16::new(v).expect("nonzero constant");
    let budget = |node, tenant, database| {
        let running = Capacity {
            node: n(node),
            tenant: n(tenant),
            database: n(database),
        };
        let outstanding = Capacity {
            node: n(node * 2),
            tenant: n(tenant * 2),
            database: n(database * 2),
        };
        Budget {
            running,
            outstanding,
        }
    };
    AccessLimits {
        tenants: n(8),
        write: budget(256, 128, 64),
        query: budget(128, 64, 32),
        resolution: budget(128, 64, 32),
    }
}
