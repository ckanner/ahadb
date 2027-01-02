use super::*;
use std::collections::BTreeSet;

// Absent fields preserve v1 byte-for-byte. Reject explicit nulls and
// require v2+ for projects, v3 for explicit non-vector support.
fn present<'de, T: Deserialize<'de>, D: serde::Deserializer<'de>>(
    d: D,
) -> std::result::Result<Option<T>, D::Error> {
    T::deserialize(d).map(Some)
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Spec {
    format: u8,
    pub deployment: Id,
    databases: Vec<DatabaseSpec>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    cursor_sha256: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct DatabaseSpec {
    group: Id,
    group_incarnation: Id,
    tenant: Id,
    database: Id,
    branch: Id,
    incarnation: Id,
    generation: Id,
    creation: Id,
    owner: Id,
    election: bool,
    tasks: NonZeroU16,
    width: NonZeroU8,
    weight: NonZeroU8,
    max_entries: NonZeroU32,
    max_cancellations: NonZeroU32,
    max_retained_bytes: NonZeroU32,
    subjects: Vec<Subject>,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    content: Option<bool>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Subject {
    subject: Id,
    epoch: NonZeroU64,
    write: bool,
    query: bool,
    lookup: bool,
    cancel: bool,
    #[serde(
        default,
        deserialize_with = "present",
        skip_serializing_if = "Option::is_none"
    )]
    projects: Option<Vec<Id>>,
}

pub(super) struct Entry {
    authority: Authority,
    creation: Id,
    plan: Plan,
    subjects: BTreeMap<Id, (NonZeroU64, Rights)>,
    projects: BTreeSet<(Id, Id)>,
    content: bool,
    ownership: Ownership,
    limits: Limits,
    pub tasks: u16,
    width: NonZeroU8,
}

impl Spec {
    pub(super) fn layout(&self) -> Result<(Vec<Entry>, Option<Digest>)> {
        let cursor = match (self.format, &self.cursor_sha256) {
            (1, None) => None,
            (2 | 3, Some(text)) => {
                let mut digest = [0; 32];
                hex::decode_to_slice(text, &mut digest).map_err(|_| Error::Document)?;
                if hex::encode(digest) != *text {
                    return Err(Error::Document);
                }
                Some(digest)
            }
            _ => return Err(Error::Document),
        };
        if !(1..=ahadb_consensus::GROUP_LIMIT).contains(&self.databases.len()) {
            return Err(Error::Document);
        }
        let mut entries = self
            .databases
            .iter()
            .map(|db| db.entry(self.deployment))
            .collect::<Result<Vec<_>>>()?;
        if cursor.is_some() != entries.iter().any(|e| !e.projects.is_empty()) {
            return Err(Error::Definition);
        }
        if (self.format == 3) != entries.iter().any(|e| e.content) {
            return Err(Error::Definition);
        }
        entries.sort_by_key(|e| (e.authority.group, e.authority.group_incarnation));
        let mounts: Vec<_> = entries
            .iter()
            .map(|e| Mount {
                authority: e.authority,
                creation: e.creation,
                subjects: &e.subjects,
                plan: e.plan,
            })
            .collect();
        Catalog::fixed(self.deployment, Id::MIN, access_limits(), &mounts)
            .map_err(|_| Error::Definition)?;
        Ok((entries, cursor))
    }
}

impl DatabaseSpec {
    fn entry(&self, deployment: Id) -> Result<Entry> {
        if usize::from(self.width.get()) > ahadb_owner::MAX_MEMBERS || self.subjects.len() > 1024 {
            return Err(Error::Definition);
        }
        let mut subjects = BTreeMap::new();
        let mut projects = BTreeSet::new();
        for s in &self.subjects {
            if let Some(ids) = &s.projects {
                if ids.is_empty() || projects.len() + ids.len() > ahadb_site::MAX_PROJECTS {
                    return Err(Error::Definition);
                }
                for id in ids {
                    if !projects.insert((s.subject, *id)) {
                        return Err(Error::Definition);
                    }
                }
            }
            let rights = Rights {
                write: s.write,
                query: s.query,
                lookup: s.lookup,
                cancel: s.cancel,
            };
            if subjects.insert(s.subject, (s.epoch, rights)).is_some() {
                return Err(Error::Definition);
            }
        }
        // Omission is the sole encoding of a disabled feature.
        let content = match self.content {
            None => false,
            Some(true) if !projects.is_empty() => true,
            _ => return Err(Error::Definition),
        };
        let authority = Authority {
            scope: Scope {
                deployment,
                tenant: self.tenant,
                database: self.database,
                branch: self.branch,
                incarnation: self.incarnation,
                generation: self.generation,
            },
            group: self.group,
            group_incarnation: self.group_incarnation,
            owner: self.owner,
            acl_version: subjects.len() as u64,
            placement_epoch: 1,
            policy_epoch: 1,
            owner_epoch: 1,
            schema_version: 1,
        };
        Ok(Entry {
            authority,
            creation: self.creation,
            plan: Plan {
                weight: self.weight,
                scopes: NonZeroU16::new(8).unwrap(),
                subjects_per_scope: NonZeroU16::new(1024).unwrap(),
            },
            ownership: if self.election {
                Ownership::Election
            } else {
                Ownership::Pinned
            },
            limits: Limits {
                max_members: NonZeroU32::from(self.width),
                max_entries: self.max_entries,
                max_cancellations: self.max_cancellations,
                max_batch_bytes: ahadb_consensus::MAX_COMMAND as u64,
                max_retained_bytes: u64::from(self.max_retained_bytes.get()),
            },
            subjects,
            projects,
            content,
            tasks: self.tasks.get(),
            width: self.width,
        })
    }
}

impl Entry {
    pub(super) fn bootstrap(&self) -> Result<Baseline> {
        let windows = self
            .subjects
            .iter()
            .map(|(&id, &(epoch, _))| (id, epoch.get()))
            .collect();
        let seed = Seed::new(self.authority, windows, self.limits, self.tasks)
            .map_err(|_| Error::Baseline)?;
        Ok(seed.baseline().clone())
    }

    pub(super) fn finish(self, baseline: Baseline) -> Result<(Definition, Digest, NonZeroU8)> {
        let definition = Definition {
            authority: self.authority,
            creation: self.creation,
            plan: self.plan,
            subjects: self.subjects,
            projects: self.projects,
            content: self.content,
            ownership: self.ownership,
            limits: self.limits,
            baseline,
        };
        let digest = definition.digest().map_err(|_| Error::Baseline)?;
        Ok((definition, digest, self.width))
    }
}
