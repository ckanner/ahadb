use super::*;

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Spec {
    format: u8,
    pub deployment: Id,
    databases: Vec<DatabaseSpec>,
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
}

pub(super) struct Entry {
    authority: Authority,
    creation: Id,
    plan: Plan,
    subjects: BTreeMap<Id, (NonZeroU64, Rights)>,
    ownership: Ownership,
    limits: Limits,
    pub tasks: u16,
    width: NonZeroU8,
}

impl Spec {
    pub(super) fn layout(&self) -> Result<Vec<Entry>> {
        if self.format != 1 || !(1..=ahadb_consensus::GROUP_LIMIT).contains(&self.databases.len()) {
            return Err(Error::Document);
        }
        let mut entries = self
            .databases
            .iter()
            .map(|db| db.entry(self.deployment))
            .collect::<Result<Vec<_>>>()?;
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
        Ok(entries)
    }
}

impl DatabaseSpec {
    fn entry(&self, deployment: Id) -> Result<Entry> {
        if usize::from(self.width.get()) > ahadb_owner::MAX_MEMBERS || self.subjects.len() > 1024 {
            return Err(Error::Definition);
        }
        let mut subjects = BTreeMap::new();
        for s in &self.subjects {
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
            ownership: self.ownership,
            limits: self.limits,
            baseline,
        };
        let digest = definition.digest().map_err(|_| Error::Baseline)?;
        Ok((definition, digest, self.width))
    }
}
