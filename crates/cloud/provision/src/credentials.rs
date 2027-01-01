//! Read-only credential map distributed separately from physical data.
//! Only token digests cross the trusted file boundary. On every use check
//! wall time and the original monotonic ceiling, even on a reused connection.
use super::*;
use ahadb_catalog::Credential;
use ahadb_site::Verify;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::time::Instant;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Grant {
    deployment: Id,
    group: Id,
    group_incarnation: Id,
    subject: Id,
    epoch: NonZeroU64,
    token_sha256: String,
    expires_unix: u64,
}

pub(super) struct Record {
    credential: Credential,
    until: SystemTime,
}

type Grants = BTreeMap<Digest, Record>;

pub(super) fn lookup(
    table: &Grants,
    input: &str,
    wall: SystemTime,
    now: Instant,
) -> Option<Credential> {
    let record = table.get(&pin(input.as_bytes()))?;
    if wall >= record.until || now >= record.credential.expires_at {
        return None;
    }
    Some(record.credential)
}

impl Cluster {
    /// Input is an independently trusted local configuration. Tokens are
    /// opaque high-entropy bearer strings issued out of band. Expired records
    /// cannot grant access and do not prevent a voter from participating.
    pub fn verifier(&self, input: &[u8]) -> Result<Verify> {
        let now = Instant::now();
        let grants = self.grants(input, SystemTime::now(), now)?;
        Ok(Box::new(move |token| {
            lookup(&grants, token, SystemTime::now(), Instant::now())
        }))
    }

    pub(super) fn grants(&self, input: &[u8], wall: SystemTime, now: Instant) -> Result<Grants> {
        let mut grants = Grants::new();
        for grant in parse::<Vec<Grant>>(input, MAX_GRANTS)? {
            let key = grant.key()?;
            let record = grant.bind(self, wall, now)?;
            if grants.insert(key, record).is_some() {
                return Err(Error::Grant);
            }
        }
        Ok(grants)
    }
}

impl Grant {
    fn key(&self) -> Result<Digest> {
        let mut key = Digest::default();
        hex::decode_to_slice(&self.token_sha256, &mut key).map_err(|_| Error::Grant)?;
        Ok(key)
    }
    fn bind(&self, cluster: &Cluster, wall: SystemTime, now: Instant) -> Result<Record> {
        let (db, _, _) = cluster
            .entries
            .iter()
            .find(|(d, _, _)| {
                let a = d.authority;
                self.deployment == a.scope.deployment
                    && self.group == a.group
                    && self.group_incarnation == a.group_incarnation
            })
            .ok_or(Error::Grant)?;
        let (epoch, _) = db.subjects.get(&self.subject).ok_or(Error::Grant)?;
        if *epoch != self.epoch {
            return Err(Error::Grant);
        }
        let until = UNIX_EPOCH
            .checked_add(Duration::from_secs(self.expires_unix))
            .ok_or(Error::Grant)?;
        let ttl = until.duration_since(wall).unwrap_or_default();
        let expires_at = now.checked_add(ttl).unwrap_or(now);
        let credential = Credential {
            scope: db.authority.scope,
            subject: self.subject,
            policy_epoch: db.authority.policy_epoch,
            acl_version: db.authority.acl_version,
            request_epoch: *epoch,
            expires_at,
        };
        Ok(Record { credential, until })
    }
}
