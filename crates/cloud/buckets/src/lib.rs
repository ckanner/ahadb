//! One sealed archive namespace per background worker. No mutable HEAD,
//! deletes, LIST, implicit credentials, application retries or activation.
//! T40 and T41 resolve ambiguous creates by exact GET on a separate reader.
mod sign;
mod tests;
mod transport;

use ahadb_archive::{Create, Creation, Digest, Fault, Get, MAX_PAYLOAD};
use sha2::{Digest as _, Sha256};
use std::{
    net::SocketAddr,
    num::{NonZeroU64, NonZeroU128},
    time::{Duration, Instant},
};
use transport::Channel;

pub type Result<T> = std::result::Result<T, Fault>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Service {
    /// General purpose Standard, regional endpoints only.
    S3 { region: String, account: String },
    /// Native TOS Standard, not the S3 compatibility gateway.
    Tos { region: String, private: bool },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Target {
    pub service: Service,
    pub bucket: String,
    /// T40 stream digest from the authenticated archive catalog.
    pub stream: Digest,
    /// Only a backup worker may read or create the named T41 ticket.
    pub backup: Option<(NonZeroU128, NonZeroU128)>,
    pub policy_epoch: NonZeroU64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Access {
    Read,
    Create,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Versioning {
    Never,
    Enabled,
    Suspended,
    Unknown,
}

/// Explicitly supplied by a trusted supervisor, never read from environment,
/// configuration files, workload identity metadata or a credential URL.
pub enum Credential {
    Temporary {
        key: String,
        secret: String,
        token: String,
    },
    /// Only usable with Route::Loopback. No supplied credentials are sent.
    Synthetic,
}

/// Short-lived, externally verified evidence for this exact target, role
/// and policy epoch. The callback must reject unknown or drifted settings.
pub struct Grant {
    pub target: Target,
    pub access: Access,
    pub until: Instant,
    pub versioning: Versioning,
    pub standard_multi_az: bool,
    pub conditional_put_checked: bool,
    pub exclusive_writers: bool,
    pub protected_lifecycle: bool,
    pub credential: Credential,
}

pub enum Route {
    Regional,
    /// Isolated TLS compatibility server. Pins one loopback address, trusts
    /// only the supplied test CA and uses a reserved .invalid domain.
    Loopback {
        address: SocketAddr,
        certificate: Vec<u8>,
    },
}

/// Explicit work budget, shared across the operations of this one client.
/// Provision independent read capacity to resolve lost acknowledgments.
pub struct Budget {
    pub requests: u16,
    pub bytes: u32,
    pub deadline: Instant,
    pub timeout: Duration,
}

pub struct Config {
    pub target: Target,
    pub budget: Budget,
    pub route: Route,
}

type Gate = Box<dyn FnMut(&str) -> Option<Grant> + Send>;
struct Client {
    target: Target,
    budget: Budget,
    channel: Channel,
    gate: Gate,
}
pub struct Writer(Client);
pub struct Reader(Client);

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn label(s: &str, max: usize) -> bool {
    (3..=max).contains(&s.len())
        && !s.starts_with('-')
        && !s.ends_with('-')
        && s.bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

// Access-point aliases, directory buckets and table stores have different
// semantics. Account-regional names must attest the same account and region.
fn reserved(bucket: &str, region: &str, account: &str) -> bool {
    ["sthree-", "amzn-s3-demo-"]
        .iter()
        .any(|prefix| bucket.starts_with(prefix))
        || ["-s3alias", "--ol-s3", "--x-s3", "--table-s3"]
            .iter()
            .any(|suffix| bucket.ends_with(suffix))
        || (bucket.ends_with("-an") && !bucket.ends_with(&format!("-{account}-{region}-an")))
}

impl Target {
    fn host(&self) -> Result<String> {
        let bucket = &self.bucket;
        if !label(bucket, 63) || bucket.starts_with("xn--") {
            return Err(Fault::Credentials);
        }
        match &self.service {
            Service::S3 { region, account } => {
                if !label(region, 48)
                    || account.len() != 12
                    || !account.bytes().all(|b| b.is_ascii_digit())
                    || reserved(bucket, region, account)
                {
                    return Err(Fault::Credentials);
                }
                let suffix = if region.starts_with("cn-") {
                    "amazonaws.com.cn"
                } else {
                    "amazonaws.com"
                };
                Ok(format!("{bucket}.s3.{region}.{suffix}"))
            }
            Service::Tos { region, private } => {
                if !label(region, 48) || !region.starts_with("cn-") {
                    return Err(Fault::Credentials);
                }
                let suffix = if *private {
                    "ivolces.com"
                } else {
                    "volces.com"
                };
                Ok(format!("{bucket}.tos-{region}.{suffix}"))
            }
        }
    }

    fn key<'a>(&self, path: &'a str) -> Result<Object<'a>> {
        if path.len() > 256 {
            return Err(Fault::Credentials);
        }
        let prefix = format!("ahadb/archive/1/{}/", hex(&self.stream));
        if let Some(key) = path.strip_prefix(&prefix) {
            let (kind, id) = key.split_once('/').ok_or(Fault::Credentials)?;
            if !matches!(kind, "manifest" | "payload")
                || id.len() != 64
                || !id
                    .bytes()
                    .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
            {
                return Err(Fault::Credentials);
            }
            return Ok(Object::Archive(id));
        }
        if let Some((vault, operation)) = self.backup
            && path == format!("ahadb/backup/1/{vault:032x}/{operation:032x}")
        {
            return Ok(Object::Ticket);
        }
        Err(Fault::Credentials)
    }
}

enum Object<'a> {
    Archive(&'a str),
    Ticket,
}
impl Object<'_> {
    fn verify(&self, bytes: &[u8]) -> Result<()> {
        if let Self::Archive(expected) = self
            && hex(&Sha256::digest(bytes)) != *expected
        {
            return Err(Fault::Unavailable);
        }
        // Backup ticket digests are held out of band and checked by T41.
        Ok(())
    }
}

impl Grant {
    fn check(&self, expected: &Target, role: Access, local: bool) -> Result<()> {
        if self.target != *expected
            || self.access != role
            || self.until <= Instant::now()
            || self.versioning != Versioning::Never
            || !self.standard_multi_az
            || !self.conditional_put_checked
            || !self.exclusive_writers
            || !self.protected_lifecycle
            || matches!(self.credential, Credential::Synthetic) != local
        {
            return Err(Fault::Credentials);
        }
        Ok(())
    }
}

impl Budget {
    fn reserve(&mut self, size: usize) -> Result<Instant> {
        if !(1..=MAX_PAYLOAD).contains(&size) || self.requests == 0 || size > self.bytes as usize {
            return Err(Fault::Throttled);
        }
        let now = Instant::now();
        if self.timeout.is_zero() || self.timeout > Duration::from_secs(60) || self.deadline <= now
        {
            // Nothing has gone on the wire. Do not trigger ACK recovery.
            return Err(Fault::Throttled);
        }
        self.requests -= 1;
        self.bytes -= size as u32;
        Ok(self.deadline.min(now + self.timeout))
    }
}

impl Config {
    fn bind(self, gate: Gate) -> Result<Client> {
        let channel = Channel::open(self.target.host()?, self.route)?;
        Ok(Client {
            target: self.target,
            budget: self.budget,
            channel,
            gate,
        })
    }

    /// The trusted callback must be nonblocking. It is invoked before I/O
    /// and before returning the response, for this exact object and role.
    pub fn writer(
        self,
        gate: impl FnMut(&str) -> Option<Grant> + Send + 'static,
    ) -> Result<Writer> {
        self.bind(Box::new(gate)).map(Writer)
    }
    pub fn reader(
        self,
        gate: impl FnMut(&str) -> Option<Grant> + Send + 'static,
    ) -> Result<Reader> {
        self.bind(Box::new(gate)).map(Reader)
    }
}

impl Client {
    fn authorize(&mut self, key: &str, access: Access) -> Result<Grant> {
        let lease = (self.gate)(key).ok_or(Fault::Credentials)?;
        lease.check(&self.target, access, self.channel.local)?;
        Ok(lease)
    }

    fn request<T>(
        &mut self,
        key: &str,
        access: Access,
        size: usize,
        send: impl FnOnce(&Channel, Object<'_>, &Service, Credential, Instant) -> Result<T>,
    ) -> Result<T> {
        let object = self.target.key(key)?;
        let deadline = self.budget.reserve(size)?;
        let grant = self.authorize(key, access)?;
        let until = deadline.min(grant.until);
        let result = send(
            &self.channel,
            object,
            &self.target.service,
            grant.credential,
            until,
        );
        self.authorize(key, access)?;
        complete(result, grant.until, deadline, Instant::now())
    }
}

// The checksum, final authorization and all network I/O share one budget.
fn complete<T>(
    result: Result<T>,
    authorized_until: Instant,
    deadline: Instant,
    now: Instant,
) -> Result<T> {
    if authorized_until <= now {
        return Err(Fault::Credentials);
    }
    if deadline <= now {
        return Err(Fault::Timeout);
    }
    result
}

impl Create for Writer {
    fn create_if_absent(&mut self, key: &str, bytes: &[u8]) -> Result<Creation> {
        self.0.request(
            key,
            Access::Create,
            bytes.len(),
            |channel, object, service, credential, until| {
                object.verify(bytes)?;
                let request = sign::request(&channel.host, service, credential, key, Some(bytes))?;
                channel.create(request, bytes, until)
            },
        )
    }
}
impl Get for Reader {
    fn get_exact(&mut self, key: &str, length: usize) -> Result<Vec<u8>> {
        self.0.request(
            key,
            Access::Read,
            length,
            |channel, object, service, credential, until| {
                let request = sign::request(&channel.host, service, credential, key, None)?;
                let bytes = channel.fetch(request, length, until)?;
                object.verify(&bytes)?;
                Ok(bytes)
            },
        )
    }
}
