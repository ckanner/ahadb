//! Enrollment and boot approval are distinct inputs. Only the trusted boot
//! mount can authorize an installation. Never learn a key from the network,
//! a progress record, or a digest contained in the enrollment document.
use super::*;
use ahadb_provision::MAX_ENROLLMENT;
use rustix::fs::{OFlags, open};
use rustls::{
    pki_types::{CertificateDer, alg_id::ED25519},
    server::ParsedCertificate,
    sign::public_key_to_spki,
};
use std::{io, os::unix::fs::MetadataExt};
use zeroize::Zeroizing;

const MAX_SIGNER: usize = 4096;

pub(crate) fn private(meta: &fs::Metadata, owner: u32) -> bool {
    meta.is_file()
        && meta.uid() == owner
        && meta.nlink() == 1
        && matches!(meta.mode() & 0o7777, 0o400 | 0o600)
}

fn read_key(path: &Path) -> io::Result<Zeroizing<Vec<u8>>> {
    // Validate the open descriptor. A FIFO must not block startup and a
    // symlink must not redirect a private key read into another mount.
    let flags = OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NOFOLLOW | OFlags::NONBLOCK;
    let file = File::from(open(path, flags, rustix::fs::Mode::empty())?);
    checked_key(file, File::metadata)
}

// Keep the descriptor open across both checks and the bounded read.
pub(crate) fn checked_key(
    file: File,
    stat: fn(&File) -> io::Result<fs::Metadata>,
) -> io::Result<Zeroizing<Vec<u8>>> {
    if !private(&stat(&file)?, rustix::process::geteuid().as_raw()) {
        return Err(io::ErrorKind::PermissionDenied.into());
    }
    // Reserve once, including the overrun probe. Never reallocate the
    // partially populated buffer. On error the initialized bytes also drop.
    let mut bytes = Zeroizing::new(Vec::with_capacity(MAX_SIGNER + 2));
    file.take(MAX_SIGNER as u64 + 1).read_to_end(&mut bytes)?;
    if bytes.len() > MAX_SIGNER {
        return Err(io::ErrorKind::InvalidData.into());
    }
    Ok(bytes)
}

// Do not fetch the trusted approval from either writable root. As with
// volume isolation this path check cannot detect a bind-mount alias.
pub(crate) fn separate_config(root: &Path, data: &Path, progress: &Path) -> io::Result<()> {
    let config = root.canonicalize()?;
    for path in [data, progress] {
        let writable = path.canonicalize()?;
        if config.starts_with(&writable) || writable.starts_with(&config) {
            return Err(io::ErrorKind::InvalidInput.into());
        }
    }
    Ok(())
}

// The TLS configuration is on the same immutable per-boot mount. Check
// every configured certificate, not just the local peer leaf.
fn separate_tls(root: &Path, keys: [[u8; 32]; 3]) -> Result<()> {
    let signing = keys.map(|key| public_key_to_spki(&ED25519, key));
    for name in [
        "client.der",
        "authority.der",
        "peer-1.der",
        "peer-2.der",
        "peer-3.der",
    ] {
        let cert = CertificateDer::from(load(&root.join(name), MAX_DER)?);
        let parsed = ParsedCertificate::try_from(&cert).map_err(|_| Error::Tls)?;
        if signing.contains(&parsed.subject_public_key_info()) {
            return Err(Error::Document);
        }
    }
    Ok(())
}

impl Boot {
    pub(super) fn authorize(
        &self,
        root: &Path,
        data: &Path,
        cluster: &Cluster,
        local: Identity,
        members: [Identity; 3],
    ) -> Result<Option<Attestor>> {
        let registry = root.join("attestation.json");
        let key = root.join("signer.key");
        let approval = match (&self.format, &self.mode) {
            (Format::V1, Mode::Create | Mode::Fenced | Mode::Install(_) | Mode::Resume(_)) => {
                if !absent(&registry) || !absent(&key) {
                    return Err(Error::Document);
                }
                return Ok(None);
            }
            (Format::V3, Mode::InstallAttested(a) | Mode::ResumeAttested(a)) => a,
            _ => return Err(Error::Document),
        };
        let mut approved = [0; 32];
        hex::decode_to_slice(&approval.approved_sha256, &mut approved)
            .map_err(|_| Error::Document)?;
        separate_config(root, data, &approval.progress).map_err(|_| Error::Startup)?;
        let doc = load(&registry, MAX_ENROLLMENT)?;
        let enrollment = cluster
            .enrollment(&doc, members)
            .map_err(|_| Error::Document)?;
        separate_tls(root, enrollment.public_keys)?;
        let bytes = read_key(&key).map_err(|_| Error::File)?;
        enrollment
            .unlock(approved, local, &bytes)
            .map(Some)
            .map_err(|_| Error::Document)
    }
}
