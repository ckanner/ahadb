//! Bounded checkpoint framing shared by trusted state-machine components.
//!
//! A digest names bytes. The caller supplies a digest from an independently
//! verified decision or from a component of an already authenticated image.
//! None of these functions creates authority to open, install or serve data.

use sha2::{Digest as _, Sha256};
use std::num::NonZeroU128;

/// The complete rolling Raft image, including all its sections, must fit.
pub const MAX_BYTES: usize = 8 * 1024 * 1024;

pub type Digest = [u8; 32];

pub fn digest(bytes: &[u8]) -> Digest {
    Sha256::new()
        .chain_update(b"ahadb/snapshot/1\0")
        .chain_update(bytes)
        .finalize()
        .into()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    Capacity,
    Invalid,
}

pub type Result<T> = std::result::Result<T, Error>;

/// A failed append irreversibly poisons this particular encoding. No prefix
/// can be obtained after an overflow, even if later fields would fit.
pub struct Writer {
    bytes: Vec<u8>,
    overflow: bool,
}

impl Writer {
    pub fn new(magic: &[u8; 8]) -> Self {
        Self {
            bytes: Vec::from(magic),
            overflow: false,
        }
    }

    /// Preallocate only after sizing a trusted local projection. A decoder
    /// never uses unverified lengths as an allocation hint.
    pub fn reserve(&mut self, additional: usize) {
        if additional > MAX_BYTES - self.bytes.len() {
            self.overflow = true;
            return;
        }
        self.bytes.reserve_exact(additional);
    }

    pub fn put(&mut self, bytes: &[u8]) {
        if bytes.len() > MAX_BYTES - self.bytes.len() {
            self.overflow = true;
            return;
        }
        if !self.overflow {
            self.bytes.extend_from_slice(bytes);
        }
    }

    pub fn blob(&mut self, bytes: &[u8]) {
        // Any value too large for u32 also exceeds MAX_BYTES and makes
        // finish fail. The partial length is never returned to the caller.
        self.put(&(bytes.len() as u32).to_be_bytes());
        self.put(bytes);
    }

    pub fn finish(self) -> Result<Vec<u8>> {
        if self.overflow {
            return Err(Error::Capacity);
        }
        Ok(self.bytes)
    }
}

/// Counts are never used as an allocation hint. Decoders consume fields in
/// order and must call finish after the last supported field.
pub struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    pub fn open(bytes: &'a [u8], approved: Digest, magic: &[u8; 8]) -> Result<Self> {
        if bytes.len() > MAX_BYTES {
            return Err(Error::Capacity);
        }
        if digest(bytes) != approved {
            return Err(Error::Invalid);
        }
        bytes.strip_prefix(magic).map(Self).ok_or(Error::Invalid)
    }

    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        let (value, rest) = self.0.split_at_checked(n).ok_or(Error::Invalid)?;
        self.0 = rest;
        Ok(value)
    }

    /// Borrow a suffix of an already authenticated frame. All fields still
    /// have to be parsed and finish must succeed before adoption.
    pub fn remaining(&self) -> &'a [u8] {
        self.0
    }

    /// Separate a fixed-length authenticated suffix without copying it.
    /// The returned prefix remains bounded and must be consumed completely.
    pub fn split_suffix(self, n: usize) -> Result<(Self, &'a [u8])> {
        let at = self.0.len().checked_sub(n).ok_or(Error::Invalid)?;
        let (prefix, suffix) = self.0.split_at(at);
        Ok((Self(prefix), suffix))
    }

    pub fn fixed<const N: usize>(&mut self) -> Result<[u8; N]> {
        Ok(self.take(N)?.try_into().expect("fixed field"))
    }

    pub fn u16(&mut self) -> Result<u16> {
        Ok(u16::from_be_bytes(self.fixed()?))
    }

    pub fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_be_bytes(self.fixed()?))
    }

    pub fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_be_bytes(self.fixed()?))
    }

    pub fn id(&mut self) -> Result<NonZeroU128> {
        NonZeroU128::new(u128::from_be_bytes(self.fixed()?)).ok_or(Error::Invalid)
    }

    pub fn blob(&mut self) -> Result<&'a [u8]> {
        let n = self.u32()?;
        self.take(n as usize)
    }

    pub fn finish(self) -> Result<()> {
        if !self.0.is_empty() {
            return Err(Error::Invalid);
        }
        Ok(())
    }
}

mod tests;
