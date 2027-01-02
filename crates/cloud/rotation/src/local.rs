//! Strict independent local authority for a single installation. Require
//! private parents and a trusted filesystem with atomic same-directory rename.
use super::*;
use std::fs::{self, File};
use std::io::{self, Read, Write};
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt};

const HEAD: &str = "progress";
const STAGED: &str = "progress.pending";

/// Durable single-process witness backend. A supervising allocator may
/// wrap it in an audited Authority, preserving exclusive access and CAS
/// ordering. The directory requires independent allocation and fencing.
pub struct Store {
    path: PathBuf,
    directory: File,
}

/// The same exclusive filesystem protocol with the signed record width.
/// Reopening a direct-mode record in this profile is never an upgrade.
pub struct SignedStore(Store);

fn address(p: &Path) -> Result<PathBuf> {
    let path: PathBuf = p.components().collect();
    if !path.is_absolute() || path.file_name().is_none() {
        return Err(Error::Invalid);
    }
    let parent = path.parent().unwrap().canonicalize()?;
    Ok(parent.join(path.file_name().unwrap()))
}

impl Store {
    pub fn open(root: PathBuf, data: &Path, create: bool) -> Result<Self> {
        let path = address(&root)?;
        let data = address(data)?;
        if path.starts_with(&data) || data.starts_with(&path) {
            return Err(Error::Invalid);
        }
        if create {
            fs::DirBuilder::new()
                .mode(0o700)
                .create(&path)
                .and_then(|()| File::open(path.parent().unwrap()))
                .and_then(|d| d.sync_all())?;
        }
        if !path.symlink_metadata()?.is_dir() {
            return Err(Error::Invalid);
        }
        let directory = File::open(&path)
            .and_then(|file| file.try_lock().map(|()| file).map_err(io::Error::from))?;
        Ok(Self { path, directory })
    }

    fn entries(&self) -> io::Result<Vec<fs::DirEntry>> {
        let held = self.directory.metadata().and_then(|d| {
            self.path
                .symlink_metadata()
                .map(|p| (p.ino(), p.dev()) == (d.ino(), d.dev()))
        })?;
        if !held {
            return Err(io::Error::other("authority path was replaced"));
        }
        fs::read_dir(&self.path).and_then(|d| d.take(2).collect())
    }

    fn read<const N: usize>(&self) -> Result<Option<[u8; N]>> {
        let entries = self.entries()?;
        let Some(item) = entries.first() else {
            return Ok(None);
        };
        if entries.len() != 1 || item.file_name() != HEAD {
            return Err(Error::Invalid);
        }
        item.metadata().map_err(Error::from).and_then(|info| {
            if !info.is_file() || info.nlink() != 1 || info.len() != N as u64 {
                return Err(Error::Invalid);
            }
            let mut bytes = [0; N];
            File::open(item.path())
                .and_then(|mut f| f.read_exact(&mut bytes))
                .map(|()| Some(bytes))
                .map_err(Error::from)
        })
    }

    pub fn replace(
        &self,
        prior: Option<&Seal>,
        next: &Seal,
        sync: &mut dyn FnMut(&File) -> io::Result<()>,
    ) -> Result<()> {
        self.write(prior, next, sync)
    }

    fn write<const N: usize>(
        &self,
        prior: Option<&[u8; N]>,
        next: &[u8; N],
        sync: &mut dyn FnMut(&File) -> io::Result<()>,
    ) -> Result<()> {
        if self.read()?.as_ref() != prior {
            return Err(Error::Invalid);
        }
        let tmp = self.path.join(STAGED);
        File::options()
            .create_new(true)
            .write(true)
            .mode(0o600)
            .open(&tmp)
            .and_then(|mut out| out.write_all(next).and_then(|()| sync(&out)))?;
        fs::rename(tmp, self.path.join(HEAD)).and_then(|()| sync(&self.directory))?;
        if self.read()?.as_ref() != Some(next) {
            return Err(Error::Invalid);
        }
        Ok(())
    }
}

impl SignedStore {
    pub fn open(root: PathBuf, data: &Path, create: bool) -> Result<Self> {
        Store::open(root, data, create).map(Self)
    }
}

impl Authority<AttestedSeal> for SignedStore {
    fn load(&mut self) -> Result<Option<AttestedSeal>> {
        self.0.read()
    }
    fn compare_exchange(
        &mut self,
        prior: Option<&AttestedSeal>,
        next: &AttestedSeal,
    ) -> Result<()> {
        self.0.write(prior, next, &mut File::sync_all)
    }
}

impl Authority for Store {
    fn load(&mut self) -> Result<Option<Seal>> {
        self.read()
    }
    fn compare_exchange(&mut self, prior: Option<&Seal>, next: &Seal) -> Result<()> {
        self.replace(prior, next, &mut File::sync_all)
    }
}
