//! Files are private to the allocating process. A volume root is an
//! exclusive lock domain even while the inner engine is still opening.
use crate::roll::Reservation;
use crate::{Error, Result};
use std::ffi::OsString;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;

// All phases share one barrier implementation, including local error paths.
pub(super) type Barrier<'a> = &'a mut dyn FnMut(&File) -> io::Result<()>;

pub(super) const LOG: &str = "log";
pub(super) const HEAD: &str = "checkpoint";
const PENDING: &str = "pending";

pub(super) struct Directory {
    pub(super) root: PathBuf,
    pub(super) lock: Arc<File>,
    pub(super) reserved: Option<Arc<Reservation>>,
    pub(super) active: Option<u64>,
}

impl Directory {
    pub(super) fn acquire(root: &Path, fresh: bool) -> Result<Self> {
        if !root.is_absolute() || root.file_name().is_none() || root.to_str().is_none() {
            return Err(Error::Path);
        }
        // A trailing slash or "/." would make lstat follow a final symlink.
        let root: PathBuf = root.components().collect();
        if fresh {
            fs::DirBuilder::new().mode(0o700).create(&root)?;
        }
        if !root.symlink_metadata()?.is_dir() {
            return Err(Error::Mismatch);
        }
        Self::lock(root)
    }

    pub(super) fn lock(root: PathBuf) -> Result<Self> {
        let lock = File::open(&root)?;
        lock.try_lock().map_err(io::Error::from)?;
        Ok(Self {
            root,
            lock: Arc::new(lock),
            reserved: None,
            active: None,
        })
    }

    pub(super) fn log(&self) -> PathBuf {
        self.base(self.active).join(LOG)
    }

    pub(super) fn check_layout(&self) -> Result<()> {
        if self.active.is_some() || self.reserved.is_some() {
            return self.rolled_layout();
        }
        let entries = fs::read_dir(&self.root)?;
        self.validate_names(&mut entries.map(|item| item.map(|entry| entry.file_name())))
    }

    pub(super) fn validate_names(
        &self,
        entries: &mut dyn Iterator<Item = io::Result<OsString>>,
    ) -> Result<()> {
        let mut count = 0;
        for item in entries {
            let name = item?;
            if name != LOG && name != HEAD {
                return Err(Error::Mismatch);
            }
            count += 1;
        }
        if count != 2 || !self.log().symlink_metadata()?.is_dir() {
            return Err(Error::Mismatch);
        }
        Ok(())
    }

    pub(super) fn read(&self, size: usize) -> Result<Vec<u8>> {
        let path = self.root.join(HEAD);
        let meta = path.symlink_metadata()?;
        if !meta.is_file() || meta.nlink() != 1 || meta.len() != size as u64 {
            return Err(Error::Mismatch);
        }
        Self::read_limited(&path, size)
    }

    pub(super) fn read_limited(path: &Path, size: usize) -> Result<Vec<u8>> {
        let mut bytes = Vec::with_capacity(size);
        File::open(path)?
            .take(size as u64 + 1)
            .read_to_end(&mut bytes)?;
        Ok(bytes)
    }

    // Do not remove a failed candidate. Recovery must see interrupted work.
    pub(super) fn publish(&self, bytes: &[u8], sync: Barrier<'_>) -> Result<()> {
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(self.root.join(PENDING))?;
        self.replace(file, bytes, sync)
    }

    pub(super) fn replace(&self, mut file: File, bytes: &[u8], sync: Barrier<'_>) -> Result<()> {
        file.write_all(bytes)?;
        sync(&file)?;
        fs::rename(self.root.join(PENDING), self.root.join(HEAD))?;
        sync(&self.lock)?;
        Ok(())
    }

    fn sync_path(path: &Path, sync: Barrier<'_>) -> Result<()> {
        let file = File::open(path)?;
        sync(&file)?;
        Ok(())
    }

    pub(super) fn sync_parent(&self, sync: Barrier<'_>) -> Result<()> {
        let parent = self.root.parent().expect("named absolute root");
        Self::sync_path(parent, sync)
    }

    // An interrupted rename may have become visible before directory sync.
    // Only seal the exact validated image, never a stale or synthetic one.
    pub(super) fn seal(&self, sync: Barrier<'_>) -> Result<()> {
        Self::sync_path(&self.root.join(HEAD), sync)?;
        sync(&self.lock)?;
        self.sync_parent(sync)
    }
}
