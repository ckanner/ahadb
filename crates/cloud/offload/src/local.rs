//! A dedicated protected local authority for one register. Provision on a
//! separate trusted volume, outside every voter, spool and object directory.
//! An external witness still fences rollback. Never infer state by listing.
use super::*;
use std::{
    fs::{self, File},
    io::{self, Read, Write},
    os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
};

const HEAD: &str = "approved";
const STAGE: &str = "staging";

pub struct Local {
    root: PathBuf,
    directory: File,
}

fn private(root: &Path) -> io::Result<fs::Metadata> {
    let meta = root.symlink_metadata()?;
    if !meta.is_dir() || meta.mode() & 0o077 != 0 {
        return Err(io::ErrorKind::PermissionDenied.into());
    }
    Ok(meta)
}

pub(super) fn regular(path: &Path) -> io::Result<Option<usize>> {
    let meta = match path.symlink_metadata() {
        Ok(meta) => meta,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e),
    };
    if !meta.is_file()
        || meta.nlink() != 1
        || meta.mode() & 0o077 != 0
        || meta.len() > journal::LIMIT as u64
    {
        return Err(io::ErrorKind::PermissionDenied.into());
    }
    Ok(Some(meta.len() as usize))
}

fn clear_stage(path: &Path) -> io::Result<()> {
    if regular(path)?.is_some() {
        fs::remove_file(path)
    } else {
        Ok(())
    }
}

impl Local {
    pub fn open(root: &Path, create: bool) -> Result<Self> {
        if !root.is_absolute() || root.file_name().is_none() {
            return Err(Error::Storage);
        }
        if create {
            fs::DirBuilder::new()
                .mode(0o700)
                .create(root)
                .and_then(|()| File::open(root.parent().unwrap()))
                .and_then(|parent| parent.sync_all())
                .map_err(|_| Error::Storage)?;
        }
        let directory = private(root)
            .and_then(|_| File::open(root))
            .and_then(|dir| dir.try_lock().map(|()| dir).map_err(io::Error::from))
            .and_then(|dir| dir.sync_all().map(|()| dir))
            .map_err(|_| Error::Storage)?;
        let local = Self {
            root: root.to_path_buf(),
            directory,
        };
        if local.read()?.is_none() != create {
            return Err(Error::Evidence);
        }
        Ok(local)
    }

    fn load(&self) -> io::Result<Option<Vec<u8>>> {
        let unchanged = self.directory.metadata().and_then(|held| {
            private(&self.root).map(|here| (here.dev(), here.ino()) == (held.dev(), held.ino()))
        })?;
        if !unchanged {
            return Err(io::ErrorKind::InvalidData.into());
        }
        let head = self.root.join(HEAD);
        let Some(len) = regular(&head)? else {
            return Ok(None);
        };
        let mut bytes = vec![0; len];
        File::open(head)
            .and_then(|mut file| file.read_exact(&mut bytes))
            .map(|()| Some(bytes))
    }

    pub(super) fn commit(
        &mut self,
        prior: Option<&[u8]>,
        next: &[u8],
        sync: &mut dyn FnMut(&File) -> io::Result<()>,
    ) -> io::Result<()> {
        if next.len() > journal::LIMIT || self.load()?.as_deref() != prior {
            return Err(io::ErrorKind::InvalidData.into());
        }
        // Only our known private staging name may be discarded. It has no
        // authority, even after a crash between file sync and rename.
        let stage = self.root.join(STAGE);
        clear_stage(&stage)?;
        File::options()
            .create_new(true)
            .write(true)
            .mode(0o600)
            .open(&stage)
            .and_then(|mut file| file.write_all(next).and_then(|()| sync(&file)))?;
        fs::rename(&stage, self.root.join(HEAD)).and_then(|()| sync(&self.directory))
    }
}

impl Authority for Local {
    fn read(&self) -> Result<Option<Vec<u8>>> {
        self.load().map_err(|_| Error::Storage)
    }
    fn compare_exchange(&mut self, prior: Option<&[u8]>, next: &[u8]) -> Result<()> {
        self.commit(prior, next, &mut File::sync_all)
            .map_err(|_| Error::Storage)
    }
}
