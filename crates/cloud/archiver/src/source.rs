//! Per-voter immutable spool. A trusted supervisor fences the directory.
//! Inventory is for capacity only. No directory scan can select a watermark.
use super::*;
use std::{
    fs::{self, File},
    io::{self, Read, Write},
    os::unix::fs::{DirBuilderExt, MetadataExt},
    path::{Path, PathBuf},
};
use tempfile::NamedTempFile;

const HEADER: &str = "source";
const MAX_FILES: u32 = 65_536;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Budget {
    /// Physical object files, including orphans. The root identity is fixed.
    pub files: u32,
    /// Raw file lengths. Filesystem metadata and free-space margin are extra.
    pub bytes: u64,
}
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Occupancy {
    pub files: u32,
    pub bytes: u64,
}

impl Occupancy {
    fn charge(&mut self, size: u64, budget: Budget) -> Result<()> {
        if self.files >= budget.files || size > budget.bytes - self.bytes {
            return Err(Error::Capacity);
        }
        self.files += 1;
        self.bytes += size;
        Ok(())
    }
}

#[derive(Clone)]
pub(super) struct Reader {
    root: PathBuf,
    pub member: Identity,
}
pub struct Source {
    pub(super) reader: Reader,
    _lock: File,
    budget: Budget,
    used: Occupancy,
    latest: Option<(Plan, Digest)>,
    inventory: segment::Inventory,
}

fn header(member: Identity) -> Vec<u8> {
    let mut bytes = b"AHASRC01".to_vec();
    for id in [member.deployment, member.node, member.volume_incarnation] {
        bytes.extend(id.get().to_be_bytes());
    }
    bytes
}

fn sync_dir(root: &Path) -> io::Result<()> {
    File::open(root).and_then(|file| file.sync_all())
}

pub(super) fn publish(root: &Path, path: &Path, body: &[u8]) -> io::Result<()> {
    let mut tmp = NamedTempFile::new_in(root)?;
    tmp.write_all(body)
        .and_then(|()| tmp.as_file().sync_all())
        .and_then(|()| tmp.persist_noclobber(path).map_err(|e| e.error))
        .and_then(|_| sync_dir(root))
}

fn regular(path: &Path) -> io::Result<u64> {
    let meta = fs::symlink_metadata(path)?;
    if !meta.is_file() || meta.nlink() != 1 || meta.mode() & 0o077 != 0 {
        return Err(io::ErrorKind::InvalidData.into());
    }
    Ok(meta.len())
}

fn exact(path: &Path, n: usize) -> io::Result<(File, Vec<u8>)> {
    if regular(path)? != n as u64 {
        return Err(io::ErrorKind::InvalidData.into());
    }
    let mut bytes = vec![0; n];
    File::open(path).and_then(|mut file| file.read_exact(&mut bytes).map(|()| (file, bytes)))
}

fn private(root: &Path) -> Result<()> {
    let meta = root.symlink_metadata().map_err(|_| Error::Directory)?;
    if !meta.is_dir() || meta.mode() & 0o077 != 0 {
        return Err(Error::Directory);
    }
    Ok(())
}

impl Reader {
    pub(super) fn path(&self, key: &str) -> PathBuf {
        let name: String = image_digest(key.as_bytes())
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        self.root.join(name)
    }

    fn identify(&self) -> Result<File> {
        private(&self.root)?;
        let expected = header(self.member);
        let (file, raw) =
            exact(&self.root.join(HEADER), expected.len()).map_err(|_| Error::Directory)?;
        if raw != expected {
            return Err(Error::Identity);
        }
        Ok(file)
    }
}
impl Get for Reader {
    fn get_exact(&mut self, key: &str, n: usize) -> std::result::Result<Vec<u8>, Fault> {
        if !(1..=MAX_PAYLOAD).contains(&n) {
            return Err(Fault::Throttled);
        }
        self.identify().map_err(|_| Fault::Credentials)?;
        exact(&self.path(key), n)
            .map(|(_, bytes)| bytes)
            .map_err(|e| match e.kind() {
                io::ErrorKind::NotFound => Fault::Missing,
                _ => Fault::Unavailable,
            })
    }
}

fn validate(root: &Path, budget: Budget) -> Result<()> {
    if !root.is_absolute() || root.file_name().is_none() || root.as_os_str().len() > 4096 {
        return Err(Error::Directory);
    }
    if !(1..=MAX_FILES).contains(&budget.files) || budget.bytes == 0 {
        return Err(Error::Capacity);
    }
    Ok(())
}

impl Source {
    /// A new, private directory under a trusted parent on a local filesystem.
    pub fn create(root: &Path, member: Identity, budget: Budget) -> Result<Self> {
        validate(root, budget)?;
        fs::DirBuilder::new()
            .mode(0o700)
            .create(root)
            .and_then(|()| publish(root, &root.join(HEADER), &header(member)))
            .and_then(|()| sync_dir(root.parent().expect("checked root")))
            .map_err(|_| Error::Directory)?;
        Self::open(root, member, budget)
    }

    /// Strict restart. Charge even unreferenced and interrupted local files.
    pub fn open(root: &Path, member: Identity, budget: Budget) -> Result<Self> {
        validate(root, budget)?;
        let reader = Reader {
            root: root.to_path_buf(),
            member,
        };
        let lock = reader.identify()?;
        lock.try_lock().map_err(|_| Error::Busy)?;
        let used = inventory(root, budget)?;
        Ok(Self {
            reader,
            _lock: lock,
            budget,
            used,
            latest: None,
            inventory: segment::Inventory::default(),
        })
    }

    pub fn occupancy(&self) -> Occupancy {
        self.used
    }

    /// Recheck a pinned source in isolation after a restart. The supplied
    /// custody record must come from the independently ordered controller.
    pub fn confirm(&self, pair: Pair, fresh: impl Machine) -> Result<Retained> {
        let origin = self.reader.member;
        if !pair.holders.contains(&origin) {
            return Err(Error::Identity);
        }
        let permit = transfer::Permit::default();
        let mut local = self.reader.clone();
        let mut read = transfer::Input::new(&mut local, &permit);
        if pair.plan.depth() != 0 {
            return Err(Error::Dependency);
        }
        let proof = pair.reopen(&mut read, fresh, None)?.proof;
        Ok(Retained {
            origin,
            plan: pair.plan,
            proof,
            cost: read.cost(),
        })
    }

    /// Re-verify a pinned segment after a restart, before extending it.
    /// Never select a predecessor by scanning the directory.
    pub fn resume<M: Machine>(
        &mut self,
        chain: &[Pair],
        mut fresh: impl FnMut(Plan) -> Result<M>,
    ) -> Result<Retained> {
        self.latest = None;
        let origin = self.reader.member;
        let pair = segment::endpoint(chain)?;
        if !pair.holders.contains(&origin) {
            return Err(Error::Identity);
        }
        let permit = transfer::Permit::default();
        let mut local = self.reader.clone();
        let mut read = transfer::Input::new(&mut local, &permit);
        let (result, inventory) = segment::assemble(chain, &mut read, &mut fresh)?;
        self.latest = Some((pair.plan, result.proof.commitment()));
        self.inventory = inventory;
        Ok(Retained {
            origin,
            plan: pair.plan,
            proof: result.proof,
            cost: read.cost(),
        })
    }

    /// Run this on each holder's local staging lane, before allowing the
    /// original committed suffix to be reclaimed. Contains no remote I/O.
    pub fn retain(
        &mut self,
        plan: Plan,
        image: &[u8],
        entries: &[Entry],
        fresh: impl Machine,
    ) -> Result<Retained> {
        self.retain_within(plan, image, entries, fresh, self.budget)
    }

    /// Cap this attempt's *cumulative* raw bytes and object count. This
    /// prevents a restarted or retried plan from consuming a later window's
    /// reservation. Existing pages can be reverified even with zero headroom.
    /// A larger grant cannot expand the original source partition.
    pub fn retain_within(
        &mut self,
        plan: Plan,
        image: &[u8],
        entries: &[Entry],
        fresh: impl Machine,
        grant: Budget,
    ) -> Result<Retained> {
        let origin = self.reader.member;
        if !plan.allows(origin) {
            return Err(Error::Identity);
        }
        let mut reader = self.reader.clone();
        let permit = transfer::Permit::default();
        let mut read = transfer::Input::new(&mut reader, &permit);
        if let Some(previous) = plan.window.prior_commitment() {
            let (held, commitment) = self.latest.ok_or(Error::Dependency)?;
            if held != plan && commitment != previous {
                return Err(Error::Dependency);
            }
            self.inventory
                .audit(plan, &mut read)
                .map_err(transfer::local)?;
        }
        let mut target = Local::limited(self, grant)?;
        let mut write = transfer::Output::new(&mut target, &permit);
        let proof = plan
            .window
            .archive(image, entries, &mut write, &mut read, fresh)?;
        let cost = write.cost(&read);
        self.latest = Some((plan, proof.commitment()));
        self.inventory.append(&proof);
        Ok(Retained {
            origin,
            plan,
            proof,
            cost,
        })
    }
}

pub(super) fn inventory(root: &Path, budget: Budget) -> Result<Occupancy> {
    let names = fs::read_dir(root).map_err(|_| Error::Directory)?;
    account(
        root,
        budget,
        &mut names.map(|item| item.map(|name| name.path())),
    )
}

pub(super) fn account(
    root: &Path,
    budget: Budget,
    paths: &mut dyn Iterator<Item = io::Result<PathBuf>>,
) -> Result<Occupancy> {
    let mut used = Occupancy::default();
    for name in paths {
        let path = name.map_err(|_| Error::Directory)?;
        if path != root.join(HEADER) {
            used.charge(regular(&path).map_err(|_| Error::Directory)?, budget)?;
        }
    }
    Ok(used)
}

pub(super) struct Local<'a>(&'a mut Source, Budget);

impl<'a> Local<'a> {
    pub(super) fn limited(source: &'a mut Source, grant: Budget) -> Result<Self> {
        let budget = Budget {
            bytes: source.budget.bytes.min(grant.bytes),
            files: source.budget.files.min(grant.files),
        };
        if source.used.bytes > budget.bytes || source.used.files > budget.files {
            return Err(Error::Capacity);
        }
        Ok(Self(source, budget))
    }
}
impl Create for Local<'_> {
    fn create_if_absent(
        &mut self,
        key: &str,
        bytes: &[u8],
    ) -> std::result::Result<Creation, Fault> {
        self.put(key, bytes, sync_dir, publish)
    }
}

impl Local<'_> {
    // Keep system calls separately injectable. A failed directory flush
    // cannot be treated as a successful conditional write, even on retry.
    pub(super) fn put(
        &mut self,
        key: &str,
        bytes: &[u8],
        flush: fn(&Path) -> io::Result<()>,
        create: fn(&Path, &Path, &[u8]) -> io::Result<()>,
    ) -> std::result::Result<Creation, Fault> {
        if !(1..=MAX_PAYLOAD).contains(&bytes.len()) {
            return Err(Fault::Throttled);
        }
        self.0.reader.identify().map_err(|_| Fault::Credentials)?;
        let path = self.0.reader.path(key);
        if path.try_exists().map_err(|_| Fault::Unavailable)? {
            // A crash after linking and before directory fsync can leave
            // a visible name. Make that name durable before readback.
            flush(&self.0.reader.root).map_err(|_| Fault::Unavailable)?;
            return Ok(Creation::Exists);
        }
        self.0
            .used
            .charge(bytes.len() as u64, self.1)
            .map_err(|_| Fault::Throttled)?;
        // Do not refund ambiguous writes. A fenced restart inventories the
        // real files without assigning them any authority.
        create(&self.0.reader.root, &path, bytes).map_err(|_| Fault::Unavailable)?;
        Ok(Creation::Created)
    }
}
