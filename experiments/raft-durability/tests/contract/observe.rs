//! Observe real write and sync completions on the upstream default file system.
//! Test-only. No file bytes, buffering policy or allocation calls are replaced.
use crate::engine::env::{DefaultFileSystem as Native, FileSystem, Handle, Permission, WriteExt};
use std::io::{self, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

#[derive(Debug, Eq, PartialEq)]
pub(super) enum Event {
    Wrote(PathBuf, u64, usize),
    Synced(PathBuf),
    Injected(PathBuf),
}

#[derive(Default)]
struct Trace {
    events: Vec<Event>,
    fail_next_append_sync: bool,
}

#[derive(Clone, Default)]
pub(super) struct Observer(Arc<Mutex<Trace>>);

impl Observer {
    pub fn take(&self) -> Vec<Event> {
        std::mem::take(&mut self.0.lock().unwrap().events)
    }

    pub fn fail_once(&self) {
        self.0.lock().unwrap().fail_next_append_sync = true;
    }

    pub fn disarm(&self) -> bool {
        std::mem::take(&mut self.0.lock().unwrap().fail_next_append_sync)
    }

    fn wrap(&self, path: &Path, file: <Native as FileSystem>::Handle) -> ObservedHandle {
        ObservedHandle {
            file: Arc::new(file),
            path: path.to_path_buf(),
            observer: self.clone(),
        }
    }
}

pub(super) struct ObservedHandle {
    file: Arc<<Native as FileSystem>::Handle>,
    path: PathBuf,
    observer: Observer,
}

impl ObservedHandle {
    fn record(&self, event: Event) {
        self.observer.0.lock().unwrap().events.push(event);
    }
}

impl Handle for ObservedHandle {
    fn truncate(&self, offset: usize) -> io::Result<()> {
        self.file.truncate(offset)
    }

    fn file_size(&self) -> io::Result<usize> {
        self.file.file_size()
    }

    fn sync(&self) -> io::Result<()> {
        if self.path.extension().is_some_and(|ext| ext == "raftlog")
            && std::mem::take(&mut self.observer.0.lock().unwrap().fail_next_append_sync)
        {
            self.record(Event::Injected(self.path.clone()));
            return Err(io::Error::other("ahadb injected append sync failure"));
        }
        self.file.sync()?;
        self.record(Event::Synced(self.path.clone()));
        Ok(())
    }
}

pub(super) struct ObservedWriter {
    writer: <Native as FileSystem>::Writer,
    handle: Arc<ObservedHandle>,
}

impl Write for ObservedWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let offset = self.writer.stream_position()?;
        let n = self.writer.write(bytes)?;
        self.handle
            .record(Event::Wrote(self.handle.path.clone(), offset, n));
        Ok(n)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.writer.flush()
    }
}

impl Seek for ObservedWriter {
    fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
        self.writer.seek(pos)
    }
}

impl WriteExt for ObservedWriter {
    fn truncate(&mut self, offset: usize) -> io::Result<()> {
        self.writer.truncate(offset)
    }

    fn allocate(&mut self, offset: usize, size: usize) -> io::Result<()> {
        self.writer.allocate(offset, size)
    }
}

impl FileSystem for Observer {
    type Handle = ObservedHandle;
    type Reader = <Native as FileSystem>::Reader;
    type Writer = ObservedWriter;

    fn create<P: AsRef<Path>>(&self, path: P) -> io::Result<Self::Handle> {
        Ok(self.wrap(path.as_ref(), Native.create(&path)?))
    }

    fn open<P: AsRef<Path>>(&self, path: P, perm: Permission) -> io::Result<Self::Handle> {
        Ok(self.wrap(path.as_ref(), Native.open(&path, perm)?))
    }

    fn delete<P: AsRef<Path>>(&self, path: P) -> io::Result<()> {
        Native.delete(path)
    }

    fn rename<P: AsRef<Path>>(&self, src: P, dst: P) -> io::Result<()> {
        Native.rename(src, dst)
    }

    fn new_reader(&self, handle: Arc<Self::Handle>) -> io::Result<Self::Reader> {
        Native.new_reader(handle.file.clone())
    }

    fn new_writer(&self, handle: Arc<Self::Handle>) -> io::Result<Self::Writer> {
        Ok(ObservedWriter {
            writer: Native.new_writer(handle.file.clone())?,
            handle,
        })
    }
}
