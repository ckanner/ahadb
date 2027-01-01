//! Test-only observation and fault injection around the actual local object store.
use async_trait::async_trait;
use futures_util::stream::{self, BoxStream};
use object_store::local::LocalFileSystem;
use object_store::path::Path;
use object_store::{
    CopyOptions, Error, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta,
    ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult, Result,
};
use std::fmt;
use std::sync::{Arc, Mutex};
use tokio::sync::Notify;

pub const WRITE_FAULT: &str = "ahadb forced object write failure";
pub const READ_FAULT: &str = "ahadb forced object read failure";

#[derive(Clone, Copy, Debug, Eq, PartialEq, Default)]
pub enum Mode {
    #[default]
    Open,
    DenyGet,
    DenyReads,
    DenyMutations,
    Offline,
}

#[derive(Debug, Default)]
pub struct Events {
    pub reads: Vec<String>,
    pub denied: Vec<String>,
    pub mutations: Vec<String>,
    pub published: Vec<String>,
}

#[derive(Debug, Default)]
struct State {
    mode: Mode,
    pause: bool,
    events: Events,
}

#[derive(Debug)]
pub struct Gate {
    disk: LocalFileSystem,
    state: Mutex<State>,
    pub blocked_put: Notify,
    pub resume_put: Notify,
}

impl Gate {
    pub fn at(root: &std::path::Path) -> Arc<Self> {
        Arc::new(Self {
            disk: LocalFileSystem::new_with_prefix(root)
                .unwrap()
                .with_fsync(true),
            state: Mutex::default(),
            blocked_put: Notify::new(),
            resume_put: Notify::new(),
        })
    }

    pub fn phase(&self, mode: Mode) {
        let mut state = self.state.lock().unwrap();
        state.mode = mode;
        state.events = Events::default();
    }

    pub fn take(&self) -> Events {
        std::mem::take(&mut self.state.lock().unwrap().events)
    }

    pub fn pause_next_put(&self) {
        self.state.lock().unwrap().pause = true;
    }

    fn read(&self, op: &str, path: Option<&Path>) -> Result<()> {
        let mut state = self.state.lock().unwrap();
        let event = format!("{op} {}", path.map_or("", |p| p.as_ref()));
        state.events.reads.push(event.clone());
        if matches!(state.mode, Mode::DenyReads | Mode::Offline)
            || (state.mode == Mode::DenyGet && op == "GET")
        {
            state.events.denied.push(event);
            return Err(Error::Generic {
                store: "SlateDB readiness probe",
                source: Box::new(std::io::Error::other(READ_FAULT)),
            });
        }
        Ok(())
    }

    fn mutation(&self, op: &str, path: &Path) -> Result<()> {
        let mut state = self.state.lock().unwrap();
        let event = format!("{op} {path}");
        state.events.mutations.push(event.clone());
        if matches!(state.mode, Mode::DenyMutations | Mode::Offline) {
            state.events.denied.push(event);
            return Err(Error::Generic {
                store: "SlateDB readiness probe",
                source: Box::new(std::io::Error::other(WRITE_FAULT)),
            });
        }
        Ok(())
    }
}

impl fmt::Display for Gate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("gated local object store")
    }
}

#[async_trait]
impl ObjectStore for Gate {
    async fn put_opts(
        &self,
        path: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        self.mutation("PUT", path)?;
        let pause = std::mem::take(&mut self.state.lock().unwrap().pause);
        if pause {
            self.blocked_put.notify_one();
            self.resume_put.notified().await;
        }
        let result = self.disk.put_opts(path, payload, opts).await?;
        self.state
            .lock()
            .unwrap()
            .events
            .published
            .push(path.to_string());
        Ok(result)
    }

    async fn put_multipart_opts(
        &self,
        path: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.mutation("MULTIPART", path)?;
        self.disk.put_multipart_opts(path, opts).await
    }

    async fn get_opts(&self, path: &Path, options: GetOptions) -> Result<GetResult> {
        self.read("GET", Some(path))?;
        self.disk.get_opts(path, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        match self.mutation("DELETE", &Path::default()) {
            Ok(()) => self.disk.delete_stream(locations),
            Err(error) => Box::pin(stream::once(async { Err(error) })),
        }
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        match self.read("LIST", prefix) {
            Ok(()) => self.disk.list(prefix),
            Err(error) => Box::pin(stream::once(async { Err(error) })),
        }
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.read("LIST", prefix)?;
        self.disk.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.mutation("COPY", to)?;
        self.disk.copy_opts(from, to, options).await
    }
}
