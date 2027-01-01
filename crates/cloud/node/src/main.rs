//! Standalone fixed-roster node. Configuration comes from a trusted, private
//! mount. Process output deliberately contains neither keys nor input bytes.
mod boot;
mod tests;

use ahadb_provision::{MAX_SPEC, pin, prepare};
use std::{
    ffi::OsString,
    fs::{File, OpenOptions},
    io::{Read, Write},
    os::unix::fs::OpenOptionsExt,
    path::Path,
    process::ExitCode,
};
use tokio::{
    signal::unix::{SignalKind, signal},
    sync::oneshot,
};

#[derive(Debug, PartialEq, Eq)]
enum Error {
    Usage,
    File,
    TooLarge,
    Document,
    Bind,
    Tls,
    Startup,
    Runtime,
    Signal,
}

type Result<T> = std::result::Result<T, Error>;

#[tokio::main(worker_threads = 2)]
async fn main() -> ExitCode {
    status(entry(&std::env::args_os().skip(1).collect::<Vec<_>>()).await)
}

fn status(done: Result<()>) -> ExitCode {
    match done {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("ahadb-node: {error:?}");
            ExitCode::FAILURE
        }
    }
}

async fn entry(args: &[OsString]) -> Result<()> {
    let [action, first, second] = args else {
        return Err(Error::Usage);
    };
    match action.to_str() {
        Some("prepare") => issue(Path::new(first), Path::new(second)),
        Some("serve") => serve(Path::new(first), Path::new(second), signals()).await,
        _ => Err(Error::Usage),
    }
}

fn load(path: &Path, limit: usize) -> Result<Vec<u8>> {
    let mut data = Vec::new();
    let file = File::open(path).map_err(|_| Error::File)?;
    file.take(limit as u64 + 1)
        .read_to_end(&mut data)
        .map_err(|_| Error::File)?;
    if data.len() > limit {
        return Err(Error::TooLarge);
    }
    Ok(data)
}

fn issue(input: &Path, output: &Path) -> Result<()> {
    let bytes = prepare(&load(input, MAX_SPEC)?).map_err(|_| Error::Document)?;
    let parent = Path::new(".").join(output.parent().unwrap_or(Path::new(".")));
    OpenOptions::new()
        .write(true)
        .mode(0o600)
        .create_new(true)
        .open(output)
        .and_then(|mut file| publish(&mut file, &bytes))
        .and_then(|()| File::open(parent))
        .and_then(|dir| dir.sync_all())
        .map_err(|_| Error::File)?;
    println!("AHADB_BUNDLE {}", hex::encode(pin(&bytes)));
    Ok(())
}

fn publish(file: &mut File, bytes: &[u8]) -> std::io::Result<()> {
    file.write_all(bytes)?;
    file.sync_all()
}

fn signals() -> Result<oneshot::Receiver<()>> {
    listen(SignalKind::terminate(), SignalKind::interrupt())
}

fn listen(terminate: SignalKind, interrupt: SignalKind) -> Result<oneshot::Receiver<()>> {
    let mut term = signal(terminate).map_err(|_| Error::Signal)?;
    let mut int = signal(interrupt).map_err(|_| Error::Signal)?;
    let (end, done) = oneshot::channel();
    tokio::spawn(async move {
        tokio::select! {
            _=term.recv()=>{},
            _=int.recv()=>{},
        }
        let _ = end.send(());
    });
    Ok(done)
}

async fn serve(root: &Path, data: &Path, shutdown: Result<oneshot::Receiver<()>>) -> Result<()> {
    let stop = shutdown?;
    let (site, connections) = boot::open(root, data).await?;
    let activity = site
        .run(connections, stop)
        .await
        .map_err(|_| Error::Runtime)?;
    println!(
        "AHADB_STOP ticks={} received={} queued={} skipped={}",
        activity.ticks, activity.received, activity.queued, activity.skipped
    );
    Ok(())
}
