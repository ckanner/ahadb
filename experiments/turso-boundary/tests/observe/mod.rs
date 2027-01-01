//! A test-only observer around the unmodified Turso 0.8.4 storage implementation.

use std::{
    collections::HashSet,
    sync::{Arc, Condvar, Mutex},
    thread::{self, ThreadId},
};

use turso_core::{
    CheckpointResult, Completion, Database, File, IO, OpenFlags, OpenOptions, PlatformIO, Result,
    SqliteDialect,
    io::FileSyncType,
    mvcc::{
        database::{LogRecord, RowVersion},
        persistent_storage::{
            DurableStorage, LogicalLogTruncateOutcome, Storage,
            logical_log::{LogHeader, LogTxFrameInfo, OnSerializationComplete},
        },
    },
    storage::sqlite3_ondisk::DatabaseHeader,
};

#[derive(Debug, Default)]
pub struct Observations {
    pub frames: Vec<(LogTxFrameInfo, Vec<u8>)>,
    pub write_completions: usize,
    pub advances: usize,
    pub syncs: usize,
    pub discards: usize,
}

#[derive(Debug)]
pub struct Recorder {
    storage: Arc<dyn DurableStorage>,
    pub seen: Mutex<Observations>,
    required_writers: usize,
    preparing: Mutex<HashSet<ThreadId>>,
    all_preparing: Condvar,
}

impl Recorder {
    pub fn open(path: &str, required_writers: usize) -> (Arc<Database>, Arc<Self>) {
        let io: Arc<dyn IO> = Arc::new(PlatformIO::new().unwrap());
        let log = io
            .open_file(&format!("{path}-log"), OpenFlags::default(), false)
            .unwrap();
        let recorder = Arc::new(Self {
            storage: Arc::new(Storage::new(log, io.clone(), None)),
            seen: Mutex::default(),
            required_writers,
            preparing: Mutex::default(),
            all_preparing: Condvar::new(),
        });
        let options = OpenOptions::new(Arc::new(SqliteDialect))
            .durable_storage(recorder.clone() as Arc<dyn DurableStorage>);
        let db = Database::open(io, path, options).unwrap();
        recorder.set_checkpoint_threshold(-1);
        (db, recorder)
    }

    pub fn preparing(&self) -> HashSet<ThreadId> {
        self.preparing.lock().unwrap().clone()
    }

    // Never block inside log_tx's callback. The independent transaction must
    // reach row preparation itself, before the group leader serializes frames.
    fn wait_for_writers(&self) {
        if self.required_writers == 0 {
            return;
        }
        let mut writers = self.preparing.lock().unwrap();
        if !writers.insert(thread::current().id()) {
            return;
        }
        self.all_preparing.notify_all();
        let (writers, _) = self
            .all_preparing
            .wait_timeout_while(writers, super::STEP_TIMEOUT, |seen| {
                seen.len() < self.required_writers
            })
            .unwrap();
        assert_eq!(
            writers.len(),
            self.required_writers,
            "commit preparation timed out"
        );
    }
}

impl DurableStorage for Recorder {
    fn serialize_row_version(
        &self,
        record: &mut LogRecord,
        version: &RowVersion,
        extension: Option<&[u8]>,
    ) -> Result<()> {
        self.wait_for_writers();
        self.storage
            .serialize_row_version(record, version, extension)
    }

    fn log_tx(
        &self,
        record: LogRecord,
        callback: OnSerializationComplete<'_>,
    ) -> Result<(Completion, u64)> {
        assert_eq!(self.preparing.lock().unwrap().len(), self.required_writers);
        self.storage.log_tx(
            record,
            Some(&|bytes, info| {
                self.seen
                    .lock()
                    .unwrap()
                    .frames
                    .push((info, bytes.as_slice().to_vec()));
                if let Some(callback) = callback {
                    callback(bytes, info)?;
                }
                Ok(())
            }),
        )
    }

    fn on_log_write_complete(&self) -> Result<Completion> {
        self.seen.lock().unwrap().write_completions += 1;
        self.storage.on_log_write_complete()
    }

    fn sync(&self, kind: FileSyncType) -> Result<Completion> {
        self.seen.lock().unwrap().syncs += 1;
        self.storage.sync(kind)
    }

    fn advance_logical_log_offset_after_success(&self, bytes: u64) -> Result<()> {
        self.storage
            .advance_logical_log_offset_after_success(bytes)?;
        self.seen.lock().unwrap().advances += 1;
        Ok(())
    }

    fn discard_pending_log_write(&self) -> Result<()> {
        self.seen.lock().unwrap().discards += 1;
        self.storage.discard_pending_log_write()
    }

    fn serialize_database_header(
        &self,
        record: &mut LogRecord,
        header: &DatabaseHeader,
    ) -> Result<()> {
        self.storage.serialize_database_header(record, header)
    }

    fn upgrade_header_for_log_tx(&self, record: &LogRecord) -> Result<Option<Completion>> {
        self.storage.upgrade_header_for_log_tx(record)
    }

    fn update_header(&self) -> Result<Completion> {
        self.storage.update_header()
    }

    fn truncate(&self, checkpoint: u64) -> Result<(Completion, LogicalLogTruncateOutcome)> {
        self.storage.truncate(checkpoint)
    }

    fn reset_to_fresh_header(&self) -> Result<Completion> {
        self.storage.reset_to_fresh_header()
    }

    fn get_logical_log_file(&self) -> Arc<dyn File> {
        self.storage.get_logical_log_file()
    }

    fn logical_log_offset(&self) -> u64 {
        self.storage.logical_log_offset()
    }

    fn should_checkpoint(&self) -> bool {
        self.storage.should_checkpoint()
    }

    fn set_checkpoint_threshold(&self, bytes: i64) {
        self.storage.set_checkpoint_threshold(bytes);
    }

    fn checkpoint_threshold(&self) -> i64 {
        self.storage.checkpoint_threshold()
    }

    fn restore_logical_log_state_after_recovery(&self, offset: u64, crc: u32) {
        self.storage
            .restore_logical_log_state_after_recovery(offset, crc)
    }

    fn set_header(&self, header: LogHeader) {
        self.storage.set_header(header)
    }

    fn on_checkpoint_start(&self) -> Result<()> {
        self.storage.on_checkpoint_start()
    }

    fn on_checkpoint_end(&self, result: Result<&CheckpointResult>) -> Result<()> {
        self.storage.on_checkpoint_end(result)
    }
}
