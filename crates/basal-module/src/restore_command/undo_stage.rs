use std::fs;
use std::io::{self, ErrorKind};
use std::path::{Path, PathBuf};

use basal_core::run_log::check_fresh_migration_segment;
use rusqlite::Connection;

use crate::restore_lock::RestoreLock;

use super::super::super::inventory::undo_bindings::check_consume_stage_volume;
use super::super::super::stage::{open_immutable, open_regular};
use super::super::{LEASE_FILE, STORE_FILE, disk, file_location};

pub(in crate::restore_command) const RUN_LOG: &str = "run-log";
const EPOCH: &str = "e1";
const LOG_LOCK: &str = ".lock";
const FIRST_SEGMENT: &str = "0000000000000001.seg";
const SPARE_SEGMENT: &str = "0000000000000002.seg";
const FINISHED_ROOT: &[&str] = &[STORE_FILE, LEASE_FILE, RUN_LOG];
const PARTIAL_ROOT: &[&str] = &[
    STORE_FILE,
    LEASE_FILE,
    RUN_LOG,
    "store.db-wal",
    "store.db-shm",
    "store.db-journal",
];

pub(in crate::restore_command) struct Stage {
    files: Vec<PathBuf>,
    // Children precede their parents for both removal and sync.
    folders: Vec<PathBuf>,
}

impl Stage {
    pub(in crate::restore_command) fn partial(lock: &RestoreLock, path: &Path) -> io::Result<Self> {
        Self::read(lock, path, false)
    }

    pub(in crate::restore_command) fn complete(
        lock: &RestoreLock,
        path: &Path,
    ) -> io::Result<Self> {
        Self::read(lock, path, true)
    }

    fn read(lock: &RestoreLock, path: &Path, complete: bool) -> io::Result<Self> {
        check_folder(lock, path)?;
        let names = if complete {
            FINISHED_ROOT
        } else {
            PARTIAL_ROOT
        };
        let mut stage = Self {
            files: Vec::new(),
            folders: Vec::new(),
        };
        let mut log = None;
        for entry in entries(path, names, complete)? {
            if entry.ends_with(RUN_LOG) {
                log = Some(entry);
            } else {
                stage.read_file(entry)?;
            }
        }
        if let Some(log) = log {
            let conn = complete
                .then(|| open_immutable(&path.join(STORE_FILE)))
                .transpose()
                .map_err(|_| ErrorKind::InvalidData)?;
            stage.read_log(lock, &log, conn.as_ref())?;
        }
        stage.folders.push(path.to_owned());
        Ok(stage)
    }

    fn read_log(
        &mut self,
        lock: &RestoreLock,
        path: &Path,
        conn: Option<&Connection>,
    ) -> io::Result<()> {
        check_folder(lock, path)?;
        for entry in entries(path, &[LOG_LOCK, EPOCH], conn.is_some())? {
            if entry.ends_with(EPOCH) {
                check_folder(lock, &entry)?;
                for segment in entries(&entry, &[FIRST_SEGMENT, SPARE_SEGMENT], conn.is_some())? {
                    let sequence = if segment.ends_with(FIRST_SEGMENT) {
                        1
                    } else {
                        2
                    };
                    let mut file = self.read_file(segment)?;
                    disk::check_private_record(&file)?;
                    check_fresh_migration_segment(&mut file, conn.map(|conn| (conn, sequence)))
                        .map_err(|_| ErrorKind::InvalidData)?;
                }
                self.folders.push(entry);
            } else {
                let file = self.read_file(entry)?;
                disk::check_private_record(&file)?;
                if file.metadata()?.len() != 0 {
                    return Err(ErrorKind::InvalidData.into());
                }
            }
        }
        self.folders.push(path.to_owned());
        Ok(())
    }

    fn read_file(&mut self, path: PathBuf) -> io::Result<fs::File> {
        let file = open_regular(&path, false)?;
        let (_, links, _) = file_location(&file)?;
        if links != 1 {
            return Err(ErrorKind::InvalidData.into());
        }
        self.files.push(path);
        Ok(file)
    }

    pub(in crate::restore_command) fn discard(
        self,
        observer: &mut impl disk::Observe,
    ) -> io::Result<()> {
        for path in self.files {
            disk::observe(
                observer,
                disk::Operation::RemoveUndoStageEntry,
                &path,
                || fs::remove_file(&path),
            )?;
        }
        for path in self.folders {
            disk::observe(observer, disk::Operation::RemoveUndoStage, &path, || {
                fs::remove_dir(&path)
            })?;
        }
        Ok(())
    }

    pub(super) fn sync(self, observer: &mut impl disk::Observe) -> io::Result<()> {
        for path in self.files {
            disk::observe(observer, disk::Operation::SyncFile, &path, || {
                // FlushFileBuffers on Windows requires a writable handle.
                disk::sync_file(&open_regular(&path, true)?)
            })?;
        }
        for path in &self.folders {
            disk::sync_directory(path, observer)?;
        }
        // Keep the stage name durable before an empty original can be removed.
        disk::sync_parent(self.folders.last().ok_or(ErrorKind::InvalidData)?, observer)
    }
}

fn check_folder(lock: &RestoreLock, path: &Path) -> io::Result<()> {
    disk::check_private_directory(path)?;
    check_consume_stage_volume(lock, path)
}

fn entries(path: &Path, allowed: &[&str], complete: bool) -> io::Result<Vec<PathBuf>> {
    let mut entries = Vec::new();
    for entry in fs::read_dir(path)? {
        let entry = entry?;
        if !allowed.iter().any(|name| entry.file_name() == *name) {
            return Err(ErrorKind::InvalidData.into());
        }
        entries.push(entry.path());
    }
    if complete && entries.len() != allowed.len() {
        return Err(ErrorKind::InvalidData.into());
    }
    Ok(entries)
}
