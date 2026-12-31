use std::fs;
use std::io::{self, ErrorKind};
use std::path::{Path, PathBuf};

use super::{INTENT, LEASE_FILE, STORE_FILE, disk, file_location, is_link_or_reparse};
use crate::restore_command::inventory::directory_volume;
use crate::restore_command::stage::{check_disjoint, open_regular};
use crate::restore_lock::RestoreLock;

pub(in crate::restore_command) fn prefix(kind: &str, data: &Path) -> String {
    let key = super::path_identity(data);
    format!(".basal-{kind}-{key}-")
}

/// Best effort under the destination's restore lock. Only this destination's
/// scratch names are recognized; another destination may share the same parent.
pub(crate) fn clean_abandoned(lock: &RestoreLock, protected: &[&Path]) {
    if !matches!(lock.handoff_present(), Ok(false)) {
        return;
    }
    let data = lock.canonical_folder();
    let Some(parent) = data.parent() else { return };
    let Ok(entries) = fs::read_dir(parent) else {
        return;
    };
    let stage = prefix("restore-stage", data);
    let inventory = prefix("restore-inventory", data);
    let undo_stage = prefix("undo-stage", data);
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        let kind = if exact(name, &stage, 64) {
            Some(true)
        } else if exact(name, &inventory, 32) {
            Some(false)
        } else if exact(name, &undo_stage, 32) {
            None
        } else {
            continue;
        };
        let path = entry.path();
        if disk::check_private_directory(&path).is_err()
            || check_disjoint(
                &path,
                std::iter::once(data).chain(protected.iter().copied()),
            )
            .is_err()
        {
            continue;
        }
        if let Some(place) = kind {
            if clear_flat(&path, place).is_ok() {
                let _ = fs::remove_dir(&path);
            }
        } else if let Ok(stage) = super::undo_consume::undo_stage::Stage::partial(lock, &path) {
            let _ = stage.discard(&mut disk::unobserved);
        }
    }
}

fn exact(name: &str, prefix: &str, digits: usize) -> bool {
    name.strip_prefix(prefix).is_some_and(|suffix| {
        suffix.len() == digits
            && suffix
                .bytes()
                .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
    })
}

pub(super) fn clear_flat(folder: &Path, place: bool) -> io::Result<()> {
    disk::check_private_directory(folder)?;
    let volume = directory_volume(folder)?;
    if volume != directory_volume(folder.parent().ok_or(ErrorKind::InvalidInput)?)? {
        return Err(ErrorKind::InvalidData.into());
    }
    // Validate all entries before clearing any. Foreign files, links and
    // directories are not staging debris, even at a recognized name.
    let mut files = Vec::new();
    for entry in fs::read_dir(folder)? {
        let entry = entry?;
        let name = entry.file_name();
        match name.to_str() {
            Some(STORE_FILE | "store.db-wal" | "store.db-shm" | "store.db-journal") => {}
            Some(LEASE_FILE) if place => {}
            _ => return Err(ErrorKind::InvalidData.into()),
        }
        let path = entry.path();
        let meta = fs::symlink_metadata(&path)?;
        if !meta.is_file() || is_link_or_reparse(&meta) {
            return Err(ErrorKind::InvalidData.into());
        }
        let (file_volume, links, _) = file_location(&open_regular(&path, false)?)?;
        if file_volume != volume || links != 1 {
            return Err(ErrorKind::InvalidData.into());
        }
        files.push(path);
    }
    for file in files {
        fs::remove_file(file)?;
    }
    Ok(())
}

pub(in crate::restore_command) struct PlaceStage<'a> {
    pub(in crate::restore_command) path: PathBuf,
    pub(in crate::restore_command) undo: &'a Path,
}

impl Drop for PlaceStage<'_> {
    fn drop(&mut self) {
        // A publication can fail after its rename. Only discard the stage when
        // we can still see the checked undo folder and there is no intent name.
        if matches!(disk::directory_present(self.undo), Ok(true))
            && matches!(fs::symlink_metadata(self.undo.join(INTENT)), Err(e) if e.kind() == ErrorKind::NotFound)
            && clear_flat(&self.path, true).is_ok()
        {
            let _ = fs::remove_dir(&self.path);
        }
    }
}
