//! Private temporary folders that stay behind when basal is killed.
//!
//! Each such folder contains one file that its creator keeps open, and shares with
//! nobody who would delete it, for as long as it uses the folder. Windows closes that
//! file when the process ends, however it ends. So if the file can be opened for one
//! user alone, its creator is gone, and because the folder's name is random, nobody
//! else will ever use it.

use super::native::{Result, token_buffer};
use super::token::own_token;
use std::ffi::OsStr;
use std::fs::{File, Metadata};
use std::os::windows::fs::{MetadataExt, OpenOptionsExt};
use std::os::windows::io::AsRawHandle;
use std::path::Path;
use std::ptr::null_mut;
use std::time::SystemTime;
use windows_sys::Win32::Foundation::LocalFree;
use windows_sys::Win32::Security::Authorization::{GetSecurityInfo, SE_FILE_OBJECT};
use windows_sys::Win32::Security::{
    EqualSid, OWNER_SECURITY_INFORMATION, TOKEN_OWNER, TOKEN_USER, TokenOwner, TokenUser,
};
use windows_sys::Win32::Storage::FileSystem::{
    FILE_ATTRIBUTE_REPARSE_POINT, FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT,
    FILE_LIST_DIRECTORY, FILE_READ_ATTRIBUTES, FILE_SHARE_READ, FILE_SHARE_WRITE, READ_CONTROL,
};

/// One kind of private folder. Its name is `prefix` and 32 random hex digits.
pub struct PrivateFolder {
    pub prefix: &'static str,
    /// The file that the folder's creator keeps open.
    pub held_file: &'static str,
    /// Empty folders in it.
    pub folders: &'static [&'static str],
}

/// The TEMP folder of a worker.
pub const WORKER_TEMP: PrivateFolder = PrivateFolder {
    prefix: "cortexkit_basal_",
    held_file: "in-use",
    folders: &[],
};

impl PrivateFolder {
    fn has_name(&self, name: &OsStr) -> bool {
        name.to_str()
            .and_then(|name| name.strip_prefix(self.prefix))
            .is_some_and(|random| {
                random.len() == 32
                    && random
                        .bytes()
                        .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
            })
    }

    /// Creates the held file in a new `folder`. Without it the folder works as
    /// well, but [`remove_leftovers`] will never touch it.
    pub(crate) fn hold(&self, folder: &Path) -> Option<File> {
        File::options()
            .write(true)
            .create_new(true)
            .share_mode(0)
            .open(folder.join(self.held_file))
            .ok()
    }
}

/// Removes the folders of this kind in `base` that were created before `before`,
/// belong to this process's user and have lost their creator. Returns how many.
/// Anything that isn't exactly such a folder stays.
pub fn remove_leftovers(base: &Path, kind: &PrivateFolder, before: SystemTime) -> usize {
    let Ok(entries) = std::fs::read_dir(base) else {
        return 0;
    };
    entries
        .flatten()
        .filter(|entry| kind.has_name(&entry.file_name()))
        .filter(|entry| remove(&entry.path(), kind, before).unwrap_or(false))
        .count()
}

fn is_link(facts: &Metadata) -> bool {
    facts.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0
}

fn remove(path: &Path, kind: &PrivateFolder, before: SystemTime) -> std::io::Result<bool> {
    // While this handle is open, nobody can put something else in the folder's place.
    let folder = File::options()
        .access_mode(READ_CONTROL | FILE_READ_ATTRIBUTES | FILE_LIST_DIRECTORY)
        .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
        .open(path)?;
    let facts = folder.metadata()?;
    if is_link(&facts)
        || !facts.is_dir()
        || facts.created()? >= before
        || !is_own(&folder).unwrap_or(false)
    {
        return Ok(false);
    }
    let held = path.join(kind.held_file);
    // Fails if the creator still has it open, or if there is no such file.
    let file = File::options()
        .read(true)
        .share_mode(0)
        .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
        .open(&held)?;
    let facts = file.metadata()?;
    if is_link(&facts) || !facts.is_file() {
        return Ok(false);
    }
    drop(file);
    // One by one, and only what belongs there. None of these follows a link, and a
    // folder with anything else in it can't be removed.
    for inner in kind.folders {
        let _ = std::fs::remove_dir(path.join(inner));
    }
    std::fs::remove_file(&held)?;
    drop(folder);
    std::fs::remove_dir(path)?;
    Ok(true)
}

/// Whether `folder` belongs to this process's user, or to whom that user's new files
/// belong. For an elevated administrator that is the Administrators group.
fn is_own(folder: &File) -> Result<bool> {
    let token = own_token()?;
    // SAFETY: the token was opened for queries. Both buffers live until the
    // comparison is done, and the descriptor that `owner` points into is freed after.
    unsafe {
        let user = token_buffer(token.as_raw_handle(), TokenUser)?;
        let creator = token_buffer(token.as_raw_handle(), TokenOwner)?;
        let mut owner = null_mut();
        let mut descriptor = null_mut();
        let code = GetSecurityInfo(
            folder.as_raw_handle(),
            SE_FILE_OBJECT,
            OWNER_SECURITY_INFORMATION,
            &mut owner,
            null_mut(),
            null_mut(),
            null_mut(),
            &mut descriptor,
        );
        if code != 0 {
            return Err(format!("GetSecurityInfo(owner): Win32 {code}"));
        }
        let own = EqualSid(owner, (*user.as_ptr().cast::<TOKEN_USER>()).User.Sid) != 0
            || EqualSid(owner, (*creator.as_ptr().cast::<TOKEN_OWNER>()).Owner) != 0;
        LocalFree(descriptor);
        Ok(own)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    const KIND: PrivateFolder = PrivateFolder {
        prefix: "kind_",
        held_file: "held",
        folders: &["empty"],
    };

    #[test]
    fn only_abandoned_folders_of_exactly_this_form_are_removed() {
        let base = std::env::temp_dir().join(super::super::context::context_name().unwrap() + "_t");
        let folder = |name: &str| {
            let path = base.join(name);
            std::fs::create_dir_all(path.join("empty")).unwrap();
            path
        };
        let hex = |digit: &str| digit.repeat(32);
        let later = SystemTime::now() + Duration::from_secs(3600);

        let abandoned = folder(&format!("kind_{}", hex("a")));
        drop(KIND.hold(&abandoned).unwrap());
        let in_use = folder(&format!("kind_{}", hex("b")));
        let hold = KIND.hold(&in_use).unwrap();
        let without_file = folder(&format!("kind_{}", hex("c")));
        let with_more = folder(&format!("kind_{}", hex("d")));
        drop(KIND.hold(&with_more).unwrap());
        std::fs::write(with_more.join("notes.txt"), "mine").unwrap();
        let others: Vec<_> = [
            format!("kind_{}", "a".repeat(31)),
            // Windows ignores case, so this must not spell a folder from above.
            format!("kind_{}", hex("E")),
            format!("kind_{}.old", hex("a")),
            hex("e"),
        ]
        .iter()
        .map(|name| {
            let path = folder(name);
            drop(KIND.hold(&path).unwrap());
            path
        })
        .collect();
        let target = folder("target");
        drop(KIND.hold(&target).unwrap());
        let link = base.join(format!("kind_{}", hex("f")));
        let made = std::process::Command::new("cmd.exe")
            .args(["/d", "/c", "mklink", "/J"])
            .args([&link, &target])
            .output()
            .unwrap();
        assert!(made.status.success(), "{made:?}");

        // Nothing is older than the beginning of time.
        assert_eq!(remove_leftovers(&base, &KIND, SystemTime::UNIX_EPOCH), 0);
        assert!(abandoned.is_dir());

        assert_eq!(remove_leftovers(&base, &KIND, later), 1);
        assert!(!abandoned.exists());
        assert!(in_use.join("held").exists() && in_use.join("empty").is_dir());
        assert!(without_file.is_dir());
        assert!(with_more.join("notes.txt").is_file());
        for other in &others {
            assert!(other.join("held").is_file(), "{}", other.display());
        }
        assert!(target.join("held").is_file() && target.join("empty").is_dir());
        assert!(link.symlink_metadata().is_ok());

        drop(hold);
        assert_eq!(remove_leftovers(&base, &KIND, later), 1);
        assert!(!in_use.exists());
        std::fs::remove_dir(&link).unwrap();
        std::fs::remove_dir_all(&base).unwrap();
    }
}
