use std::fs::{File, TryLockError};
use std::io;

/// Owns the exclusive restore lock from acquisition through the final drop.
#[must_use = "dropping the locked file releases the restore lock"]
pub struct RestoreLockFile {
    _file: File,
    #[cfg(unix)]
    owner_pid: u32,
}

impl RestoreLockFile {
    /// Locks the opened restore lock file exclusively without waiting.
    pub fn try_lock(file: File) -> io::Result<Self> {
        match file.try_lock() {
            Ok(()) => Ok(Self {
                _file: file,
                #[cfg(unix)]
                owner_pid: std::process::id(),
            }),
            Err(TryLockError::WouldBlock) => Err(io::ErrorKind::WouldBlock.into()),
            Err(TryLockError::Error(error)) => Err(error),
        }
    }

    #[cfg(all(unix, feature = "test-support"))]
    pub fn try_clone_file_for_test(&self) -> io::Result<File> {
        self._file.try_clone()
    }
}

#[cfg(unix)]
impl Drop for RestoreLockFile {
    fn drop(&mut self) {
        // A fork can keep the open file description alive after we close our
        // descriptor. Only the process that took the lock may unlock it.
        if self.owner_pid == std::process::id() {
            let _ = self._file.unlock();
        }
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    #[test]
    fn non_owner_drop_leaves_the_lock_held() {
        let path = std::env::temp_dir().join(format!(
            "basal-inherited-restore-lock-{}-{}",
            std::process::id(),
            crate::store::system_now_ms(),
        ));
        let file = File::options()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&path)
            .unwrap();
        let owner = RestoreLockFile::try_lock(file).unwrap();
        // Simulate a guard inherited from another PID without forking the test harness.
        let inherited = RestoreLockFile {
            _file: owner._file.try_clone().unwrap(),
            owner_pid: 0,
        };
        drop(inherited);

        let blocked = RestoreLockFile::try_lock(File::open(&path).unwrap()).err();
        drop(owner);
        let released = RestoreLockFile::try_lock(File::open(&path).unwrap());
        std::fs::remove_file(path).unwrap();
        assert_eq!(blocked.unwrap().kind(), io::ErrorKind::WouldBlock);
        assert!(released.is_ok());
    }
}
