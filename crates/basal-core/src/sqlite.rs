//! Process-wide SQLite initialization and guarded connection openers.

use std::path::Path;
use std::sync::Once;
use std::sync::atomic::{AtomicI32, Ordering};

use rusqlite::{Connection, OpenFlags, ffi};

static INITIALIZE: Once = Once::new();
static INIT_CODE: AtomicI32 = AtomicI32::new(ffi::SQLITE_OK);

/// Initializes SQLite before any connection can enter its automatic initializer.
pub fn initialize() -> rusqlite::Result<()> {
    // Concurrent first callers can see SQLite's mutex-method pointer before
    // its fields are published: https://sqlite.org/bugs/info/2026-10-20T07:33:27Z
    // Once makes initialization happen-before every caller proceeds, so the
    // automatic initializer in open finds SQLite already initialized. Keep
    // this until bundled SQLite's fix provides a real barrier on MSVC arm64.
    INITIALIZE.call_once(|| {
        // SAFETY: Once serializes the process's first SQLite call; all basal
        // openers wait here before entering SQLite.
        let code = unsafe { ffi::sqlite3_initialize() };
        INIT_CODE.store(code, Ordering::Relaxed);
    });
    // Once also publishes the result of the attempt, even if it failed.
    let code = INIT_CODE.load(Ordering::Relaxed);
    if code != ffi::SQLITE_OK {
        return Err(rusqlite::Error::SqliteFailure(
            ffi::Error::new(code),
            Some(format!("sqlite3_initialize failed with code {code}")),
        ));
    }
    Ok(())
}

/// Opens a database with rusqlite's default flags after initialization.
pub fn open(path: impl AsRef<Path>) -> rusqlite::Result<Connection> {
    initialize()?;
    Connection::open(path)
}

/// Opens a database with the supplied flags after initialization.
pub fn open_with_flags(path: impl AsRef<Path>, flags: OpenFlags) -> rusqlite::Result<Connection> {
    initialize()?;
    Connection::open_with_flags(path, flags)
}

/// Opens a private in-memory database after initialization.
pub fn open_in_memory() -> rusqlite::Result<Connection> {
    initialize()?;
    Connection::open_in_memory()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Durability, Store};
    use std::process::Command;

    #[test]
    fn first_open_initializes_sqlite() {
        const OPENER: &str = "BASAL_TEST_SQLITE_FIRST_OPENER";
        if let Ok(opener) = std::env::var(OPENER) {
            assert!(!INITIALIZE.is_completed());
            let root = crate::test_support::timestamp_scratch("sqlite-init", &opener);
            let db = root.join("store.db");
            match opener.as_str() {
                "store" => drop(Store::open(db, Durability::throwaway()).unwrap()),
                "dry-run" => drop(Store::open_dry_run(&root).unwrap()),
                "file" => drop(open(db).unwrap()),
                "flags" => drop(
                    open_with_flags(
                        db,
                        OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_CREATE,
                    )
                    .unwrap(),
                ),
                "memory" => drop(open_in_memory().unwrap()),
                _ => panic!("unknown SQLite opener: {opener}"),
            }
            std::fs::remove_dir_all(root).unwrap();
            assert!(
                INITIALIZE.is_completed(),
                "{opener} bypassed SQLite initialization"
            );
            return;
        }

        // Every opener must go first; another test could already have initialized SQLite.
        for opener in ["store", "dry-run", "file", "flags", "memory"] {
            let output = Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "sqlite::tests::first_open_initializes_sqlite"])
                .env(OPENER, opener)
                .output()
                .unwrap();
            let stdout = String::from_utf8_lossy(&output.stdout);
            assert!(
                output.status.success() && stdout.contains("1 passed;"),
                "{opener} child did not pass the test:\n{stdout}\n{}",
                String::from_utf8_lossy(&output.stderr),
            );
        }
    }
}
