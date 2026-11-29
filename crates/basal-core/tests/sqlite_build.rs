use basal_core::{Durability, Store};

#[test]
fn production_store_uses_sqlite_with_wal_reset_fix() {
    let directory =
        std::env::temp_dir().join(format!("basal-sqlite-version-{}", std::process::id()));
    let store = Store::open(directory.join("store.db"), Durability::throwaway()).unwrap();
    let version: String = store
        .read(|connection| {
            Ok(connection.query_row("SELECT sqlite_version()", [], |row| row.get(0))?)
        })
        .unwrap();
    drop(store);
    std::fs::remove_dir_all(directory).unwrap();

    let components: Vec<u32> = version
        .split('.')
        .map(|part| part.parse().unwrap())
        .collect();
    assert!(
        components.as_slice() >= &[3, 51, 3],
        "SQLite {version} predates the WAL-reset fix"
    );
}

#[test]
fn production_store_disables_unused_global_allocation_accounting() {
    let directory = std::env::temp_dir().join(format!("basal-sqlite-build-{}", std::process::id()));
    std::fs::create_dir_all(&directory).unwrap();
    let store = Store::open(directory.join("basal.db"), Durability::throwaway()).unwrap();
    let enabled: i64 = store
        .read(|connection| {
            Ok(connection.query_row(
                "SELECT sqlite_compileoption_used('DEFAULT_MEMSTATUS=0')",
                [],
                |row| row.get(0),
            )?)
        })
        .unwrap();
    drop(store);
    std::fs::remove_dir_all(directory).unwrap();
    assert_eq!(
        enabled, 1,
        "SQLite must not serialize allocations to collect unused statistics"
    );
}
