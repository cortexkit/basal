use super::*;
use crate::restore_lock::RestoreLock;

#[test]
fn service_locks_before_open_and_through_the_last_store_handle() {
    let root = tempfile::tempdir().unwrap();
    let data = root.path().join("automation-data");
    let config = ModuleConfig {
        store_path: data.join("store.db"),
        durability: Durability::throwaway(),
        runtime: Config::default(),
        pool: PoolConfig::new("unused", crate::process::WorkerLaunch::Plain),
        engine: EngineConfig::default(),
        dry_run: DryRunConfig::new(data.join("dry-run")),
    };
    let prepare = || Module::prepare(&config, Arc::new(basal_core::NoHooks));
    let restoring = RestoreLock::acquire(&data).unwrap();
    assert!(prepare().err().unwrap().contains("locking the store"));
    assert!(!data.exists());
    drop(restoring);

    let prepared = prepare().unwrap();
    let request = prepared.store.clone();
    drop(prepared);
    assert_eq!(
        RestoreLock::acquire(&data).err().unwrap().kind(),
        std::io::ErrorKind::WouldBlock
    );
    drop(request);
    drop(RestoreLock::acquire(&data).unwrap());
}
