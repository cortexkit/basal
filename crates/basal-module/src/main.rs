//! `ck-basal`: the supervised module.
//!
//! ```text
//! ck-basal --manifest        print the subc manifest as JSON and exit
//! ck-basal --causes          print the Automations cause list as JSON and exit
//! ck-basal --version         print the version and build revision and exit
//! ck-basal --subc <file>     serve (how the supervisor starts it)
//! ck-basal doctor            diagnose the installation and store without a daemon
//! ck-basal restore           perform one restore step for the local service
//! ```
//!
//! Anything else is refused with status 64, so a mistyped command never
//! falls through to serving.

mod doctor;
mod engram_catalog;
mod restore;

use std::process::ExitCode;
use std::sync::Arc;

use basal_core::{Config, Durability, NoHooks};
use basal_module::dryrun::DryRunConfig;
use basal_module::engine::EngineConfig;
use basal_module::manifest::{manifest, version_line};
use basal_module::module::{Hosts, ModuleConfig};
use basal_module::pool::PoolConfig;
use basal_module::serve::BasalHandler;
use cortexkit_cli_output::{errln, outln, write_all};
#[cfg(target_os = "macos")]
use subc_os::privacy_identity;
use tracing_subscriber::{Layer as _, layer::SubscriberExt as _, registry::Registry};

/// Prints the one-line-per-option usage to stdout. Help exits before the
/// privacy trampoline, the store, the daemon connection and any worker
/// startup, so offline `--help` never needs a daemon connection.
fn print_help() {
    outln!(
        "usage: ck-basal --manifest | ck-basal --causes | ck-basal --version | ck-basal --subc <connection file> | ck-basal --help"
    );
    outln!("  --subc <connection file>  started by the daemon; serve over the connection file");
    outln!("  --manifest                print the module manifest as JSON and exit");
    outln!("  --causes                  print the Automations cause list as JSON and exit");
    outln!("  --version                 print the version and build revision and exit");
    outln!("  doctor --help             show offline diagnostics commands");
    outln!("  restore                   perform one restore step for the local service");
    outln!("  --help, -h                print this help and exit");
}

// Other programs need the entire document, even if the reader closed the pipe.
fn write_document(name: &str, bytes: &[u8]) -> ExitCode {
    match write_all(bytes) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            errln!("ck-basal: cannot write the {name}: {error}");
            ExitCode::FAILURE
        }
    }
}

fn main() -> ExitCode {
    let mut args = std::env::args_os().skip(1);
    match args.next().as_deref().and_then(std::ffi::OsStr::to_str) {
        Some("doctor") => return doctor::run(&args.collect::<Vec<_>>()),
        Some("restore") => return restore::run(args),
        _ => {}
    }
    // Both AWS-LC and ring are linked, so rustls cannot infer a process default.
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    basal_host::retain_test_support_marker();
    let args: Vec<String> = std::env::args().skip(1).collect();
    // Outside subcommands, help wins over every other mode and returns before any
    // store, daemon or worker work, so a hand-typed `--help` never starts serving.
    if args.iter().any(|a| a == "--help" || a == "-h") {
        print_help();
        return ExitCode::SUCCESS;
    }
    if args == ["--causes"] {
        // Keep the output byte-for-byte identical to the standalone release asset.
        return write_document("cause list", include_bytes!("../causes-basal.json"));
    }
    #[cfg(target_os = "macos")]
    {
        let args: Vec<_> = std::env::args_os().skip(1).collect();
        privacy_identity::trampoline_main(&args);
    }
    let serving = args
        .iter()
        .any(|a| a == "--subc" || a.starts_with("--subc="));
    match args.as_slice() {
        [flag] if flag == "--manifest" => match serde_json::to_vec(&manifest()) {
            Ok(mut json) => {
                json.push(b'\n');
                write_document("manifest", &json)
            }
            Err(e) => {
                errln!("ck-basal: cannot serialise the manifest: {e}");
                ExitCode::FAILURE
            }
        },
        [flag] if flag == "--version" => {
            outln!("{}", version_line());
            ExitCode::SUCCESS
        }
        _ if serving => serve(),
        _ => {
            // Name the offending flag so a mistyped option is actionable.
            // `--json` is not a ck-basal option and is refused the same way.
            if let Some(unknown) = args.iter().find(|a| a.starts_with('-')) {
                errln!("ck-basal: unknown option {unknown}; see ck-basal --help");
            } else {
                errln!(
                    "usage: ck-basal --manifest | ck-basal --causes | ck-basal --version | ck-basal --subc <connection file>"
                );
            }
            ExitCode::from(64)
        }
    }
}

/// Whether an event reaches the log: everything except the bus client's own
/// ERRORs.
///
/// `async-nats` reports every failed handshake with `tracing::error!` on a
/// target under `async_nats` (for example `expected INFO, got nothing` from
/// `async_nats::connector` while the bus is down, once per reconnect
/// attempt). The fleet logger files any `::` target under the bare module
/// id, so those lines read as basal errors, and the fleet logger's level
/// filter (the `CK_LOG` environment variable) works on those logger names
/// and cannot single the client out. A level cap cannot help either: in
/// `tracing`'s ordering every cap that keeps WARN also keeps ERROR. So this
/// predicate drops exactly the client's ERROR events. Basal already reports
/// a lost bus itself (`event bus disconnected`, plus the 60 s
/// `bus_unreachable` health rule), so the client's duplicates only hide real
/// errors; everything else keeps exactly the level `CK_LOG` selects.
fn bus_client_event_allowed(metadata: &tracing::Metadata<'_>) -> bool {
    let target = metadata.target();
    let from_bus_client = target == "async_nats" || target.starts_with("async_nats::");
    !(from_bus_client && *metadata.level() == tracing::Level::ERROR)
}

/// The fleet layer with the bus client's ERRORs filtered out (see
/// [`bus_client_event_allowed`]). One construction site, shared by the
/// production install below and the ceiling test.
fn with_bus_client_ceiling(
    layer: cortexkit_log::LogLayer,
) -> impl tracing_subscriber::Layer<tracing_subscriber::registry::Registry> {
    layer.with_filter(tracing_subscriber::filter::filter_fn(
        bus_client_event_allowed,
    ))
}

/// Installs the fleet logger from the supervisor's environment, as
/// `cortexkit_log::init_from_env` would, but with the bus client's own
/// ERRORs filtered out (see [`with_bus_client_ceiling`]).
fn init_fleet_logger() -> Result<cortexkit_log::Handle, cortexkit_log::InitError> {
    let config = cortexkit_log::Config::from_env()?;
    let (layer, handle) = cortexkit_log::layer(config)?;
    let subscriber = Registry::default().with(with_bus_client_ceiling(layer));
    tracing::subscriber::set_global_default(subscriber)
        .map_err(|_| cortexkit_log::InitError::GlobalSubscriberAlreadySet)?;
    handle.install_panic_hook();
    Ok(handle)
}

fn serve() -> ExitCode {
    // Module mode logs through the fleet logger, which needs the
    // supervisor's environment; a hand-launched module has none, and stderr
    // is the only place that refusal can go.
    let _logger = match init_fleet_logger() {
        Ok(handle) => handle,
        Err(e) => {
            eprintln!("ck-basal: cannot start the fleet logger: {e}");
            return ExitCode::FAILURE;
        }
    };
    // Read subc's launch inputs before this process spawns anything, workers
    // and the privacy probe included. The launch nonce's pipe stays
    // inheritable until its first read, so a child spawned earlier could take
    // the module's credential; deciding whether a registration channel was
    // handed over marks that descriptor close-on-exec the same way.
    if let Err(error) = subc_client_rs::launch_nonce() {
        tracing::error!("cannot read the launch nonce before worker startup: {error}");
        return ExitCode::FAILURE;
    }
    let _ = subc_os::registration_channel::supervised();
    // The hosts share one daemon connection, opened once the module is
    // registered (see `run`): under a registration channel the connection is
    // bound by a claim that only the registered module connection can mint.
    let transport =
        match basal_host::transport::SubcTransport::deferred(std::time::Duration::from_secs(30)) {
            Ok(transport) => transport,
            Err(error) => {
                tracing::error!("cannot prepare the daemon connection: {error:?}");
                return ExitCode::FAILURE;
            }
        };
    #[cfg(target_os = "macos")]
    {
        let trampoline = match std::env::current_exe() {
            Ok(exe) => exe,
            Err(error) => {
                tracing::error!("worker privacy identity probe cannot locate ck-basal: {error}");
                return ExitCode::from(basal_module::fatal::EXIT_PRIVACY_IDENTITY_FAILURE);
            }
        };
        // After closing the supervisor's nonce pipe, verify that re-executing
        // this module detaches a child from its parent's macOS privacy identity.
        // Do not start workers until that check rules out inherited grants.
        if let Err(error) = privacy_identity::probe(
            &trampoline,
            std::time::Instant::now() + std::time::Duration::from_secs(180),
        ) {
            tracing::error!("worker privacy identity probe failed; refusing startup: {error}");
            return ExitCode::from(basal_module::fatal::EXIT_PRIVACY_IDENTITY_FAILURE);
        }
    }
    let pool = match PoolConfig::beside_current_exe() {
        Ok(p) => p,
        Err(e) => {
            tracing::error!("cannot locate ck-basal-worker: {e}");
            return ExitCode::FAILURE;
        }
    };
    let scope_connection = basal_module::scope_connection::ScopeConnection::default();
    let host_scope_connection = scope_connection.clone();
    let event_transport = transport.clone();
    let attach_transport = transport.clone();
    // Startup hooks and the backup catalog need the resolved store path.
    let store_path_cell = Arc::new(std::sync::OnceLock::<std::path::PathBuf>::new());
    let configured_store = store_path_cell.clone();
    let initialized_store_path = store_path_cell.clone();
    tracing::info!("basal module starting");
    // A basal that was killed leaves its private temporary folders behind.
    #[cfg(windows)]
    {
        let started = std::time::SystemTime::now();
        std::thread::spawn(move || {
            let temp = std::env::temp_dir();
            let git = basal_host::builtins::git::PRIVATE_FOLDER;
            let removed: usize = [basal_launch::WORKER_TEMP, git]
                .iter()
                .map(|kind| basal_launch::remove_leftovers(&temp, kind, started))
                .sum();
            if removed > 0 {
                tracing::info!(removed, "removed temporary folders of an earlier process");
            }
        });
    }
    let daemon_capabilities = Arc::new(basal_host::subc_catalog::DaemonCapabilities::default());
    let catalog_capabilities = daemon_capabilities.clone();
    let install_settings_file =
        std::path::PathBuf::from(cortexkit_store_types::resolve_config_home())
            .join("cortexkit/basal.jsonc");
    let handler = BasalHandler::new(
        Box::new(move |store_path| {
            let _ = configured_store.set(store_path.clone());
            production_config(store_path, Config::default(), pool.clone())
        }),
        Box::new(move || {
            use basal_host::{
                cingulate_consent::CingulateConsent, core_host::CoreHost, routing::RoutingHost,
                subc_catalog::SubcCatalog,
            };
            let transport = transport.clone();
            let catalog = Arc::new(
                SubcCatalog::new(transport.clone())
                    .with_daemon_capabilities(catalog_capabilities.clone()),
            );
            let vault_catalog = catalog.clone();
            Hosts {
                transport: transport.clone(),
                host: Arc::new(RoutingHost::new_with_vault_capabilities(
                    host_scope_connection.module_ops(transport.clone(), catalog.clone()),
                    Arc::new(CoreHost::new(transport.clone())),
                    move |capability| vault_catalog.cached_provides("claustrum", capability),
                )),
                catalog,
                consent: Arc::new(CingulateConsent::new(transport).with_polling()),
                hooks: Arc::new(NoHooks),
            }
        }),
    )
    .with_daemon_capabilities(daemon_capabilities)
    .with_store_initializer(Box::new(move |_shared, _recovered| {
        #[cfg(feature = "rig-kill-hook")]
        if let Some(recovered) = _recovered
            && std::env::var("BASAL_RIG_RETAIN_DETAIL").as_deref() == Ok("1")
        {
            recovered
                .registry()
                .retain_detail_for_test(_shared)
                .map_err(|error| error.to_string())?;
        }
        // Store::open has created the private data directory by this point. Write the
        // catalog before the handler becomes ready.
        if let Some(store_path) = initialized_store_path.get() {
            engram_catalog::write_for_store(store_path);
        } else {
            tracing::warn!(
                target: "engram",
                "cannot write basal engram catalog before the daemon resolves the store path"
            );
        }
        Ok(())
    }))
    .with_event_reader(event_transport);
    #[cfg(feature = "rig-kill-hook")]
    let handler = match basal_module::rig_kill::RigKillHook::from_env(store_path_cell) {
        Ok(Some(hook)) => {
            let hook = Arc::new(hook);
            handler.with_startup_hooks(Box::new(move || hook.clone()))
        }
        Ok(None) => handler,
        Err(error) => {
            tracing::error!("cannot prepare the rig kill hook: {error}");
            return ExitCode::FAILURE;
        }
    };
    let handler = match install_settings_file
        .to_str()
        .filter(|_| install_settings_file.is_absolute())
    {
        Some(path) => handler.with_install_settings_file(path.into()),
        None => {
            tracing::warn!(
                "managed install settings need an absolute UTF-8 config home; installs will ask"
            );
            handler
        }
    };
    match run(handler, scope_connection, attach_transport) {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            tracing::error!("module exited: {e}");
            ExitCode::FAILURE
        }
    }
}

fn production_config(
    store_path: std::path::PathBuf,
    runtime: Config,
    pool: PoolConfig,
) -> ModuleConfig {
    let scratch = store_path.with_file_name("dry-run");
    ModuleConfig {
        store_path,
        durability: Durability::default(),
        runtime,
        pool,
        engine: EngineConfig::default(),
        dry_run: DryRunConfig::new(scratch),
    }
}

#[tokio::main]
async fn run(
    handler: BasalHandler,
    scope_connection: basal_module::scope_connection::ScopeConnection,
    transport: Arc<basal_host::transport::SubcTransport>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    // The SDK wrapper preserves launch argument, module-id and nonce handling
    // while returning the handle from serve_from_env_with_handle. Its future
    // must stay on this runtime while blocking admission threads await
    // describe replies.
    let (handle, serving) =
        subc_client_rs::serve_from_env_with_handle(manifest(), handler.clone()).await?;
    transport.attach_flow_authority(handle.clone(), tokio::runtime::Handle::current());
    scope_connection.attach(handle.clone(), tokio::runtime::Handle::current());
    handler.start_registered(&handle);
    // Serve before connecting the hosts: under a registration channel the
    // consumer's claim is minted over the module connection, which only a
    // running serve future reads. Startup work that calls the daemon before
    // the connection opens waits for it, bounded by the call timeout.
    let serving = tokio::spawn(serving);
    match tokio::task::spawn_blocking(move || transport.attach()).await {
        Ok(Ok(())) => {}
        Ok(Err(error)) => {
            tracing::error!("cannot open the daemon connection: {error:?}");
            handler.drain().await;
            std::process::exit(1);
        }
        Err(error) => {
            tracing::error!("opening the daemon connection panicked: {error}");
            handler.drain().await;
            std::process::exit(1);
        }
    }
    let result = serving.await?;
    // Normally `on_connection_end` has drained already; a protocol failure
    // ends serving without that hook, and drain runs only once.
    if !handler.drain().await {
        // The shutdown thread is still running; waiting for it here would
        // outlast the daemon's stop budget. Startup recovery handles the rest.
        std::process::exit(1);
    }
    result?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn production_store_opens_with_full_durability() {
        let dir = basal_core::test_support::timestamp_scratch("production-store", "pragmas");
        let config = production_config(
            dir.join("basal.db"),
            Config::default(),
            PoolConfig::beside_current_exe().expect("production pool config"),
        );
        let store = config.open_store().expect("open production store");
        let pragmas = store.pragmas().expect("read actual SQLite pragmas");
        assert_eq!(pragmas.synchronous, 2, "production must use FULL");
        assert!(pragmas.fullfsync);
        assert!(pragmas.checkpoint_fullfsync);
        assert!(pragmas.journal_mode_wal);
        drop(store);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn bus_client_attempts_cannot_reach_error() {
        // The ceiling under test ANDs with the fleet layer's own level
        // filter (the `CK_LOG` environment variable), so pin that side to
        // `info` and read only the ceiling.
        let dir = basal_core::test_support::timestamp_scratch("fleet-filter", "ceiling");
        let mut config = cortexkit_log::Config::in_dir("basal", &dir);
        config.spec = Some("info".to_owned());
        let (layer, handle) = cortexkit_log::layer(config).expect("fleet layer for test");
        let dispatch = tracing::dispatcher::Dispatch::new(
            Registry::default().with(super::with_bus_client_ceiling(layer)),
        );
        // A `Subscriber::enabled` probe cannot see per-layer filters: the
        // composed subscriber reports a callsite enabled when any layer
        // allows it, and the ceiling drops the event later. Emit through the
        // real dispatch and read the segment instead.
        tracing::dispatcher::with_default(&dispatch, || {
            tracing::error!(target: "async_nats::connector", "expected INFO, got nothing");
            tracing::warn!(target: "async_nats::connector", "reconnect delay");
            tracing::warn!(
                target: "events",
                retry_in_ms = 250u64,
                "event reader: event bus disconnected"
            );
            tracing::error!("basal module starting");
        });
        let segment = std::fs::read_to_string(handle.path()).expect("read ceiling test segment");
        // The bus client's failed handshake stays out of the log ...
        assert!(
            !segment.contains("expected INFO, got nothing"),
            "async-nats ERROR must not reach the log: {segment}"
        );
        // ... while its warnings and basal's own targets are untouched.
        assert!(
            segment.contains("reconnect delay"),
            "async-nats WARN still logs: {segment}"
        );
        assert!(
            segment.contains("event bus disconnected"),
            "basal's own WARN still logs: {segment}"
        );
        assert!(
            segment.contains("basal module starting"),
            "basal's own ERROR still logs: {segment}"
        );
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[cfg(test)]
mod store_restore_tests {
    use basal_core::{Durability, Store};
    use std::path::{Path, PathBuf};

    fn copy_sqlite_store(source: &Path, destination: &Path) {
        std::fs::create_dir_all(destination).expect("create fresh restore directory");
        let source_db = source.join("store.db");
        let destination_db = destination.join("store.db");
        std::fs::copy(&source_db, &destination_db).expect("copy store database");
        for suffix in ["-wal", "-shm"] {
            let from = PathBuf::from(format!("{}{suffix}", source_db.display()));
            if from.exists() {
                let to = PathBuf::from(format!("{}{suffix}", destination_db.display()));
                std::fs::copy(from, to).expect("copy SQLite sidecar");
            }
        }
    }

    #[test]
    fn restored_store_opens_with_or_without_its_lease_file() {
        let root = basal_core::test_support::timestamp_scratch("store-restore", "lease");
        let source = root.join("source");
        std::fs::create_dir_all(&source).expect("create source data directory");
        let source_db = source.join("store.db");

        // The first open persists epoch 1 in both the database fence and its lease file.
        drop(Store::open(&source_db, Durability::throwaway()).expect("open source store"));

        let lease = std::fs::read_dir(&source)
            .expect("list source data directory")
            .map(|entry| entry.expect("read source entry").path())
            .find(|path| {
                path.extension()
                    .is_some_and(|extension| extension == "lease")
            })
            .expect("store creates one persistent lease file");
        assert_eq!(
            lease.file_name().and_then(|name| name.to_str()),
            Some("a820ffc03d506451.lease"),
            "the catalog must use the deterministic lease key for basal's core SQLite store"
        );

        let old_lease_capture = root.join("lease-captured-before-restart");
        std::fs::create_dir_all(&old_lease_capture).expect("create old lease capture");
        std::fs::copy(
            &lease,
            old_lease_capture.join(lease.file_name().expect("lease filename")),
        )
        .expect("capture epoch-1 lease");

        // Restart advances the lease and the next fenced database write to epoch 2.
        drop(Store::open(&source_db, Durability::throwaway()).expect("restart source store"));

        // Restored onto a new Mac without its lease file: since cortexkit-store
        // 0.2.5 the first open raises the new lease above the database's highest
        // recorded epoch before any write, so the store opens and writes. Before
        // that, the lease restarted at 1 and every fenced write was refused.
        let without_lease = root.join("restored-without-lease");
        copy_sqlite_store(&source, &without_lease);
        let restored = Store::open(without_lease.join("store.db"), Durability::throwaway())
            .expect("a database copied without its lease opens and takes a newer epoch");
        drop(restored);
        drop(
            Store::open(without_lease.join("store.db"), Durability::throwaway())
                .expect("the restored store reopens on its own new lease"),
        );

        let with_lease = root.join("restored-with-lease");
        copy_sqlite_store(&source, &with_lease);
        std::fs::copy(
            &lease,
            with_lease.join(lease.file_name().expect("lease filename")),
        )
        .expect("copy matching persistent lease");
        drop(
            Store::open(with_lease.join("store.db"), Durability::throwaway())
                .expect("database and matching lease restore together"),
        );

        // A one-restart capture gap leaves the copied lease at epoch 1 and the
        // database at epoch 2. The next writer advances the restored lease to 2.
        let out_of_order = root.join("restored-from-out-of-order-capture");
        copy_sqlite_store(&source, &out_of_order);
        std::fs::copy(
            old_lease_capture.join(lease.file_name().expect("lease filename")),
            out_of_order.join(lease.file_name().expect("lease filename")),
        )
        .expect("restore lease captured before the database epoch advanced");
        drop(
            Store::open(out_of_order.join("store.db"), Durability::throwaway())
                .expect("one epoch of capture-order skew catches up on open"),
        );

        std::fs::remove_dir_all(root).expect("remove restore fixture");
    }
}
