//! The module assembled: store, runtime, pool, engine, dry runner and the
//! consent plane. Ordinary startup recovers flow runs before serving, so a
//! run a previous process left `running` is not mistaken for one in progress.
//! Held startup leaves flow execution off and starts the chat program service.

use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use basal_core::cards::{Decided, Decision};
use basal_core::decisions::Answered;
use basal_core::replacement_decision::ReplacementDecision;
use basal_core::run_host::RecoveredHosts;
use basal_core::{Config, Durability, Hooks, InstallError, RestoreHold, Runtime, Store};
use basal_host::{
    CardDecision, Catalog, Consent, DecisionAnswer, DecisionEvent, DecisionSink, Host, SinkError,
};

use crate::dryrun::{DryRunConfig, DryRunner};
use crate::engine::{Engine, EngineConfig};
use crate::fatal::{Fatal, is_storage};
use crate::metrics::Metrics;
use crate::pool::{Pool, PoolConfig, Spawn};
use crate::serve::store_failure::{StartupFailure, check_marker, check_schema};

/// Everything the module is configured with, apart from its hosts.
#[derive(Debug, Clone)]
pub struct ModuleConfig {
    pub store_path: PathBuf,
    pub durability: Durability,
    /// The runtime's settings. `auto_resume` (the runtime starting an
    /// activation by itself when a completion makes a run runnable) is
    /// forced off: the engine drives every run, so that a worker is always
    /// acquired before the run is claimed and activations stay bounded.
    pub runtime: Config,
    pub pool: PoolConfig,
    pub engine: EngineConfig,
    pub dry_run: DryRunConfig,
}

impl ModuleConfig {
    /// Opens the configured store for inspection without initializing a restore.
    pub fn open_store(&self) -> Result<Store, String> {
        Store::open(&self.store_path, self.durability)
            .map_err(|e| format!("opening the store at {}: {e}", self.store_path.display()))
    }
}

/// The systems the module reaches, supplied by whoever starts it: the real
/// adapters, the unconfigured ones, or the mocks.
#[derive(Clone)]
pub struct Hosts {
    pub host: Arc<dyn Host>,
    /// Sends tools under a run's registered daemon scope. Unlike flow host
    /// dispatch, codemode makes one attempt and never retries a lost reply.
    pub transport: Arc<dyn basal_host::transport::Transport>,
    pub catalog: Arc<dyn Catalog>,
    pub consent: Arc<dyn Consent>,
    pub hooks: Arc<dyn Hooks>,
}

/// Drop stops and joins module-owned engine and runtime threads, and revokes
/// the consent sink's runtime. A stalled shutdown panics after 60 seconds,
/// unless the dropping thread is already panicking: a second panic there
/// would abort the process, so drop logs the stall and returns instead.
/// Caller-owned runtime, engine or store clones must also be dropped before
/// reopening the same storage.
pub struct Module {
    pub rt: Runtime,
    pub pool: Pool,
    pub codemode_pool: Pool,
    pub(crate) codemode: crate::codemode::Codemode,
    pub(crate) flow_transport: Arc<dyn basal_host::transport::Transport>,
    /// One lock for each keyed `flow` call; see `flow_tool_timed`.
    pub(crate) flow_calls: crate::key_lock::KeyLocks,
    pub(crate) install_filer: Arc<crate::ops::InstallFiler>,
    catalog_card_worker: Mutex<Option<crate::catalog_card_worker::Worker>>,
    moved_flow_worker: Mutex<Option<crate::ops::moved_flows::Worker>>,
    pub(crate) install_settings: Arc<basal_host::install_settings::DaemonInstallSettings>,
    pub(crate) restore_review: crate::ops::restore_request::RowReviewCache,
    pub engine: Engine,
    pub dry: Arc<DryRunner>,
    pub consent: Arc<dyn Consent>,
    pub catalog: Arc<dyn Catalog>,
    pub metrics: Arc<Metrics>,
    pub fatal: Fatal,
    pub(crate) event_reader: Mutex<Option<crate::events::Reader>>,
    held_retention: Mutex<Option<basal_core::codemode::retention::HeldWorker>>,
    pub(crate) held_catalog_handoff: Arc<crate::catalog_consumer::HeldHandoff>,
    pub(crate) catalog_worker: Mutex<Option<crate::catalog_consumer::Worker>>,
    pub(crate) catalog_use_worker: Mutex<Option<basal_core::catalog_use::Worker>>,
    pub(crate) mail_worker: Mutex<Option<crate::mail_worker::Worker>>,
    pub(crate) catalog_findings: Arc<Mutex<crate::catalog_consumer::Findings>>,
    pub(crate) catalog_archives: crate::catalog_consumer::Archives,
    /// The `agent-data/v1` participant Entorhinal moves agents through.
    pub agent_data: crate::agent_data::AgentData,
    decisions: Option<Arc<DecisionApplier>>,
    /// How long drop waits for shutdown to release the module's threads.
    /// Tests shorten it to exercise a stalled shutdown quickly.
    pub(crate) shutdown_grace: Duration,
    shutdown_started: Mutex<bool>,
    host: Arc<dyn Host>,
}

const SHUTDOWN_GRACE: Duration = Duration::from_secs(60);

pub(crate) struct PreparedStore {
    store: Arc<Store>,
    recovered: Option<Arc<RecoveredHosts>>,
    hooks: Arc<dyn basal_core::Hooks>,
}

#[cfg(test)]
#[path = "startup_lock_tests.rs"]
mod startup_lock_tests;

impl Module {
    pub(crate) fn automations_held(&self) -> bool {
        !matches!(self.rt.store().restore_hold(), RestoreHold::Absent)
    }

    pub(crate) fn guard_flow_tool(&self) -> Result<(), subc_protocol::ErrorBody> {
        if self.automations_held() {
            let refusal = self.held_restore_refusal();
            let mut error = subc_protocol::ErrorBody::new(refusal.code, refusal.message);
            error.detail = refusal.detail;
            return Err(error);
        }
        Ok(())
    }

    pub(crate) fn held_restore_refusal(&self) -> crate::ops::OpError {
        let refusal = crate::ops::OpError::restore_pending();
        if self.held_catalog_handoff.release_recorded() {
            refusal.awaiting_restore_restart()
        } else {
            refusal
        }
    }

    #[cfg(feature = "test-support")]
    pub fn install_settings_for_test(
        &self,
    ) -> &basal_host::install_settings::DaemonInstallSettings {
        &self.install_settings
    }

    #[cfg(feature = "test-support")]
    pub fn program_value_held_for_test(&self) -> bool {
        self.codemode.supervisor().test_value_held()
    }

    /// Revoke flow execution and end programs before any transport closure or
    /// child kill can manufacture a failed activation or a rejected provider
    /// result.
    pub(crate) fn stop_execution(&self) {
        self.engine.stop();
        self.rt.stop_for_recovery();
        self.codemode.supervisor().stop_for_restart();
    }

    /// Handle a tool call on an already bound daemon route. The caller must
    /// supply Context using the principal and scope the daemon recorded when
    /// binding that route, never values supplied in model arguments.
    pub fn handle_tool(
        &self,
        context: &crate::tool::Context,
        request: cortexkit_role_tool_provider::call::ToolCallRequest,
        foreground: Duration,
    ) -> Result<serde_json::Value, subc_protocol::ErrorBody> {
        let received = std::time::Instant::now();
        crate::tool::check_call_mode(&request.name, &context.call_mode)?;
        if request.name == "flow" {
            return self.flow_tool(context, &request);
        }
        if request.name != "codemode" {
            return self.codemode.role(context, &request);
        }
        if crate::codemode::is_read(&request) {
            return self.codemode.read_on(context, &request);
        }
        let keyed = request.call_key.is_some();
        let id = self.codemode.begin(context, &request)?;
        let timeout = if keyed {
            foreground.saturating_sub(received.elapsed())
        } else {
            Duration::from_secs(42 * 60)
        };
        match self.codemode.wait(&id, timeout)? {
            Some(result) => Ok(result),
            None if keyed => Ok(self
                .codemode
                .running(&id, context.consumer_capabilities.as_deref())),
            None => Err(subc_protocol::ErrorBody::new(
                "outcome_unknown",
                "keyless reply was lost",
            )),
        }
    }

    /// Opens the store and builds the module. Ordinary starts recover old flow
    /// runs before serving; held starts build only their readers. The caller
    /// starts the ordinary engine loop or pumps it on demand.
    pub fn start(
        config: ModuleConfig,
        hosts: Hosts,
        spawner: Arc<dyn Spawn>,
    ) -> Result<Self, String> {
        Self::start_with_store(config, hosts, spawner, |_, _| Ok(()))
    }

    /// Apply the replacement decision from the daemon registration to the
    /// locked store before attempting flow recovery or binding adapters.
    /// A failed preparation cannot retain an adapter's writer lease or start
    /// pool workers.
    pub(crate) fn prepare(
        config: &ModuleConfig,
        replacement: Option<&ReplacementDecision>,
        hooks: Arc<dyn basal_core::Hooks>,
    ) -> Result<PreparedStore, StartupFailure> {
        let folder = config
            .store_path
            .parent()
            .ok_or_else(|| StartupFailure::other("missing store folder".into()))?;
        use crate::restore_lock::{LockAttempt, RestoreLock, handoff_present};

        let lock =
            RestoreLock::acquire_for_startup(folder).map_err(StartupFailure::locking_store)?;
        let canonical = match &lock {
            LockAttempt::Locked(guard) => guard.canonical_folder(),
            LockAttempt::UnwritableParent { folder, .. } => folder,
        };
        match handoff_present(canonical) {
            Ok(false) => (),
            Ok(true) => return Err(StartupFailure::undo_pending()),
            Err(error) => {
                return Err(StartupFailure::other(format!(
                    "checking for unfinished Undo: {error}"
                ))
                .without_quick_retry());
            }
        }
        let store_name = config
            .store_path
            .file_name()
            .ok_or_else(|| StartupFailure::other("missing store file name".into()))?;
        let store_path = canonical.join(store_name);
        let lock = match lock {
            LockAttempt::Locked(guard) => {
                // Only clean copies left beside the data folder when the lock
                // proves no restore command still uses them.
                crate::restore_command::clean_abandoned_scratch(&guard);
                Some(guard.into_file())
            }
            LockAttempt::UnwritableParent { .. } => None,
        };
        let store_lease_only = lock.is_none();
        check_marker(&store_path)?;
        let mut check_failed = false;
        let mut confirming = false;
        let store = Store::open_serving_checked(&store_path, config.durability, lock, || {
            let result = check_schema(&store_path, &mut confirming);
            check_failed = result.is_err();
            result
        })
        .map_err(|error| {
            let failure = StartupFailure::from_core(
                error,
                &format!("opening the store at {}", config.store_path.display()),
                check_failed,
            );
            if confirming {
                failure.without_quick_retry()
            } else {
                failure
            }
        })?;
        store
            .apply_replacement(replacement, config.runtime.clock.now_ms())
            .map_err(|error| match store.restore_hold() {
                RestoreHold::Invalid(reason) => StartupFailure::invalid_restore(&reason),
                _ => StartupFailure::core(error, "checking the store for a replacement pause"),
            })?;
        let prepared = Self::prepare_store(config, hooks, Arc::new(store))?;
        if store_lease_only {
            tracing::warn!(
                "Automations cannot write beside its data folder; starting with the store lease only. Restore is unavailable there."
            );
        }
        Ok(prepared)
    }

    fn prepare_store(
        config: &ModuleConfig,
        hooks: Arc<dyn basal_core::Hooks>,
        store: Arc<Store>,
    ) -> Result<PreparedStore, StartupFailure> {
        let recovered = match store.restore_hold() {
            RestoreHold::Absent => Some(
                Runtime::recover_hosts(store.clone(), hooks.clone(), &config.runtime)
                    .map_err(|e| StartupFailure::core(e, "migrating/recovering flow runs"))?,
            ),
            RestoreHold::Held(_) => None,
            RestoreHold::Invalid(reason) => return Err(StartupFailure::invalid_restore(&reason)),
        };
        Ok(PreparedStore {
            store,
            recovered,
            hooks,
        })
    }

    pub fn start_with_store(
        config: ModuleConfig,
        hosts: Hosts,
        spawner: Arc<dyn Spawn>,
        initialize: impl FnOnce(Arc<Store>, Option<Arc<RecoveredHosts>>) -> Result<(), String>,
    ) -> Result<Self, String> {
        // The isolated harness owns its scratch folder. Only the supervised
        // service opens a destination shared with the stopped restore command.
        let store = Store::open_serving(&config.store_path, config.durability)
            .map_err(|e| format!("opening the store at {}: {e}", config.store_path.display()))?;
        let prepared = Self::prepare_store(&config, hosts.hooks.clone(), Arc::new(store))
            .map_err(|error| error.detail)?;
        Self::start_prepared(config, hosts, spawner, prepared, initialize)
            .map_err(|error| error.detail)
    }

    pub(crate) fn start_prepared(
        config: ModuleConfig,
        mut hosts: Hosts,
        spawner: Arc<dyn Spawn>,
        prepared: PreparedStore,
        initialize: impl FnOnce(Arc<Store>, Option<Arc<RecoveredHosts>>) -> Result<(), String>,
    ) -> Result<Self, StartupFailure> {
        let PreparedStore {
            store,
            recovered,
            hooks,
        } = prepared;
        hosts.hooks = hooks;
        if recovered.is_some() {
            let store_id = store
                .consent_restore_store()
                .map_err(|e| StartupFailure::core(e, "checking the consent store binding"))?;
            hosts
                .consent
                .bind_restore_store(store_id)
                .map_err(|e| StartupFailure::other(format!("binding consent to the store: {e}")))?;
        }
        let runtime_config = Config {
            auto_resume: false,
            ..config.runtime
        };
        let clock = runtime_config.clock.clone();
        let metrics = Arc::new(Metrics::default());
        let fatal = Fatal::for_store(config.store_path.clone());
        let pool = Pool::new(config.pool.clone(), spawner, clock.clone(), metrics.clone());
        let codemode_config = PoolConfig {
            warm_spares: 0,
            max_workers: 16,
            max_activations: 1,
            ..config.pool.clone()
        };
        let codemode_pool = Pool::new(
            codemode_config.clone(),
            Arc::new(crate::pool::ProcessSpawner::codemode(&codemode_config)),
            clock,
            Arc::new(Metrics::default()),
        );

        std::fs::create_dir_all(&config.dry_run.scratch_root).map_err(|e| {
            StartupFailure::core(
                cortexkit_store::StoreError::Io(e).into(),
                &format!(
                    "creating the dry-run directory {}",
                    config.dry_run.scratch_root.display()
                ),
            )
        })?;
        // No dry run of this process has begun yet, and the lease on the store
        // keeps every other process out, so any folder there was abandoned.
        basal_core::remove_abandoned_scratch(
            &config.dry_run.scratch_root,
            crate::dryrun::is_scratch_name,
        );
        initialize(store.clone(), recovered.clone()).map_err(StartupFailure::other)?;
        let make_codemode = || {
            let codemode = crate::codemode::Codemode::new(
                store.clone(),
                &hosts,
                codemode_pool.clone(),
                &runtime_config,
            )
            .map_err(|error| StartupFailure::core(error, "recovering codemode runs"))?;
            codemode
                .supervisor()
                .on_intake_panic(Arc::new(fatal.on_panic()));
            Ok::<_, StartupFailure>(codemode)
        };
        let (rt, scheduler, codemode) = if let Some(recovered) = recovered {
            let codemode = make_codemode()?;
            let rt = Runtime::new_staged(
                recovered,
                hosts.host.clone(),
                hosts.catalog.clone(),
                hosts.hooks.clone(),
                None,
                runtime_config.clone(),
            )
            .map_err(|e| StartupFailure::core(e, "configuring recovered flow runtime"))?;
            rt.recover()
                .map_err(|e| StartupFailure::core(e, "requeueing recovered flow runs"))?;
            rt.warn_untracked_fleet_cards()
                .map_err(|e| StartupFailure::core(e, "checking pending fleet approval entries"))?;
            rt.recover_unprepared_install_attempts()
                .map_err(|e| StartupFailure::core(e, "recovering unsent install attempts"))?;
            let scheduler = rt
                .scheduler()
                .map_err(|e| StartupFailure::core(e, "building scheduler"))?;
            // Make waiting moves due before attaching a consent sink that can keep
            // the runtime and its store open on a polling thread.
            rt.recheck_moved_flows(None, None)
                .map_err(|e| StartupFailure::core(e, "scheduling moved-flow approval checks"))?;
            (rt, Some(scheduler), codemode)
        } else {
            let rt = Runtime::new_held(
                store.clone(),
                hosts.host.clone(),
                hosts.catalog.clone(),
                hosts.hooks.clone(),
                runtime_config.clone(),
            )
            .map_err(|e| StartupFailure::core(e, "configuring held flow runtime"))?;
            (rt, None, make_codemode()?)
        };
        let ordinary = scheduler.is_some();
        let engine = Engine::with_scheduler(
            rt.clone(),
            pool.clone(),
            hosts.consent.clone(),
            config.engine.clone(),
            metrics.clone(),
            fatal.clone(),
            scheduler,
        );
        let dry = Arc::new(DryRunner::new(
            rt.clone(),
            hosts.catalog.clone(),
            hosts.host.clone(),
            pool.clone(),
            config.dry_run,
            runtime_config,
            metrics.clone(),
        ));
        let install_settings =
            Arc::<basal_host::install_settings::DaemonInstallSettings>::default();
        let install_filer = Arc::new(crate::ops::InstallFiler {
            rt: rt.clone(),
            dry: dry.clone(),
            consent: hosts.consent.clone(),
            catalog: hosts.catalog.clone(),
            fatal: fatal.clone(),
            install_settings: Mutex::new(install_settings.clone()),
            transport: hosts.transport.clone(),
            serial: Mutex::new(()),
        });
        let (catalog_card_worker, moved_flow_worker, decisions) = if ordinary {
            engine.stage_identity_watch(hosts.transport.clone());
            engine.stage_flow_scope_authority(hosts.transport.clone());
            let catalog_card_worker =
                crate::catalog_card_worker::Worker::start(install_filer.clone());
            let decisions = Arc::new(DecisionApplier {
                rt: Mutex::new(Some(rt.clone())),
                fatal: fatal.clone(),
                catalog_filer: catalog_card_worker.sender(),
            });
            hosts.consent.attach(decisions.clone());
            // The engine wakes this worker for moved flows that still wait.
            let moved_flow_worker = crate::ops::moved_flows::Worker::start(install_filer.clone());
            engine.stage_moved_flows(moved_flow_worker.sender());
            if let Some(wake) = moved_flow_worker.sender() {
                hosts.host.on_catalog_change(Arc::new(move || {
                    // A full channel holds a wake that the worker hasn't taken yet.
                    let _ = wake.try_send(());
                }));
            }
            (
                Some(catalog_card_worker),
                Some(moved_flow_worker),
                Some(decisions),
            )
        } else {
            (None, None, None)
        };
        let agent_data = crate::agent_data::AgentData::new(
            Arc::new(basal_host::door::TransportDoor(hosts.transport.clone())),
            hosts.transport.clone(),
            config
                .store_path
                .parent()
                .map_or_else(|| PathBuf::from("agent-move"), |dir| dir.join("agent-move")),
        )
        .with_catalog_filer(
            catalog_card_worker
                .as_ref()
                .and_then(crate::catalog_card_worker::Worker::sender),
        );
        if ordinary {
            agent_data.sweep(&rt);
            pool.replenish();
        }
        // Nothing below can fail, and the threads this starts hold the store.
        codemode.supervisor().close_leftovers();
        let held_retention = codemode.supervisor().start_held_retention({
            let fatal = fatal.clone();
            move |why: &str| fatal.raise(why)
        });
        Ok(Self {
            rt,
            pool,
            codemode_pool,
            codemode,
            flow_transport: hosts.transport,
            flow_calls: Default::default(),
            install_filer,
            catalog_card_worker: Mutex::new(catalog_card_worker),
            moved_flow_worker: Mutex::new(moved_flow_worker),
            install_settings,
            engine,
            dry,
            consent: hosts.consent,
            catalog: hosts.catalog,
            metrics,
            fatal,
            event_reader: Mutex::new(None),
            held_retention: Mutex::new(held_retention),
            held_catalog_handoff: Arc::default(),
            restore_review: Default::default(),
            catalog_worker: Mutex::new(None),
            catalog_use_worker: Mutex::new(None),
            mail_worker: Mutex::new(None),
            catalog_findings: Arc::default(),
            catalog_archives: Default::default(),
            agent_data,
            decisions,
            shutdown_grace: SHUTDOWN_GRACE,
            shutdown_started: Mutex::new(false),
            host: hosts.host,
        })
    }
}

/// Applies card decisions from the consent plane.
struct DecisionApplier {
    // Hosts may retain an attached sink after the module is gone. Clearing
    // its runtime under the callback lock releases that store reference and
    // waits for any callback already using it.
    rt: Mutex<Option<Runtime>>,
    fatal: Fatal,
    catalog_filer: Option<std::sync::mpsc::SyncSender<()>>,
}

impl DecisionSink for DecisionApplier {
    fn reader_panicked(&self, why: &str) {
        self.fatal.raise(why);
    }

    fn ack_pending(&self, path: &basal_host::DecisionPath) -> Result<bool, SinkError> {
        self.with_runtime(|rt| rt.decision_ack_pending(path))
    }

    fn answer_acked(&self, path: &basal_host::DecisionPath, cursor: i64) -> Result<(), SinkError> {
        self.with_runtime(|rt| rt.decision_answer_acked(path, cursor))
    }

    fn save_answer_page(
        &self,
        path: &basal_host::DecisionPath,
        cursor: i64,
        finding: Option<&str>,
    ) -> Result<(), SinkError> {
        self.with_runtime(|rt| rt.save_decision_answer_page(path, cursor, finding))
    }

    fn answers_went_back(
        &self,
        path: &basal_host::DecisionPath,
        from: i64,
    ) -> Result<(), SinkError> {
        if self.with_runtime(|rt| rt.restart_decision_answers(path, from))? {
            let basal_host::DecisionPath::Consent(provider) = path;
            tracing::warn!(target: "consent", %provider, from, "the store of Approvals went back; its answers are read again from the start");
        }
        Ok(())
    }

    fn confirmed_cards_on(
        &self,
        path: &basal_host::DecisionPath,
    ) -> Result<Vec<String>, SinkError> {
        self.with_runtime(|rt| rt.confirmed_cards_on(path))
    }

    fn cards_gone(&self, path: &basal_host::DecisionPath, ids: &[String]) -> Result<(), SinkError> {
        self.with_runtime(|rt| rt.ask_again_for_gone_cards(path, ids))?;
        self.wake_filer();
        Ok(())
    }

    fn answers_read(&self, _: &basal_host::DecisionPath) {
        // A stopped module has nothing to send.
        let _ = self.with_runtime(|rt| {
            rt.decision_answers_read();
            Ok(())
        });
        self.wake_filer();
    }

    fn answer_install_on(
        &self,
        path: &basal_host::DecisionPath,
        answer: &basal_host::consent::InstallAnswer,
    ) -> Result<bool, SinkError> {
        let matched = self.with_runtime(|rt| rt.answer_install_on(path, answer))?;
        if matched && answer.choice == basal_host::consent::InstallChoice::Expired {
            self.wake_filer();
        }
        Ok(matched)
    }

    fn expire_install_on(
        &self,
        path: &basal_host::DecisionPath,
        id: &str,
    ) -> Result<bool, SinkError> {
        let matched = self.with_runtime(|rt| rt.expire_install_on(path, id))?;
        if matched {
            self.wake_filer();
        }
        Ok(matched)
    }
    fn decision_paths(&self) -> Result<Vec<basal_host::DecisionPath>, SinkError> {
        self.rt
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
            .ok_or_else(|| SinkError("the module is stopped".into()))?
            .decision_paths()
            .map_err(|e| SinkError(e.to_string()))
    }

    fn has_open_cards_on(&self, path: &basal_host::DecisionPath) -> Result<bool, SinkError> {
        self.rt
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
            .ok_or_else(|| SinkError("the module is stopped".into()))?
            .has_open_cards_on(path)
            .map_err(|e| SinkError(e.to_string()))
    }

    fn answer_cursor(&self, path: &basal_host::DecisionPath) -> Result<i64, SinkError> {
        self.rt
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
            .ok_or_else(|| SinkError("the module is stopped".into()))?
            .decision_answer_cursor(path)
            .map_err(|e| SinkError(e.to_string()))
    }

    fn save_answer_cursor(
        &self,
        path: &basal_host::DecisionPath,
        cursor: i64,
    ) -> Result<(), SinkError> {
        self.rt
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
            .ok_or_else(|| SinkError("the module is stopped".into()))?
            .save_decision_answer_cursor(path, cursor)
            .map_err(|e| SinkError(e.to_string()))
    }

    fn expire_on(&self, path: &basal_host::DecisionPath, id: &str) -> Result<(), SinkError> {
        self.expire_record_on(path, id).map(|_| ())
    }

    fn expire_record_on(
        &self,
        path: &basal_host::DecisionPath,
        id: &str,
    ) -> Result<bool, SinkError> {
        self.with_runtime(|rt| rt.expire_decision_on(path, id))
    }
    fn decide(&self, event: &DecisionEvent) -> Result<(), SinkError> {
        let rt = self.rt.lock().unwrap_or_else(|p| p.into_inner());
        let rt = rt
            .as_ref()
            .ok_or_else(|| SinkError("the module is stopped".into()))?;
        let decision = match event.decision {
            CardDecision::Approve => Decision::Approve,
            CardDecision::Reject => Decision::Reject,
        };
        match rt.decide_card(&event.card_id, decision, &event.decided_by) {
            Ok(Decided::Applied(state)) => {
                tracing::info!(
                    target: "consent",
                    card = %event.card_id,
                    by = %event.decided_by,
                    "card decided: {}",
                    state.as_str()
                );
                Ok(())
            }
            Ok(Decided::AlreadyDecided(state)) => {
                tracing::info!(
                    target: "consent",
                    card = %event.card_id,
                    "a decision for a card already {} was ignored",
                    state.as_str()
                );
                Ok(())
            }
            Err(ref e @ InstallError::Store(ref inner)) if is_storage(inner) => {
                // Not recorded: the consent plane keeps the decision and
                // delivers it again after the restart.
                self.fatal
                    .raise_core(inner, format!("recording a card decision: {e}"));
                Err(SinkError(e.to_string()))
            }
            Err(InstallError::Store(e)) if !is_storage(&e) => {
                tracing::error!(target: "consent", card = %event.card_id, "card decision failed: {e}");
                Ok(())
            }
            Err(e) => {
                // A decision for a card basal never raised, or one whose
                // version can no longer be approved: delivering it again
                // would change nothing.
                tracing::warn!(target: "consent", card = %event.card_id, "card decision refused: {e}");
                Ok(())
            }
        }
    }

    fn answer_on(
        &self,
        path: &basal_host::DecisionPath,
        answer: &DecisionAnswer,
    ) -> Result<(), SinkError> {
        self.answer_decision_record_on(path, answer).map(|_| ())
    }

    fn answer_decision_record_on(
        &self,
        path: &basal_host::DecisionPath,
        answer: &DecisionAnswer,
    ) -> Result<bool, SinkError> {
        let rt = self.rt.lock().unwrap_or_else(|p| p.into_inner());
        let rt = rt
            .as_ref()
            .ok_or_else(|| SinkError("the module is stopped".into()))?;
        match rt.answer_decision_on(path, answer) {
            Ok(answered) => {
                let what = match &answered {
                    Answered::Now(state) => state.as_str(),
                    Answered::AlreadyAnswered(_) => "already answered, ignored",
                    Answered::Superseded => "from a replaced card, ignored",
                    Answered::NoSuchCard => "for no card basal raised, ignored",
                };
                tracing::info!(
                    target: "consent",
                    elicitation = %answer.elicitation_id,
                    choice = ?answer.choice,
                    "decision card answer: {what}"
                );
                Ok(!matches!(answered, Answered::NoSuchCard))
            }
            Err(e) if is_storage(&e) => {
                // The decision card's answer was not recorded: its provider keeps
                // it, since its page is not acknowledged, and delivers it
                // again after the restart.
                self.fatal
                    .raise_core(&e, format!("recording a decision answer: {e}"));
                Err(SinkError(e.to_string()))
            }
            Err(e) => {
                // The answer cannot be applied (an option the card does not
                // have): delivering it again would change nothing.
                tracing::warn!(target: "consent", elicitation = %answer.elicitation_id, "decision answer refused: {e}");
                Ok(false)
            }
        }
    }
}

impl DecisionApplier {
    /// The filer may have a card to send now: a Catalog card that lapsed can have
    /// reserved the one that follows it, or a card has waited for the answers.
    fn wake_filer(&self) {
        if let Some(filer) = &self.catalog_filer {
            let _ = filer.try_send(());
        }
    }

    fn with_runtime<T>(
        &self,
        apply: impl FnOnce(&Runtime) -> basal_core::Result<T>,
    ) -> Result<T, SinkError> {
        let rt = self.rt.lock().unwrap_or_else(|p| p.into_inner());
        let rt = rt
            .as_ref()
            .ok_or_else(|| SinkError("the module is stopped".into()))?;
        apply(rt).map_err(|error| SinkError(error.to_string()))
    }
}

impl Module {
    /// Stop module-owned work even when a cancelled async request has left a
    /// blocking operation holding another module reference. Joins allow its
    /// synchronous store transactions to finish before shutdown returns.
    pub(crate) fn shutdown(&self) {
        let mut started = self
            .shutdown_started
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        if *started {
            return;
        }
        *started = true;
        self.stop_execution();
        let event_reader = self
            .event_reader
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take();
        let catalog_worker = self
            .catalog_worker
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take();
        let catalog_card_worker = basal_proto::util::lock(&self.catalog_card_worker).take();
        let moved_flow_worker = basal_proto::util::lock(&self.moved_flow_worker).take();
        let catalog_use_worker = basal_proto::util::lock(&self.catalog_use_worker).take();
        let held_retention = basal_proto::util::lock(&self.held_retention).take();
        let mail_worker = basal_proto::util::lock(&self.mail_worker).take();
        if let Some(worker) = &mail_worker {
            worker.stop();
        }
        let engine = self.engine.clone();
        let pool = self.pool.clone();
        let codemode_pool = self.codemode_pool.clone();
        let codemode = self.codemode.clone();
        let rt = self.rt.clone();
        let decisions = self.decisions.clone();
        let transport = self.flow_transport.clone();
        let host = self.host.clone();
        // Waiting for empty run/flow slots is insufficient: an unwinding
        // activation frees its slot before dropping its engine and runtime.
        // A stalled host must fail shutdown loudly, not leave drop hung forever.
        let (done, receiver) = std::sync::mpsc::channel();
        let shutdown = std::thread::spawn(move || {
            transport.shutdown();
            host.shutdown();
            pool.stop();
            drop(event_reader);
            drop(held_retention);
            drop(mail_worker);
            drop(catalog_worker);
            drop(catalog_use_worker);
            drop(catalog_card_worker);
            drop(moved_flow_worker);
            if let Err(error) = codemode.stop() {
                // Shutdown still kills workers and joins their drivers
                // when a simulated process death or storage failure prevents
                // its terminal commit. Startup marks unfinished runs interrupted.
                tracing::error!(%error, "codemode shutdown could not commit");
            }
            codemode_pool.stop();
            engine.join_threads();
            rt.quiesce();
            if let Some(decisions) = &decisions {
                decisions
                    .rt
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .take();
            }
            drop((engine, pool, rt, decisions));
            let _ = done.send(());
        });
        // Drop runs during unwinding too, for example when a test's assertion
        // fails while it owns a module. A panic raised there aborts the whole
        // process, hiding the original failure, so an unwinding thread only
        // logs a stalled or panicked shutdown and leaves the shutdown thread
        // running.
        let unwinding = std::thread::panicking();
        match receiver.recv_timeout(self.shutdown_grace) {
            Ok(()) => {}
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) if unwinding => {
                tracing::error!(
                    grace = ?self.shutdown_grace,
                    "module shutdown did not release its threads; abandoning it because the dropping thread is already panicking"
                );
                return;
            }
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                panic!(
                    "module shutdown did not release its threads within {:?}",
                    self.shutdown_grace
                );
            }
            // The shutdown thread ended without signalling, so it panicked;
            // joining it below reports that.
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {}
        }
        if shutdown.join().is_err() {
            if unwinding {
                tracing::error!(
                    "module shutdown panicked while the dropping thread was already panicking"
                );
            } else {
                panic!("module shutdown panicked");
            }
        }
    }

    /// Reads the approval settings from `settings` from now on, which the
    /// connection to the daemon keeps up to date.
    pub(crate) fn use_install_settings(
        &mut self,
        settings: Arc<basal_host::install_settings::DaemonInstallSettings>,
    ) {
        *basal_proto::util::lock(&self.install_filer.install_settings) = settings.clone();
        self.install_settings = settings;
    }

    #[cfg(test)]
    pub(crate) fn held_retention_parked_for_test(&self) -> (Option<Duration>, usize) {
        basal_proto::util::lock(&self.held_retention)
            .as_ref()
            .unwrap()
            .parked_for_test()
    }

    #[cfg(test)]
    pub(crate) fn wake_moved_flows(&self) {
        if let Some(worker) = basal_proto::util::lock(&self.moved_flow_worker).as_ref() {
            worker.wake();
        }
    }

    pub(crate) fn wake_catalog_filer(&self) {
        if let Some(worker) = basal_proto::util::lock(&self.catalog_card_worker).as_ref() {
            worker.wake();
        }
    }

    pub(crate) fn catalog_filer_sender(&self) -> Option<std::sync::mpsc::SyncSender<()>> {
        basal_proto::util::lock(&self.catalog_card_worker)
            .as_ref()
            .and_then(crate::catalog_card_worker::Worker::sender)
    }

    #[cfg(test)]
    pub(crate) fn catalog_filer_passes(&self) -> usize {
        basal_proto::util::lock(&self.catalog_card_worker)
            .as_ref()
            .unwrap()
            .passes()
    }
}

impl Drop for Module {
    fn drop(&mut self) {
        self.shutdown();
    }
}
