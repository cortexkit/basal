//! Fixtures shared by core and module integration tests.

pub use basal_host::test_support::logs;

type SendGate = (
    String,
    std::sync::mpsc::Sender<()>,
    std::sync::mpsc::Receiver<()>,
);

/// Stops one real dispatch after the intent is synced, before authorization.
#[derive(Default)]
pub struct BeforeDispatchAuthorization(std::sync::Mutex<Option<SendGate>>);

impl BeforeDispatchAuthorization {
    pub fn pause(&self, run: &str) -> (std::sync::mpsc::Receiver<()>, std::sync::mpsc::Sender<()>) {
        let (entered, at) = std::sync::mpsc::channel();
        let (authorize, blocked) = std::sync::mpsc::channel();
        assert!(
            self.0
                .lock()
                .unwrap()
                .replace((run.into(), entered, blocked))
                .is_none()
        );
        (at, authorize)
    }
}

impl crate::Hooks for BeforeDispatchAuthorization {
    fn at(&self, id: &str, boundary: &crate::Boundary) -> crate::Step {
        if matches!(boundary, crate::Boundary::DriverSynced { .. }) {
            let mut gate = self.0.lock().unwrap();
            if gate.as_ref().is_some_and(|(run, _, _)| run == id) {
                let (_, entered, release) = gate.take().unwrap();
                drop(gate);
                entered.send(()).unwrap();
                release
                    .recv_timeout(std::time::Duration::from_secs(10))
                    .unwrap();
            }
        }
        crate::Step::Continue
    }
}

/// Checks that an external read is not running inside a `Store::write` closure.
#[track_caller]
pub fn assert_not_in_store_write() {
    // The write timestamp is scoped to the thread in the transaction. Trying
    // to acquire SQLite's writer instead would also trip on other threads.
    assert!(
        crate::clock::write_time().is_none(),
        "an external read ran under the SQLite writer"
    );
}

/// Seeds exact historical bytes that were approved before current intake rules.
/// Production intake must never call this helper: it exists only to keep tests
/// of deployed scripts independent of policy added after their approval.
pub fn seed_stored_version(
    rt: &crate::Runtime,
    script: &str,
    text: &str,
    package: bool,
) -> crate::Result<[u8; 32]> {
    let manifest = crate::Manifest::parse_stored(text)
        .map_err(|error| crate::CoreError::Invalid(error.to_string()))?;
    let hash = crate::ids::code_hash(script, text);
    if package {
        let policies = crate::classify_cost::snapshot(&manifest, rt.catalog())
            .map_err(|error| crate::CoreError::Invalid(error.to_string()))?;
        rt.store().write(|tx| {
            tx.execute(
                "INSERT INTO package_versions (package,version,script,manifest,code_hash,registered_at) VALUES (?1,?2,?3,?4,?5,?6)",
                rusqlite::params![manifest.id, manifest.version, script, text, hash.as_slice(), rt.config().clock.now_ms()],
            )?;
            tx.execute(
                "INSERT INTO package_approvals(package,version,code_hash,install_id) VALUES (?1,?2,?3,?4)",
                rusqlite::params![manifest.id, manifest.version, hash.as_slice(), crate::cards::random_identifier()?],
            )?;
            approve_package_fixture(tx, &manifest.id, manifest.version, &hash, rt.config().clock.now_ms())?;
            crate::classify_cost::record_package(tx, &manifest.id, manifest.version, &policies)
        })?;
    } else {
        let validation = crate::install::validate_with_policies(
            &manifest,
            "operator",
            rt.catalog(),
            &rt.config().shell_denylist,
            false,
        )
        .map_err(|error| crate::CoreError::Invalid(error.to_string()))?;
        let request = crate::InstallRequest {
            script: script.into(),
            manifest: text.into(),
            author: "operator".into(),
            loop_override: false,
        };
        rt.store().write(|tx| {
            crate::install::record(
                tx,
                &manifest,
                &request,
                validation,
                rt.config().clock.now_ms(),
            )
            .map_err(|error| crate::CoreError::Invalid(error.to_string()))
        })?;
        rt.approve(
            &manifest.id,
            manifest.version,
            &hash,
            "historical-test-approval",
        )
        .map_err(|error| crate::CoreError::Invalid(error.to_string()))?;
    }
    Ok(hash)
}

fn approve_package_fixture(
    tx: &rusqlite::Transaction,
    id: &str,
    version: u32,
    hash: &[u8; 32],
    now_ms: i64,
) -> crate::Result<()> {
    crate::cards::approve_package(
        tx,
        id,
        version,
        hash,
        ("fixture-card", crate::install::ApprovalProvenance::Card),
        crate::install::ApprovalProof::Card,
        now_ms,
    )?;
    Ok(())
}

impl crate::Runtime {
    /// Registers and approves a package fixture for tests that exercise the
    /// instance rather than the consent transport.
    pub fn register_approved_package_fixture(
        &self,
        script: &str,
        text: &str,
    ) -> Result<serde_json::Value, crate::packages::PackageError> {
        use crate::packages::{PackageReconciler, PackageRegistrar};
        let row = self.register_package_as(
            PackageRegistrar::Reconciler(PackageReconciler::Core),
            script,
            text,
        )?;
        self.approve_package_fixture(&row.package, row.version)?;
        Ok(
            serde_json::json!({"package": row.package,"version": row.version,"code_hash":crate::ids::hex(&row.code_hash),"new": row.new}),
        )
    }

    /// Seeds the retired catalog metadata for tests of legacy status projection.
    pub fn seed_legacy_package_catalog(
        &self,
        package: &str,
        version: u32,
        install_id: &str,
        values: &serde_json::Value,
    ) -> crate::Result<()> {
        self.store().write(|tx| {
            let rows = tx.execute(
                "UPDATE package_approvals SET install_id=?3,catalog_values=?4
                 WHERE package=?1 AND version=?2",
                rusqlite::params![package, version, install_id, values.to_string()],
            )?;
            assert_eq!(rows, 1, "fixture has no {package} v{version}");
            Ok(())
        })
    }

    pub fn approve_package_fixture(&self, id: &str, version: u32) -> crate::Result<()> {
        self.store().write(|tx| {
            let stored = crate::packages::get(tx, id, version)?.ok_or_else(|| {
                crate::CoreError::Invalid(format!("fixture has no {id} v{version}"))
            })?;
            approve_package_fixture(
                tx,
                id,
                version,
                &stored.code_hash,
                self.config().clock.now_ms(),
            )
        })
    }
}

/// Supplies version notes for synthetic upgrade fixtures using actual history,
/// including fixtures whose first stored version is numbered above one.
pub fn describe_test_upgrade(rt: &crate::Runtime, manifest: &mut serde_json::Value, package: bool) {
    let id = manifest["id"].as_str().unwrap();
    let version = manifest["version"].as_u64().unwrap();
    let sql = if package {
        "SELECT EXISTS(SELECT 1 FROM package_versions WHERE package=?1 AND version<?2)"
    } else {
        "SELECT EXISTS(SELECT 1 FROM installs WHERE flow_id=?1 AND version<?2)"
    };
    let earlier: bool = rt
        .store()
        .read(|conn| {
            Ok(conn.query_row(
                sql,
                rusqlite::params![id, crate::store::sqlite_integer(version)?],
                |row| row.get(0),
            )?)
        })
        .unwrap();
    if earlier && manifest.get("changes").is_none() {
        manifest["changes"] =
            serde_json::json!("Updates the test flow's behavior to exercise a version transition.");
    }
}

use std::sync::atomic::{AtomicU64, Ordering};

static SCRATCH_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Create a process-local scratch directory with a time and sequence suffix.
/// This only creates the directory; it never removes a pre-existing path.
/// Each call returns a directory no other call has.
pub fn timestamp_scratch(prefix: &str, name: &str) -> std::path::PathBuf {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    create_scratch_dir(prefix, name, nanos, &SCRATCH_COUNTER)
}

/// A protocol peer for deterministic runtime tests. Completed frames wait for
/// every issued call's Deliver; suspended frames intentionally do not.
pub struct ScriptedWorker {
    welcome: basal_proto::Welcome,
    messages: std::collections::VecDeque<basal_proto::WorkerMessage>,
    pending: std::collections::BTreeSet<u64>,
    long_running: std::collections::BTreeSet<u64>,
    answers_first: bool,
    activation: u64,
    pub sent: Vec<basal_proto::ParentMessage>,
    pub killed: bool,
}

impl ScriptedWorker {
    pub fn new(messages: Vec<basal_proto::WorkerMessage>) -> Self {
        Self {
            welcome: basal_proto::Welcome {
                protocol_version: basal_proto::PROTOCOL_VERSION,
                engine: "runtime-test".into(),
                prelude_hash: basal_proto::PreludeHash([0; 32]),
                codemode_prelude_hash: basal_proto::PreludeHash([0; 32]),
                confinement: basal_proto::Confinement::None,
            },
            messages: messages.into(),
            pending: Default::default(),
            long_running: Default::default(),
            answers_first: false,
            activation: 0,
            sent: Vec::new(),
            killed: false,
        }
    }

    /// Makes each call wait until the calls before it are answered, as a script
    /// does that awaits one call after the other.
    pub fn answers_first(mut self) -> Self {
        self.answers_first = true;
        self
    }
}

impl crate::channel::WorkerChannel for ScriptedWorker {
    fn welcome(&self) -> &basal_proto::Welcome {
        &self.welcome
    }
    fn send(
        &mut self,
        message: &basal_proto::ParentMessage,
    ) -> std::result::Result<(), crate::ChannelError> {
        match message {
            basal_proto::ParentMessage::Activate(request) => {
                self.activation = request.activation_id
            }
            basal_proto::ParentMessage::Deliver(outcome) => {
                self.pending.remove(&outcome.position);
            }
            basal_proto::ParentMessage::LongRunning { positions } => {
                self.long_running.extend(positions.iter().copied())
            }
            _ => {}
        }
        self.sent.push(message.clone());
        Ok(())
    }
    fn recv(
        &mut self,
        timeout: std::time::Duration,
    ) -> std::result::Result<basal_proto::WorkerMessage, crate::ChannelError> {
        if matches!(self.messages.front(), Some(basal_proto::WorkerMessage::Finished { result:basal_proto::ActivationResult::Suspended { awaited }, .. }) if awaited.iter().any(|p| !self.long_running.contains(p)))
        {
            std::thread::sleep(timeout.min(std::time::Duration::from_millis(1)));
            return Err(crate::ChannelError::Timeout);
        }
        if !self.pending.is_empty()
            && matches!(
                self.messages.front(),
                Some(basal_proto::WorkerMessage::Finished {
                    result: basal_proto::ActivationResult::Completed { .. },
                    ..
                })
            )
        {
            std::thread::sleep(timeout.min(std::time::Duration::from_millis(1)));
            return Ok(basal_proto::WorkerMessage::Blocked {
                awaiting: self.pending.iter().copied().collect(),
            });
        }
        if self.answers_first
            && !self.pending.is_empty()
            && matches!(
                self.messages.front(),
                Some(basal_proto::WorkerMessage::HostCall(_))
            )
        {
            std::thread::sleep(timeout.min(std::time::Duration::from_millis(1)));
            return Err(crate::ChannelError::Timeout);
        }
        let mut message = self
            .messages
            .pop_front()
            .ok_or(crate::ChannelError::Closed)?;
        match &mut message {
            basal_proto::WorkerMessage::HostCall(call) => {
                self.pending.insert(call.position);
            }
            basal_proto::WorkerMessage::Blocked { awaiting } => {
                self.pending.extend(awaiting.iter().copied())
            }
            basal_proto::WorkerMessage::Finished { activation_id, .. } if *activation_id == 0 => {
                *activation_id = self.activation
            }
            _ => {}
        }
        Ok(message)
    }
    fn receiver(&mut self) -> Box<dyn crate::channel::WorkerReceiver> {
        panic!("scripted peer uses timed receives")
    }
    fn fixture_inline_recv(&self) -> bool {
        true
    }
    fn kill(&mut self) {
        self.killed = true;
    }
}

fn scratch_path(prefix: &str, name: &str, nanos: u128, sequence: u64) -> std::path::PathBuf {
    std::env::temp_dir().join(format!(
        "basal-{prefix}-{name}-{}-{nanos}-{sequence}",
        std::process::id()
    ))
}

fn create_scratch_dir(
    prefix: &str,
    name: &str,
    nanos: u128,
    counter: &AtomicU64,
) -> std::path::PathBuf {
    loop {
        let sequence = counter.fetch_add(1, Ordering::Relaxed);
        let dir = scratch_path(prefix, name, nanos, sequence);
        match std::fs::create_dir(&dir) {
            Ok(()) => return dir,
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(error) => panic!("create scratch directory {}: {error}", dir.display()),
        }
    }
}

/// Waits until another thread made `done` true, and fails if it never does.
#[cfg(test)]
pub(crate) fn wait_until(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    while !done() {
        assert!(
            std::time::Instant::now() < deadline,
            "never happened: {what}"
        );
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
}

#[cfg(test)]
mod tests {
    use super::{create_scratch_dir, scratch_path};
    use std::collections::HashSet;
    use std::sync::Barrier;
    use std::sync::atomic::AtomicU64;
    use std::thread;

    fn now_nanos() -> u128 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock after Unix epoch")
            .as_nanos()
    }

    #[test]
    fn concurrent_calls_create_distinct_directories() {
        // Every thread uses the same timestamp, so only the shared sequence
        // counter can keep their directory names apart. The barrier releases
        // all threads together so the calls really overlap.
        const THREADS: usize = 16;
        let nanos = now_nanos();
        let counter = AtomicU64::new(0);
        let start = Barrier::new(THREADS);
        let dirs = thread::scope(|scope| {
            let handles = (0..THREADS)
                .map(|_| {
                    scope.spawn(|| {
                        start.wait();
                        create_scratch_dir("test-support", "concurrent", nanos, &counter)
                    })
                })
                .collect::<Vec<_>>();
            handles
                .into_iter()
                .map(|handle| handle.join().expect("scratch directory thread"))
                .collect::<Vec<_>>()
        });

        assert!(dirs.iter().all(|dir| dir.is_dir()));
        assert_eq!(dirs.iter().collect::<HashSet<_>>().len(), dirs.len());

        for dir in dirs {
            std::fs::remove_dir_all(dir).expect("remove scratch directory");
        }
    }

    #[test]
    fn existing_candidates_are_skipped() {
        let nanos = now_nanos();
        let counter = AtomicU64::new(0);
        let existing = scratch_path("test-support", "pre-existing", nanos, 0);
        std::fs::create_dir(&existing).expect("create pre-existing candidate");

        let created = create_scratch_dir("test-support", "pre-existing", nanos, &counter);

        assert_ne!(created, existing);
        assert!(existing.is_dir());
        assert!(created.is_dir());
        std::fs::remove_dir_all(existing).expect("remove pre-existing candidate");
        std::fs::remove_dir_all(created).expect("remove created directory");
    }
}
