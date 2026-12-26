//! Store failures end the process.
//!
//! The core fails closed on a storage error and does not retry in place: an
//! activation whose commit failed leaves its run `running`, and only
//! `Runtime::recover` at the next start puts it back in line. Serving on
//! would leave that run stuck for as long as the process lives. So the first
//! storage error anywhere (a loop, an activation, an op, a consent decision)
//! is raised here, logged, and the process exits non-zero; the supervisor
//! restarts it and recovery runs before anything else. A panic of a thread that
//! the whole process depends on is raised here, too.

use std::sync::{Arc, Condvar, Mutex, MutexGuard};

use basal_core::{CoreError, InstallError};

/// The exit status after a storage error: `EX_TEMPFAIL`, a failure a
/// restart is expected to clear.
pub const EXIT_STORE_FAILURE: i32 = 75;

/// Startup cannot safely launch workers with their own privacy identity.
/// The supervisor must report this refusal and restart, never launch plainly.
pub const EXIT_PRIVACY_IDENTITY_FAILURE: u8 = 76;

/// Ends this process at once, as an outside kill would: no destructors, no
/// flushing, no exit handlers. The test hooks that simulate a module crash
/// use it. On Unix it is SIGKILL to the process itself; on Windows,
/// `TerminateProcess` on the current process.
pub fn kill_self() -> ! {
    #[cfg(unix)]
    // SAFETY: kill(2) on our own pid has no memory-safety preconditions.
    unsafe {
        libc::kill(libc::getpid(), libc::SIGKILL);
    }
    #[cfg(windows)]
    crate::windows::terminate_self();
    // The kill can return before it takes the process down; the calling
    // thread must not go on to its next step meanwhile.
    loop {
        std::thread::park();
    }
}

/// Whether a core error is a failure of the store itself, as opposed to a
/// refusal or a request the core found invalid.
pub fn is_storage(e: &CoreError) -> bool {
    matches!(e, CoreError::Store(_) | CoreError::Cut)
}

pub fn install_is_storage(e: &InstallError) -> bool {
    matches!(e, InstallError::Store(inner) if is_storage(inner))
}

/// A latch holding the first fatal error. Cloning shares it.
#[derive(Clone, Default)]
pub struct Fatal {
    inner: Arc<(Mutex<Option<String>>, Condvar)>,
}

impl Fatal {
    pub fn new() -> Self {
        Self::default()
    }

    fn lock(&self) -> MutexGuard<'_, Option<String>> {
        basal_proto::util::lock(&self.inner.0)
    }

    /// Records a fatal error. The first one wins; later ones are logged only.
    pub fn raise(&self, why: impl Into<String>) {
        let why = why.into();
        tracing::error!(target: "store", "fatal: {why}");
        let mut slot = self.lock();
        if slot.is_none() {
            *slot = Some(why);
            self.inner.1.notify_all();
        }
    }

    /// Raises what it is told, for a thread the program can't do without; see
    /// [`basal_host::guarded`].
    pub(crate) fn on_panic(&self) -> impl Fn(&str) + Send + Sync + 'static + use<> {
        let fatal = self.clone();
        move |why: &str| fatal.raise(why)
    }

    pub fn get(&self) -> Option<String> {
        self.lock().clone()
    }

    /// Waits for a fatal error, however long it takes.
    pub fn wait(&self) -> String {
        let mut guard = self.lock();
        loop {
            if let Some(why) = guard.clone() {
                return why;
            }
            guard = self.inner.1.wait(guard).unwrap_or_else(|p| p.into_inner());
        }
    }

    /// Starts a thread that ends the process with [`EXIT_STORE_FAILURE`] as
    /// soon as a fatal error is raised.
    pub fn exit_when_raised(&self) {
        self.when_raised(exit_after_store_failure);
    }

    /// Starts a thread that hands the first fatal error to `action` as soon as
    /// it is raised.
    pub fn when_raised(&self, action: impl FnOnce(String) + Send + 'static) {
        let fatal = self.clone();
        std::thread::spawn(move || action(fatal.wait()));
    }
}

/// The serving process's answer to a store failure: log it and exit with
/// [`EXIT_STORE_FAILURE`] so supervision restarts the process and recovery
/// runs before anything else.
pub fn exit_after_store_failure(why: String) {
    eprintln!("ck-basal: exiting after a store failure: {why}");
    std::process::exit(EXIT_STORE_FAILURE);
}
