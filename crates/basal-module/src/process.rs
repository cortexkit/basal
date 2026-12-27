//! One `ck-basal-worker` child process, spoken to over its stdio frames.
//!
//! The worker receives an empty environment and three pipes. On Linux its
//! sole argument selects whether Landlock is required or optional.
//! Rust's descriptors are close-on-exec; the worker also closes every inherited
//! descriptor above stdio and confines itself before reading its first frame.
//!
//! On Windows the worker is started by `basal-launch` under the confinement
//! the parent has to fix at creation (restricted token, AppContainer, job,
//! mitigations), and the process is the launcher's owned wrapper rather than
//! a `std::process::Child`; see `crate::windows`.
//!
//! **Disclaimed launch.** On macOS, a child normally shares its parent's
//! "responsible process", the identity privacy (TCC) grants such as Files &
//! Folders are checked against. So a worker launched plainly could use any
//! grant `ck-basal` holds. Production instead launches each worker
//! *disclaimed*: it becomes its own responsible process and holds no grants.
//! `subc-os` does this through a **trampoline**: `ck-basal` re-executes itself
//! in a hidden mode, single-threaded, which sets the disclaim attribute and then
//! replaces itself with the worker (keeping the same pid and pipes). The parent
//! waits for the trampoline's confirmation before the handshake, and a failed
//! confirmation kills the child rather than falling back to a plain launch.

use std::fmt;
use std::io::{Read, Write};
use std::path::Path;
#[cfg(target_os = "macos")]
use std::path::PathBuf;
use std::process::ExitStatus;
#[cfg(unix)]
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use basal_core::channel::{ChannelError, WorkerReceiver, WorkerWriter};
use basal_proto::{
    FrameError, PROTOCOL_VERSION, ParentMessage, Refusal, Welcome, WorkerMessage,
    encode_parent_frame, read_worker_message, utf8_prefix,
};
#[cfg(target_os = "macos")]
use subc_os::privacy_identity::DisclaimedCommand;

/// The owned worker process: a `std::process::Child` on Unix, the
/// launcher's wrapper (process, job and pipes) on Windows.
#[cfg(windows)]
type Child = basal_launch::ConfinedProcess;
/// The parent's end of the worker's stdin.
#[cfg(windows)]
type ChildStdin = std::fs::File;

/// Linux workers require Landlock unless the caller explicitly permits a
/// seccomp-only worker on kernels where Landlock is unavailable.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum LandlockPolicy {
    #[default]
    Required,
    Optional,
}

impl LandlockPolicy {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Required => "required",
            Self::Optional => "optional",
        }
    }
}

/// How to execute a worker. `Disclaimed` runs it through a trampoline
/// executable (see the module comment); only `ck-basal` implements that hidden
/// mode, handling it first thing in `main`, so test binaries use `Plain`.
#[derive(Debug, Clone)]
pub enum WorkerLaunch {
    #[cfg(target_os = "macos")]
    Disclaimed {
        trampoline: PathBuf,
    },
    Plain,
}

/// Why a worker could not be started or greeted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SpawnError {
    /// The binary could not be executed.
    Exec(String),
    /// The trampoline did not confirm that the worker was launched as its own
    /// macOS responsible process.
    Disclaim(String),
    /// It started but did not complete the handshake.
    Handshake(String),
}

impl fmt::Display for SpawnError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Exec(e) => write!(f, "cannot start the worker: {e}"),
            Self::Disclaim(e) => write!(f, "cannot disclaim the worker's privacy identity: {e}"),
            Self::Handshake(e) => write!(f, "the worker did not complete its handshake: {e}"),
        }
    }
}

impl std::error::Error for SpawnError {}

/// The most of a worker's last line that a start error repeats.
const MAX_LAST_LINE_BYTES: usize = 400;
/// How long that line may take to arrive once the worker has ended.
const LAST_LINE_WAIT: Duration = Duration::from_secs(1);

/// Adds what a worker that didn't start wrote last. It names the reason there, for
/// example that the kernel has no Landlock. The worker has seen no script yet, so
/// the line can't hold anything of a flow.
fn with_last_line(problem: String, line: &str) -> String {
    let line = line.strip_prefix("ck-basal-worker: ").unwrap_or(line);
    if line.is_empty() {
        return problem;
    }
    let line = line.replace(char::is_control, " ");
    format!("{problem} (its last message: {line})")
}

/// A pipe can close just before the OS reports the exit. Look briefly within
/// the original launch budget, before cleanup can replace the actual status
/// with the parent's kill code.
fn startup_failure(problem: String, child: &mut Child, deadline: Instant) -> String {
    let until = deadline.min(Instant::now() + Duration::from_millis(100));
    loop {
        match try_wait(child) {
            Ok(Some(status)) => return format!("{problem} ({})", startup_status(status)),
            Err(error) => return format!("{problem} (cannot read exit status: {error})"),
            Ok(None) => {}
        }
        let left = until.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return problem;
        }
        thread::sleep(left.min(Duration::from_millis(5)));
    }
}

fn startup_status(status: ExitStatus) -> String {
    #[cfg(windows)]
    if let Some(code) = status.code() {
        return format!("exit status: 0x{:08X}", code as u32);
    }
    status.to_string()
}

type Incoming = Result<WorkerMessage, ChannelError>;

trait FrameSender: Send {
    fn send(&self, message: Incoming) -> Result<(), ()>;
    #[cfg(test)]
    fn try_send(&self, message: Incoming) -> Result<(), BufferError>;
}

#[cfg(test)]
#[derive(Debug)]
enum BufferError {
    Full,
    Disconnected,
}

impl FrameSender for mpsc::Sender<Incoming> {
    fn send(&self, message: Incoming) -> Result<(), ()> {
        self.send(message).map_err(|_| ())
    }
    #[cfg(test)]
    fn try_send(&self, message: Incoming) -> Result<(), BufferError> {
        self.send(message).map_err(|_| BufferError::Disconnected)
    }
}

impl FrameSender for mpsc::SyncSender<Incoming> {
    fn send(&self, message: Incoming) -> Result<(), ()> {
        self.send(message).map_err(|_| ())
    }
    #[cfg(test)]
    fn try_send(&self, message: Incoming) -> Result<(), BufferError> {
        self.try_send(message).map_err(|e| match e {
            mpsc::TrySendError::Full(_) => BufferError::Full,
            mpsc::TrySendError::Disconnected(_) => BufferError::Disconnected,
        })
    }
}

fn frame_channel() -> (impl FrameSender, Receiver<Incoming>) {
    // Two queued frames plus the one being decoded bound read-ahead even when
    // a worker floods stdout while its activation is not receiving.
    mpsc::sync_channel(2)
}

fn recv_handshake(
    incoming: &Receiver<Incoming>,
    deadline: Instant,
) -> Result<Incoming, RecvTimeoutError> {
    let remaining = deadline
        .checked_duration_since(Instant::now())
        .filter(|remaining| !remaining.is_zero())
        .ok_or(RecvTimeoutError::Timeout)?;
    incoming.recv_timeout(remaining)
}

/// A started and greeted worker process. Killed on drop.
pub struct WorkerProcess {
    child: Arc<Mutex<Child>>,
    stdin: Option<ChildStdin>,
    /// Shared so that a receiver split off for another thread reads the same
    /// frames (see [`WorkerProcess::receiver`]).
    incoming: Arc<Mutex<Receiver<Incoming>>>,
    welcome: Welcome,
}

impl WorkerProcess {
    /// Starts the worker and completes the handshake within `timeout`.
    ///
    /// The timeout is long on purpose: macOS evaluates an ad-hoc signed
    /// binary on its first launch, and again after a few idle minutes, and
    /// that evaluation has been measured stalling `exec` for over a minute.
    pub fn start(
        binary: &Path,
        launch: &WorkerLaunch,
        timeout: Duration,
    ) -> Result<Self, SpawnError> {
        Self::start_with_policy(binary, launch, timeout, LandlockPolicy::Required)
    }

    /// Starts a worker with the caller's explicit Linux Landlock policy.
    pub fn start_with_policy(
        binary: &Path,
        launch: &WorkerLaunch,
        timeout: Duration,
        landlock: LandlockPolicy,
    ) -> Result<Self, SpawnError> {
        Self::start_for_profile(binary, launch, timeout, landlock, false)
    }

    pub(crate) fn start_for_profile(
        binary: &Path,
        launch: &WorkerLaunch,
        timeout: Duration,
        landlock: LandlockPolicy,
        codemode: bool,
    ) -> Result<Self, SpawnError> {
        let deadline = Instant::now() + timeout;
        #[cfg(unix)]
        let mut child = spawn_unix(binary, launch, landlock, codemode, deadline)?;
        #[cfg(windows)]
        let mut child = {
            // Disclaimed launch is macOS-only; the Linux Landlock argument
            // has no Windows counterpart.
            let WorkerLaunch::Plain = launch;
            let _ = landlock;
            crate::windows::start(binary, codemode)?
        };
        let stdin = child.stdin.take();
        let (Some(mut stdout), Some(mut stderr)) = (child.stdout.take(), child.stderr.take())
        else {
            kill_and_reap(&mut child);
            return Err(SpawnError::Exec(
                "the worker's pipes were not created".into(),
            ));
        };
        let pid = child.id();

        // Frames are read on their own thread so a receive can time out.
        let (tx, incoming) = frame_channel();
        thread::spawn(move || {
            loop {
                let message = match read_worker_message(&mut stdout) {
                    Ok(m) => Ok(m),
                    Err(FrameError::Closed) => {
                        let _ = tx.send(Err(ChannelError::Closed));
                        return;
                    }
                    Err(FrameError::Decode(e)) => Err(ChannelError::Broken(e.to_string())),
                    Err(e) => {
                        // The stream cannot be framed any further.
                        let _ = tx.send(Err(ChannelError::Broken(e.to_string())));
                        return;
                    }
                };
                if tx.send(message).is_err() {
                    return;
                }
            }
        });
        // The worker writes diagnostics to stderr; they go to the module's
        // log, a line at a time, so a worker cannot fill the pipe and stall.
        let (last_line_tx, last_line) = mpsc::channel();
        thread::spawn(move || {
            let mut buf = [0u8; 4096];
            let mut pending = Vec::new();
            let mut last = String::new();
            let mut log = |line: &[u8]| {
                let line = String::from_utf8_lossy(line);
                let line = line.trim_end();
                tracing::debug!(target: "worker", pid, "{line}");
                if !line.is_empty() {
                    last = utf8_prefix(line, MAX_LAST_LINE_BYTES).to_owned();
                }
            };
            loop {
                match stderr.read(&mut buf) {
                    Ok(0) | Err(_) => break,
                    Ok(n) => {
                        pending.extend_from_slice(&buf[..n]);
                        while let Some(i) = pending.iter().position(|b| *b == b'\n') {
                            let line: Vec<u8> = pending.drain(..=i).collect();
                            log(&line);
                        }
                        // A line longer than this is logged in pieces.
                        if pending.len() > 16 * 1024 {
                            log(&pending);
                            pending.clear();
                        }
                    }
                }
            }
            if !pending.is_empty() {
                log(&pending);
            }
            let _ = last_line_tx.send(last);
        });

        // From here on, a failure drops `child`, which is killed by the
        // guard below rather than left running ungreeted.
        let mut guard = KillOnDrop(Some(child));
        let mut stdin = stdin;
        let mut greet = || -> Result<Welcome, String> {
            let hello = encode_parent_frame(&ParentMessage::Hello {
                protocol_version: PROTOCOL_VERSION,
            })
            .map_err(|e| e.to_string())?;
            stdin
                .as_mut()
                .ok_or("no stdin pipe")?
                .write_all(&hello)
                .map_err(|e| e.to_string())?;
            match recv_handshake(&incoming, deadline) {
                Ok(Ok(WorkerMessage::Welcome(w))) => Ok(w),
                Ok(Ok(WorkerMessage::Refused(Refusal::VersionMismatch {
                    supported,
                    requested,
                }))) => Err(format!(
                    "the worker speaks protocol version {supported} and this ck-basal \
                     {requested}; install both from the same release"
                )),
                Ok(Ok(other)) => Err(format!("expected Welcome, got {}", message_name(&other))),
                Ok(Err(e)) => Err(e.to_string()),
                Err(RecvTimeoutError::Timeout) => {
                    Err(format!("no Welcome within {} s", timeout.as_secs()))
                }
                Err(RecvTimeoutError::Disconnected) => Err("the worker closed its output".into()),
            }
        };
        let welcome = match greet() {
            Ok(welcome) => welcome,
            Err(problem) => {
                let problem = match guard.0.as_mut() {
                    Some(child) => startup_failure(problem, child, deadline),
                    None => problem,
                };
                // Ends the worker, and its stderr with it.
                drop(guard);
                let line = last_line.recv_timeout(LAST_LINE_WAIT).unwrap_or_default();
                return Err(SpawnError::Handshake(with_last_line(problem, &line)));
            }
        };
        let Some(child) = guard.0.take() else {
            return Err(SpawnError::Exec("the worker process was lost".into()));
        };
        Ok(Self {
            child: Arc::new(Mutex::new(child)),
            stdin,
            incoming: Arc::new(Mutex::new(incoming)),
            welcome,
        })
    }

    pub fn pid(&self) -> u32 {
        self.child.lock().unwrap_or_else(|p| p.into_inner()).id()
    }

    pub(crate) fn killer(&self) -> WorkerKiller {
        WorkerKiller(self.child.clone())
    }

    pub fn welcome(&self) -> &Welcome {
        &self.welcome
    }

    pub fn send(&mut self, message: &ParentMessage) -> Result<(), ChannelError> {
        write_frame(self.stdin.as_mut().ok_or(ChannelError::Closed)?, message)
    }

    /// A send side for another thread. It takes the worker's input pipe, so
    /// [`WorkerProcess::send`] reports `Closed` until the writer is restored.
    /// A kill closes the pipe's read end, so a write blocked on a worker that
    /// stopped reading fails instead of waiting forever. `None` while the
    /// pipe is split off or gone.
    pub fn writer(&mut self) -> Option<Box<dyn WorkerWriter>> {
        self.stdin
            .take()
            .map(|stdin| Box::new(ProcessWriter(stdin)) as Box<dyn WorkerWriter>)
    }

    /// Takes back the input pipe once its writer thread has joined.
    pub(crate) fn restore_writer(&mut self, writer: Box<dyn WorkerWriter>) -> Option<()> {
        if self.stdin.is_some() {
            return None;
        }
        let writer: Box<dyn std::any::Any + Send> = writer;
        self.stdin = Some(writer.downcast::<ProcessWriter>().ok()?.0);
        Some(())
    }

    pub fn recv(&mut self, timeout: Duration) -> Result<WorkerMessage, ChannelError> {
        let incoming = self.incoming.lock().unwrap_or_else(|p| p.into_inner());
        match incoming.recv_timeout(timeout) {
            Ok(message) => message,
            Err(RecvTimeoutError::Timeout) => Err(ChannelError::Timeout),
            Err(RecvTimeoutError::Disconnected) => Err(ChannelError::Closed),
        }
    }

    /// A receive side another thread can block on while this process keeps
    /// sending. A kill closes the worker's stdout, and the frame reader then
    /// reports `Closed`, which ends that thread's wait.
    pub fn receiver(&self) -> Box<dyn WorkerReceiver> {
        Box::new(SharedIncoming(self.incoming.clone()))
    }

    /// Whether the process has exited (crashed, or was killed from outside).
    pub fn has_exited(&mut self) -> bool {
        self.exit_status().is_some()
    }

    /// An observed exit, retaining its status so the pool can distinguish a
    /// confinement violation from other deaths. An observation error also
    /// retires the worker: its liveness can no longer be established.
    pub fn exit_status(&mut self) -> Option<std::io::Result<ExitStatus>> {
        try_wait(&mut self.child.lock().unwrap_or_else(|p| p.into_inner())).transpose()
    }

    pub fn kill(&mut self) {
        self.stdin = None;
        let mut child = self.child.lock().unwrap_or_else(|p| p.into_inner());
        kill_and_reap(&mut child);
    }
}

/// The exit status, if the process has ended. Never blocks.
#[cfg(unix)]
fn try_wait(child: &mut Child) -> std::io::Result<Option<ExitStatus>> {
    child.try_wait()
}

#[cfg(windows)]
fn try_wait(child: &mut Child) -> std::io::Result<Option<ExitStatus>> {
    crate::windows::try_wait(child)
}

/// Kills the process and waits for it to end. Errors are ignored: a process
/// that has already ended cannot be killed again, and is reaped either way.
#[cfg(unix)]
fn kill_and_reap(child: &mut Child) {
    let _ = child.kill();
    let _ = child.wait();
}

#[cfg(windows)]
fn kill_and_reap(child: &mut Child) {
    crate::windows::kill_and_reap(child);
}

/// Starts the worker with `Command`: through the disclaiming trampoline on
/// macOS when asked, directly otherwise. A failed disclaim confirmation
/// kills the child rather than falling back to a plain launch.
#[cfg(unix)]
fn spawn_unix(
    binary: &Path,
    launch: &WorkerLaunch,
    landlock: LandlockPolicy,
    codemode: bool,
    deadline: Instant,
) -> Result<Child, SpawnError> {
    #[cfg(target_os = "macos")]
    let (mut command, confirmation) = match launch {
        WorkerLaunch::Disclaimed { trampoline } => {
            let mut builder = DisclaimedCommand::new(trampoline, binary);
            builder
                .env_clear()
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped());
            let (command, confirmation) = builder
                .into_command()
                .map_err(|e| SpawnError::Disclaim(e.to_string()))?;
            (command, Some(confirmation))
        }
        WorkerLaunch::Plain => {
            let mut command = Command::new(binary);
            command
                .env_clear()
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped());
            (command, None)
        }
    };
    #[cfg(not(target_os = "macos"))]
    let mut command = match launch {
        WorkerLaunch::Plain => {
            let mut command = Command::new(binary);
            command
                .env_clear()
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped());
            command
        }
    };
    #[cfg(target_os = "linux")]
    command.arg(format!("--landlock={}", landlock.as_str()));
    #[cfg(not(target_os = "linux"))]
    let _ = landlock;
    codemode_address_space(&mut command, codemode);
    let child = command
        .spawn()
        .map_err(|e| SpawnError::Exec(format!("{}: {e}", binary.display())))?;
    // The command holds this process's copy of the trampoline's confirmation
    // pipe. The confirmation reads that pipe to end-of-file, which never comes
    // while a copy stays open here, so drop it before confirming.
    drop(command);
    #[cfg(target_os = "macos")]
    if let Some(confirmation) = confirmation
        && let Err(error) = confirmation.confirm(deadline)
    {
        let mut child = child;
        let _ = child.kill();
        let _ = child.wait();
        return Err(SpawnError::Disclaim(error.to_string()));
    }
    #[cfg(not(target_os = "macos"))]
    let _ = deadline;
    Ok(child)
}

struct SharedIncoming(Arc<Mutex<Receiver<Incoming>>>);

impl WorkerReceiver for SharedIncoming {
    fn recv(&mut self) -> Result<WorkerMessage, ChannelError> {
        let incoming = self.0.lock().unwrap_or_else(|p| p.into_inner());
        incoming.recv().unwrap_or(Err(ChannelError::Closed))
    }
}

/// The worker's input pipe, split off for a writer thread; see
/// [`WorkerProcess::writer`].
struct ProcessWriter(ChildStdin);

impl WorkerWriter for ProcessWriter {
    fn send(&mut self, message: &ParentMessage) -> Result<(), ChannelError> {
        write_frame(&mut self.0, message)
    }
}

fn write_frame(stdin: &mut ChildStdin, message: &ParentMessage) -> Result<(), ChannelError> {
    let frame = encode_parent_frame(message).map_err(|e| ChannelError::Broken(e.to_string()))?;
    stdin
        .write_all(&frame)
        .and_then(|_| stdin.flush())
        .map_err(|e| match e.kind() {
            std::io::ErrorKind::BrokenPipe => ChannelError::Closed,
            _ => ChannelError::Broken(e.to_string()),
        })
}

/// The receiver of a lease whose process is already gone.
pub(crate) struct Ended;

impl WorkerReceiver for Ended {
    fn recv(&mut self) -> Result<WorkerMessage, ChannelError> {
        Err(ChannelError::Closed)
    }
}

#[cfg(unix)]
fn codemode_address_space(command: &mut Command, codemode: bool) {
    #[cfg(target_os = "linux")]
    if codemode {
        use std::os::unix::process::CommandExt;
        // Set the child's address-space cap before exec: the Linux sandbox
        // later denies changing process limits. Flow workers keep the parent's limits.
        unsafe {
            command.pre_exec(|| {
                let limit = libc::rlimit {
                    rlim_cur: basal_proto::CODEMODE_ADDRESS_SPACE_BYTES as libc::rlim_t,
                    rlim_max: basal_proto::CODEMODE_ADDRESS_SPACE_BYTES as libc::rlim_t,
                };
                if libc::setrlimit(libc::RLIMIT_AS, &limit) != 0 {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(())
            });
        }
    }
    #[cfg(not(target_os = "linux"))]
    let _ = (command, codemode);
}

#[derive(Clone)]
pub(crate) struct WorkerKiller(Arc<Mutex<Child>>);

impl WorkerKiller {
    #[cfg(unix)]
    fn signal_with(&self, signal: impl FnOnce(u32) -> bool) -> bool {
        let mut child = self.0.lock().unwrap_or_else(|p| p.into_inner());
        // A cached exit status means the pid may already belong to somebody
        // else. Exclude every reaper until after the signal is issued.
        if !matches!(child.try_wait(), Ok(None)) {
            return false;
        }
        signal(child.id())
    }

    #[cfg(unix)]
    pub(crate) fn kill(&self) -> bool {
        self.signal_with(|pid| {
            let Ok(pid) = libc::pid_t::try_from(pid) else {
                return false;
            };
            // SAFETY: the child mutex excludes reaping while its pid is signalled.
            unsafe { libc::kill(pid, libc::SIGKILL) == 0 }
        })
    }

    /// Kills the worker's job and process through the handles the wrapper
    /// owns. A handle names one process for as long as it is open, so no
    /// recycled id can be hit.
    #[cfg(windows)]
    pub(crate) fn kill(&self) -> bool {
        crate::windows::kill_if_running(&self.0.lock().unwrap_or_else(|p| p.into_inner()))
    }
}

/// Kills a child that never became a [`WorkerProcess`].
struct KillOnDrop(Option<Child>);

impl Drop for KillOnDrop {
    fn drop(&mut self) {
        if let Some(child) = self.0.as_mut() {
            kill_and_reap(child);
        }
    }
}

fn message_name(message: &WorkerMessage) -> &'static str {
    match message {
        WorkerMessage::Welcome(_) => "Welcome",
        WorkerMessage::HostCall(_) => "HostCall",
        WorkerMessage::Blocked { .. } => "Blocked",
        WorkerMessage::Finished { .. } => "Finished",
        WorkerMessage::Refused(_) => "Refused",
        WorkerMessage::Console { .. } => "Console",
        WorkerMessage::Warning { .. } => "Warning",
    }
}

impl Drop for WorkerProcess {
    fn drop(&mut self) {
        self.kill();
    }
}

#[cfg(test)]
mod buffer_tests {
    use super::*;

    #[cfg(windows)]
    #[test]
    fn windows_startup_status_preserves_the_full_exit_code() {
        use std::os::windows::process::ExitStatusExt;
        assert_eq!(
            startup_status(ExitStatus::from_raw(0xC000_0142)),
            "exit status: 0xC0000142"
        );
    }

    #[test]
    fn incoming_frames_have_bounded_capacity() {
        let (tx, incoming) = frame_channel();
        tx.try_send(Err(ChannelError::Closed)).unwrap();
        tx.try_send(Err(ChannelError::Closed)).unwrap();
        assert!(matches!(
            tx.try_send(Err(ChannelError::Closed)),
            Err(BufferError::Full)
        ));
        assert!(matches!(
            incoming.recv().unwrap(),
            Err(ChannelError::Closed)
        ));
        tx.try_send(Err(ChannelError::Closed)).unwrap();
        drop(incoming);
        assert!(tx.send(Err(ChannelError::Closed)).is_err());
    }

    #[cfg(unix)]
    #[test]
    fn a_reaped_worker_handle_never_signals_a_recycled_pid() {
        let mut child = Command::new("/usr/bin/true").spawn().unwrap();
        child.wait().unwrap();
        let killer = WorkerKiller(Arc::new(Mutex::new(child)));
        let mut signalled = false;
        killer.signal_with(|_| {
            signalled = true;
            true
        });
        assert!(!signalled, "a reaped pid no longer identifies the worker");
    }

    #[test]
    fn expired_launch_budget_cannot_accept_a_queued_welcome() {
        let (tx, incoming) = mpsc::channel();
        tx.send(Err(ChannelError::Closed)).unwrap();
        assert!(matches!(
            recv_handshake(&incoming, Instant::now()),
            Err(RecvTimeoutError::Timeout)
        ));
    }
}

#[cfg(all(test, target_os = "macos"))]
mod codemode_limits {
    use super::*;

    #[test]
    fn macos_codemode_leaves_address_space_limit_inherited() {
        fn limit(codemode: bool) -> Vec<u8> {
            let mut command = Command::new("/bin/sh");
            command.args(["-c", "ulimit -v"]);
            codemode_address_space(&mut command, codemode);
            let output = command.output().unwrap();
            assert!(output.status.success());
            output.stdout
        }
        // macOS workers inherit the same limit as ordinary launches. The
        // Linux-only cap must not leak into the privacy-identity trampoline.
        assert_eq!(limit(true), limit(false));
    }
}
