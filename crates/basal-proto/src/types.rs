//! The data carried between the parent and a worker.

use std::fmt;

use crate::limits::MAX_VALUE_BYTES;

/// JSON text crossing the process boundary.
///
/// Values travel as text and are parsed only inside the VM with `JSON.parse`
/// (or by the parent, which owns them), never evaluated as source. The text
/// is capped at [`MAX_VALUE_BYTES`] when it is constructed or decoded, which
/// is before anything parses it. Its JSON validity is not checked here: the
/// receiver that parses it reports a typed error if it is malformed.
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct JsonText(String);

/// A value longer than the hard cap.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValueTooLarge {
    pub bytes: usize,
    pub cap: usize,
}

impl fmt::Display for ValueTooLarge {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "value of {} bytes exceeds the cap of {}",
            self.bytes, self.cap
        )
    }
}

impl std::error::Error for ValueTooLarge {}

impl JsonText {
    /// Wraps text, refusing anything longer than [`MAX_VALUE_BYTES`].
    pub fn new(text: impl Into<String>) -> Result<Self, ValueTooLarge> {
        let text = text.into();
        if text.len() > MAX_VALUE_BYTES {
            return Err(ValueTooLarge {
                bytes: text.len(),
                cap: MAX_VALUE_BYTES,
            });
        }
        Ok(Self(text))
    }

    /// The JSON `null`, used where a value is required but absent.
    pub fn null() -> Self {
        Self("null".to_owned())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn into_string(self) -> String {
        self.0
    }
}

impl fmt::Debug for JsonText {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        const SHOWN: usize = 120;
        if self.0.len() <= SHOWN {
            write!(f, "JsonText({:?})", self.0)
        } else {
            let shown = crate::utf8_prefix(&self.0, SHOWN);
            write!(f, "JsonText({:?}... {} bytes)", shown, self.0.len())
        }
    }
}

/// A BLAKE3 digest of a host call's argument text.
///
/// Replay compares this digest, not the arguments themselves, so a recorded
/// prefix does not have to ship every argument back to the worker.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct ArgsDigest(pub [u8; 32]);

impl ArgsDigest {
    /// The digest of the exact argument text the VM produced with
    /// `JSON.stringify`. Both sides must hash the same bytes, so the parent
    /// hashes the text it received in the host call, never a re-serialised
    /// copy.
    pub fn of(args: &JsonText) -> Self {
        Self(*blake3::hash(args.as_str().as_bytes()).as_bytes())
    }
}

impl fmt::Debug for ArgsDigest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ArgsDigest({})", hex(&self.0[..8]))
    }
}

/// A BLAKE3 digest of the worker's lockdown prelude. The parent records it
/// with each run, and the worker refuses to replay under a different one.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct PreludeHash(pub [u8; 32]);

impl PreludeHash {
    pub fn of(source: &str) -> Self {
        Self(*blake3::hash(source.as_bytes()).as_bytes())
    }
}

impl fmt::Debug for PreludeHash {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "PreludeHash({})", hex(&self.0[..8]))
    }
}

use crate::util::hex;

/// Which host-call primitives a script is given. Only [`Profile::Codemode`]
/// scripts get the shell and sleep.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Profile {
    /// Unattended flows: every host call journaled, and no shell by any route.
    Flow,
    /// Interactive codemode, with shell access and sleep.
    Codemode,
}

/// The host primitives a script can call, other than module ops.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Primitive {
    /// A clock read (`Date.now()`, `new Date()`, `Date()`, `now()`).
    Now,
    /// A random sample (`Math.random()`, `random()`).
    Random,
    Facts,
    SinkDigest,
    SinkStatus,
    SinkBoard,
    SinkWaitResolve,
    SinkRoomPost,
    SinkNoticeSend,
    SinkNoticeResolve,
    KvGet,
    KvSet,
    KvDelete,
    /// Shell access, which exists only in the codemode profile.
    Sh,
    /// The host built-ins: file, git and network access carried out by the
    /// parent within the manifest's `fs`, `git` and `net` lines. The worker
    /// itself still has no file or socket access.
    FsRead,
    FsList,
    FsStat,
    FsWrite,
    GitLog,
    GitRevParse,
    GitDescribeTags,
    GitShow,
    GitDiff,
    NetFetch,
    InstanceEnd,
    /// A codemode pause: the parent delivers `null` after the requested
    /// milliseconds. The worker has no timers, so a program waits by asking
    /// the parent. Flows never get it, because a flow activation is journaled
    /// and replayed and a pause has no recorded outcome to replay.
    Sleep,
}

impl Primitive {
    pub const ALL: [Primitive; 26] = [
        Self::Now,
        Self::Random,
        Self::Facts,
        Self::SinkDigest,
        Self::SinkStatus,
        Self::SinkBoard,
        Self::SinkWaitResolve,
        Self::SinkRoomPost,
        Self::SinkNoticeSend,
        Self::SinkNoticeResolve,
        Self::KvGet,
        Self::KvSet,
        Self::KvDelete,
        Self::Sh,
        Self::FsRead,
        Self::FsList,
        Self::FsStat,
        Self::FsWrite,
        Self::GitLog,
        Self::GitRevParse,
        Self::GitDescribeTags,
        Self::GitShow,
        Self::GitDiff,
        Self::NetFetch,
        Self::InstanceEnd,
        Self::Sleep,
    ];

    /// The wire code. Zero is reserved for module ops in [`CallKind`], and 31 is retired.
    pub fn code(self) -> u8 {
        match self {
            Self::Now => 1,
            Self::Random => 2,
            Self::Facts => 3,
            // 4 and 5 were classify and llm. Keep them reserved.
            Self::SinkDigest => 6,
            Self::SinkStatus => 7,
            Self::KvGet => 8,
            Self::KvSet => 9,
            Self::KvDelete => 10,
            Self::Sh => 11,
            Self::FsRead => 12,
            Self::FsList => 13,
            Self::FsStat => 14,
            Self::FsWrite => 15,
            Self::GitLog => 16,
            Self::GitRevParse => 17,
            Self::GitDescribeTags => 18,
            Self::GitShow => 19,
            Self::GitDiff => 20,
            Self::NetFetch => 21,
            Self::InstanceEnd => 24,
            Self::SinkBoard => 25,
            Self::SinkWaitResolve => 26,
            Self::Sleep => 27,
            Self::SinkRoomPost => 28,
            Self::SinkNoticeSend => 29,
            Self::SinkNoticeResolve => 30,
        }
    }

    pub fn from_code(code: u8) -> Option<Self> {
        Self::ALL.into_iter().find(|p| p.code() == code)
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::Now => "now",
            Self::Random => "random",
            Self::Facts => "facts",
            Self::SinkDigest => "sink.digest",
            Self::SinkStatus => "sink.status",
            Self::SinkBoard => "sink.board",
            Self::SinkWaitResolve => "sink.wait.resolve",
            Self::SinkRoomPost => "sink.room.post",
            Self::SinkNoticeSend => "sink.notice.send",
            Self::SinkNoticeResolve => "sink.notice.resolve",
            Self::KvGet => "kv.get",
            Self::KvSet => "kv.set",
            Self::KvDelete => "kv.delete",
            Self::Sh => "sh",
            // The built-ins carry the names a script calls them by.
            Self::FsRead => "fs.read",
            Self::FsList => "fs.list",
            Self::FsStat => "fs.stat",
            Self::FsWrite => "fs.write",
            Self::GitLog => "git.log",
            Self::GitRevParse => "git.revParse",
            Self::GitDescribeTags => "git.describeTags",
            Self::GitShow => "git.show",
            Self::GitDiff => "git.diff",
            Self::NetFetch => "net.fetch",
            Self::InstanceEnd => "instance.end",
            Self::Sleep => "sleep",
        }
    }

    /// Whether this is one of the file, git or network built-ins.
    pub fn is_builtin(self) -> bool {
        matches!(
            self,
            Self::FsRead
                | Self::FsList
                | Self::FsStat
                | Self::FsWrite
                | Self::GitLog
                | Self::GitRevParse
                | Self::GitDescribeTags
                | Self::GitShow
                | Self::GitDiff
                | Self::NetFetch
        )
    }
}

/// What a host call asks for. A module op is a call to a named operation on
/// a named module; it is carried as separate module and op names, never as
/// one dotted string, so no check ever depends on parsing a name.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum CallKind {
    Op {
        module: String,
        op: String,
    },
    /// A module call whose arguments include the target agent and payload.
    OpFor {
        module: String,
        op: String,
    },
    Primitive(Primitive),
    /// A catalog tool; its JSON input is carried in `HostCall::args`.
    Tool {
        name: String,
    },
    /// Historical flow records only. Not accepted by the worker protocol.
    RetiredModel(RetiredModel),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RetiredModel {
    Classify,
    Llm,
}

impl RetiredModel {
    pub fn stored_code(self) -> u8 {
        match self {
            Self::Classify => 4,
            Self::Llm => 5,
        }
    }

    pub fn from_stored_code(code: u8) -> Option<Self> {
        match code {
            4 => Some(Self::Classify),
            5 => Some(Self::Llm),
            _ => None,
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::Classify => "classify",
            Self::Llm => "llm",
        }
    }
}

impl CallKind {
    /// Synchronous calls must be answered before the script continues,
    /// because their JavaScript contract returns a plain value (`Date.now()`
    /// returns a number). The parent answers them immediately with a
    /// delivery for the same position.
    pub fn is_synchronous(&self) -> bool {
        matches!(self, Self::Primitive(Primitive::Now | Primitive::Random))
    }

    pub fn is_shell(&self) -> bool {
        matches!(self, Self::Primitive(Primitive::Sh))
    }

    /// A codemode pause, which only the codemode profile may issue.
    pub fn is_sleep(&self) -> bool {
        matches!(self, Self::Primitive(Primitive::Sleep))
    }
}

impl fmt::Display for CallKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Op { module, op } => write!(f, "op ({module}, {op})"),
            Self::OpFor { module, op } => write!(f, "target op ({module}, {op})"),
            Self::Primitive(p) => write!(f, "{}", p.name()),
            Self::Tool { name } => write!(f, "tool ({name})"),
            Self::RetiredModel(model) => f.write_str(model.name()),
        }
    }
}

/// How a host call ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Settlement {
    Fulfilled,
    /// A final host error (denied, not found, invalid arguments). Rejections
    /// are journaled and replayed in order exactly like fulfilments.
    Rejected,
}

/// Per-activation limits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Budgets {
    /// JavaScript execution time, in microseconds of the worker thread's CPU
    /// time spent inside the engine. Time spent waiting on the parent does
    /// not count. Replay counts, so size it to include replay.
    pub js_time_micros: u64,
    /// The QuickJS heap limit for the activation's runtime.
    pub memory_bytes: u64,
    /// The QuickJS stack limit.
    pub stack_bytes: u64,
    /// The largest argument or result text the activation may produce, at
    /// most [`MAX_VALUE_BYTES`].
    pub max_value_bytes: u32,
}

impl Default for Budgets {
    fn default() -> Self {
        Self {
            js_time_micros: 1_000_000,
            memory_bytes: 8 * 1024 * 1024,
            // QuickJS frames are large (about 1.5 KiB per JS call level in a
            // release build), so 1 MiB allows recursion a few hundred deep.
            stack_bytes: 1024 * 1024,
            max_value_bytes: 256 * 1024,
        }
    }
}

/// The outcome of a call, as recorded in the journal or newly delivered.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordedOutcome {
    pub settlement: Settlement,
    pub value: JsonText,
    /// The order in which the outcome was handed to the VM, across the whole
    /// run. Replay releases outcomes in this order, not in issue order, which
    /// is what keeps `Promise.race` and `Promise.any` choosing the same winner.
    pub delivery_order: u64,
}

/// One journaled call: its signature, and its outcome if one was recorded.
///
/// A call with no outcome was issued before the journal was cut (a long call
/// still running, or one whose result was lost); the parent still owes it an
/// outcome, so the worker treats it as outstanding without issuing it again.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordedCall {
    pub position: u64,
    pub kind: CallKind,
    pub args_digest: ArgsDigest,
    pub outcome: Option<RecordedOutcome>,
}

/// Everything an activation needs, in one message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActivationRequest {
    /// Chosen by the parent and echoed in the result, so the parent can match
    /// a result to the activation it started.
    pub activation_id: u64,
    pub profile: Profile,
    /// Catalog names exposed by the codemode prelude. Empty for `Profile::Flow`.
    pub tools: Vec<String>,
    /// The prelude the parent expects. A worker with a different lockdown
    /// prelude refuses the activation: the replayed run would not execute in
    /// the same environment as the recorded run, so its calls could differ.
    pub prelude_hash: PreludeHash,
    /// The exact approved script source.
    pub script: String,
    /// The trigger payload, exposed to the script as the frozen `trigger`.
    pub trigger: JsonText,
    /// Admission-time instance identity, exposed as `self`; null for plain flows.
    /// For `Profile::Codemode` it is `{"worker":true}` if a worker session runs
    /// the program and null otherwise; the program can't read it.
    pub self_input: JsonText,
    /// Admission-time template values; null outside template instances.
    pub params_input: JsonText,
    pub budgets: Budgets,
    /// The run's recorded calls, positions `0..n` in order.
    pub prefix: Vec<RecordedCall>,
}

/// A call the worker issues to the parent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HostCall {
    pub position: u64,
    pub kind: CallKind,
    pub args: JsonText,
}

/// An outcome the parent delivers to the worker.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Outcome {
    pub position: u64,
    pub settlement: Settlement,
    pub value: JsonText,
    pub delivery_order: u64,
}

/// How the worker confined itself before reading its first frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Confinement {
    /// The deny-by-default Seatbelt profile applied through `sandbox_init`.
    Seatbelt,
    /// Linux syscall filtering, with a Landlock report when that layer applied.
    Linux {
        seccomp: bool,
        landlock: Option<LandlockReport>,
    },
    /// Windows AppContainer with LPAC, restricted tokens, and mitigation policies.
    Windows {
        lpac: bool,
        untrusted: bool,
        no_thread_token: bool,
        mitigations: bool,
        handle_table: bool,
    },
    /// No OS sandbox. A production parent refuses such a worker.
    None,
}

/// The Landlock ABI available at runtime and the ABI the worker applied.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LandlockReport {
    pub runtime_abi: u32,
    pub applied_abi: u32,
}

/// The worker's reply to the handshake.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Welcome {
    pub protocol_version: u32,
    /// The engine and binding versions as one string (for example
    /// "quickjs-ng 0.16.2 via rquickjs 0.14.0"), part of a run's runtime
    /// fingerprint together with the prelude hash.
    pub engine: String,
    /// Fingerprint of `prelude.js`, the source used by `Profile::Flow`.
    pub prelude_hash: PreludeHash,
    pub confinement: Confinement,
    /// Fingerprint of `codemode_prelude.js`, used by `Profile::Codemode`. Keeping
    /// it separate lets that API change without changing a flow's fingerprint.
    pub codemode_prelude_hash: PreludeHash,
}

/// A call's identity for replay comparison.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CallSignature {
    pub kind: CallKind,
    pub args_digest: ArgsDigest,
}

/// Ways a replay can disagree with the journal.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Nondeterminism {
    /// The script issued a different call at a recorded position.
    Divergence {
        position: u64,
        recorded: CallSignature,
        observed: CallSignature,
    },
    /// A recorded outcome was due for release, but the replay had not issued
    /// its call (or had already settled it).
    UnreleasedOutcome { position: u64, delivery_order: u64 },
    /// The script finished without issuing a recorded call.
    UnconsumedCall { position: u64 },
}

/// Why an activation failed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Failure {
    /// The script threw or its top-level promise rejected.
    Script {
        message: String,
    },
    /// The top-level rejection is the same object the prelude created for
    /// this host outcome, not a script-created error with similar fields.
    ScriptHostRejection {
        position: u64,
        message: String,
    },
    Nondeterminism(Nondeterminism),
    /// The script tried to issue a call its profile forbids.
    ProfileViolation {
        kind: CallKind,
    },
    /// The worker's lockdown prelude differs from the one the parent recorded
    /// for the run, so the replayed run would not execute in the same
    /// environment as the recorded run.
    EngineMismatch {
        expected: PreludeHash,
        actual: PreludeHash,
    },
    /// The activation request was inconsistent (bad prefix, bad budgets).
    InvalidRequest {
        detail: String,
    },
    /// The script passed arguments larger than the value cap.
    ArgumentsTooLarge {
        bytes: u64,
        cap: u64,
    },
    /// The script's result is larger than the value cap.
    ResultTooLarge {
        bytes: u64,
        cap: u64,
    },
    /// The script's result cannot be expressed as JSON.
    ResultNotSerializable {
        detail: String,
    },
    /// A value from the parent could not be parsed as data.
    InvalidHostValue {
        position: u64,
        detail: String,
    },
    /// The channel to the parent broke during the activation.
    HostLink {
        detail: String,
    },
    /// The engine failed in a way no script action explains.
    Engine {
        detail: String,
    },
}

/// Plain text for people and models. The Debug form escapes the script's own
/// message a second time and names Rust types, which callers cannot act on.
impl fmt::Display for Failure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Script { message } => f.write_str(message),
            Self::ScriptHostRejection { position, message } => {
                write!(f, "call {} rejected: {message}", position + 1)
            }
            Self::Nondeterminism(Nondeterminism::Divergence {
                position,
                recorded,
                observed,
            }) => write!(
                f,
                "replay diverged at call {}: recorded {}, observed {}",
                position + 1,
                recorded.kind,
                observed.kind
            ),
            Self::Nondeterminism(Nondeterminism::UnreleasedOutcome { position, .. }) => write!(
                f,
                "replay did not issue call {} before its recorded outcome was due",
                position + 1
            ),
            Self::Nondeterminism(Nondeterminism::UnconsumedCall { position }) => write!(
                f,
                "replay finished without issuing recorded call {}",
                position + 1
            ),
            Self::ProfileViolation { kind } => write!(f, "{kind} is not allowed here"),
            Self::EngineMismatch { expected, actual } => write!(
                f,
                "worker prelude {} differs from the expected {}",
                hex(&actual.0[..8]),
                hex(&expected.0[..8])
            ),
            Self::InvalidRequest { detail } => write!(f, "invalid activation request: {detail}"),
            Self::ArgumentsTooLarge { bytes, cap } => {
                write!(f, "call input has {bytes} bytes, over the {cap}-byte cap")
            }
            Self::ResultTooLarge { bytes, cap } => {
                write!(f, "return value has {bytes} bytes, over the {cap}-byte cap")
            }
            Self::ResultNotSerializable { detail } => {
                write!(f, "return value is not JSON: {detail}")
            }
            Self::InvalidHostValue { position, detail } => write!(
                f,
                "the answer to call {} is not valid data: {detail}",
                position + 1
            ),
            Self::HostLink { detail } => write!(f, "lost the link to the parent: {detail}"),
            Self::Engine { detail } => write!(f, "engine failure: {detail}"),
        }
    }
}

/// Which per-activation limit ended an activation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BudgetKind {
    JsTime,
    Memory,
    Stack,
}

/// How an activation ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ActivationResult {
    Completed {
        value: JsonText,
    },
    Failed(Failure),
    /// The script is blocked only on calls the parent reported as
    /// long-running; the VM is dropped and the run resumes by replay.
    Suspended {
        awaited: Vec<u64>,
    },
    /// The script is waiting on a promise that no host call will settle.
    Stalled,
    BudgetExhausted(BudgetKind),
}

/// What the worker was doing when it refused a frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerState {
    AwaitingHello,
    Idle,
    AwaitingSyncReply,
    Blocked,
}

/// Message kinds, used to name the frame a refusal is about.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MessageKind {
    Hello,
    Activate,
    Deliver,
    LongRunning,
    Shutdown,
}

/// Why the worker refused a frame from the parent. A refusal never ends the
/// worker, except [`Refusal::Oversized`], after which the byte stream can no
/// longer be split into frames and the worker exits with code 3.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Refusal {
    Malformed {
        detail: String,
    },
    Oversized {
        declared: u64,
        max: u64,
    },
    UnexpectedFrame {
        received: MessageKind,
        state: WorkerState,
    },
    VersionMismatch {
        supported: u32,
        requested: u32,
    },
    /// A delivery or long-running report named a position the worker is not
    /// waiting on.
    UnknownPosition {
        position: u64,
    },
    /// A delivery order did not increase.
    DeliveryOrderRegression {
        last: u64,
        received: u64,
    },
}

/// Frames the parent sends.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ParentMessage {
    Hello {
        protocol_version: u32,
    },
    Activate(Box<ActivationRequest>),
    Deliver(Outcome),
    /// In reply to [`WorkerMessage::Blocked`]: these awaited calls are
    /// long-running and will not settle soon.
    LongRunning {
        positions: Vec<u64>,
    },
    Shutdown,
}

/// Frames the worker sends.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WorkerMessage {
    /// A complete console line, including its trailing newline; not a host call.
    Console {
        line: String,
    },
    /// A worker-observed unhandled rejection; never a host call or console log.
    Warning {
        message: String,
    },
    Welcome(Welcome),
    HostCall(HostCall),
    /// The script can make no progress until one of these calls settles. The
    /// parent answers with exactly one [`ParentMessage::Deliver`] for one of
    /// them, or a [`ParentMessage::LongRunning`] naming the ones that are.
    Blocked {
        awaiting: Vec<u64>,
    },
    Finished {
        activation_id: u64,
        result: ActivationResult,
    },
    Refused(Refusal),
}

impl ParentMessage {
    pub fn kind(&self) -> MessageKind {
        match self {
            Self::Hello { .. } => MessageKind::Hello,
            Self::Activate(_) => MessageKind::Activate,
            Self::Deliver(_) => MessageKind::Deliver,
            Self::LongRunning { .. } => MessageKind::LongRunning,
            Self::Shutdown => MessageKind::Shutdown,
        }
    }
}
