//! File work that the system never finishes, or finishes long after the script was
//! told that it failed.

use basal_host::builtins::fs::{TempHold, TempLease, TempLedger, TempRemoval};
use basal_host::builtins::limit_test_support::{change_of, hold, with_limit};
use basal_host::builtins::{self, BuiltinHost, Failure, Grant, codes, envelope};
use basal_host::{Host, TransportError};
use basal_proto::Primitive;
use serde_json::{Value, json};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::time::{Duration, Instant};

const SOON: Duration = Duration::from_millis(50);
/// Enough for a slow machine to get from the start of a call to the held step.
const REACHES_THE_HOLD: Duration = Duration::from_secs(2);
const LONG: Duration = Duration::from_secs(20);

struct Tree(PathBuf);

impl Tree {
    fn new() -> Self {
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "basal-limits-{}-{}",
            std::process::id(),
            SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&path).unwrap();
        // The temporary folder can be behind a symlink, or spelled in a short form.
        let real = std::fs::canonicalize(&path).unwrap();
        let text = real.to_str().unwrap();
        Self(PathBuf::from(text.strip_prefix(r"\\?\").unwrap_or(text)))
    }

    fn path(&self, name: &str) -> String {
        self.0.join(name).to_str().unwrap().to_owned()
    }

    fn names(&self) -> Vec<String> {
        let mut names: Vec<_> = std::fs::read_dir(&self.0)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect();
        names.sort();
        names
    }

    fn envelope(&self, args: Value) -> Value {
        let grant = Grant {
            roots: vec![self.0.to_str().unwrap().to_owned()],
            ..Grant::default()
        };
        envelope(&args, &grant)
    }
}

impl Drop for Tree {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn refused(result: Result<Value, Failure>) -> builtins::Denial {
    match result {
        Err(Failure::Refused(denial)) => denial,
        other => panic!("expected a refusal: {other:?}"),
    }
}

/// Counts the writes that recorded a temporary file, and can stop each one while
/// that file is on disk.
#[derive(Default)]
struct Ledger {
    recorded: AtomicU64,
    cleared: Arc<AtomicU64>,
    gate: Mutex<Option<mpsc::Receiver<()>>>,
}

struct Hold(Arc<AtomicU64>);

impl TempHold for Hold {
    fn clear(self: Box<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

impl TempLedger for Ledger {
    fn record(&self, _: &TempLease) -> Result<Box<dyn TempHold>, String> {
        self.recorded.fetch_add(1, Ordering::SeqCst);
        Ok(Box::new(Hold(self.cleared.clone())))
    }

    fn created(&self, _: &TempLease) {
        let gate = self.gate.lock().unwrap().take();
        if let Some(gate) = gate {
            let _ = gate.recv();
        }
    }
}

impl Ledger {
    fn wait_for_cleared(&self, count: u64) {
        let until = Instant::now() + LONG;
        while self.cleared.load(Ordering::SeqCst) < count {
            assert!(Instant::now() < until, "the held write never ended");
            std::thread::sleep(Duration::from_millis(2));
        }
    }
}

#[test]
fn a_call_the_system_never_answers_is_refused_in_time() {
    let host = BuiltinHost::default();
    for primitive in [
        Primitive::FsRead,
        Primitive::FsStat,
        Primitive::FsList,
        Primitive::FsWrite,
        Primitive::GitRevParse,
    ] {
        // Only a few unanswered calls per folder are left waiting, so each
        // built-in gets a folder of its own.
        let tree = Tree::new();
        let folder = tree.0.to_str().unwrap().to_owned();
        let file = tree.path("a.txt");
        std::fs::write(&file, "text").unwrap();
        let (path, args) = match primitive {
            Primitive::FsList => (&folder, json!({"path": folder})),
            Primitive::GitRevParse => (&folder, json!({"repo": folder, "ref": "HEAD"})),
            Primitive::FsWrite => (&file, json!({"path": file, "text": "new"})),
            _ => (&file, json!({"path": file})),
        };
        let envelope = tree.envelope(args);
        let call = builtins::parse(primitive, &envelope["args"]).unwrap();
        let grant: Grant = serde_json::from_value(envelope["grant"].clone()).unwrap();
        let held = hold(path);
        // The check before a call is journaled resolves the path as well.
        for denial in [
            with_limit(SOON, || builtins::authorize(&call, &grant)).unwrap_err(),
            refused(with_limit(SOON, || {
                host.run_call(primitive, &envelope, Some("held"))
            })),
        ] {
            assert_eq!(denial.code, codes::TIMEOUT, "{primitive:?}: {denial:?}");
            assert!(denial.message.contains(path.as_str()), "{denial:?}");
            assert_eq!(
                denial.message.contains("question about access"),
                cfg!(target_os = "macos"),
                "{denial:?}"
            );
        }
        drop(held);
        assert_eq!(std::fs::read_to_string(&file).unwrap(), "text");
    }
}

#[test]
fn a_write_that_was_given_up_never_replaces_the_file_later() {
    let tree = Tree::new();
    let file = tree.path("out.txt");
    std::fs::write(&file, "old").unwrap();
    let host = BuiltinHost::default();
    let ledger = Arc::new(Ledger::default());
    host.bind_fs_temps(ledger.clone());
    let (release, gate) = mpsc::channel();
    *ledger.gate.lock().unwrap() = Some(gate);

    let slow = tree.envelope(json!({"path": file, "text": "slow"}));
    let denial = refused(with_limit(REACHES_THE_HOLD, || {
        host.run_call(Primitive::FsWrite, &slow, Some("slow"))
    }));
    assert_eq!(denial.code, codes::TIMEOUT);
    assert!(denial.message.contains("was not changed"), "{denial:?}");
    assert_eq!(std::fs::read_to_string(&file).unwrap(), "old");
    assert_eq!(tree.names().len(), 2, "the held write's file is on disk");

    // The script goes on, and its next write to the same file counts.
    let next = tree.envelope(json!({"path": file, "text": "next"}));
    host.run_call(Primitive::FsWrite, &next, Some("next"))
        .unwrap();
    release.send(()).unwrap();
    ledger.wait_for_cleared(2);
    assert_eq!(std::fs::read_to_string(&file).unwrap(), "next");
    assert_eq!(tree.names(), ["out.txt"]);
}

#[test]
fn a_repeated_write_waits_for_the_earlier_send_instead_of_competing_with_it() {
    let tree = Tree::new();
    let file = tree.path("out.txt");
    let host = BuiltinHost::default();
    let ledger = Arc::new(Ledger::default());
    host.bind_fs_temps(ledger.clone());
    let write = tree.envelope(json!({"path": file, "text": "text"}));

    // While the system replaces the file, nobody can say how that ends.
    let held = hold(&change_of(&file));
    let first = with_limit(REACHES_THE_HOLD, || {
        host.run_call(Primitive::FsWrite, &write, Some("same"))
    });
    assert!(
        matches!(
            first,
            Err(Failure::Transport(TransportError::Unavailable {
                sent: basal_host::Sent::Maybe(basal_host::UnknownReason::ReplyTimeout),
                ..
            }))
        ),
        "{first:?}"
    );
    let release = std::thread::spawn(move || {
        std::thread::sleep(SOON);
        drop(held);
    });
    let again = with_limit(LONG, || {
        host.run_call(Primitive::FsWrite, &write, Some("same"))
    });
    release.join().unwrap();
    assert_eq!(again.unwrap(), json!({"bytes": 4}));
    assert_eq!(std::fs::read_to_string(&file).unwrap(), "text");
    assert_eq!(
        ledger.recorded.load(Ordering::SeqCst),
        1,
        "the second send must not start a write of its own"
    );
    assert_eq!(tree.names(), ["out.txt"]);
}

#[test]
fn a_late_cleanup_leaves_a_temporary_file_that_may_belong_to_a_new_write() {
    let tree = Tree::new();
    let dir = tree.0.to_str().unwrap().to_owned();
    let lease = TempLease {
        call_key: "k".into(),
        dir: tree.0.clone(),
        target: "out.txt".into(),
        temp: ".basal-call-k.tmp".into(),
        roots: vec![dir.clone()],
    };
    std::fs::write(tree.path(".basal-call-k.tmp"), "").unwrap();
    let held = hold(&dir);
    let late = with_limit(SOON, || builtins::fs::remove_temp(&lease));
    assert_eq!(late.unwrap_err().code, codes::TIMEOUT);
    assert!(
        builtins::fs::remove_temp(&lease).is_err(),
        "no second helper while the first one waits"
    );
    drop(held);
    // The file is still there for a removal that somebody waits for.
    let until = Instant::now() + LONG;
    let removed = loop {
        match builtins::fs::remove_temp(&lease) {
            Err(denial) if Instant::now() < until => {
                assert_eq!(denial.code, codes::TIMEOUT);
                std::thread::sleep(Duration::from_millis(2));
            }
            ended => break ended,
        }
    };
    assert_eq!(removed, Ok(TempRemoval::Removed));
}

#[test]
fn a_folder_with_too_many_unanswered_calls_refuses_more_until_one_ends() {
    let tree = Tree::new();
    let file = tree.path("a.txt");
    std::fs::write(&file, "text").unwrap();
    let host = BuiltinHost::default();
    let read = tree.envelope(json!({"path": file}));
    let held = hold(&file);
    for _ in 0..4 {
        let denial = refused(with_limit(SOON, || host.run(Primitive::FsRead, &read)));
        assert_eq!(denial.code, codes::TIMEOUT);
    }
    // Refused at once: this one would wait for the full limit otherwise.
    let write = tree.envelope(json!({"path": tree.path("b.txt"), "text": "b"}));
    for _ in 0..2 {
        let denial = refused(host.run_call(Primitive::FsWrite, &write, Some("full")));
        assert_eq!(denial.code, codes::IO);
        assert!(
            denial.message.contains("4 earlier file calls"),
            "{denial:?}"
        );
    }
    assert_eq!(tree.names(), ["a.txt"]);

    drop(held);
    let until = Instant::now() + LONG;
    while let Err(failure) = host.run_call(Primitive::FsWrite, &write, Some("full")) {
        assert!(Instant::now() < until, "{failure:?}");
        std::thread::sleep(Duration::from_millis(2));
    }
    assert_eq!(tree.names(), ["a.txt", "b.txt"]);
}
