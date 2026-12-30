use std::fs::{self, File, OpenOptions};
use std::num::NonZeroU32;

use basal_core::exchanged_requests::carried_expiry;
use basal_core::restore_at_rest::undo::{
    RemovalDisposition, RemovalRecord, RemovalScope, RemovalSource, ReplacementUse,
};
use serde_json::{Value, json};

use super::*;
use crate::restore_command::test_support::{PRIVATE_NOTE, RUN_ID, private_tempdir};

const INTENT_BYTES: &[u8] = b"{\"original_present\":true}\n";
const STORE_ID: &str = "0123456789abcdef";
const RESTORED: i64 = 10;
const UNDONE: i64 = 20;

fn step(path: &Path) -> StepBinding<'_> {
    StepBinding {
        run_id: RUN_ID,
        intent: IntentDigest::of_bytes(INTENT_BYTES),
        destination: DestinationDigest::of_canonical_path(path),
    }
}

fn window() -> CaptureWindow {
    CaptureWindow {
        restored_at_ms: RESTORED,
        undone_at_ms: UNDONE,
    }
}

fn database() -> Original {
    Original::Database {
        store_id: STORE_ID.to_owned().try_into().unwrap(),
        main: FileIdentity {
            volume: u64::MAX - 1,
            index: u64::MAX,
        },
    }
}

fn fingerprint(bytes: &[u8]) -> Fingerprint {
    Fingerprint {
        len: bytes.len() as u64,
        sha256: Sha256::digest(bytes).into(),
    }
}

fn outgoing() -> OutgoingFingerprint {
    OutgoingFingerprint {
        main: fingerprint(b"synthetic main file"),
        wal: WalFingerprint::Nonempty {
            file: fingerprint(b"synthetic WAL bytes"),
        },
    }
}

fn removal(index: usize) -> RemovalRecord {
    let version = NonZeroU32::MIN;
    RemovalRecord {
        source: RemovalSource::LocalJob {
            seq: 1_000_000 + i64::try_from(index).unwrap(),
        },
        flow_id: "flow-a".to_owned(),
        install_id: "install-b".to_owned(),
        scope: RemovalScope::OneVersion { version },
        version,
        catalog: false,
        retirement: false,
        disposition: RemovalDisposition::Waiting,
    }
}

pub(in crate::restore_command) fn capture(count: usize, extra: usize) -> CapturedUndoEffects {
    capture_at(count, extra, RESTORED, UNDONE)
}

pub(in crate::restore_command) fn capture_at(
    count: usize,
    extra: usize,
    restored_at_ms: i64,
    undone_at_ms: i64,
) -> CapturedUndoEffects {
    #[derive(Serialize)]
    struct EffectsFixture {
        version: u8,
        run_id: &'static str,
        restored_at_ms: i64,
        undone_at_ms: i64,
        replacement_use: ReplacementUse,
        removals: Vec<RemovalRecord>,
        requests: Value,
    }

    let fixture = EffectsFixture {
        version: 1,
        run_id: RUN_ID,
        restored_at_ms,
        undone_at_ms,
        replacement_use: ReplacementUse::Used,
        removals: (0..count).map(removal).collect(),
        requests: empty_requests(undone_at_ms),
    };
    let mut value = serde_json::to_value(fixture).unwrap();
    if extra != 0 {
        let flow_id = &mut value["removals"][count - 1]["flow_id"];
        *flow_id = Value::String("a".repeat(flow_id.as_str().unwrap().len() + extra));
    }
    let effects: UndoEffects = serde_json::from_value(value).unwrap();
    CapturedUndoEffects {
        digest: effects.digest(),
        effects,
    }
}

pub(in crate::restore_command) fn empty_requests(undone_at_ms: i64) -> Value {
    json!({
        "expires_at": carried_expiry(undone_at_ms).unwrap(),
        "flow_call": "",
        "program_call": "",
        "program_run": "",
        "event": "",
    })
}

fn record(destination: &Path, original: Original, captured: CapturedUndoEffects) -> HandoffRecord {
    HandoffRecord::from_capture(step(destination), window(), original, outgoing(), captured)
        .unwrap()
}

fn read_error(bytes: &[u8]) -> io::Error {
    match HandoffRecord::read(bytes) {
        Ok(_) => panic!("invalid handoff was accepted"),
        Err(error) => error,
    }
}

#[test]
fn round_trips_original_states_and_stable_apply_inputs() {
    let dir = private_tempdir();
    let path = dir.path().join("record");
    let canonical = dir.path().canonicalize().unwrap().join("private-database");

    for (original, expected, nonempty_wal) in [
        (database(), database(), true),
        (
            Original::Empty {
                directory: FileIdentity {
                    volume: 5,
                    index: u64::MAX,
                },
            },
            Original::Empty {
                directory: FileIdentity {
                    volume: 5,
                    index: u64::MAX,
                },
            },
            false,
        ),
        (Original::Absent {}, Original::Absent {}, true),
    ] {
        let snapshot = || {
            if nonempty_wal {
                outgoing()
            } else {
                OutgoingFingerprint {
                    wal: WalFingerprint::AbsentOrEmpty {},
                    ..outgoing()
                }
            }
        };
        let captured = capture(2, 0);
        let effects_json = captured.effects.canonical_json();
        let digest = captured.digest;
        let source =
            HandoffRecord::from_capture(step(&canonical), window(), original, snapshot(), captured)
                .unwrap();
        let encoded = source.encode().unwrap();
        fs::write(&path, encoded.as_bytes()).unwrap();
        let (first, file_digest) = HandoffRecord::read(File::open(&path).unwrap()).unwrap();
        let (second, retry_digest) = HandoffRecord::read(File::open(&path).unwrap()).unwrap();

        assert!(first.original() == &expected);
        first.check_step(step(&canonical)).unwrap();
        first.check_outgoing(&snapshot()).unwrap();
        assert_eq!(first.effects().canonical_json(), effects_json);
        assert!(file_digest == encoded.digest() && retry_digest == file_digest);
        assert_eq!(
            file_digest.0,
            <[u8; 32]>::from(Sha256::digest(fs::read(&path).unwrap()))
        );

        let inputs = first.apply_inputs();
        assert_eq!(inputs, second.apply_inputs());
        assert_eq!(inputs, source.apply_inputs());
        assert_eq!(inputs.run_id, RUN_ID);
        assert_eq!(
            (inputs.restored_at_ms, inputs.undone_at_ms),
            (RESTORED, UNDONE)
        );
        assert_eq!(inputs.effects_digest, digest);
        assert_eq!(inputs.exchange_id.len(), 32);
        assert!(
            inputs
                .exchange_id
                .bytes()
                .all(|byte| hex_digit(byte).is_some())
        );
    }
}

#[test]
fn distinct_sha256_values_and_fresh_exchange_ids() {
    let dir = private_tempdir();
    let first = record(dir.path(), database(), capture(1, 0));
    let second = record(dir.path(), database(), capture(1, 0));
    assert_ne!(
        first.apply_inputs().exchange_id,
        second.apply_inputs().exchange_id
    );
    let encoded = first.encode().unwrap();
    let (decoded, handoff_digest) = HandoffRecord::read(encoded.as_bytes()).unwrap();
    let bytes = encoded.as_bytes();
    let prefix = b"{\"fields\":";
    let separator = b",\"field_sha256\":";
    let end = bytes
        .windows(separator.len())
        .rposition(|part| part == separator)
        .unwrap();
    assert!(bytes.starts_with(prefix));
    let field_digest = Sha256::digest(&bytes[prefix.len()..end]);
    let effect_digest = Sha256::digest(decoded.effects().canonical_json());
    let intent_digest = Sha256::digest(INTENT_BYTES);
    assert_eq!(decoded.field_sha256.0, <[u8; 32]>::from(field_digest));
    assert_eq!(
        decoded.apply_inputs().effects_digest,
        <[u8; 32]>::from(effect_digest)
    );
    assert_eq!(
        decoded.fields.intent_sha256.0,
        <[u8; 32]>::from(intent_digest)
    );
    assert_eq!(handoff_digest.0, <[u8; 32]>::from(Sha256::digest(bytes)));
    let digests = [
        decoded.field_sha256.0,
        decoded.apply_inputs().effects_digest,
        decoded.fields.intent_sha256.0,
        handoff_digest.0,
    ];
    assert_eq!(
        std::collections::BTreeSet::from(digests).len(),
        digests.len()
    );
    assert_eq!(
        decoded.fields.destination_sha256.0,
        <[u8; 32]>::from(Sha256::digest(dir.path().as_os_str().as_encoded_bytes())),
    );
}

#[test]
fn rejects_conflicting_step_store_and_outgoing_bindings() {
    let dir = private_tempdir();
    let path = dir.path().join("data");
    let record = record(&path, database(), capture(0, 0));
    let encoded = record.encode().unwrap();
    let (decoded, _) = HandoffRecord::read(encoded.as_bytes()).unwrap();
    assert!(
        decoded
            .check_step(StepBinding {
                run_id: "another run",
                ..step(&path)
            })
            .is_err()
    );
    let intent = IntentDigest::of_bytes(INTENT_BYTES.strip_suffix(b"\n").unwrap());
    assert!(
        decoded
            .check_step(StepBinding {
                intent,
                ..step(&path)
            })
            .is_err()
    );
    assert!(
        decoded
            .check_step(step(&dir.path().join("elsewhere")))
            .is_err()
    );
    assert!(
        decoded
            .check_destination(DestinationDigest::of_canonical_path(&path.join(".")))
            .is_err()
    );

    for wrong in [
        Original::Database {
            store_id: "1123456789abcdef".to_owned().try_into().unwrap(),
            main: FileIdentity {
                volume: u64::MAX - 1,
                index: u64::MAX,
            },
        },
        Original::Database {
            store_id: STORE_ID.to_owned().try_into().unwrap(),
            main: FileIdentity {
                volume: u64::MAX - 1,
                index: u64::MAX - 1,
            },
        },
        Original::Empty {
            directory: FileIdentity {
                volume: u64::MAX - 1,
                index: u64::MAX,
            },
        },
        Original::Absent {},
    ] {
        assert!(decoded.original() != &wrong);
    }
    let without_wal = OutgoingFingerprint {
        wal: WalFingerprint::AbsentOrEmpty {},
        ..outgoing()
    };
    let changed_wal = OutgoingFingerprint {
        wal: WalFingerprint::Nonempty {
            file: fingerprint(b"synthetic WAL bytez"),
        },
        ..outgoing()
    };
    let changed_main = OutgoingFingerprint {
        main: fingerprint(b"another main file"),
        ..outgoing()
    };
    for wrong in [without_wal, changed_wal, changed_main] {
        assert!(decoded.check_outgoing(&wrong).is_err());
    }
}

#[test]
fn rejects_duplicate_unknown_and_nonnamed_members() {
    let dir = private_tempdir();
    let encoded = record(dir.path(), database(), capture(1, 0))
        .encode()
        .unwrap();
    let wire = std::str::from_utf8(encoded.as_bytes()).unwrap();
    for (before, after) in [
        ("{\"fields\":", "{\"fields\":null,\"fields\":"),
        ("{\"fields\":", "{\"extra\":null,\"fields\":"),
        ("\"version\":1", "\"version\":1,\"version\":1"),
        ("\"version\":1", "\"extra\":null,\"version\":1"),
        (
            "\"kind\":\"database\"",
            "\"kind\":\"database\",\"kind\":\"database\"",
        ),
        (
            "\"kind\":\"database\"",
            "\"kind\":\"database\",\"extra\":null",
        ),
        ("\"volume\":", "\"volume\":0,\"volume\":"),
        ("\"volume\":", "\"extra\":null,\"volume\":"),
        ("\"outgoing\":{", "\"outgoing\":{\"wal\":{},"),
        ("\"outgoing\":{", "\"outgoing\":{\"extra\":null,"),
        (
            "\"kind\":\"nonempty\"",
            "\"kind\":\"nonempty\",\"kind\":\"nonempty\"",
        ),
        ("\"file\":{", "\"file\":{\"len\":19,"),
        ("\"file\":{", "\"file\":{\"extra\":null,"),
        ("\"effects\":{", "\"effects\":{\"run_id\":\"another\","),
        ("\"effects\":{", "\"effects\":{\"extra\":null,"),
        (
            "\"flow_id\":\"flow-a\"",
            "\"flow_id\":\"flow-a\",\"flow_id\":\"flow-a\"",
        ),
        ("\"source\":{", "\"source\":{\"extra\":null,"),
        ("\"seq\":1000000", "\"seq\":1000000,\"seq\":1000000"),
        ("\"scope\":{", "\"scope\":{\"version\":1,"),
        ("\"scope\":{", "\"scope\":{\"extra\":null,"),
        (
            "\"main\":{\"volume\":18446744073709551614,\"index\":18446744073709551615}",
            "\"main\":[18446744073709551614,18446744073709551615]",
        ),
    ] {
        let changed = wire.replacen(before, after, 1);
        assert!(changed != wire, "test did not change the intended member");
        assert_eq!(
            read_error(changed.as_bytes()).kind(),
            ErrorKind::InvalidData
        );
    }
}

#[test]
fn rejects_noncanonical_spelling_and_malformed_opaque_values_without_echoing_them() {
    let dir = private_tempdir();
    let canonical = dir.path().join(PRIVATE_NOTE);
    let record = record(&canonical, database(), capture(1, 0));
    let encoded = record.encode().unwrap();
    let wire = std::str::from_utf8(encoded.as_bytes()).unwrap();
    assert_eq!(format!("{record:?}"), "HandoffRecord { .. }");
    assert!(!wire.contains(PRIVATE_NOTE));
    assert!(!wire.contains("synthetic WAL bytes"));
    for changed in [
        format!(" {wire}"),
        format!("{wire}\n"),
        format!("{wire}{{}}"),
        wire.replacen("flow-a", "flow-\\u0061", 1),
        wire.replacen(STORE_ID, "0123456789ABCDEF", 1),
        wire.replacen(STORE_ID, "0123456789abcde", 1),
        wire.replacen(STORE_ID, PRIVATE_NOTE, 1),
        wire.replacen("database", PRIVATE_NOTE, 1),
        wire.replacen(record.apply_inputs().exchange_id, &"A".repeat(32), 1),
        wire.replacen(&hex(&record.fields.intent_sha256.0), &"g".repeat(64), 1),
    ] {
        assert!(changed != wire);
        let error = read_error(changed.as_bytes());
        assert_eq!(error.kind(), ErrorKind::InvalidData);
        assert!(!format!("{error} {error:?}").contains(PRIVATE_NOTE));
    }
}

#[test]
fn rejects_field_damage_unsupported_version_and_inconsistent_capture() {
    let dir = private_tempdir();
    let mut damaged = record(dir.path(), database(), capture(1, 0));
    damaged.field_sha256.0[0] ^= 1;
    assert_eq!(
        read_error(damaged.encode().unwrap().as_bytes()).kind(),
        ErrorKind::InvalidData
    );

    fn assert_refused(path: &Path, change: impl FnOnce(&mut Fields)) {
        let mut record = record(path, database(), capture(1, 0));
        change(&mut record.fields);
        let fields = serde_json::to_vec(&record.fields).unwrap();
        record.field_sha256 = FieldDigest(Sha256::digest(fields).into());
        assert_eq!(
            read_error(record.encode().unwrap().as_bytes()).kind(),
            ErrorKind::InvalidData
        );
    }

    let path = dir.path();
    assert_refused(path, |fields| fields.version += 1);
    assert_refused(path, |fields| fields.run_id.push('x'));
    assert_refused(path, |fields| fields.restored_at_ms += 1);
    assert_refused(path, |fields| fields.undone_at_ms += 1);
    assert_refused(path, |fields| fields.effects_sha256[0] ^= 1);
    assert_refused(path, |fields| {
        fields.outgoing.wal = WalFingerprint::Nonempty {
            file: fingerprint(b""),
        };
    });

    let mut wrong_capture = capture(1, 0);
    wrong_capture.digest[0] ^= 1;
    assert!(
        HandoffRecord::from_capture(step(path), window(), database(), outgoing(), wrong_capture)
            .is_err()
    );
    let wrong_window = CaptureWindow {
        undone_at_ms: UNDONE + 1,
        ..window()
    };
    assert!(
        HandoffRecord::from_capture(
            step(path),
            wrong_window,
            database(),
            outgoing(),
            capture(0, 0)
        )
        .is_err()
    );
}

#[test]
fn reads_multi_removal_record_larger_than_a_move_receipt() {
    let dir = private_tempdir();
    let path = dir.path().join("record");
    let record = record(dir.path(), database(), capture(128, 0));
    let encoded = record.encode().unwrap();
    assert!(encoded.as_bytes().len() > 16 * 1024);
    fs::write(&path, encoded.as_bytes()).unwrap();
    let (decoded, _) = HandoffRecord::read(File::open(&path).unwrap()).unwrap();
    assert_eq!(decoded.effects().removals().len(), 128);
    assert_eq!(decoded.effects(), record.effects());
}

#[test]
fn enforces_inclusive_limit_on_write_read_and_excess_trailing_bytes() {
    let dir = private_tempdir();
    let path = dir.path().join("record");
    assert_eq!(HANDOFF_RECORD_LIMIT, 256 * 1024 * 1024);

    let base = record(dir.path(), database(), capture(1, 0))
        .encode()
        .unwrap()
        .as_bytes()
        .len();
    let extra = HANDOFF_RECORD_LIMIT - base;
    let write = |record: HandoffRecord| -> io::Result<usize> {
        let encoded = record.encode()?;
        fs::write(&path, encoded.as_bytes())?;
        Ok(encoded.as_bytes().len())
    };

    let over = record(dir.path(), database(), capture(1, extra + 1));
    assert_eq!(
        serde_json::to_vec(&over).unwrap().len(),
        HANDOFF_RECORD_LIMIT + 1
    );
    assert_eq!(write(over).unwrap_err().kind(), ErrorKind::InvalidData);
    assert!(!path.exists());

    let exact = record(dir.path(), database(), capture(1, extra));
    assert_eq!(write(exact).unwrap(), HANDOFF_RECORD_LIMIT);
    let (decoded, _) = HandoffRecord::read(File::open(&path).unwrap()).unwrap();
    assert_eq!(decoded.effects().removals().len(), 1);
    OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap()
        .write_all(b" ")
        .unwrap();
    assert!(HandoffRecord::read(File::open(&path).unwrap()).is_err());
}

#[test]
fn errors_on_unreadable_file_and_read_failure_after_valid_prefix() {
    let dir = private_tempdir();
    let path = dir.path().join(PRIVATE_NOTE);
    let encoded = record(dir.path(), database(), capture(0, 0))
        .encode()
        .unwrap();
    fs::write(&path, encoded.as_bytes()).unwrap();
    let write_only = OpenOptions::new().write(true).open(&path).unwrap();
    assert!(HandoffRecord::read(write_only).is_err());

    struct UnreadableTail;
    impl Read for UnreadableTail {
        fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
            Err(io::Error::other(PRIVATE_NOTE))
        }
    }
    let result = HandoffRecord::read(encoded.as_bytes().chain(UnreadableTail));
    let Err(error) = result else {
        panic!("the valid prefix hid a read error")
    };
    assert_eq!(error.kind(), ErrorKind::Other);
    assert!(!format!("{error} {error:?}").contains(PRIVATE_NOTE));
}
