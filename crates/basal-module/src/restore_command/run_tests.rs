use std::error::Error;
use std::fs;
use std::path::{MAIN_SEPARATOR, Path, PathBuf};

use cortexkit_restore::answer::{AnswerResult, read_lines};
use serde_json::{Value, json};

use super::*;
use crate::restore_command::test_support::{RUN_ID, RunFixture, run_call, sign_plan, storage_at};

const PHASES: [Phase; 4] = [Phase::Here, Phase::Check, Phase::Place, Phase::Undo];

#[tokio::test]
async fn command_locks_the_confirmed_folder_and_checks_again_before_use() {
    use std::cell::Cell;

    for phase in PHASES {
        let fixture = RunFixture::new(phase);
        let reads = Cell::new(0);
        let read = async |call: &Call| {
            if reads.get() == 1 {
                assert_eq!(
                    RestoreLock::acquire(&fixture.data).err().unwrap().kind(),
                    ErrorKind::WouldBlock
                );
            }
            reads.set(reads.get() + 1);
            check_step(call, fixture.reply.clone())
        };
        let held = LockedStep::acquire_with(&fixture.call, &read)
            .await
            .unwrap();
        assert_eq!(reads.get(), 2);
        assert_eq!(held.checked_step().phase(), phase);
        let refusal = LockedStep::acquire_with(&fixture.call, &read)
            .await
            .err()
            .unwrap();
        assert_eq!(refusal.code(), "in_use");
        assert_eq!(reads.get(), 3);
        assert!(!fixture.data.exists());
        drop(held);
        drop(RestoreLock::acquire(&fixture.data).unwrap());
    }
}

#[tokio::test]
#[cfg(target_os = "linux")]
async fn unwritable_restore_parent_allows_startup_but_refuses_restore() {
    use std::os::unix::fs::PermissionsExt;
    use std::sync::Arc;

    use basal_core::{Config, Durability, NoHooks};

    use crate::dryrun::DryRunConfig;
    use crate::module::{Module, ModuleConfig};
    use crate::pool::PoolConfig;
    use crate::process::WorkerLaunch;

    // SAFETY: geteuid has no arguments. Root can create files despite the mode.
    if unsafe { libc::geteuid() } == 0 {
        return;
    }
    let fixture = RunFixture::new(Phase::Place);
    let parent = fixture.root.path();
    let config = ModuleConfig {
        store_path: fixture.data.join(STORE_FILE),
        durability: Durability::throwaway(),
        runtime: Config::default(),
        pool: PoolConfig::new("unused", WorkerLaunch::Plain),
        engine: Default::default(),
        dry_run: DryRunConfig::new(fixture.data.join("dry-run")),
    };
    drop(config.open_store().unwrap());
    let prepare = || Module::prepare(&config, None, Arc::new(NoHooks));
    let lock = parent.join(".private-data.restore.lock");
    let set_mode = |mode| fs::set_permissions(parent, fs::Permissions::from_mode(mode)).unwrap();

    set_mode(0o500);
    let prepared = prepare();
    let before = fs::read(&config.store_path).unwrap();
    let refusal = LockedStep::acquire_with(&fixture.call, async |call| {
        check_step(call, fixture.reply.clone())
    })
    .await
    .err()
    .expect("restore must not start");
    set_mode(0o700);

    assert!(
        prepared.is_ok(),
        "a missing sibling lock blocked a writable store"
    );
    assert!(
        config.open_store().is_err(),
        "startup must retain the writer lease"
    );
    assert_eq!(
        refusal.to_string(),
        "Automations can't write beside its data folder. Nothing further was moved."
    );
    assert_eq!(fs::read(&config.store_path).unwrap(), before);
    assert!(!lock.exists());
    assert!(!fixture.undo.exists());
    drop(prepared);

    for suffix in ["pending", "ready"] {
        let record = parent.join(format!(".private-data.undo.{suffix}"));
        fs::write(&record, b"unfinished Undo").unwrap();
        set_mode(0o500);
        let error = prepare().err().expect("Undo must prevent startup");
        set_mode(0o700);
        assert_eq!(error.detail, crate::restore_lock::UNDO_PENDING_SENTENCE);
        fs::remove_file(record).unwrap();
    }

    fs::write(&lock, b"inaccessible lock").unwrap();
    fs::set_permissions(&lock, fs::Permissions::from_mode(0o000)).unwrap();
    set_mode(0o500);
    let result = prepare();
    set_mode(0o700);
    assert!(result.err().unwrap().detail.contains("locking the store"));
}

#[tokio::test]
async fn a_changed_plan_releases_the_lock_without_touching_data() {
    let fixture = RunFixture::new(Phase::Place);
    let first = std::cell::Cell::new(true);
    let refusal = LockedStep::acquire_with(&fixture.call, async |call: &Call| {
        let mut reply = fixture.reply.clone();
        if !first.replace(false) {
            reply["plan"]["backup"]["manifest_id"] = json!("different");
            sign_plan(&mut reply);
        }
        check_step(call, reply)
    })
    .await
    .err()
    .unwrap();
    assert_eq!(refusal.code(), "run_unknown");
    assert!(!fixture.data.exists());
    drop(RestoreLock::acquire(&fixture.data).unwrap());
}

#[test]
fn recheck_binds_the_original_plan_destination_confirmation_and_copy() {
    let fixture = RunFixture::new(Phase::Place);
    let checked = |reply| check_step(&fixture.call, reply).unwrap();
    let first = checked(fixture.reply.clone());
    first.require_same(&checked(fixture.reply.clone())).unwrap();

    let mut plan = fixture.reply.clone();
    plan["plan"]["backup"]["manifest_id"] = json!("another-backup");
    sign_plan(&mut plan);
    let mut destination = fixture.reply.clone();
    destination["step"]["storage"] = storage_at(fixture.root.path().join("other/store.db"));
    let mut confirmation = fixture.reply.clone();
    confirmation["confirmed_at_ms"] = json!(43);
    let mut copy = fixture.reply.clone();
    copy["step"]["document_sha256"] = json!("a".repeat(64));

    // Each answer authorizes a step on its own, but not the one already staged.
    for changed in [plan, destination, confirmation, copy] {
        let error = first.require_same(&checked(changed)).unwrap_err();
        assert_eq!(error.kind(), RestoreErrorKind::RunUnknown);
    }
}

#[test]
fn checked_step_requires_each_actions_fields() {
    for phase in PHASES {
        let fixture = RunFixture::new(phase);
        let checked = check_step(&fixture.call, fixture.reply.clone()).unwrap();
        assert_eq!(checked.run_id(), RUN_ID);
        assert_eq!(checked.phase(), phase);
        assert_eq!(checked.data_folder(), fixture.data);
        let expects_handoff = matches!(phase, Phase::Check | Phase::Place);
        assert_eq!(
            checked.handoff_folder(),
            expects_handoff.then_some(fixture.handoff.as_path())
        );
        assert_eq!(
            checked.undo_folder(),
            (phase != Phase::Here).then_some(fixture.undo.as_path())
        );
        assert_eq!(
            checked.document_sha256(),
            fixture.reply["step"]["document_sha256"].as_str()
        );
        assert_eq!(
            checked.confirmed_at_ms(),
            fixture.reply["confirmed_at_ms"].as_u64()
        );
        assert!(!checked.this_computer());
        assert_eq!(fs::read_dir(fixture.root.path()).unwrap().count(), 0);

        let fields: &[&str] = match phase {
            Phase::Here => &["storage"],
            Phase::Check | Phase::Place => &["storage", "folder", "undo", "document_sha256"],
            Phase::Undo => &["storage", "undo"],
            _ => unreachable!(),
        };
        for &field in fields {
            let mut reply = fixture.reply.clone();
            reply["step"]
                .as_object_mut()
                .unwrap()
                .remove(field)
                .unwrap();
            let expected = if field == "storage" {
                "no_destination"
            } else {
                "run_unknown"
            };
            assert_eq!(
                check_step(&fixture.call, reply).unwrap_err().code(),
                expected,
                "{phase:?} without {field}"
            );
        }
        if matches!(phase, Phase::Place | Phase::Undo) {
            let mut reply = fixture.reply.clone();
            reply
                .as_object_mut()
                .unwrap()
                .remove("confirmed_at_ms")
                .unwrap();
            assert_run_unknown(&fixture.call, reply.clone());
            reply["step"]["confirmed_at_ms"] = json!(42);
            assert_run_unknown(&fixture.call, reply);
        }
    }
}

#[test]
fn checked_step_refuses_invalid_or_unbound_service_replies() {
    let fixture = RunFixture::new(Phase::Place);
    for (field, value) in [
        ("op", json!("unsupported")),
        ("state", json!("unsupported")),
        ("state", json!("expired")),
        ("state", json!("finished")),
        ("state", json!("stopped")),
        ("run", json!("another run")),
        ("step", Value::Null),
        ("plan", Value::Null),
        ("plan_sha256", json!("not a digest")),
    ] {
        let mut reply = fixture.reply.clone();
        reply[field] = value;
        assert_run_unknown(&fixture.call, reply);
    }
    assert_run_unknown(&fixture.call, Value::Null);
    for (field, value) in [
        ("module", json!("different_module")),
        ("phase", json!("check")),
        ("document_sha256", json!("not a digest")),
    ] {
        let mut reply = fixture.reply.clone();
        reply["step"][field] = value;
        assert_run_unknown(&fixture.call, reply);
    }
}

#[test]
fn checked_step_refuses_call_mismatches_even_when_built_by_hand() {
    let fixture = RunFixture::new(Phase::Place);
    let mut call = fixture.call.clone();
    call.run = None;
    assert_run_unknown(&call, fixture.reply.clone());
    for run in ["", "--option", "-short"] {
        call.run = Some(run.to_owned());
        let mut reply = fixture.reply.clone();
        reply["run"] = json!(run);
        assert_run_unknown(&call, reply);
    }

    call = fixture.call.clone();
    call.kind = CallKind::TakeOver {
        folder: fixture.handoff.clone(),
        replace: true,
    };
    assert_run_unknown(&call, fixture.reply.clone());

    for phase in [Phase::Check, Phase::Place, Phase::Undo] {
        let fixture = RunFixture::new(phase);
        let named = if phase == Phase::Undo {
            &fixture.undo
        } else {
            &fixture.handoff
        };
        for other in [
            fixture.root.path().join("different"),
            path_with_suffix(named, ""),
        ] {
            let call = if phase == Phase::Undo {
                run_call(phase, &fixture.handoff, &other)
            } else {
                run_call(phase, &other, &fixture.undo)
            };
            assert_run_unknown(&call, fixture.reply.clone());
        }
    }
}

#[test]
fn checked_step_checks_plan_digest_and_unique_command_membership() {
    let fixture = RunFixture::new(Phase::Here);
    let mut reply = fixture.reply.clone();
    reply["plan"]["this_computer"] = json!(true);
    assert_run_unknown(&fixture.call, reply.clone());
    sign_plan(&mut reply);
    assert!(check_step(&fixture.call, reply).unwrap().this_computer());

    let row = fixture.reply["plan"]["modules"][0].clone();
    for modules in [
        json!([{ "module": "other", "version": "0.1.0", "how": "command" }]),
        json!([row, row]),
        json!([{ "module": "basal", "version": "0.1.0", "how": "copy" }]),
    ] {
        let mut reply = fixture.reply.clone();
        reply["plan"]["modules"] = modules;
        sign_plan(&mut reply);
        assert_run_unknown(&fixture.call, reply);
    }
}

#[test]
fn checked_step_accepts_plan_entries_independent_of_release() {
    let fixture = RunFixture::new(Phase::Check);
    for entries in [
        None,
        Some(json!([])),
        Some(json!(["basal/store"])),
        Some(json!(["basal/another"])),
        Some(json!([
            "basal/store",
            "basal/writer-lease",
            "basal/another"
        ])),
    ] {
        let mut reply = fixture.reply.clone();
        if let Some(entries) = entries {
            reply["plan"]["modules"][0]["entries"] = entries;
        }
        sign_plan(&mut reply);
        check_step(&fixture.call, reply).unwrap();
    }
}

#[test]
fn checked_step_requires_the_sqlite_storage_path_for_every_action() {
    for phase in PHASES {
        let fixture = RunFixture::new(phase);
        let storage = &fixture.reply["step"]["storage"];
        let mut foreign = storage.clone();
        foreign["module_id"] = json!("other");
        let mut postgres = storage.clone();
        postgres["backend"] =
            json!({"backend": "postgres", "dsn": "synthetic", "database": "synthetic"});

        for invalid in [
            Value::Null,
            json!("undecodable"),
            foreign,
            postgres,
            storage_at(PathBuf::from("relative/store.db")),
            storage_at(path_with_suffix(
                &fixture.data,
                &format!(".{MAIN_SEPARATOR}store.db"),
            )),
            storage_at(path_with_suffix(
                &fixture.data,
                &format!("..{MAIN_SEPARATOR}store.db"),
            )),
            storage_at(fixture.data.join("different.db")),
        ] {
            let mut reply = fixture.reply.clone();
            reply["step"]["storage"] = invalid;
            assert_eq!(
                check_step(&fixture.call, reply).unwrap_err().code(),
                "no_destination",
                "{phase:?}"
            );
        }

        let mut reply = fixture.reply.clone();
        reply["step"]["storage"]["storage_namespace"] = json!("not-core");
        assert_eq!(
            check_step(&fixture.call, reply).unwrap().data_folder(),
            fixture.data
        );
    }
}

#[test]
fn checked_step_checks_raw_handoff_and_undo_paths() {
    let fixture = RunFixture::new(Phase::Check);
    for invalid in [
        PathBuf::from("relative"),
        path_with_suffix(fixture.root.path(), &format!(".{MAIN_SEPARATOR}backup")),
        path_with_suffix(fixture.root.path(), &format!("..{MAIN_SEPARATOR}backup")),
    ] {
        let mut reply = fixture.reply.clone();
        reply["step"]["folder"] = json!(invalid);
        let call = run_call(Phase::Check, &invalid, &fixture.undo);
        assert_run_unknown(&call, reply);

        let mut reply = fixture.reply.clone();
        reply["step"]["undo"] = json!(invalid);
        assert_run_unknown(&fixture.call, reply);
    }
}

#[test]
fn checked_step_here_and_undo_do_not_inspect_the_backup() {
    for phase in [Phase::Here, Phase::Undo] {
        let fixture = RunFixture::new(phase);
        fs::create_dir(&fixture.handoff).unwrap();
        fs::remove_dir(&fixture.handoff).unwrap();
        let mut reply = fixture.reply.clone();
        reply["step"]["folder"] = json!(fixture.handoff);
        check_step(&fixture.call, reply.clone()).unwrap();

        fs::write(&fixture.handoff, b"not a folder").unwrap();
        reply["step"]["folder"] = json!(fixture.handoff.join("cannot-be-opened"));
        check_step(&fixture.call, reply.clone()).unwrap();
        reply["step"]["folder"] = json!(fixture.data);
        check_step(&fixture.call, reply.clone()).unwrap();

        reply["step"]["undo"] = json!(fixture.data);
        let call = run_call(phase, &fixture.handoff, &fixture.data);
        assert_run_unknown(&call, reply);
    }
}

#[test]
fn checked_step_refuses_files_at_data_and_undo_folders() {
    let fixture = RunFixture::new(Phase::Check);
    fs::write(&fixture.data, b"data file, not folder").unwrap();
    assert_run_unknown(&fixture.call, fixture.reply.clone());
    fs::remove_file(&fixture.data).unwrap();
    fs::write(&fixture.undo, b"undo file, not folder").unwrap();
    assert_run_unknown(&fixture.call, fixture.reply);
}

#[test]
fn checked_step_refuses_all_folder_overlaps_even_when_missing() {
    let fixture = RunFixture::new(Phase::Check);
    let root = fixture.root.path();
    let outside = root.join("separate");
    let parent = root.join("shared");
    for other in [
        parent.clone(),
        root.join("SHARED"),
        root.join("SHARED").join("child"),
    ] {
        for (data, handoff, undo) in [
            (&parent, &other, &outside),
            (&parent, &outside, &other),
            (&other, &parent, &outside),
            (&other, &outside, &parent),
            (&outside, &parent, &other),
            (&outside, &other, &parent),
        ] {
            let mut reply = fixture.reply.clone();
            reply["step"]["storage"] = storage_at(data.join("store.db"));
            reply["step"]["folder"] = json!(handoff);
            reply["step"]["undo"] = json!(undo);
            assert_run_unknown(&run_call(Phase::Check, handoff, undo), reply);
        }
    }
    assert_eq!(fs::read_dir(root).unwrap().count(), 0);
}

#[test]
fn checked_step_refusals_and_debug_do_not_expose_private_fields() {
    let fixture = RunFixture::new(Phase::Place);
    let mut invalid_step = fixture.reply.clone();
    invalid_step["step"]["folder"] = json!("relative-private-path");
    let mut invalid_storage = fixture.reply.clone();
    invalid_storage["step"]["storage"] = json!("private-store-text");
    let checked = check_step(&fixture.call, fixture.reply.clone()).unwrap();
    let checked_debug = format!("{checked:?}");

    for (reply, kind, code, sentence) in [
        (
            invalid_step,
            RestoreErrorKind::RunUnknown,
            "run_unknown",
            "The restore service did not confirm this step. The original data is unchanged.",
        ),
        (
            invalid_storage,
            RestoreErrorKind::NoDestination,
            "no_destination",
            "The restore service did not say where to put the copy. The original data is unchanged.",
        ),
    ] {
        let error = check_step(&fixture.call, reply).unwrap_err();
        assert_eq!(error.kind(), kind);
        assert_eq!(error.code(), code);
        assert_eq!(error.to_string(), sentence);
        assert!(error.source().is_none());

        let mut line = Vec::new();
        let exit = error.refusal().write_to(&mut line).unwrap();
        assert_eq!(exit, 1);
        let parsed = read_lines(line.as_slice(), &fixture.call, exit).unwrap();
        assert!(parsed.progress.is_empty());
        assert_eq!(parsed.answer.result, AnswerResult::Refused);
        assert_eq!(parsed.answer.code, code);
        assert_eq!(parsed.answer.sentence, sentence);
        assert_eq!(
            serde_json::from_slice::<Value>(&line).unwrap(),
            json!({
                "result": "refused", "code": code, "sentence": sentence
            })
        );

        for output in [
            format!("{error:?}"),
            error.to_string(),
            checked_debug.clone(),
        ] {
            for private in [
                RUN_ID,
                "private-data",
                "private-backup",
                "private-undo",
                "relative-private-path",
                "private-store-text",
                checked.document_sha256().unwrap(),
            ] {
                assert!(!output.contains(private));
            }
        }
    }
}

#[cfg(unix)]
#[test]
fn checked_step_unix_refuses_linked_folders_but_accepts_linked_ancestors() {
    use std::os::unix::fs::symlink;

    let fixture = RunFixture::new(Phase::Check);
    let real = fixture.root.path().join("real");
    fs::create_dir(&real).unwrap();
    let alias = fixture.root.path().join("alias");
    symlink(&real, &alias).unwrap();

    let mut reply = fixture.reply.clone();
    reply["step"]["storage"] = storage_at(alias.join("store.db"));
    assert_run_unknown(&fixture.call, reply);
    let mut reply = fixture.reply.clone();
    reply["step"]["undo"] = json!(path_with_suffix(&alias, ""));
    assert_run_unknown(&fixture.call, reply);

    for data in [
        alias.join("new-data"),
        alias.join("missing-parent").join("new-data"),
    ] {
        let mut reply = fixture.reply.clone();
        reply["step"]["storage"] = storage_at(data.join("store.db"));
        assert_eq!(
            check_step(&fixture.call, reply.clone())
                .unwrap()
                .data_folder(),
            data
        );
        reply["step"]["undo"] = json!(real);
        assert_run_unknown(&fixture.call, reply);
    }

    // Classification of a linked handoff belongs to the shared handoff reader.
    for folder in [&alias, &fixture.handoff] {
        if folder == &fixture.handoff {
            symlink(fixture.root.path().join("missing-target"), folder).unwrap();
        }
        let mut reply = fixture.reply.clone();
        reply["step"]["folder"] = json!(folder);
        check_step(&run_call(Phase::Check, folder, &fixture.undo), reply).unwrap();
    }
}

#[cfg(windows)]
#[test]
fn checked_step_windows_rejects_junctions_as_folders_not_ancestors() {
    let fixture = RunFixture::new(Phase::Check);
    let real = fixture.root.path().join("real");
    fs::create_dir(&real).unwrap();
    let junction = fixture.root.path().join("junction");
    // Unlike a directory symlink, a junction doesn't require symlink privilege.
    let output = std::process::Command::new("cmd.exe")
        .args(["/C", "mklink", "/J"])
        .arg(&junction)
        .arg(&real)
        .output()
        .unwrap();
    assert!(output.status.success(), "mklink /J failed: {output:?}");

    let mut reply = fixture.reply.clone();
    reply["step"]["storage"] = storage_at(junction.join("store.db"));
    assert_run_unknown(&fixture.call, reply);
    let mut reply = fixture.reply.clone();
    reply["step"]["undo"] = json!(junction);
    assert_run_unknown(&fixture.call, reply);

    let mut reply = fixture.reply.clone();
    reply["step"]["undo"] = json!(junction.join("missing-ancestor").join("undo"));
    check_step(&fixture.call, reply.clone()).unwrap();
    reply["step"]["storage"] = storage_at(real.join("store.db"));
    assert_run_unknown(&fixture.call, reply);
    fs::remove_dir(&junction).unwrap();
}

#[cfg(windows)]
#[test]
fn checked_step_windows_refuses_overlap_across_verbatim_paths() {
    let fixture = RunFixture::new(Phase::Check);
    let canonical = fixture.root.path().canonicalize().unwrap();
    let plain = canonical.to_str().unwrap().strip_prefix(r"\\?\").unwrap();
    let plain = Path::new(plain);
    assert!(
        plain.is_absolute(),
        "expected a local drive for the temporary directory"
    );
    let mut reply = fixture.reply.clone();
    reply["step"]["storage"] = storage_at(plain.join("MISSING").join("store.db"));
    reply["step"]["undo"] = json!(canonical.join("missing").join("child"));
    assert_run_unknown(&fixture.call, reply);
}

#[cfg(windows)]
#[test]
fn checked_step_windows_refuses_overlap_through_a_short_name() {
    use std::os::windows::ffi::{OsStrExt, OsStringExt};
    use windows_sys::Win32::Storage::FileSystem::GetShortPathNameW;

    let fixture = RunFixture::new(Phase::Check);
    let long = fixture.root.path().join("Long Directory Name For Restore");
    fs::create_dir(&long).unwrap();
    let wide: Vec<_> = long.as_os_str().encode_wide().chain([0]).collect();
    // SAFETY: wide is NUL-terminated. A null output with length zero queries the size.
    let capacity = unsafe { GetShortPathNameW(wide.as_ptr(), std::ptr::null_mut(), 0) };
    assert_ne!(
        capacity,
        0,
        "GetShortPathNameW failed: {}",
        std::io::Error::last_os_error()
    );
    let mut buffer = vec![0; capacity as usize];
    // SAFETY: buffer owns capacity writable UTF-16 code units for the short path.
    let length = unsafe { GetShortPathNameW(wide.as_ptr(), buffer.as_mut_ptr(), capacity) };
    assert!(length > 0 && length < capacity);
    let short = PathBuf::from(OsString::from_wide(&buffer[..length as usize]));
    assert_ne!(
        short.file_name(),
        long.file_name(),
        "the Windows test volume must provide 8.3 aliases"
    );
    let mut reply = fixture.reply.clone();
    reply["step"]["storage"] = storage_at(long.join("store.db"));
    reply["step"]["undo"] = json!(short.join("missing-child"));
    assert_run_unknown(&fixture.call, reply);
}

fn assert_run_unknown(call: &Call, reply: Value) {
    assert_eq!(check_step(call, reply).unwrap_err().code(), "run_unknown");
}

fn path_with_suffix(path: &Path, suffix: &str) -> PathBuf {
    PathBuf::from(format!(
        "{}{MAIN_SEPARATOR}{suffix}",
        path.to_str().unwrap()
    ))
}
