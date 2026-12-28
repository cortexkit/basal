use std::error::Error;

use cortexkit_restore::answer::{AnswerResult, read_lines};
use cortexkit_restore::folder::DOCUMENT_NAME;
use serde_json::{Value, json};

use super::*;
use crate::restore_command::run::check_step;
use crate::restore_command::test_support::{
    HandoffFixture, LEASE_CONTENTS, LEASE_SOURCE, RUN_ID, RunFixture, STORE_CONTENTS,
    STORE_READ_AT_MS, STORE_SOURCE, sign_plan, single_file_digest,
};

fn verify(fixture: &HandoffFixture) -> Result<VerifiedHandoff, RestoreError> {
    let step = check_step(&fixture.run.call, fixture.run.reply.clone()).unwrap();
    verify_handoff(step)
}

#[test]
fn rejects_steps_that_do_not_use_a_handoff() {
    for phase in [Phase::Here, Phase::Undo] {
        let fixture = RunFixture::new(phase);
        let step = check_step(&fixture.call, fixture.reply).unwrap();
        assert_eq!(verify_handoff(step).unwrap_err().code(), codes::RUN_UNKNOWN);
        assert_eq!(fs::read_dir(fixture.root.path()).unwrap().count(), 0);
    }
}

#[test]
fn binds_the_exact_step_and_pair_independent_of_plan_entries() {
    for phase in [Phase::Check, Phase::Place] {
        let mut fixture = HandoffFixture::new(phase);
        let this_computer = phase == Phase::Place;
        fixture.document["this_computer"] = json!(this_computer);
        fixture.document["entries"]
            .as_array_mut()
            .unwrap()
            .reverse();
        fixture.write_document();
        fixture.run.reply["plan"]["this_computer"] = json!(this_computer);

        for entries in [
            Value::Null,
            json!([STORE_ID]),
            json!(["basal/different"]),
            json!([STORE_ID, LEASE_ID, "basal/extra"]),
        ] {
            let row = fixture.run.reply["plan"]["modules"][0]
                .as_object_mut()
                .unwrap();
            if entries.is_null() {
                row.remove("entries");
            } else {
                row.insert("entries".into(), entries);
            }
            sign_plan(&mut fixture.run.reply);
            let verified = verify(&fixture).unwrap();
            let step = verified.checked_step();
            assert_eq!(step.run_id(), RUN_ID);
            assert_eq!(step.phase(), phase);
            assert_eq!(step.this_computer(), this_computer);
            assert_eq!(step.data_folder(), fixture.run.data);
            assert_eq!(step.handoff_folder(), Some(fixture.run.handoff.as_path()));
            assert_eq!(step.undo_folder(), Some(fixture.run.undo.as_path()));
            assert_eq!(
                step.document_sha256(),
                fixture.run.reply["step"]["document_sha256"].as_str()
            );
            assert_eq!(
                step.confirmed_at_ms(),
                (phase == Phase::Place).then_some(42)
            );
            assert_eq!(verified.store().folder(), fixture.store_folder);
            assert_eq!(verified.store().file_name(), STORE_SOURCE);
            assert_eq!(
                verified.store().digest(),
                fixture.document["entries"][1]["digest"].as_str().unwrap()
            );
            assert_eq!(verified.writer_lease().folder(), fixture.lease_folder);
            assert_eq!(verified.writer_lease().file_name(), LEASE_SOURCE);
            assert_eq!(
                verified.writer_lease().digest(),
                fixture.document["entries"][0]["digest"].as_str().unwrap()
            );
            assert_eq!(
                verified.store_read_at_ms(),
                i64::try_from(STORE_READ_AT_MS).unwrap()
            );
            assert_eq!(verified.declared_store_format(), None);
            assert_eq!(
                verified.required_scratch_bytes(),
                (STORE_CONTENTS.len() + LEASE_CONTENTS.len()) as u64
            );
        }
        assert!(!fixture.run.data.exists());
        assert!(!fixture.run.undo.exists());
        assert_eq!(fs::read_dir(fixture.run.handoff).unwrap().count(), 2);
        assert_eq!(
            fs::read(fixture.store_folder.join(STORE_SOURCE)).unwrap(),
            STORE_CONTENTS
        );
        assert_eq!(
            fs::read(fixture.lease_folder.join(LEASE_SOURCE)).unwrap(),
            LEASE_CONTENTS
        );
    }
}

#[test]
fn check_and_place_compare_the_backup_source_with_the_confirmed_plan() {
    for phase in [Phase::Check, Phase::Place] {
        let mut fixture = HandoffFixture::new(phase);
        verify(&fixture).unwrap();
        fixture.document["computer"]["machine_id"] = json!("different-source");
        fixture.write_document();
        assert_folder_unreadable(&fixture);

        fixture.document.as_object_mut().unwrap().remove("computer");
        fixture.write_document();
        assert_folder_unreadable(&fixture);

        fixture.run.reply["plan"]
            .as_object_mut()
            .unwrap()
            .remove("lost");
        sign_plan(&mut fixture.run.reply);
        verify(&fixture).unwrap();

        fixture.document["computer"] = json!({"machine_id":"private-source-computer"});
        fixture.write_document();
        assert_folder_unreadable(&fixture);

        // A backup can identify this computer even if the plan has no `lost` entry.
        fixture.run.reply["plan"]["this_computer"] = json!(true);
        sign_plan(&mut fixture.run.reply);
        fixture.document["this_computer"] = json!(true);
        fixture.write_document();
        verify(&fixture).unwrap();
    }
}

#[test]
fn refuses_both_machine_scope_mismatches() {
    for step_flag in [false, true] {
        let mut fixture = HandoffFixture::new(Phase::Place);
        fixture.document["this_computer"] = json!(!step_flag);
        fixture.write_document();
        fixture.run.reply["plan"]["this_computer"] = json!(step_flag);
        sign_plan(&mut fixture.run.reply);
        let scratch = fixture.run.root.path().join("private-scratch");
        fs::create_dir(&scratch).unwrap();
        assert_folder_unreadable(&fixture);
        assert_eq!(fs::read_dir(scratch).unwrap().count(), 0);
    }
}

#[test]
fn rejects_original_document_byte_changes_and_wrong_run_or_undo() {
    let mut fixture = HandoffFixture::new(Phase::Place);
    let doc_path = fixture.run.handoff.join(DOCUMENT_NAME);
    let mut altered = fs::read(&doc_path).unwrap();
    altered.push(b' ');
    fs::write(doc_path, altered).unwrap();
    assert_folder_unreadable(&fixture);

    for (field, wrong) in [
        ("restore_run", "private-other-run"),
        ("undo", "private-other-undo"),
    ] {
        let old = fixture.document[field].take();
        fixture.document[field] = json!(wrong);
        fixture.write_document();
        assert_folder_unreadable(&fixture);
        fixture.document[field] = old;
    }
}

#[test]
fn rejects_missing_extra_unknown_and_undigested_entries() {
    let mut fixture = HandoffFixture::new(Phase::Check);
    let store = fixture.document["entries"][0].clone();
    let lease = fixture.document["entries"][1].clone();
    let mut unknown = lease.clone();
    unknown["id"] = json!("basal/private-extra");
    let mut extra = unknown.clone();
    extra["path"] = json!("private-extra");
    fs::create_dir(fixture.run.handoff.join("private-extra")).unwrap();
    fs::write(
        fixture.run.handoff.join("private-extra").join(LEASE_SOURCE),
        LEASE_CONTENTS,
    )
    .unwrap();
    let mut skipped = store.clone();
    skipped.as_object_mut().unwrap().remove("digest");
    for entries in [
        json!([store]),
        json!([lease]),
        json!([store, lease, extra]),
        json!([store, unknown]),
        json!([skipped, lease]),
    ] {
        fixture.document["entries"] = entries;
        fixture.write_document();
        assert_folder_unreadable(&fixture);
    }
}

#[test]
fn rejects_wrong_destinations_and_missing_or_out_of_range_store_read_time() {
    for (entry, field, wrong) in [
        (0, "to", json!("wrong.sqlite")),
        (1, "to", json!("subdirectory/a820ffc03d506451.lease")),
        (0, "to_is", json!("folder")),
        (1, "to_is", Value::Null),
        (0, "read_at_ms", Value::Null),
        (0, "read_at_ms", json!(i64::MAX as u64 + 1)),
    ] {
        let mut fixture = HandoffFixture::new(Phase::Check);
        if wrong.is_null() {
            fixture.document["entries"][entry]
                .as_object_mut()
                .unwrap()
                .remove(field);
        } else {
            fixture.document["entries"][entry][field] = wrong;
        }
        fixture.write_document();
        assert_folder_unreadable(&fixture);
    }
}

fn assert_folder_unreadable(fixture: &HandoffFixture) {
    let error = verify(fixture).unwrap_err();
    assert_eq!(error.kind(), RestoreErrorKind::FolderUnreadable);
    assert_eq!(error.code(), codes::FOLDER_UNREADABLE);
}

#[test]
fn propagates_shared_duplicate_traversal_and_digest_refusals() {
    let mut fixture = HandoffFixture::new(Phase::Check);
    fixture.document["entries"][1]["id"] = json!(STORE_ID);
    fixture.write_document();
    let shared = Handoff::open(&fixture.run.handoff, MODULE).unwrap_err();
    assert!(matches!(shared, FolderError::DuplicateEntryId { .. }));
    assert_eq!(verify(&fixture).unwrap_err().code(), shared.code());

    fixture.document["entries"][1]["id"] = json!(LEASE_ID);
    fixture.document["entries"][1]["path"] = json!("items/../private-lease");
    fixture.write_document();
    let shared = Handoff::open(&fixture.run.handoff, MODULE).unwrap_err();
    assert!(matches!(shared, FolderError::InvalidEntryPath { .. }));
    assert_eq!(verify(&fixture).unwrap_err().code(), shared.code());

    let fixture = HandoffFixture::new(Phase::Place);
    fs::write(
        fixture.store_folder.join(STORE_SOURCE),
        b"private mismatched bytes",
    )
    .unwrap();
    let handoff = Handoff::open(&fixture.run.handoff, MODULE).unwrap();
    let shared = handoff.verify().unwrap_err();
    assert!(matches!(shared, FolderError::DigestMismatch { .. }));
    assert_eq!(verify(&fixture).unwrap_err().code(), shared.code());
}

#[test]
fn requires_one_direct_regular_file_even_when_shared_digests_pass() {
    let mut fixture = HandoffFixture::new(Phase::Check);
    let sidecar = format!("{STORE_SOURCE}-wal");
    let sidecar_bytes = b"private WAL";
    fs::write(fixture.store_folder.join(&sidecar), sidecar_bytes).unwrap();
    let hash = cortexkit_restore::run::restore_document_sha256;
    let digest_list = format!(
        "{}  {STORE_SOURCE}\n{}  {sidecar}\n",
        hash(STORE_CONTENTS),
        hash(sidecar_bytes)
    );
    fixture.document["entries"][0]["digest"] = json!(hash(digest_list.as_bytes()));
    fixture.write_document();
    Handoff::open(&fixture.run.handoff, MODULE)
        .unwrap()
        .verify()
        .unwrap();
    assert_folder_unreadable(&fixture);

    fs::remove_file(fixture.store_folder.join(sidecar)).unwrap();
    let nested = fixture.store_folder.join("nested");
    fs::create_dir(&nested).unwrap();
    fs::rename(
        fixture.store_folder.join(STORE_SOURCE),
        nested.join(STORE_SOURCE),
    )
    .unwrap();
    fixture.document["entries"][0]["digest"] = json!(single_file_digest(
        &format!("nested/{STORE_SOURCE}"),
        STORE_CONTENTS
    ));
    fixture.write_document();
    Handoff::open(&fixture.run.handoff, MODULE)
        .unwrap()
        .verify()
        .unwrap();
    assert_folder_unreadable(&fixture);

    fs::remove_dir_all(nested).unwrap();
    fixture.document["entries"][0]["digest"] = json!(hash(b""));
    fixture.write_document();
    Handoff::open(&fixture.run.handoff, MODULE)
        .unwrap()
        .verify()
        .unwrap();
    assert_folder_unreadable(&fixture);
}

#[test]
fn checks_only_the_store_db_format_on_the_store_entry() {
    let mut fixture = HandoffFixture::new(Phase::Place);
    fixture.document["entries"][0]["formats"]["private-other-name"] = json!(u64::MAX);
    fixture.document["entries"][1]["formats"][STORE_FILE] = json!(u64::MAX);
    fixture.document["entries"][0]["read_at_ms"] = json!(i64::MAX);
    fixture.write_document();
    let verified = verify(&fixture).unwrap();
    assert_eq!(verified.declared_store_format(), None);
    assert_eq!(verified.store_read_at_ms(), i64::MAX);

    let version = u64::from(program_version());
    fixture.document["entries"][0]["formats"][STORE_FILE] = json!(version);
    fixture.write_document();
    assert_eq!(
        verify(&fixture).unwrap().declared_store_format(),
        Some(version)
    );

    fixture.document["entries"][0]["formats"][STORE_FILE] = json!(version + 1);
    fixture.write_document();
    assert_eq!(verify(&fixture).unwrap_err().code(), codes::UPDATE_REQUIRED);
}

#[test]
fn required_scratch_bytes_cannot_wrap() {
    assert_eq!(required_scratch_bytes(u64::MAX - 1, 1).unwrap(), u64::MAX);
    assert_eq!(
        required_scratch_bytes(u64::MAX, 1).unwrap_err().code(),
        codes::FOLDER_UNREADABLE
    );
}

#[test]
fn portable_entries_match_the_catalog() {
    let catalog: Value =
        serde_json::from_str(include_str!("../../testdata/engram-catalog.json")).unwrap();
    assert_eq!(catalog["module_id"], MODULE);
    let mut portable: Vec<_> = catalog["entries"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|entry| entry["class"] == "portable")
        .map(|entry| {
            (
                entry["entry_id"].as_str().unwrap(),
                entry["path"].as_str().unwrap(),
            )
        })
        .collect();
    portable.sort_unstable();
    assert_eq!(portable, [(STORE_ID, STORE_FILE), (LEASE_ID, LEASE_FILE)]);
}

#[test]
fn refusals_round_trip_and_debug_is_redacted() {
    let mut fixture = HandoffFixture::new(Phase::Place);
    let verified = verify(&fixture).unwrap();
    let mut outputs = vec![format!("{verified:?}"), format!("{:?}", verified.store())];
    let unreadable = "The copy could not be used. The original data is unchanged.";
    let newer = "This copy needs a newer version of the program. The original data is unchanged.";

    fs::write(
        fixture.store_folder.join(STORE_SOURCE),
        b"private mismatched bytes",
    )
    .unwrap();
    let unreadable_error = verify(&fixture).unwrap_err();
    fs::write(fixture.store_folder.join(STORE_SOURCE), STORE_CONTENTS).unwrap();
    fixture.document["module"] = json!("private-foreign-module");
    fixture.write_document();
    let shared_error = Handoff::open(&fixture.run.handoff, MODULE).unwrap_err();
    assert_eq!(shared_error.code(), codes::OTHER_MODULE);
    let other_module_error = verify(&fixture).unwrap_err();
    fixture.document["module"] = json!(MODULE);
    fixture.document["entries"][0]["formats"][STORE_FILE] = json!(u64::MAX);
    fixture.write_document();
    let update_error = verify(&fixture).unwrap_err();

    for (error, code, sentence) in [
        (unreadable_error, codes::FOLDER_UNREADABLE, unreadable),
        (other_module_error, shared_error.code(), unreadable),
        (update_error, codes::UPDATE_REQUIRED, newer),
    ] {
        assert_eq!(error.code(), code);
        assert_eq!(error.to_string(), sentence);
        assert!(error.source().is_none());
        let mut line = Vec::new();
        let exit = error.refusal().write_to(&mut line).unwrap();
        assert_eq!(exit, 1);
        let parsed = read_lines(line.as_slice(), &fixture.run.call, exit).unwrap();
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
        outputs.extend([
            format!("{error:?}"),
            error.to_string(),
            String::from_utf8(line).unwrap(),
        ]);
    }

    for output in outputs {
        for secret in [
            RUN_ID,
            STORE_ID,
            LEASE_ID,
            STORE_SOURCE,
            LEASE_SOURCE,
            "private-source-computer",
            "private-foreign-module",
            "private-backup",
            "private-data",
            "private-undo",
            "private-store",
            "private-lease",
            verified.store().digest(),
            verified.checked_step().document_sha256().unwrap(),
        ] {
            assert!(!output.contains(secret));
        }
    }
}

#[cfg(any(unix, windows))]
#[test]
fn shared_reader_refuses_linked_handoff_and_entry_directories() {
    for location in ["root", "entry ancestor", "entry", "inside entry"] {
        let fixture = HandoffFixture::new(Phase::Place);
        let link = match location {
            "root" => fixture.run.handoff.clone(),
            "entry ancestor" => fixture.store_folder.parent().unwrap().to_owned(),
            "entry" => fixture.store_folder.clone(),
            "inside entry" => fixture.store_folder.join("linked-directory"),
            _ => unreachable!(),
        };
        let target = fixture.run.root.path().join("private-link-target");
        if location == "inside entry" {
            fs::create_dir(&target).unwrap();
        } else {
            fs::rename(&link, &target).unwrap();
        }
        make_dir_link(&target, &link);
        let shared = Handoff::open(&fixture.run.handoff, MODULE)
            .and_then(|handoff| handoff.verify())
            .unwrap_err();
        match location {
            "root" | "entry ancestor" => assert!(matches!(shared, FolderError::LinkInPath { .. })),
            "entry" => assert!(matches!(shared, FolderError::EntryLink { .. })),
            "inside entry" => assert!(matches!(shared, FolderError::LinkInsideEntry { .. })),
            _ => unreachable!(),
        }
        assert_eq!(
            verify(&fixture).unwrap_err().code(),
            shared.code(),
            "{location}"
        );
        #[cfg(unix)]
        fs::remove_file(link).unwrap();
        #[cfg(windows)]
        fs::remove_dir(link).unwrap();
    }
}

#[cfg(unix)]
fn make_dir_link(target: &Path, link: &Path) {
    std::os::unix::fs::symlink(target, link).unwrap();
}

#[cfg(windows)]
fn make_dir_link(target: &Path, link: &Path) {
    // A junction is a Windows directory link and does not require symlink privilege.
    // mklink treats forward slashes in the handoff's relative paths as switches.
    let link: PathBuf = link.components().collect();
    let target: PathBuf = target.components().collect();
    let output = std::process::Command::new("cmd.exe")
        .args(["/C", "mklink", "/J"])
        .arg(&link)
        .arg(&target)
        .output()
        .unwrap();
    assert!(output.status.success(), "mklink /J failed: {output:?}");
}

#[cfg(unix)]
#[test]
fn rejects_a_file_symlink_even_when_pointing_to_the_expected_bytes() {
    let fixture = HandoffFixture::new(Phase::Check);
    let source = fixture.store_folder.join(STORE_SOURCE);
    let target = fixture.run.root.path().join("private-file-target");
    fs::rename(&source, &target).unwrap();
    std::os::unix::fs::symlink(target, source).unwrap();
    let handoff = Handoff::open(&fixture.run.handoff, MODULE).unwrap();
    let shared = handoff.verify().unwrap_err();
    assert!(matches!(shared, FolderError::LinkInsideEntry { .. }));
    assert_eq!(verify(&fixture).unwrap_err().code(), shared.code());
}
