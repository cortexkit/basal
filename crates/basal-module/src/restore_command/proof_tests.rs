use std::error::Error;
use std::fmt::Debug;
use std::fs;
use std::path::Path;

use basal_core::restore_at_rest::Counts;
use basal_core::schema;
use cortexkit_restore::answer::{AnswerResult, codes, read_lines};
use cortexkit_restore::folder::Handoff;
use cortexkit_restore::run::Phase;
use serde_json::{Value, json};

use super::RestoreError;
use super::handoff::{LEASE_FILE, STORE_FILE, VerifiedHandoff, verify_handoff};
use super::run::check_step;
use super::stage::stage_test_copy as stage_restore;
use super::test_support::{
    HandoffFixture, LEASE_CONTENTS, LEASE_SOURCE, PRIVATE_NOTE, RUN_ID, STORE_CONTENTS,
    STORE_SOURCE, converted_store_pair, snapshot, storage_at,
};

const FOREIGN_MODULE: &str = "private-unrelated-module";
const PRIVATE_STORE_TEXT: &str = "private SQLite text: database or disk is full";

fn assert_redacted(text: &str) {
    for private in [
        RUN_ID,
        PRIVATE_NOTE,
        PRIVATE_STORE_TEXT,
        FOREIGN_MODULE,
        "private-restore-",
        "private-source-home",
        "private-destination-home",
        "private-backup",
        "private-data",
        "private-undo",
        "private-scratch",
        "private-account",
        "private-device",
        "private-manifest",
        "private-source-computer",
        "private-store",
        "private-lease",
        STORE_SOURCE,
        LEASE_SOURCE,
        STORE_FILE,
        LEASE_FILE,
    ] {
        assert!(!text.contains(private), "leaked {private} in {text}");
    }
}

fn assert_refusal<T: Debug>(
    fixture: &HandoffFixture,
    code: &str,
    needs_bytes: Option<u64>,
    attempt: impl FnOnce() -> Result<T, RestoreError>,
) {
    let before = fixture.original_trees();
    let error = attempt().unwrap_err();
    assert_eq!(fixture.original_trees(), before);
    assert_eq!(error.code(), code);
    assert_eq!(error.needs_bytes(), needs_bytes);
    assert!(error.source().is_none());
    assert_redacted(&error.to_string());
    assert_redacted(&format!("{error:?} {:?}", error.kind()));

    let sentence = match code {
        codes::RUN_UNKNOWN => {
            "The restore service did not confirm this step. The original data is unchanged."
        }
        codes::NO_DESTINATION => {
            "The restore service did not say where to put the copy. The original data is unchanged."
        }
        codes::UPDATE_REQUIRED => {
            "This copy needs a newer version of the program. The original data is unchanged."
        }
        codes::OTHER_MODULE | codes::FOLDER_UNREADABLE => {
            "The copy could not be used. The original data is unchanged."
        }
        codes::NO_ROOM => {
            "There is not enough space to prepare the copy. The original data is unchanged."
        }
        "restore_stage_failed" => "Could not prepare the copy. The original data is unchanged.",
        _ => panic!("no expected refusal for {code}"),
    };
    let mut expected = json!({"result":"refused", "code":code, "sentence":sentence});
    if let Some(size) = needs_bytes {
        expected["values"] = json!({"needs_bytes":size});
    }
    if code == "restore_stage_failed" {
        expected["causes"] = json!([{"code":"restore_stage_failed", "group":"disk"}]);
    }
    let refusal = error.refusal();
    let mut line = Vec::new();
    let exit = refusal.write_to(&mut line).unwrap();
    assert_redacted(std::str::from_utf8(&line).unwrap());
    assert_eq!(serde_json::from_slice::<Value>(&line).unwrap(), expected);
    let answer = read_lines(line.as_slice(), &fixture.run.call, exit)
        .unwrap()
        .answer;
    assert_redacted(&format!("{answer:?}"));
    assert_eq!(answer.result, AnswerResult::Refused);
    assert_eq!(answer.code, code);
    assert_eq!(answer.sentence, sentence);
    assert_eq!(serde_json::to_value(answer).unwrap(), expected);
}

fn fake_handoff(phase: Phase) -> HandoffFixture {
    HandoffFixture::across_homes(phase, STORE_CONTENTS, LEASE_CONTENTS)
}

fn verify(fixture: &HandoffFixture) -> Result<VerifiedHandoff, RestoreError> {
    verify_handoff(check_step(&fixture.run.call, fixture.run.reply.clone())?)
}

#[test]
fn service_and_folder_refusals_are_private_and_keep_all_three_trees() {
    let fixture = fake_handoff(Phase::Place);
    for reply in [
        Value::Null,
        json!({"state":"not running", "note":PRIVATE_NOTE}),
    ] {
        assert_refusal(&fixture, codes::RUN_UNKNOWN, None, || {
            check_step(&fixture.run.call, reply)
        });
    }
    let mut reply = fixture.run.reply.clone();
    reply["step"]["undo"] = json!(fixture.run.data.join("private-overlap"));
    assert_refusal(&fixture, codes::RUN_UNKNOWN, None, || {
        check_step(&fixture.run.call, reply)
    });
    let mut reply = fixture.run.reply.clone();
    reply["step"]["storage"] = storage_at(fixture.run.data.join("private-wrong-destination"));
    assert_refusal(&fixture, codes::NO_DESTINATION, None, || {
        check_step(&fixture.run.call, reply)
    });

    let mut fixture = fake_handoff(Phase::Place);
    fixture.document["module"] = json!(FOREIGN_MODULE);
    fixture.write_document();
    let folder_error = Handoff::open(&fixture.run.handoff, "basal").unwrap_err();
    assert_eq!(folder_error.code(), codes::OTHER_MODULE);
    assert_refusal(&fixture, codes::OTHER_MODULE, None, || verify(&fixture));

    let mut fixture = fake_handoff(Phase::Place);
    fixture.document["entries"][0]["to"] = json!("private-wrong-file");
    fixture.write_document();
    assert_refusal(&fixture, codes::FOLDER_UNREADABLE, None, || {
        verify(&fixture)
    });

    let mut fixture = fake_handoff(Phase::Place);
    fixture.document["entries"][0]["formats"] =
        json!({(STORE_FILE): u64::from(schema::program_version()) + 1});
    fixture.write_document();
    assert_refusal(&fixture, codes::UPDATE_REQUIRED, None, || verify(&fixture));
}

fn scratch(fixture: &HandoffFixture) -> std::path::PathBuf {
    let path = fixture.run.data.with_file_name("private-scratch");
    fs::create_dir(&path).unwrap();
    path
}

#[cfg(unix)]
#[test]
fn linked_handoff_refusal_does_not_disclose_the_link_or_modify_its_target() {
    let fixture = fake_handoff(Phase::Place);
    let actual = fixture.run.handoff.with_file_name("private-link-target");
    fs::rename(&fixture.run.handoff, &actual).unwrap();
    std::os::unix::fs::symlink(&actual, &fixture.run.handoff).unwrap();
    let before = snapshot(&actual);
    let folder_error = Handoff::open(&fixture.run.handoff, "basal").unwrap_err();
    assert_eq!(folder_error.code(), codes::FOLDER_UNREADABLE);
    assert_refusal(&fixture, folder_error.code(), None, || verify(&fixture));
    assert_eq!(snapshot(&actual), before);
}

#[test]
fn stage_refusals_are_private_and_keep_all_three_trees() {
    let fixture = fake_handoff(Phase::Check);
    let work = scratch(&fixture);
    assert_refusal(&fixture, codes::RUN_UNKNOWN, None, || {
        stage_restore(verify(&fixture).unwrap(), 1, &work)
    });

    let fixture = fake_handoff(Phase::Place);
    let work = scratch(&fixture);
    let empty = snapshot(&work);
    assert_refusal(&fixture, "restore_stage_failed", None, || {
        stage_restore(verify(&fixture).unwrap(), -1, &work)
    });
    assert_eq!(snapshot(&work), empty);

    // Authenticating the bytes does not make them a valid SQLite store.
    assert_refusal(&fixture, codes::FOLDER_UNREADABLE, None, || {
        stage_restore(verify(&fixture).unwrap(), 1, &work)
    });

    let fixture = fake_handoff(Phase::Place);
    let work = scratch(&fixture);
    let verified = verify(&fixture).unwrap();
    fs::write(
        fixture.store_folder.join(STORE_SOURCE),
        b"new private bytes",
    )
    .unwrap();
    assert_refusal(&fixture, codes::FOLDER_UNREADABLE, None, || {
        stage_restore(verified, 1, &work)
    });

    let (db, lease) = converted_store_pair(|store| {
        store.write(|tx| {
            tx.execute(
                "UPDATE cortexkit_schema_version SET version=?1 WHERE namespace=?2 AND version=?3",
                rusqlite::params![schema::program_version() + 1, schema::NAMESPACE, schema::program_version()],
            )?;
            Ok(())
        }).unwrap();
    });
    let fixture = HandoffFixture::across_homes(Phase::Place, &db, &lease);
    let work = scratch(&fixture);
    assert_refusal(&fixture, codes::UPDATE_REQUIRED, None, || {
        stage_restore(verify(&fixture).unwrap(), 1, &work)
    });

    let (db, lease) = converted_store_pair(|store| {
        store
            .write(|tx| {
                tx.execute_batch(&format!(
                    "CREATE TRIGGER refuse_saved_restore BEFORE INSERT ON meta
                 WHEN NEW.key='restore.at_rest'
                 BEGIN SELECT RAISE(ABORT, '{PRIVATE_STORE_TEXT}'); END;"
                ))?;
                Ok(())
            })
            .unwrap();
    });
    let fixture = HandoffFixture::across_homes(Phase::Place, &db, &lease);
    let work = scratch(&fixture);
    assert_refusal(&fixture, "restore_stage_failed", None, || {
        stage_restore(verify(&fixture).unwrap(), 1, &work)
    });
}

#[test]
fn no_room_refusal_round_trips_with_and_without_the_copy_lower_bound() {
    let fixture = fake_handoff(Phase::Place);
    let source_bytes = (STORE_CONTENTS.len() + LEASE_CONTENTS.len()) as u64;
    // The staging unit tests inject both typed failures at their I/O boundaries.
    // Exercise both resulting error forms through the same public privacy checks.
    for needs_bytes in [Some(source_bytes), None] {
        assert_refusal(&fixture, codes::NO_ROOM, needs_bytes, || {
            Err::<(), _>(RestoreError::no_room(needs_bytes))
        });
    }
}

#[test]
fn success_redacts_all_bound_values_and_keeps_all_three_trees() {
    let (db, lease) = converted_store_pair(|_| {});
    let fixture = HandoffFixture::across_homes(Phase::Place, &db, &lease);
    let before = fixture.original_trees();
    let work = scratch(&fixture);
    let step = check_step(&fixture.run.call, fixture.run.reply.clone()).unwrap();
    assert_redacted(&format!("{step:?}"));
    let document_digest = step.document_sha256().unwrap().to_owned();
    let handoff = verify_handoff(step).unwrap();
    let debug = format!(
        "{handoff:?} {:?} {:?}",
        handoff.store(),
        handoff.writer_lease()
    );
    assert_redacted(&debug);
    let digests = [
        document_digest,
        handoff.store().digest().into(),
        handoff.writer_lease().digest().into(),
    ];
    for digest in &digests {
        assert!(!debug.contains(digest));
    }
    let staged = stage_restore(handoff, 1, &work).unwrap();
    assert_eq!(staged.scratch_folder(), Path::new(&work));
    assert_eq!(staged.counts(), &Counts::default());
    let debug = format!("{staged:?} {:?}", staged.counts());
    assert_redacted(&debug);
    for digest in &digests {
        assert!(!debug.contains(digest));
    }
    assert_eq!(fixture.original_trees(), before);
}
