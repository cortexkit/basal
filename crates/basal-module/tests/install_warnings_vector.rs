//! A flow whose root lies in a folder both macOS and Windows protect files
//! a warning on Cingulate. The same warning is pinned in the historical
//! Prefrontal request under test-vectors/install-warnings-v1.
//!
//! Install refuses a root that does not exist, and the vector's root must be
//! spelled `~/Documents/notes`. So this binary points `HOME` at a scratch
//! folder holding `Documents/notes` instead of touching the real home folder.
//! It is its own test binary, with this one test, because changing the
//! environment is only sound while no other thread reads it. Windows expands
//! `~` to the process profile rather than `HOME`, so it is not built there.
#![cfg(not(windows))]

mod common;
mod wire;

use std::sync::Arc;

use basal_core::NoHooks;
use basal_host::InstallCard;
use basal_host::core_consent::{CoreConsent, request};
use basal_host::core_host::CoreHost;
use basal_host::routing::{ModuleOpsHost, RoutingHost};
use basal_host::subc_catalog::SubcCatalog;
use basal_module::caller::Caller;
use basal_module::module::Hosts;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use wire::Fake;

const DIRECTORY: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../test-vectors/install-warnings-v1"
);
const FILE: &str = "protected-root.json";

/// A synthetic flow: its only notable grant is an `fs.read` root under
/// `~/Documents`, which macOS and Windows both protect.
fn protected_root_manifest() -> Value {
    json!({
        "id": "protected-root-sample",
        "version": 1,
        "explanation":"Exercises the declared trigger and grants for a test, without additional effects.","purpose": "Sample flow reading notes under a protected folder",
        "trigger": {"schedule": {"interval": "1h"}},
        "sinks": [{"agent": "SYNAPSE", "digest_max": "piggyback"}],
        "fs": {"read": ["~/Documents/notes"]},
    })
}

/// Basal's production hosts, with Cingulate played by the wire fake.
fn hosts(fake: Arc<Fake>) -> Hosts {
    let catalog = Arc::new(SubcCatalog::new(fake.clone()));
    Hosts {
        transport: Arc::new(basal_module::unconfigured::NoWaitingTransport),
        host: Arc::new(RoutingHost::new(
            Arc::new(ModuleOpsHost::new(fake.clone(), catalog.clone())),
            Arc::new(CoreHost::new(fake.clone())),
        )),
        catalog,
        consent: Arc::new(CoreConsent::new(fake)),
        hooks: Arc::new(NoHooks),
    }
}

#[test]
fn protected_root_warning_is_unchanged_when_basal_files_on_cingulate() {
    let home = common::scratch("protected-root-vector-home");
    std::fs::create_dir_all(home.join("Documents/notes")).expect("create the vector's root");
    // SAFETY: this binary holds only this test, and nothing else has started
    // a thread that reads the environment yet.
    unsafe { std::env::set_var("HOME", &home) };

    let fake = Fake::new().with_consent_provider();
    // No schedule fire is replayed, so the dry run needs no worker and its
    // summary depends only on the fixture's fixed clock.
    let f = common::fixture(
        "protected-root-vector",
        common::Options {
            hosts: Some(hosts(fake.clone())),
            dry_run_max_fires: Some(0),
            ..common::Options::default()
        },
    );
    let reply = common::install(
        &f,
        &Caller::Operator,
        "return 1;\n",
        &protected_root_manifest(),
    );
    assert_eq!(reply["state"], "pending", "the warning is not a refusal");

    let calls = fake.install_requests();
    assert_eq!(calls.len(), 1);
    assert!(fake.calls("flow.install_request").is_empty());
    let sent = &calls[0];
    assert_eq!(
        sent["flow_install"]["warnings"],
        json!([{
            "code": "protected_root",
            "detail": "On macOS, the first access to ~/Documents asks the operator for permission.\n\
                       On Windows, writes under ~/Documents are blocked while Controlled Folder Access is on.",
        }]),
    );

    assert!(sent["flow_install"].get("token_usage").is_none());

    // Keep verifying the historical envelope from the card's actual fields;
    // it is still a pinned compatibility sample, not a production request.
    let card = f
        .module
        .rt
        .cards("protected-root-sample")
        .unwrap()
        .remove(0);
    let legacy = request(&InstallCard {
        card_id: card.card_id,
        flow_id: card.flow_id,
        version: card.version,
        fields: serde_json::from_str(&card.card).unwrap(),
    })
    .unwrap();
    assert_eq!(
        legacy["flow_install"]["warnings"],
        sent["flow_install"]["warnings"]
    );
    let bytes = (serde_json::to_string_pretty(&legacy).expect("pretty JSON") + "\n").into_bytes();
    let readme = std::fs::read(format!("{DIRECTORY}/README.md")).expect("vector README");
    let sums = format!(
        "{}  README.md\n{}  {FILE}\n",
        basal_proto::util::hex(&Sha256::digest(&readme)),
        basal_proto::util::hex(&Sha256::digest(&bytes)),
    );
    if std::env::var_os("BASAL_WRITE_VECTORS").is_some() {
        std::fs::write(format!("{DIRECTORY}/{FILE}"), &bytes).expect("write vector");
        std::fs::write(format!("{DIRECTORY}/SHA256SUMS"), &sums).expect("write checksums");
    }
    let committed = std::fs::read(format!("{DIRECTORY}/{FILE}")).unwrap_or_default();
    assert!(
        committed == bytes,
        "{FILE} differs from the historical encoder; generated bytes:\n{}",
        String::from_utf8_lossy(&bytes)
    );
    let committed_sums =
        std::fs::read_to_string(format!("{DIRECTORY}/SHA256SUMS")).unwrap_or_default();
    assert_eq!(
        committed_sums, sums,
        "SHA256SUMS differs from the generated bytes"
    );
    drop(f);
    let _ = std::fs::remove_dir_all(&home);
}
