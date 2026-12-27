use super::{Custody, Page};
use crate::{
    Durability, RestoreHold, Store,
    codemode::store::{
        CallStart, call_key, insert_call,
        tests::{TempStore, admit, new_run, prepare_restore, temp_store},
    },
    restore_at_rest::programs_tests::simulate_release,
};
use serde_json::{Value, json};
use std::sync::Arc;

fn page(entries: &[Value]) -> Page {
    serde_json::from_value(json!({
        "entries": entries,
        "cursor": {"provider_incarnation": "provider", "seq": 1},
        "more": false,
    }))
    .unwrap()
}

fn journal_call(store: &Store, run: &str) {
    admit(store, &new_run(run));
    assert!(
        store
            .write(|tx| insert_call(tx, run, 1, "provider.tool", 0, CallStart::Queued))
            .unwrap()
    );
}

#[test]
fn released_custody_refuses_to_ack_a_prefix_containing_a_copied_call() {
    let TempStore { store, dir } = temp_store();
    journal_call(&store, "copied");

    prepare_restore(&store, dir.path());
    drop(store);
    let path = dir.path().join("core.db");
    let held = Store::open_serving(&path, Durability::throwaway()).unwrap();
    simulate_release(&held);
    drop(held);

    let store = Arc::new(Store::open_serving(&path, Durability::throwaway()).unwrap());
    assert!(matches!(store.restore_hold(), RestoreHold::Absent));
    assert_eq!(store.restored_program_floor().unwrap(), Some(0));
    journal_call(&store, "local");

    let custody = Custody::new(store);
    let local = json!({"custodian":"reserved:basal","call_key":call_key("local", 1)});
    let copied = json!({"custodian":"reserved:basal","call_key":call_key("copied", 1)});
    assert!(!custody.page_can_ack(&page(&[local.clone(), copied])));
    assert!(custody.page_can_ack(&page(&[local])));
}
