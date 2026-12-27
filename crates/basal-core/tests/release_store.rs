//! Packaging checks the manifest again without building or running any
//! downloaded program. Pin the store's own answer in the release source.

use basal_core::schema::CHAIN;

#[test]
fn release_store_requirement_matches_the_startup_chain() {
    let needed = CHAIN.needed();
    // Earlier public builds refuse databases at any newer step. Undo to one
    // needs a snapshot even if a later release adds only harmless steps.
    assert!(needed >= 78);
    assert_eq!(
        include_str!("../../../script/release/store-needed.txt"),
        format!("{needed}\n"),
        "regenerate script/release/store-needed.txt from the migration chain"
    );
}
