use std::sync::LazyLock;

use cortexkit_role_tool_provider::catalog::schema_digest;

// When changing either input schema, append the previous schema here and keep
// argument changes additive so existing pins still run (tool-provider 0.15.27
// CONTRACT.md:1029–1036). The flow handler still accepts arbitrary JSON dry-run
// triggers from the two oldest schemas, despite advertising an object today.
pub(crate) static FLOW: LazyLock<[String; 3]> = LazyLock::new(|| {
    [
        include_str!("schema_history/flow-f562e8b9.json"),
        include_str!("schema_history/flow-52afe0a4.json"),
        include_str!("schema_history/flow-8a9a9830.json"),
    ]
    .map(digest)
});

pub(crate) static CODEMODE: LazyLock<[String; 1]> =
    LazyLock::new(|| [include_str!("schema_history/codemode-c917d2eb.json")].map(digest));

fn digest(schema: &str) -> String {
    let schema = serde_json::from_str(schema).expect("shipped schema is JSON");
    schema_digest(&schema).expect("shipped schema can be canonicalized")
}
