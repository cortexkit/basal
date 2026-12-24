use std::collections::BTreeMap;
use std::sync::LazyLock;

use cortexkit_role_tool_provider::{
    call::SchemaPin,
    catalog::{ToolVersion, schema_digest},
};

/// An input schema that an earlier catalog listed.
pub(crate) struct Shipped {
    /// The version the catalog declared with it. The oldest catalogs declared
    /// none; calls pinned to their schemas count as version 1.0.0.
    pub(crate) version: Option<ToolVersion>,
    pub(crate) schema: &'static str,
}

const fn unversioned(schema: &'static str) -> Shipped {
    Shipped {
        version: None,
        schema,
    }
}

// When changing either input schema, append the previous one here with its
// version, and keep argument changes additive so existing pins still run. The
// flow handler still accepts arbitrary JSON dry-run triggers from the two
// oldest schemas, despite advertising an object today.
pub(crate) const FLOW_SCHEMAS: [Shipped; 3] = [
    unversioned(include_str!("schema_history/flow-f562e8b9.json")),
    unversioned(include_str!("schema_history/flow-52afe0a4.json")),
    unversioned(include_str!("schema_history/flow-8a9a9830.json")),
];
pub(crate) const CODEMODE_SCHEMAS: [Shipped; 2] = [
    unversioned(include_str!("schema_history/codemode-c917d2eb.json")),
    unversioned(include_str!("schema_history/codemode-30a862f9.json")),
];

pub(crate) static FLOW: LazyLock<[String; 3]> =
    LazyLock::new(|| FLOW_SCHEMAS.map(|shipped| digest(shipped.schema)));
pub(crate) static CODEMODE: LazyLock<[String; 2]> =
    LazyLock::new(|| CODEMODE_SCHEMAS.map(|shipped| digest(shipped.schema)));

/// The version behind each `tp1` pin that a chat can have taken from one of
/// basal's catalogs, the current one included.
pub(crate) static VERSIONS: LazyLock<BTreeMap<String, ToolVersion>> = LazyLock::new(|| {
    let mut versions = BTreeMap::new();
    for (tool, history) in [
        (crate::tool::catalog_tool(), CODEMODE_SCHEMAS.as_slice()),
        (crate::flow_tool::catalog_tool(), FLOW_SCHEMAS.as_slice()),
    ] {
        let mut add = |digest: &str, version| {
            let pin = SchemaPin::new(&tool.name, digest, tool.semantics);
            versions.insert(pin.encode().expect("shipped tool pin"), version);
        };
        for shipped in history {
            let version = shipped.version.unwrap_or(ToolVersion::new(1, 0, 0));
            add(&digest(shipped.schema), version);
        }
        add(
            &tool.schema_digest,
            tool.version.expect("basal's tools declare a version"),
        );
    }
    versions
});

fn digest(schema: &str) -> String {
    let schema = serde_json::from_str(schema).expect("shipped schema is JSON");
    schema_digest(&schema).expect("shipped schema can be canonicalized")
}
