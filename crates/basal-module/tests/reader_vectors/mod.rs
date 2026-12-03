use basal_module::caller;
use basal_module::module::Module;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{fs, path::PathBuf};
use subc_protocol::Principal;

pub fn replay(module: &Module, case: &Value) -> Value {
    let principal = Principal::Reserved {
        module_id: case["caller"]
            .as_str()
            .unwrap()
            .strip_prefix("reserved:")
            .unwrap()
            .into(),
    };
    let caller = caller::from_route(Some(&principal), None);
    let request = &case["request"];
    match module.handle(
        &caller,
        request["method"].as_str().unwrap(),
        request["params"].clone(),
    ) {
        Ok(result) => json!({"result":result}),
        Err(error) => json!({"error":{"code":error.code,"message":error.message}}),
    }
}

pub fn check_vectors(name: &str, cases: Vec<Value>) {
    let bytes = serde_json::to_string_pretty(&json!({"cases":cases,"version":1})).unwrap() + "\n";
    let sums = format!("{:x}  records.json\n", Sha256::digest(bytes.as_bytes()));
    let check = |dir: PathBuf| {
        assert_eq!(fs::read_to_string(dir.join("records.json")).unwrap(), bytes);
        assert_eq!(fs::read_to_string(dir.join("SHA256SUMS")).unwrap(), sums);
    };
    if let Some(output) = std::env::var_os("BASAL_READER_VECTOR_OUTPUT") {
        let dir = PathBuf::from(output).join(name);
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join("records.json"), &bytes).unwrap();
        fs::write(dir.join("SHA256SUMS"), &sums).unwrap();
    } else {
        check(
            PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                .join("../../test-vectors")
                .join(name),
        );
    }
}
