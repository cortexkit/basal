//! Management reads from Entorhinal, the module that serves the catalog and
//! the computer's install target.

use base64::{Engine, engine::general_purpose::STANDARD};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::transport::{Transport, WireError};

#[path = "catalog_ustar.rs"]
pub mod ustar;

pub const MODULE: &str = "entorhinal";
pub const FLOW_CAPABILITY: &str = "ck-catalog-consumer-flow/v1";

/// Whether Basal declares itself the flow consumer and reads the computer's
/// install set. Off until every computer runs Entorhinal's install-set
/// release: before it, Entorhinal also asks each flow consumer to accept
/// per-Alfonso installs, which Basal never acknowledges, so declaring the
/// consumer would leave those installs waiting.
pub const FLOW_CONSUMER_ENABLED: bool = false;

// Stay below the management frame limit after base64 and JSON overhead.
const CHUNK: usize = 64 * 1024;

#[derive(Debug)]
pub enum BlobError {
    Read(WireError),
    Invalid(&'static str),
}

pub fn sha256(bytes: impl AsRef<[u8]>) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

/// A catalog name maps to a Basal id independently of catalog SemVer.
pub fn map_name(name: &str) -> Option<String> {
    fn part(value: &str, max: usize) -> bool {
        value.len() <= max
            && value.split('-').all(|run| {
                !run.is_empty()
                    && run
                        .bytes()
                        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
            })
    }
    let canonical = name.to_ascii_lowercase();
    let (scope, package) = canonical.strip_prefix('@')?.split_once('/')?;
    if !part(scope, 39) || !part(package, 64) {
        return None;
    }
    let short = format!("{scope}--{package}");
    if short.len() <= 46 {
        return Some(short);
    }
    let digest = sha256(canonical);
    Some(format!("{}_{}", &short[..29], &digest[..16]))
}

pub fn install_generation(transport: &dyn Transport) -> Result<Value, WireError> {
    transport.management(MODULE, "catalog.install_generation", json!({}))
}

pub fn ack_install(transport: &dyn Transport, generation: &str) -> Result<(), WireError> {
    transport.management(
        MODULE,
        "catalog.ack_activation",
        json!({"target":"install","generation":generation}),
    )?;
    Ok(())
}

pub fn read_blob(
    transport: &dyn Transport,
    sha256: &str,
    max_bytes: usize,
) -> Result<Vec<u8>, BlobError> {
    #[derive(Deserialize)]
    struct Chunk {
        bytes: String,
        offset: usize,
        total: usize,
    }

    if sha256.len() != 64
        || !sha256
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return Err(BlobError::Invalid("invalid SHA-256 digest"));
    }
    let mut blob = Vec::new();
    let mut total = None;
    loop {
        let reply = transport
            .management(
                MODULE,
                "catalog.read_blob",
                json!({
                    "sha256":sha256, "offset":blob.len(), "length":CHUNK,
                }),
            )
            .map_err(|error| match error.refusal_code() {
                Some("blob_unknown" | "blob_corrupt") => {
                    BlobError::Invalid("the referenced blob is missing or corrupt")
                }
                _ => BlobError::Read(error),
            })?;
        let chunk: Chunk =
            serde_json::from_value(reply).map_err(|_| BlobError::Invalid("invalid blob reply"))?;
        if chunk.total > max_bytes
            || total.is_some_and(|total| total != chunk.total)
            || chunk.offset != blob.len()
            || chunk.offset > chunk.total
        {
            return Err(BlobError::Invalid("invalid blob size or offset"));
        }
        total = Some(chunk.total);
        let expected = (chunk.total - chunk.offset).min(CHUNK);
        if chunk.bytes.len() > expected.div_ceil(3) * 4 {
            return Err(BlobError::Invalid("oversized blob chunk"));
        }
        let bytes = STANDARD
            .decode(chunk.bytes)
            .map_err(|_| BlobError::Invalid("invalid blob encoding"))?;
        if bytes.len() != expected {
            return Err(BlobError::Invalid("invalid blob chunk length"));
        }
        blob.extend(bytes);
        if blob.len() == chunk.total {
            break;
        }
    }
    if self::sha256(&blob) != sha256 {
        return Err(BlobError::Invalid(
            "blob SHA-256 does not match the catalog digest",
        ));
    }
    Ok(blob)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn catalog_consumer_matches_catalog_name_vectors() {
        // Use the published catalog ids so the test pins case folding, name
        // limits, and the digest suffix without recomputing its own answer.
        let valid = [
            ("@cortexkit/swe-head", "cortexkit--swe-head"),
            ("@cortexkit/memory-swe", "cortexkit--memory-swe"),
            ("@a/b", "a--b"),
            ("@0/9", "0--9"),
            ("@xyz/a-b-c", "xyz--a-b-c"),
            ("@CortexKit/Swe-Head", "cortexkit--swe-head"),
            (
                "@cortexkit/abcdefghij-klmnopqrst-uvwxyz-012345",
                "cortexkit--abcdefghij-klmnopqrst-uvwxyz-012345",
            ),
            (
                "@cortexkit/abcdefghij-klmnopqrst-uvwxyz-0123456",
                "cortexkit--abcdefghij-klmnopq_e2e519c9f9b7d9d5",
            ),
            (
                "@cortexkit/a-very-long-package-name-that-needs-hashing",
                "cortexkit--a-very-long-packag_6c425ad00b478de3",
            ),
            (
                "@cortexkit/a-very-long-package-name-that-needs-hashing-too",
                "cortexkit--a-very-long-packag_9c4575cd55f9cba0",
            ),
            (
                "@cortexkit/abcdefghijklmnopq-rstuvwxyz-0123456789",
                "cortexkit--abcdefghijklmnopq-_d85d47c4431b95a8",
            ),
            (
                "@abcdefghijklmnopqrstuvwxyz0/a-very-long-tail-name",
                "abcdefghijklmnopqrstuvwxyz0--_3fae6b03006127c0",
            ),
            (
                "@abcdefghij-klmnopqrst-uvwxyz-0123456789/a",
                "abcdefghij-klmnopqrst-uvwxyz-0123456789--a",
            ),
            (
                "@a/package-name-at-the-sixty-four-byte-limit-abcdefghijklmnopqrstuv",
                "a--package-name-at-the-sixty-_8af3d4a4ca01cb68",
            ),
            (
                "@abcdefghij-klmnopqrst-uvwxyz-0123456789/package-name-at-the-sixty-four-byte-limit-abcdefghijklmnopqrstuv",
                "abcdefghij-klmnopqrst-uvwxyz-_9d0b1190b299e3a1",
            ),
        ];
        for (input, expected) in valid {
            assert_eq!(map_name(input).as_deref(), Some(expected), "{input:?}");
        }
        let refused = [
            "",
            "cortexkit/swe-head",
            "@cortexkit",
            "@cortexkit/swe/head",
            "@@cortexkit/swe-head",
            " @cortexkit/swe-head",
            "@/swe-head",
            "@cortexkit/",
            "@-a/b",
            "@a-/b",
            "@a/-b",
            "@a/b-",
            "@a--b/c",
            "@a/b--c",
            "@a/b_c",
            "@a/b.c",
            "@a/b c",
            "@ä/b",
            "@Ä/b",
            "@abcdefghij-klmnopqrst-uvwxyz-01234567890/a",
            "@a/package-name-at-the-sixty-four-byte-limit-abcdefghijklmnopqrstuvw",
            "@abcdefghij-klmnopqrst-uvwxyz-01234567890/package-name-at-the-sixty-four-byte-limit-abcdefghijklmnopqrstuvw",
        ];
        for input in refused {
            assert_eq!(map_name(input), None, "{input:?}");
        }
    }
}
