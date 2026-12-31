//! The private Undo handoff format. File admission and publication are separate.

use std::fmt;
use std::io::{self, ErrorKind, Read, Write};
use std::path::Path;

use basal_core::restore_at_rest::undo::{ApplyInputs, CapturedUndoEffects, UndoEffects};
use basal_proto::util::hex;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

pub(crate) const HANDOFF_RECORD_LIMIT: usize = 256 * 1024 * 1024;
const VERSION: u8 = 1;

#[derive(Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(transparent)]
pub(crate) struct IntentDigest(#[serde(with = "hex_digest")] [u8; 32]);

impl IntentDigest {
    pub(crate) fn of_bytes(intent: &[u8]) -> Self {
        Self(Sha256::digest(intent).into())
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(transparent)]
pub(crate) struct DestinationDigest(#[serde(with = "hex_digest")] [u8; 32]);

impl DestinationDigest {
    /// Hash the spelling captured by the lock, not the spelling in the placement intent.
    pub(crate) fn of_canonical_path(canonical: &Path) -> Self {
        Self(Sha256::digest(canonical.as_os_str().as_encoded_bytes()).into())
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(transparent)]
pub(crate) struct HandoffDigest(#[serde(with = "hex_digest")] [u8; 32]);

#[derive(Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(transparent)]
struct FieldDigest(#[serde(with = "hex_digest")] [u8; 32]);

#[derive(Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(try_from = "String")]
struct LowerHex<const N: usize>(String);

impl<const N: usize> TryFrom<String> for LowerHex<N> {
    type Error = ErrorKind;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        if value.len() == N && value.bytes().all(|byte| hex_digit(byte).is_some()) {
            Ok(Self(value))
        } else {
            Err(ErrorKind::InvalidData)
        }
    }
}

#[derive(PartialEq, Eq, Deserialize, Serialize)]
#[serde(transparent)]
pub(crate) struct StoreId(LowerHex<16>);

impl StoreId {
    pub(crate) fn as_str(&self) -> &str {
        let LowerHex(value) = &self.0;
        value
    }
}

impl TryFrom<String> for StoreId {
    type Error = ErrorKind;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Ok(Self(value.try_into()?))
    }
}

#[derive(Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(transparent)]
pub(crate) struct ExchangeId(LowerHex<32>);

impl ExchangeId {
    fn generate() -> io::Result<Self> {
        let mut bytes = [0; 16];
        getrandom::fill(&mut bytes).map_err(|_| ErrorKind::Other)?;
        Ok(Self(LowerHex(hex(&bytes))))
    }

    pub(crate) fn as_str(&self) -> &str {
        let LowerHex(value) = &self.0;
        value
    }
}

#[derive(PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct FileIdentity {
    pub(crate) volume: u64,
    pub(crate) index: u64,
}

#[derive(PartialEq, Eq, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Original {
    Database {
        store_id: StoreId,
        main: FileIdentity,
    },
    Empty {
        directory: FileIdentity,
    },
    Absent {},
}

#[derive(PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Fingerprint {
    pub(crate) len: u64,
    #[serde(with = "hex_digest")]
    pub(crate) sha256: [u8; 32],
}

#[derive(PartialEq, Eq, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum WalFingerprint {
    AbsentOrEmpty {},
    Nonempty { file: Fingerprint },
}

#[derive(PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct OutgoingFingerprint {
    pub(crate) main: Fingerprint,
    pub(crate) wal: WalFingerprint,
}

pub(crate) struct StepBinding<'a> {
    pub(crate) run_id: &'a str,
    pub(crate) intent: IntentDigest,
    pub(crate) destination: DestinationDigest,
}

pub(crate) struct CaptureWindow {
    pub(crate) restored_at_ms: i64,
    pub(crate) undone_at_ms: i64,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Fields {
    version: u8,
    exchange_id: ExchangeId,
    run_id: String,
    restored_at_ms: i64,
    undone_at_ms: i64,
    intent_sha256: IntentDigest,
    destination_sha256: DestinationDigest,
    original: Original,
    outgoing: OutgoingFingerprint,
    effects: UndoEffects,
    #[serde(with = "hex_digest")]
    effects_sha256: [u8; 32],
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct HandoffRecord {
    fields: Fields,
    field_sha256: FieldDigest,
}

impl fmt::Debug for HandoffRecord {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("HandoffRecord")
            .finish_non_exhaustive()
    }
}

impl HandoffRecord {
    pub(crate) fn from_capture(
        step: StepBinding<'_>,
        window: CaptureWindow,
        original: Original,
        outgoing: OutgoingFingerprint,
        captured: CapturedUndoEffects,
    ) -> io::Result<Self> {
        let fields = Fields {
            version: VERSION,
            exchange_id: ExchangeId::generate()?,
            run_id: step.run_id.to_owned(),
            restored_at_ms: window.restored_at_ms,
            undone_at_ms: window.undone_at_ms,
            intent_sha256: step.intent,
            destination_sha256: step.destination,
            original,
            outgoing,
            effects: captured.effects,
            effects_sha256: captured.digest,
        };
        fields.validate()?;
        let field_sha256 = FieldDigest(hash_json(&fields)?);
        Ok(Self {
            fields,
            field_sha256,
        })
    }

    pub(crate) fn encode(&self) -> io::Result<EncodedHandoff> {
        let mut bytes = RecordBytes::default();
        serde_json::to_writer(&mut bytes, self).map_err(invalid_json)?;
        let digest = HandoffDigest(Sha256::digest(&bytes.0).into());
        Ok(EncodedHandoff {
            bytes: bytes.0,
            digest,
        })
    }

    #[cfg(test)]
    pub(super) fn with_stale_original_volume(mut self) -> Self {
        match &mut self.fields.original {
            Original::Empty { directory } => directory.volume ^= 1,
            Original::Database { main, .. } => main.volume ^= 1,
            Original::Absent {} => panic!("expected a bound volume"),
        }
        self.field_sha256 = FieldDigest(hash_json(&self.fields).unwrap());
        self
    }

    /// Read from the already admitted handle, enforcing the limit through EOF.
    pub(crate) fn read(source: impl Read) -> io::Result<(Self, HandoffDigest)> {
        let mut source = source.take((HANDOFF_RECORD_LIMIT + 1) as u64);
        let mut bytes = RecordBytes::default();
        let mut chunk = [0; 8192];
        loop {
            match source.read(&mut chunk) {
                Ok(0) => break,
                Ok(len) => bytes.write_all(&chunk[..len])?,
                Err(error) if error.kind() == ErrorKind::Interrupted => continue,
                Err(error) => return Err(error.kind().into()),
            }
        }
        let record: Self = serde_json::from_slice(&bytes.0).map_err(invalid_json)?;
        // Serde accepts alternate spellings and positional structs. Comparing the
        // complete encoding rejects them without parsing through a JSON map.
        let mut original = ExactBytes(&bytes.0);
        serde_json::to_writer(&mut original, &record).map_err(invalid_json)?;
        require(original.0.is_empty())?;
        record.fields.validate()?;
        require(record.field_sha256 == FieldDigest(hash_json(&record.fields)?))?;
        let digest = HandoffDigest(Sha256::digest(&bytes.0).into());
        Ok((record, digest))
    }

    pub(crate) fn check_step(&self, step: StepBinding<'_>) -> io::Result<()> {
        self.check_destination(step.destination)?;
        require(self.fields.run_id == step.run_id && self.fields.intent_sha256 == step.intent)
    }

    pub(crate) fn check_destination(&self, expected: DestinationDigest) -> io::Result<()> {
        require(self.fields.destination_sha256 == expected)
    }

    pub(crate) fn original(&self) -> &Original {
        &self.fields.original
    }

    pub(crate) fn check_outgoing(&self, expected: &OutgoingFingerprint) -> io::Result<()> {
        require(&self.fields.outgoing == expected)
    }

    pub(crate) fn effects(&self) -> &UndoEffects {
        &self.fields.effects
    }

    pub(crate) fn apply_inputs(&self) -> ApplyInputs<'_> {
        ApplyInputs {
            exchange_id: self.fields.exchange_id.as_str(),
            run_id: &self.fields.run_id,
            restored_at_ms: self.fields.restored_at_ms,
            undone_at_ms: self.fields.undone_at_ms,
            effects_digest: self.fields.effects_sha256,
        }
    }

    pub(crate) fn exchange_id(&self) -> &ExchangeId {
        &self.fields.exchange_id
    }
}

impl Fields {
    fn validate(&self) -> io::Result<()> {
        require(self.version == VERSION)?;
        require(
            self.effects.run_id() == self.run_id
                && self.effects.restored_at_ms() == self.restored_at_ms
                && self.effects.undone_at_ms() == self.undone_at_ms,
        )?;
        if let WalFingerprint::Nonempty { file } = &self.outgoing.wal {
            require(file.len != 0)?;
        }
        // UndoEffects::canonical_json uses the same compact Serialize encoding.
        // Stream it into the digest rather than allocating another effects value.
        require(hash_json(&self.effects)? == self.effects_sha256)
    }
}

pub(crate) struct EncodedHandoff {
    bytes: Vec<u8>,
    digest: HandoffDigest,
}

impl EncodedHandoff {
    pub(crate) fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }

    pub(crate) fn digest(&self) -> HandoffDigest {
        self.digest
    }
}

#[derive(Default)]
struct RecordBytes(Vec<u8>);

impl Write for RecordBytes {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        require(bytes.len() <= HANDOFF_RECORD_LIMIT - self.0.len())?;
        self.0
            .try_reserve(bytes.len())
            .map_err(|_| ErrorKind::OutOfMemory)?;
        self.0.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

struct ExactBytes<'a>(&'a [u8]);

impl Write for ExactBytes<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0 = self.0.strip_prefix(bytes).ok_or(ErrorKind::InvalidData)?;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn hash_json(value: &impl Serialize) -> io::Result<[u8; 32]> {
    let mut sha256 = Sha256::new();
    serde_json::to_writer(&mut sha256, value).map_err(invalid_json)?;
    Ok(sha256.finalize().into())
}

fn require(valid: bool) -> io::Result<()> {
    if valid {
        Ok(())
    } else {
        Err(ErrorKind::InvalidData.into())
    }
}

fn invalid_json(error: serde_json::Error) -> io::Error {
    error
        .io_error_kind()
        .unwrap_or(ErrorKind::InvalidData)
        .into()
}

fn hex_digit(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        _ => None,
    }
}

mod hex_digest {
    use serde::{Deserialize, Deserializer, Serializer, de};

    use super::{hex, hex_digit};

    pub(super) fn serialize<S: Serializer>(
        bytes: &[u8; 32],
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&hex(bytes))
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<[u8; 32], D::Error> {
        let value = String::deserialize(deserializer)?;
        let mut bytes = [0; 32];
        if value.len() != bytes.len() * 2 {
            return Err(de::Error::custom("invalid SHA-256 digest"));
        }
        let (pairs, _) = value.as_bytes().as_chunks::<2>();
        for (byte, &[high, low]) in bytes.iter_mut().zip(pairs) {
            let (Some(high), Some(low)) = (hex_digit(high), hex_digit(low)) else {
                return Err(de::Error::custom("invalid SHA-256 digest"));
            };
            *byte = (high << 4) | low;
        }
        Ok(bytes)
    }
}

#[cfg(test)]
#[path = "undo_handoff_tests.rs"]
pub(super) mod tests;
