use rusqlite::Transaction;
use serde::{Deserialize, Serialize};

use crate::Result;
use crate::exchanged_requests::{Kind, RequestSet, carried_expiry, insert};

const HEX_LEN: usize = 64;
const HEX: &[u8; 16] = b"0123456789abcdef";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Requests {
    expires_at: i64,
    flow_call: String,
    program_call: String,
    program_run: String,
    event: String,
}

impl Requests {
    pub(super) fn empty(undone_at_ms: i64) -> Result<Self> {
        Ok(Self {
            expires_at: carried_expiry(undone_at_ms)?,
            flow_call: String::new(),
            program_call: String::new(),
            program_run: String::new(),
            event: String::new(),
        })
    }

    pub(super) fn from_set(requests: RequestSet, undone_at_ms: i64) -> Result<Self> {
        let mut encoded = Self::empty(undone_at_ms)?;
        for (kind, digest) in requests {
            let target = match kind {
                Kind::FlowCall => &mut encoded.flow_call,
                Kind::ProgramCall => &mut encoded.program_call,
                Kind::ProgramRun => &mut encoded.program_run,
                Kind::Event => &mut encoded.event,
            };
            for byte in digest {
                target.push(char::from(HEX[usize::from(byte >> 4)]));
                target.push(char::from(HEX[usize::from(byte & 0x0f)]));
            }
        }
        Ok(encoded)
    }

    fn groups(&self) -> [(Kind, &[u8]); 4] {
        [
            (Kind::FlowCall, self.flow_call.as_bytes()),
            (Kind::ProgramCall, self.program_call.as_bytes()),
            (Kind::ProgramRun, self.program_run.as_bytes()),
            (Kind::Event, self.event.as_bytes()),
        ]
    }

    pub(super) fn is_empty(&self) -> bool {
        self.groups().iter().all(|(_, group)| group.is_empty())
    }

    pub(super) fn validate(&self, undone_at_ms: i64) -> std::result::Result<(), &'static str> {
        if carried_expiry(undone_at_ms).ok() != Some(self.expires_at) {
            return Err("Undo request expiry does not match the Undo time");
        }
        for (_, group) in self.groups() {
            let (chunks, remainder) = group.as_chunks::<HEX_LEN>();
            if !remainder.is_empty() {
                return Err("Undo request digest has the wrong length");
            }
            let mut previous = None;
            for chunk in chunks {
                if chunk.iter().any(|&byte| nibble(byte).is_none()) {
                    return Err("Undo request digest is not lowercase hex");
                }
                if previous.is_some_and(|prior| prior >= chunk) {
                    return Err("duplicate or out-of-order Undo request digests");
                }
                previous = Some(chunk);
            }
        }
        Ok(())
    }

    pub(super) fn apply_in_tx(&self, tx: &Transaction<'_>) -> Result<()> {
        for (kind, group) in self.groups() {
            for chunk in group.as_chunks::<HEX_LEN>().0 {
                let mut digest = [0; 32];
                for (out, &[high, low]) in digest.iter_mut().zip(chunk.as_chunks::<2>().0) {
                    *out = (nibble(high).expect("validated hex") << 4)
                        | nibble(low).expect("validated hex");
                }
                insert(tx, kind, digest, self.expires_at)?;
            }
        }
        Ok(())
    }
}

fn nibble(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        _ => None,
    }
}
