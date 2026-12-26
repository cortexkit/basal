use super::*;
use std::io::{Read, Seek, SeekFrom, Write};

pub(super) const HEADER_LEN: u64 = 56;
const MAGIC: &[u8; 8] = b"BASALLOG";
const VERSION: u32 = 1;
pub(super) const LINK: u8 = 1;
pub(super) const SEAL: u8 = 2;
// Bounds allocation when a damaged length field is read during recovery.
pub(crate) const MAX_RECORD: usize = 8 * 1024 * 1024;

pub(super) fn crc32c(bytes: &[u8]) -> u32 {
    crc32c_of(&[bytes])
}

/// The checksum of `parts` as if they were one piece, so that no caller has to
/// join them first.
fn crc32c_of(parts: &[&[u8]]) -> u32 {
    let mut crc = !0u32;
    for part in parts {
        for byte in *part {
            crc ^= u32::from(*byte);
            for _ in 0..8 {
                crc = (crc >> 1) ^ (0x82f63b78 & (0u32.wrapping_sub(crc & 1)));
            }
        }
    }
    !crc
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct SegmentEnd {
    pub lsn: Lsn,
    pub crc: u32,
}

#[derive(Debug, Clone, Copy)]
pub(super) struct Header {
    pub identity: Identity,
    pub lease: u64,
    pub seq: u64,
    pub crc: u32,
}

impl Header {
    pub fn write(file: &mut File, identity: Identity, lease: u64, seq: u64) -> Result<Self> {
        let mut bytes = Vec::with_capacity(HEADER_LEN as usize);
        bytes.extend_from_slice(MAGIC);
        bytes.extend_from_slice(&VERSION.to_le_bytes());
        bytes.extend_from_slice(&identity.store_id);
        bytes.extend_from_slice(&identity.log_epoch.to_le_bytes());
        bytes.extend_from_slice(&lease.to_le_bytes());
        bytes.extend_from_slice(&seq.to_le_bytes());
        let crc = crc32c(&bytes);
        bytes.extend_from_slice(&crc.to_le_bytes());
        observe_io!(
            super::measurement::Operation::Append(bytes.len() as u64),
            file.write_all(&bytes)
        )?;
        Ok(Self {
            identity,
            lease,
            seq,
            crc,
        })
    }

    pub fn read(file: &mut File) -> Result<Self> {
        let mut bytes = [0u8; HEADER_LEN as usize];
        file.seek(SeekFrom::Start(0))?;
        read_exact(file, &mut bytes)?;
        if &bytes[..8] != MAGIC
            || bytes[8..12] != VERSION.to_le_bytes()
            || crc32c(&bytes[..52]) != u32::from_le_bytes(bytes[52..56].try_into().unwrap())
        {
            return Err(Error::Corrupt("invalid segment header"));
        }
        Ok(Self {
            identity: Identity {
                store_id: bytes[12..28].try_into().unwrap(),
                log_epoch: u64::from_le_bytes(bytes[28..36].try_into().unwrap()),
            },
            lease: u64::from_le_bytes(bytes[36..44].try_into().unwrap()),
            seq: u64::from_le_bytes(bytes[44..52].try_into().unwrap()),
            crc: u32::from_le_bytes(bytes[52..56].try_into().unwrap()),
        })
    }
}

/// A frame starts with the length of its kind and payload and with a checksum,
/// four bytes each. The kind and the payload follow. The checksum covers all of
/// it but itself.
const FRAME_PREFIX: usize = 8;

pub(super) fn frame<T: Serialize>(kind: u8, value: &T) -> Result<Vec<u8>> {
    // A record can hold megabytes, so it is encoded straight into its frame.
    // The length and the checksum are known only afterwards.
    let mut bytes = Vec::with_capacity(128);
    bytes.extend_from_slice(&[0; FRAME_PREFIX]);
    bytes.push(kind);
    let mut bytes =
        postcard::to_extend(value, bytes).map_err(|_| Error::Corrupt("postcard encoding"))?;
    let len = bytes.len() - FRAME_PREFIX;
    if len > MAX_RECORD {
        return Err(Error::RecordTooLarge { bytes: len });
    }
    bytes[..4].copy_from_slice(&(len as u32).to_le_bytes());
    let crc = crc32c_of(&[&bytes[..4], &bytes[FRAME_PREFIX..]]);
    bytes[4..FRAME_PREFIX].copy_from_slice(&crc.to_le_bytes());
    Ok(bytes)
}

pub(super) struct Frame {
    pub kind: u8,
    pub payload: Vec<u8>,
    pub crc: u32,
    pub end: u64,
}

fn read_exact(file: &mut File, bytes: &mut [u8]) -> Result<()> {
    match file.read_exact(bytes) {
        Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => Err(Error::Corrupt("torn record")),
        result => result.map_err(Error::from),
    }
}

pub(super) fn read_frame(file: &mut File) -> Result<Option<Frame>> {
    let start = file.stream_position()?;
    let mut len_bytes = [0u8; 4];
    if file.read(&mut len_bytes[..1])? == 0 {
        return Ok(None);
    }
    read_exact(file, &mut len_bytes[1..])?;
    let len = u32::from_le_bytes(len_bytes) as usize;
    if len == 0 || len > MAX_RECORD {
        return Err(Error::Corrupt("invalid record length"));
    }
    // The kind is read with the checksum, so that the payload is read into the
    // buffer that the caller gets.
    let mut crc_and_kind = [0u8; 5];
    read_exact(file, &mut crc_and_kind)?;
    let [crc @ .., kind] = crc_and_kind;
    let mut payload = vec![0; len - 1];
    read_exact(file, &mut payload)?;
    let crc = u32::from_le_bytes(crc);
    if crc32c_of(&[&len_bytes, &[kind], &payload]) != crc {
        return Err(Error::Corrupt("record CRC"));
    }
    Ok(Some(Frame {
        kind,
        payload,
        crc,
        end: start + FRAME_PREFIX as u64 + len as u64,
    }))
}

pub(super) fn decode<T: DeserializeOwned>(bytes: &[u8]) -> Result<T> {
    let (value, rest) =
        postcard::take_from_bytes(bytes).map_err(|_| Error::Corrupt("invalid postcard payload"))?;
    if !rest.is_empty() {
        return Err(Error::Corrupt("trailing postcard bytes"));
    }
    Ok(value)
}
