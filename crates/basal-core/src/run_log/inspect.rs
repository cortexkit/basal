//! A read-only look at the log of a stopped basal, for `ck doctor`.
//!
//! Basal refuses to start on a damaged log, because the log is the only proof
//! of which calls were sent. This finds the damage that the next start would
//! refuse. It follows the reading rules of `recovery.rs` but repairs nothing,
//! and it reports nothing that a start repairs or replaces by itself. The
//! outcome matrix in `restore_tests.rs` runs both on the same logs.

use super::*;
use crate::run_store_sql as sql;
use rusqlite::Connection;

/// A log that basal refuses to start on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Damage {
    /// The first segment with a problem.
    pub path: PathBuf,
    pub problem: &'static str,
}

/// Looks for damage in the run log at `root` that belongs to the store `conn`
/// reads. Basal must not be running: it changes both while it runs.
pub fn find_damage(conn: &Connection, root: &Path) -> crate::Result<Option<Damage>> {
    find_damage_in::<crate::run_records::Record>(conn, root)
}

pub(super) fn find_damage_in<R: LogRecord>(
    conn: &Connection,
    root: &Path,
) -> crate::Result<Option<Damage>> {
    let has_log: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='run_log_segments')",
        [],
        |r| r.get(0),
    )?;
    // A log that is absent or half restored is replaced by the next start.
    if !has_log || !root.is_dir() || sql::restore_pending(conn)? {
        return Ok(None);
    }
    let meta = sql::meta(conn)?;
    let identity = Identity {
        store_id: meta.store_id.as_bytes().try_into().map_err(|_| {
            crate::CoreError::Corrupt("store identity must contain 16 bytes".into())
        })?,
        log_epoch: meta.log_epoch,
    };
    let snapshot = registry::snapshot_of(conn, &meta)?;
    let mut at = root.to_owned();
    match read::<R>(root, identity, &snapshot, &mut at) {
        Ok(()) | Err(Error::RestoreRequired(_)) => Ok(None),
        Err(Error::Corrupt(problem)) => Ok(Some(Damage { path: at, problem })),
        // The file is there and opened, but the disk does not give it back.
        Err(Error::Io(_)) => Ok(Some(Damage {
            path: at,
            problem: "unreadable segment",
        })),
        Err(error) => Err(crate::CoreError::Store(error.to_string())),
    }
}

/// Reads the whole log as recovery does. `at` names the file being read.
fn read<R: LogRecord>(
    root: &Path,
    identity: Identity,
    snapshot: &RegistrySnapshot,
    at: &mut PathBuf,
) -> Result<()> {
    let cannot_open = |e: io::Error| Error::Registry(e.to_string());
    let current = format!("e{}", identity.log_epoch);
    for entry in std::fs::read_dir(root).map_err(cannot_open)? {
        let name = entry.map_err(cannot_open)?.file_name();
        let epoch = name.to_str().and_then(|name| name.strip_prefix('e'));
        if epoch.is_some_and(|epoch| epoch.parse::<u64>().is_ok()) && name != current.as_str() {
            return Err(Error::RestoreRequired("foreign epoch"));
        }
    }
    let directory = root.join(current);
    if !directory.is_dir() {
        return Err(Error::RestoreRequired("epoch directory absent"));
    }
    for entry in std::fs::read_dir(&directory).map_err(cannot_open)? {
        let name = entry.map_err(cannot_open)?.file_name();
        let seq = name
            .to_str()
            .and_then(|name| name.strip_suffix(".seg"))
            .filter(|name| name.len() == 16)
            .and_then(|name| u64::from_str_radix(name, 16).ok());
        if seq.is_some_and(|seq| {
            seq >= snapshot.first_retained && !snapshot.segments.contains_key(&seq)
        }) {
            return Err(Error::RestoreRequired("unregistered segment"));
        }
    }
    if snapshot.segments.is_empty() {
        return Err(Error::RestoreRequired("empty segment registry"));
    }
    let known = snapshot.known();
    let mut previous = snapshot.predecessor;
    // The lease of the last segment read, and whether it was sealed.
    let mut last: Option<(u64, bool)> = None;
    for (index, (&seq, &state)) in snapshot.segments.iter().enumerate() {
        *at = segment_path(&directory, seq);
        if seq < snapshot.first_retained
            || (index == 0 && seq != snapshot.first_retained)
            || previous.is_some_and(|end| end.lsn.sequence.checked_add(1) != Some(seq))
        {
            return Err(Error::Corrupt("segment sequence gap"));
        }
        let reserved = state == SegmentState::Reserved;
        if reserved && index + 1 != snapshot.segments.len() {
            return Err(Error::Corrupt("reserved segment is not last"));
        }
        let later_active = snapshot
            .segments
            .range((seq + 1)..)
            .any(|(_, state)| *state == SegmentState::Active);
        let opened = match File::open(&*at) {
            Ok(mut file) => match Header::read(&mut file) {
                Ok(header) => Some((file, header)),
                Err(Error::Corrupt(_)) if reserved => None,
                Err(e) => return Err(e),
            },
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                if later_active {
                    return Err(Error::Corrupt("registered sealed segment missing"));
                }
                if !reserved {
                    return Err(Error::RestoreRequired("registered active segment missing"));
                }
                None
            }
            Err(e) => return Err(cannot_open(e)),
        };
        // A start writes a missing or unreadable spare again.
        let Some((mut file, header)) = opened else {
            if previous.is_none() {
                last = Some((0, false));
            }
            continue;
        };
        if header.identity != identity {
            return Err(Error::RestoreRequired("foreign segment identity"));
        }
        if header.seq != seq {
            return Err(Error::Corrupt("header sequence mismatch"));
        }
        if last.is_some_and(|(lease, _)| lease > header.lease) {
            return Err(Error::Corrupt("lease epochs run backwards"));
        }
        let mut end = SegmentEnd {
            lsn: Lsn {
                sequence: seq,
                offset: HEADER_LEN,
            },
            crc: header.crc,
        };
        let advance = |end: &mut SegmentEnd, frame: &format::Frame| {
            end.lsn.offset = frame.end;
            end.crc = frame.crc;
        };
        if let Some(expected) = previous {
            let link = match format::read_frame(&mut file) {
                Ok(Some(frame)) if frame.kind == LINK => {
                    format::decode::<SegmentEnd>(&frame.payload).map(|link| (frame, link))
                }
                Err(Error::Io(e)) => return Err(Error::Io(e)),
                _ => Err(Error::Corrupt("missing Link")),
            };
            match link {
                Ok((_, link)) if link != expected => {
                    return Err(Error::Corrupt("broken Link chain"));
                }
                Ok(_) if last.is_some_and(|(_, sealed)| !sealed) => {
                    return Err(Error::Corrupt("unsealed predecessor"));
                }
                Ok((frame, _)) => advance(&mut end, &frame),
                // The spare after the last segment has no link yet.
                Err(_) if reserved => continue,
                Err(e) => return Err(e),
            }
        }
        let mut sealed = false;
        loop {
            let must_be_whole = end.lsn < known || later_active;
            let frame = match format::read_frame(&mut file) {
                Ok(None) => break,
                _ if sealed => return Err(Error::Corrupt("record after seal")),
                Ok(Some(frame)) => frame,
                Err(Error::Corrupt(_)) if must_be_whole => {
                    return Err(Error::Corrupt(
                        "torn tail below durable end or in sealed segment",
                    ));
                }
                // An interrupted write at the end; a start cuts it off.
                Err(Error::Corrupt(_)) => break,
                Err(e) => return Err(e),
            };
            if frame.kind == LINK {
                return Err(Error::Corrupt("unexpected Link"));
            }
            let valid = if frame.kind == SEAL {
                format::decode::<()>(&frame.payload).is_ok()
            } else {
                frame.kind > SEAL
                    && R::decode(frame.kind, &frame.payload)
                        .is_ok_and(|record| record.record_type() == frame.kind)
            };
            if !valid && must_be_whole {
                return Err(Error::Corrupt(
                    "invalid record below durable end or in sealed segment",
                ));
            }
            if !valid {
                break;
            }
            advance(&mut end, &frame);
            sealed = frame.kind == SEAL;
        }
        previous = Some(end);
        last = Some((header.lease, sealed));
    }
    // The next start replaces a log that ends early or that holds runs newer
    // than the store. It refuses neither, so neither is damage.
    last.map(|_| ()).ok_or(Error::Corrupt("no active segment"))
}
