//! Read the members of a catalog package archive in memory. Catalog archives
//! are plain POSIX tar files in the "ustar" format (not compressed). Only
//! regular files are admitted; no
//! member path is ever passed to the filesystem.

use std::collections::{BTreeMap, BTreeSet};

const BLOCK: usize = 512;

pub fn members(mut bytes: &[u8]) -> Result<BTreeMap<String, &[u8]>, &'static str> {
    let mut members = BTreeMap::new();
    let mut folded = BTreeSet::new();
    loop {
        let Some((header, rest)) = bytes.split_at_checked(BLOCK) else {
            return Err("terminator_missing");
        };
        if zero(header) {
            let Some((second, trailing)) = rest.split_at_checked(BLOCK) else {
                return Err("terminator_missing");
            };
            if !zero(second) {
                return Err("terminator_missing");
            }
            if !zero(trailing) {
                return Err("trailing_data");
            }
            return if members.contains_key("ck.json") {
                Ok(members)
            } else {
                Err("ck_json_missing")
            };
        }
        let checksum = header[..148]
            .iter()
            .chain(&header[156..])
            .map(|&byte| usize::from(byte))
            .sum::<usize>()
            + 8 * usize::from(b' ');
        if octal(&header[148..156]) != Some(checksum) {
            return Err("header_checksum");
        }
        if &header[257..265] != b"ustar\x0000" {
            return Err("magic");
        }
        if !matches!(header[156], 0 | b'0') {
            return Err("member_type");
        }
        let size = octal(&header[124..136]).ok_or("size_encoding")?;
        let path = path(&header[345..500], &header[..100])?;
        if members.len() >= 1_000 {
            return Err("too_many_members");
        }
        if members.contains_key(&path) {
            return Err("path_duplicate");
        }
        if !folded.insert(path.to_ascii_lowercase()) {
            return Err("path_collision");
        }
        let padded = size.checked_next_multiple_of(BLOCK).ok_or("truncated")?;
        let data = rest.get(..size).ok_or("truncated")?;
        bytes = rest.get(padded..).ok_or("truncated")?;
        members.insert(path, data);
    }
}

fn zero(bytes: &[u8]) -> bool {
    bytes.iter().all(|&b| b == 0)
}

fn octal(bytes: &[u8]) -> Option<usize> {
    let digits = bytes
        .iter()
        .take_while(|&&b| matches!(b, b'0'..=b'7'))
        .count();
    if digits == 0 || !bytes[digits..].iter().all(|&b| matches!(b, 0 | b' ')) {
        return None;
    }
    bytes[..digits].iter().try_fold(0usize, |n, &b| {
        n.checked_mul(8)?.checked_add(usize::from(b - b'0'))
    })
}

fn path(prefix: &[u8], name: &[u8]) -> Result<String, &'static str> {
    fn text(field: &[u8]) -> Result<&str, &'static str> {
        let stop = field.iter().position(|&b| b == 0).unwrap_or(field.len());
        std::str::from_utf8(&field[..stop]).map_err(|_| "path_invalid")
    }
    let (prefix, name) = (text(prefix)?, text(name)?);
    let path = if prefix.is_empty() {
        name.to_owned()
    } else {
        format!("{prefix}/{name}")
    };
    if !path.split('/').all(|part| {
        !matches!(part, "" | "." | "..")
            && part
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
    }) {
        return Err("path_invalid");
    }
    if path.len() > 255 {
        return Err("path_too_long");
    }
    Ok(path)
}
