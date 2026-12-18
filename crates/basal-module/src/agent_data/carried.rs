use cortexkit_role_agent_data::{
    errors::{CarriedStreamInvalidDetail, carried_stream_invalid_reason as reason},
    request::{Carried, CarriedStream},
};

use super::{
    CHUNK, Detail, Digest, Door, Downloaded, Refusal, RefusalCode, STREAM_CAP, Sha256, agent_move,
    decode_stream, hex, json, note_wire_cause, refuse, typed, unavailable,
};

pub(super) fn stream<'a>(
    carried: &'a Carried,
    agent: &str,
) -> Result<Option<&'a CarriedStream>, Refusal> {
    if carried.agent_id != agent {
        return Err(refuse(
            RefusalCode::InvalidRequest,
            "the carried agent does not match Basal's agent ref",
        ));
    }
    match carried.streams.as_slice() {
        [] => Ok(None),
        [stream] => Ok(Some(stream)),
        _ => Err(refuse(
            RefusalCode::InvalidRequest,
            "Basal carries at most one stream for an agent",
        )),
    }
}

pub(super) fn changed() -> Refusal {
    refuse(
        RefusalCode::CarriedChanged,
        "activate did not name the same carried streams as import",
    )
}

fn invalid(stream: &CarriedStream, reason: &str) -> Refusal {
    typed(
        Detail::CarriedStreamInvalid(CarriedStreamInvalidDetail::new(&stream.session_ref, reason)),
        "Basal could not verify the carried stream",
    )
}

pub(super) fn read(
    door: &dyn Door,
    stream: &CarriedStream,
    agent: &str,
) -> Result<(Downloaded, agent_move::stream::Staged), Refusal> {
    let CarriedStream {
        session_ref,
        floor,
        end,
        digest,
        ..
    } = stream;
    if *floor != 0 {
        return Err(refuse(
            RefusalCode::FloorUnsupported,
            "Basal needs the carried stream from byte zero",
        ));
    }
    if *end == 0 || *end > STREAM_CAP {
        return Err(invalid(stream, "invalid_length"));
    }
    // At floor zero SHA-256 can start from its initial state. Hash only the
    // bytes named by the descriptor, even if the local stream extends past it.
    let mut bytes = Vec::new();
    while (bytes.len() as u64) < *end {
        let offset = bytes.len() as u64;
        let limit = (*end - offset).min(CHUNK as u64);
        let page = door
            .call(
                "session.read",
                json!({"sessionRef": session_ref, "fromOffset": offset, "limit": limit}),
            )
            .map_err(|error| {
                note_wire_cause(&error);
                match error.refusal_code() {
                    Some(
                        code @ (reason::BELOW_FLOOR
                        | reason::OFFSET_OUT_OF_RANGE
                        | reason::DIGEST_UNINDEXED),
                    ) => invalid(stream, code),
                    _ => unavailable("could not read the carried stream from Backup and Restore"),
                }
            })?;
        let stream_end = page["streamEnd"]
            .as_u64()
            .ok_or_else(|| unavailable("the carried stream read has no durable end"))?;
        if stream_end < *end {
            return Err(invalid(stream, reason::OFFSET_OUT_OF_RANGE));
        }
        let chunk = page["bytes"]
            .as_str()
            .and_then(agent_move::stream::unhex)
            .ok_or_else(|| unavailable("the carried stream read has no readable bytes"))?;
        let len = chunk.len() as u64;
        if len == 0
            || len > limit
            || page["fromOffset"].as_u64() != Some(offset)
            || page["endOffset"].as_u64() != Some(offset + len)
        {
            return Err(unavailable(
                "the carried stream read has inconsistent offsets or length",
            ));
        }
        bytes.extend(chunk);
    }
    if hex(&Sha256::digest(&bytes)) != *digest {
        return Err(invalid(stream, reason::DIGEST_MISMATCH));
    }
    let staged = decode_stream(&bytes).map_err(|error| {
        if error.code == RefusalCode::DigestMismatch {
            invalid(stream, "invalid_payload")
        } else {
            error
        }
    })?;
    if staged.agent != agent {
        return Err(invalid(stream, "wrong_agent"));
    }
    Ok((
        Downloaded {
            bytes,
            end: *end,
            digest: digest.clone(),
        },
        staged,
    ))
}
