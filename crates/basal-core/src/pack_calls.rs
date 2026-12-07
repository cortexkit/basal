use super::{CallPreparation, Prepared, authorize};
use crate::{
    Manifest,
    authorize::{Refusal, codes},
    packages::pack_binding::{self, Binding, BoundDestination},
};
use basal_proto::{CallKind, JsonText, Primitive};
use serde_json::{Value, json};

impl CallPreparation<'_> {
    fn pack_binding(&self) -> Result<Option<Binding>, Refusal> {
        let Some(version) = self.run.flow_version else {
            return Ok(None);
        };
        self.rt
            .store()
            .read(|conn| pack_binding::for_copy(conn, &self.run.flow_id, version))
            .map_err(|error| Refusal::denied(error.to_string()))
    }

    pub(super) fn prepare_ability(
        &self,
        manifest: &Manifest,
        args: &Value,
    ) -> Result<Prepared, Refusal> {
        let (declared, op) = authorize::ability_op(manifest, args)?;
        let request = if let Some(ops) = self.rt.shared.preview_pack_ops.get() {
            let listed = ops.get(&declared.key);
            if listed.is_some_and(|ops| !ops.iter().any(|name| name == op)) {
                return Err(Refusal::new(
                    "ability_op_unknown",
                    "the binding does not list this op",
                ));
            }
            // The preview request includes no provider or bound scope values.
            json!({"op_checked": listed.is_some()})
        } else {
            let binding = self.pack_binding()?;
            let bound = authorize::ability_bound(
                declared,
                op,
                binding.as_ref(),
                &self.rt.config.shell_denylist,
                self.rt.catalog(),
            )?;
            json!({
                "provider": bound.provider,
                "body": {
                    "key": declared.key,
                    "token": bound.token,
                    "op": op,
                    "args": args["args"],
                    "scope": bound.scope.clone().unwrap_or_default(),
                },
            })
        };
        Ok(Prepared {
            request: Some(
                JsonText::new(request.to_string())
                    .map_err(|error| Refusal::new(codes::TOO_LARGE, error.to_string()))?,
            ),
            ..Prepared::default()
        })
    }

    pub(super) fn resolve_pack_destination(
        &self,
        manifest: &Manifest,
        kind: &CallKind,
        args: &mut Value,
    ) -> Result<Option<BoundDestination>, Refusal> {
        if !manifest.is_pack() {
            return Ok(None);
        }
        let (field, expected_kind) = match kind {
            CallKind::Primitive(Primitive::SinkRoomPost) => ("room_id", "room"),
            CallKind::Primitive(Primitive::SinkDigest) => ("agent", "agent_inbox"),
            CallKind::Primitive(Primitive::SinkNoticeSend | Primitive::SinkNoticeResolve) => {
                ("destination", "notice")
            }
            _ => return Ok(None),
        };
        let unbound = || {
            Refusal::new(
                "destination_unbound",
                "the call needs a declared and bound $dest:<key>",
            )
        };
        let target = args[field].as_str().ok_or_else(unbound)?;
        let key = target.strip_prefix("$dest:").ok_or_else(unbound)?;
        let declared = manifest
            .destinations
            .iter()
            .flatten()
            .find(|dest| dest.key == key)
            .ok_or_else(unbound)?;
        if declared.kind != expected_kind {
            return Err(Refusal::new(
                "destination_kind_mismatch",
                "the destination kind does not match the sink",
            ));
        }
        if !pack_binding::supports_destination(expected_kind) {
            return Err(Refusal::new(
                "destination_kind_unsupported",
                "this destination kind cannot be bound",
            ));
        }
        let destination = if self.rt.shared.preview_pack_ops.get().is_some() {
            if expected_kind == "room" {
                BoundDestination::Room {
                    room_id: target.to_owned(),
                }
            } else {
                BoundDestination::Notice {
                    severity_max: declared.severity_max.clone().ok_or_else(unbound)?,
                }
            }
        } else {
            self.pack_binding()?
                .and_then(|mut binding| binding.destinations.remove(key))
                .ok_or_else(unbound)?
        };
        match (&destination, expected_kind) {
            (BoundDestination::Room { room_id }, "room") => args[field] = json!(room_id),
            (BoundDestination::Notice { .. }, "notice") => {
                if let Some(object) = args.as_object_mut() {
                    object.remove(field);
                }
            }
            _ => {
                return Err(Refusal::new(
                    "destination_kind_mismatch",
                    "the binding kind does not match the sink",
                ));
            }
        }
        Ok(Some(destination))
    }
}
