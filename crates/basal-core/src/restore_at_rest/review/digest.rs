//! Identity of one held candidate, independent of paging and unrelated authority.

use super::candidates::{Kind, LocalCandidate, standing, time};
use super::frame;
use crate::catalog_consumer::held::release::set::CatalogPackageEvidence;
use crate::restore_at_rest::{binding::Binding, catalog::PackageIdentity};
use crate::standing::Source;

#[cfg(test)]
mod tests;

pub(super) fn candidate(
    binding: &Binding,
    row: &LocalCandidate,
    catalog: Option<&CatalogPackageEvidence>,
    eligible: bool,
) -> [u8; 32] {
    let mut hash = Framed::new(b"basal-restore-candidate-v1\0");
    hash.text(Some(&binding.summary.run_id));
    hash.text(Some(binding.watermark.summary_digest()));
    hash.text(Some(&row.flow_id));
    hash.text(Some(match row.kind {
        Kind::Ordinary => "ordinary",
        Kind::Packaged => "packaged",
        Kind::CatalogCopy => "catalog_copy",
        Kind::CatalogTemplate => "catalog_template",
    }));
    hash.text(row.package.as_deref());
    hash.u32(row.approved_version);
    hash.flag(row.registered_package);
    standing(&mut hash, &row.standing);
    hash.group(row.custom.as_ref(), |hash, install| {
        hash.text(Some(&install.author));
        hash.flag(install.loop_override);
    });

    hash.text(row.flow_params.as_deref());
    hash.group(row.instance_settings.as_ref(), |hash, instance| {
        hash.text(Some(&instance.params));
        hash.text(Some(&instance.grant_guards));
    });
    hash.group(row.copy.as_ref(), |hash, copy| {
        hash.u32(copy.version);
        hash.text(copy.install_id.as_deref());
        hash.text(copy.params.as_deref());
    });
    timing(&mut hash, &row.time);

    hash.group(catalog, |hash, catalog| {
        hash.group(catalog.baseline.as_ref(), catalog_identity);
        hash.group(catalog.pinned.as_ref(), catalog_identity);
        hash.group(catalog.selected.as_ref(), catalog_identity);
        hash.flag(catalog.denied);
        hash.flag(catalog.withdrawn);
        hash.flag(catalog.qualified);
    });
    hash.flag(eligible);
    if row.standing.approval.is_none()
        && let Some(manifest) = &row.manifest
    {
        // A denied ordinary install can still contribute local key evidence.
        hash.text(Some(manifest));
    }
    hash.finish()
}

fn standing(hash: &mut Framed, facts: &standing::Facts) {
    let (state, owner) = match &facts.owner {
        standing::Owner::Agent(agent) => ("agent", Some(agent.as_str())),
        standing::Owner::Ownerless => ("ownerless", None),
        standing::Owner::Indeterminate => ("indeterminate", None),
    };
    hash.text(Some(state));
    hash.text(owner);
    hash.group(facts.current.as_ref(), |hash, current| {
        hash.text(Some(source(current.source)));
        hash.u32(Some(current.version));
        hash.field(Some(&current.hash));
        hash.text(current.install.as_deref());
        hash.flag(current.held);
        hash.flag(current.revoked);
    });
    hash.group(facts.approval.as_ref(), |hash, approval| {
        hash.text(Some(source(approval.source)));
        hash.u32(Some(approval.version));
        hash.field(Some(&approval.hash));
        hash.field(Some(&approval.payload_hash));
    });
    hash.group(facts.package_approval.as_ref(), |hash, package| {
        hash.field(Some(&package.hash));
        hash.text(package.install_id.as_deref());
        hash.flag(package.revoked);
    });
    hash.group(facts.template_version, Framed::u32);
    hash.flag(facts.move_hold);
    hash.flag(facts.pending_move);
    hash.flag(facts.flow_retired);
    hash.flag(facts.owner_retired);
    hash.flag(facts.unresolved_grant_loss);
    hash.flag(facts.persona_off);
}

fn source(source: Source) -> &'static str {
    match source {
        Source::Own => "own",
        Source::Package => "package",
        Source::CatalogCopy => "catalog_copy",
        Source::CatalogTemplate => "catalog_template",
    }
}

fn timing(hash: &mut Framed, facts: &time::Facts) {
    hash.group(facts.bound_end, end);
    hash.group(facts.current_end.as_ref(), |hash, current| {
        end(hash, current.end);
        hash.flag(current.notified);
    });
    hash.flag(facts.expired);
    hash.group(facts.stored_schedule, schedule);
    hash.group(facts.approved_schedule, schedule);
    hash.flag(facts.upcoming);
    if facts.unreadable {
        hash.text(Some("unreadable"));
    }
}

fn end(hash: &mut Framed, end: time::End) {
    hash.i64(Some(end.incarnation));
    hash.i64(end.end_ms);
}

fn schedule(hash: &mut Framed, timing: time::Timing) {
    match timing {
        time::Timing::NotOneShot => hash.flag(false),
        time::Timing::OneShot(at) => {
            hash.flag(true);
            hash.i64(at);
        }
    }
}

fn catalog_identity(hash: &mut Framed, identity: &PackageIdentity) {
    hash.text(Some(&identity.package));
    hash.text(Some(&identity.item_id));
    hash.u32(Some(identity.version));
    hash.text(identity.catalog_semver.as_deref());
    hash.text(Some(&identity.incarnation));
    hash.field(Some(&identity.code_hash));
    hash.text(identity.archive_sha256.as_deref());
}

pub(super) struct Framed(blake3::Hasher);

impl Framed {
    pub(super) fn new(domain: &'static [u8]) -> Self {
        let mut hash = blake3::Hasher::new();
        frame(&mut hash, domain);
        Self(hash)
    }

    pub(super) fn field(&mut self, field: Option<&[u8]>) {
        self.0.update(&[u8::from(field.is_some())]);
        if let Some(bytes) = field {
            frame(&mut self.0, bytes);
        }
    }

    fn text(&mut self, text: Option<&str>) {
        self.field(text.map(str::as_bytes));
    }

    fn u32(&mut self, value: Option<u32>) {
        self.field(
            value
                .map(u32::to_le_bytes)
                .as_ref()
                .map(|bytes| bytes.as_slice()),
        );
    }

    fn i64(&mut self, value: Option<i64>) {
        self.field(
            value
                .map(i64::to_le_bytes)
                .as_ref()
                .map(|bytes| bytes.as_slice()),
        );
    }

    fn flag(&mut self, value: bool) {
        self.field(Some(&[u8::from(value)]));
    }

    fn group<T>(&mut self, group: Option<T>, fields: impl FnOnce(&mut Self, T)) {
        // A present group has a fixed layout of its own framed fields.
        self.field(group.as_ref().map(|_| [].as_slice()));
        if let Some(group) = group {
            fields(self, group);
        }
    }

    pub(super) fn finish(self) -> [u8; 32] {
        *self.0.finalize().as_bytes()
    }
}
