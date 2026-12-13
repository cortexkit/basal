//! Compare the grants in two manifest versions without consulting live services.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use basal_host::OpKind;
use basal_host::secrets::{ApiTarget, LoginTarget, Secret, SecretGrant, Target};
use serde::{Deserialize, Serialize};

use crate::classify_cost::{ToolPolicies, ToolPolicy};
use crate::manifest::{
    Audience, BoardGrant, Claim, DigestAction, DigestGrant, EventRef, FactsGrant, FetchGrant,
    FsGrant, GitGrant, Manifest, ModelCostCap, NetGrant, NoticeGrant, NoticeTag, OpRef, RoomGrant,
    RoomTag, SinkGrant, TargetAuthority, Trigger, WaitGrant, duration_ms,
};
use crate::persona::{OpKinds, OpObservation};

#[derive(Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Growth {
    pub kind: String,
    pub item: String,
}

/// Each version supplies its own observations, not the current module catalog.
pub(crate) struct GrantVersion<'a> {
    pub manifest: &'a Manifest,
    /// `None` means no approval-time kinds were saved for this version.
    pub kinds: Option<&'a OpKinds>,
    pub policies: &'a ToolPolicies,
}

pub(crate) fn compare(prev: GrantVersion<'_>, next: GrantVersion<'_>) -> Vec<Growth> {
    let mut growth = GrowthSet::default();
    growth.ops(&prev, &next);
    let prev = Grants::from(prev.manifest);
    let next = Grants::from(next.manifest);
    growth.sinks(prev.sinks, next.sinks);
    growth.targets(&prev, &next);
    growth.facts(prev.facts, next.facts);
    growth.secrets(prev.secrets, next.secrets);
    growth.fetch(prev.net, next.net);
    growth.roots(prev.fs, next.fs, prev.git, next.git);
    growth.reach(&prev, &next);
    growth.triggers_and_template(&prev, &next);
    growth.0.into_iter().collect()
}

struct Grants<'a> {
    trigger: &'a Trigger,
    params: &'a Option<BTreeMap<String, serde_json::Value>>,
    template: &'a Option<serde_json::Value>,
    audience: Option<&'a Audience>,
    private_content_providers: &'a [String],
    max_targets: u32,
    sinks: &'a [SinkGrant],
    status: &'a [String],
    board_read: &'a [String],
    board: &'a [BoardGrant],
    claims: &'a [Claim],
    facts: Option<&'a FactsGrant>,
    fs: Option<&'a FsGrant>,
    git: Option<&'a GitGrant>,
    net: Option<&'a NetGrant>,
    secrets: &'a [Secret],
}

impl<'a> From<&'a Manifest> for Grants<'a> {
    fn from(manifest: &'a Manifest) -> Self {
        let Manifest {
            // Metadata and runtime configuration do not grant authority.
            legacy_prefrontal_ops: _,
            format: _,
            id: _,
            version: _,
            state_epoch: _, // The epoch governs stored values, not granted authority.
            title: _,
            purpose: _,
            explanation: _,
            changes: _,
            trigger,
            params,
            template,
            ends: _,
            display: _,
            template_grants: _,
            audience,
            private_content_providers,
            max_targets,
            sinks,
            status,
            board_read,
            board,
            claims,
            ops: _, // Ops and spend are compared together with their stored observations.
            facts,
            retired_llm: _,
            model_cost_usd: _,
            fs,
            git,
            net,
            secrets,
            placement: _,
            concurrency: _,
            deadline: _,
        } = manifest;
        Self {
            trigger,
            params,
            template,
            audience: audience.as_ref(),
            private_content_providers,
            max_targets: *max_targets,
            sinks,
            status,
            board_read,
            board,
            claims,
            facts: facts.as_ref(),
            fs: fs.as_ref(),
            git: git.as_ref(),
            net: net.as_ref(),
            secrets: secrets.as_deref().unwrap_or_default(),
        }
    }
}

#[derive(Default)]
struct GrowthSet(BTreeSet<Growth>);

impl GrowthSet {
    fn add(&mut self, kind: &str, item: impl Into<String>) {
        self.0.insert(Growth {
            kind: kind.into(),
            item: item.into(),
        });
    }

    fn ops(&mut self, prev: &GrantVersion<'_>, next: &GrantVersion<'_>) {
        let prev_ops = op_grants(&prev.manifest.ops);
        let next_ops = op_grants(&next.manifest.ops);
        let prev_has_model = prev_ops.keys().any(|key| model_tool(prev, key));
        let next_has_model = next_ops.keys().any(|key| model_tool(next, key));
        for (key, delegates) in next_ops {
            let item = || format!("{}.{}", key.0, key.1);
            let prior = prev_ops.get(&key);
            if prior.is_none() {
                self.add("op_added", item());
            } else {
                let old_kind = observed_kind(prev, &key);
                let new_kind = observed_kind(next, &key);
                // Older persona approvals without any observations cannot prove
                // that a retained mutation was already approved as a mutation.
                if (old_kind == Some(OpKind::Query) && new_kind != Some(OpKind::Query))
                    || (prev.kinds.is_none() && new_kind == Some(OpKind::Mutate))
                {
                    self.add("op_mutate", item());
                }
                if model_tool(next, &key) && !model_tool(prev, &key) {
                    self.add("op_model_spend", item());
                }
            }
            if delegates && prior != Some(&true) {
                self.add("delegate_added", item());
            }
        }
        if next_has_model {
            self.spend(
                prev.manifest.model_cost_usd.as_ref(),
                next.manifest.model_cost_usd.as_ref(),
                prev_has_model,
            );
        }
    }

    fn spend(
        &mut self,
        prev: Option<&ModelCostCap>,
        next: Option<&ModelCostCap>,
        prev_model: bool,
    ) {
        if !prev_model {
            if next.is_some_and(positive_cap) {
                self.add("op_model_spend", "model_cost_usd");
            }
            return;
        }
        let Some(ModelCostCap {
            per_run,
            usd,
            window,
        }) = prev
        else {
            return;
        };
        let Some(ModelCostCap {
            per_run: new_per_run,
            usd: new_usd,
            window: new_window,
        }) = next
        else {
            self.add("spend_cap_higher", "removed");
            return;
        };
        if new_per_run > per_run {
            self.add("spend_cap_higher", "per_run");
        }
        if new_usd > usd {
            self.add("spend_cap_higher", "usd");
        }
        if let (Some(old), Some(new)) = (duration_ms(window), duration_ms(new_window))
            && new < old
        {
            self.add("spend_cap_higher", "window");
        }
    }

    fn sinks(&mut self, prev: &[SinkGrant], next: &[SinkGrant]) {
        let prev = Sinks::from(prev);
        let next = Sinks::from(next);
        for (agent, (cap, breaks_through)) in next.digest {
            let old = prev.digest.get(agent);
            match old {
                None => self.add("sink_added", "digest"),
                Some((old_cap, _)) if cap > *old_cap => self.add(
                    "digest_louder",
                    match cap {
                        DigestAction::Silent => "silent",
                        DigestAction::Piggyback => "piggyback",
                        DigestAction::Wake => "wake",
                    },
                ),
                Some(_) => {}
            }
            if breaks_through && !old.is_some_and(|(_, granted)| *granted) {
                self.add("break_through", agent);
            }
        }
        for (room, mentions) in next.rooms {
            let old = prev.rooms.get(room);
            if old.is_none() {
                self.add("sink_added", "room");
            }
            if any_added(old.copied().unwrap_or_default(), mentions) {
                self.add("room_mentions_added", room);
            }
        }
        if next.wait && !prev.wait {
            self.add("sink_added", "wait");
        }
        match (prev.notice, next.notice) {
            (None, Some(_)) => self.add("notice_sink_added", "notice"),
            (Some("info"), Some("attention")) => self.add("notice_louder", "attention"),
            _ => {}
        }
    }

    fn targets(&mut self, prev: &Grants<'_>, next: &Grants<'_>) {
        let prev_boards: BTreeSet<_> = prev.board.iter().map(board_target).collect();
        if next
            .board
            .iter()
            .map(board_target)
            .any(|id| !prev_boards.contains(id))
        {
            self.add("target_added", "board");
        }
        for (item, prev, next) in [
            ("status", prev.status, next.status),
            ("board_read", prev.board_read, next.board_read),
        ] {
            if any_added(prev, next) {
                self.add("target_added", item);
            }
        }
        if next.max_targets > prev.max_targets {
            self.add("max_targets_higher", next.max_targets.to_string());
        }
    }

    fn facts(&mut self, prev: Option<&FactsGrant>, next: Option<&FactsGrant>) {
        let Some(FactsGrant { targets, text }) = next else {
            return;
        };
        let (old_targets, old_text) = match prev {
            Some(FactsGrant { targets, text }) => (targets.as_slice(), *text),
            None => {
                self.add("facts_added", "facts");
                (&[][..], false)
            }
        };
        for target in targets
            .iter()
            .filter(|target| !old_targets.contains(target))
        {
            self.add("facts_target_added", target);
        }
        if *text && !old_text {
            self.add("facts_text", "text");
        }
    }

    fn secrets(&mut self, prev: &[Secret], next: &[Secret]) {
        let prev: BTreeMap<_, _> = prev.iter().map(secret_scope).collect();
        for (identity, methods) in next.iter().map(secret_scope) {
            let item = || format!("{}:{} {}", identity.0, identity.1, identity.2);
            match prev.get(&identity) {
                None => self.add("secret_added", item()),
                Some(old) if !methods.is_subset(old) => self.add("secret_changed", item()),
                Some(_) => {}
            }
        }
    }

    fn fetch(&mut self, prev: Option<&NetGrant>, next: Option<&NetGrant>) {
        let old: BTreeMap<_, _> = fetches(prev)
            .iter()
            .map(|FetchGrant { host, methods }| (host, method_set(methods.as_deref())))
            .collect();
        for FetchGrant { host, methods } in fetches(next) {
            if let Some(old) = old.get(host) {
                for method in method_set(methods.as_deref()).difference(old) {
                    self.add("web_method_added", format!("{host} {method}"));
                }
            } else {
                self.add("web_host_added", host);
            }
        }
    }

    fn roots(
        &mut self,
        prev_fs: Option<&FsGrant>,
        next_fs: Option<&FsGrant>,
        prev_git: Option<&GitGrant>,
        next_git: Option<&GitGrant>,
    ) {
        let (old_read, old_write) = fs_roots(prev_fs);
        let (new_read, new_write) = fs_roots(next_fs);
        self.root_set(old_read, new_read, &[]);
        self.root_set(old_write, new_write, old_read);
        self.root_set(git_roots(prev_git), git_roots(next_git), &[]);
    }

    fn root_set(&mut self, prev: &[String], next: &[String], read: &[String]) {
        for root in next {
            if root_covered(root, prev) {
                continue;
            }
            // Write authority is separate from read authority: reads cannot cover
            // a new write, but can change how we describe the newly writable path.
            let newly_writable = read.iter().any(|old| {
                root_contains(old, root) || (root_contains(root, old) && !root_covered(old, prev))
            });
            let wider = prev.iter().any(|old| root_contains(root, old))
                || (newly_writable && !root_covered(root, read));
            if newly_writable {
                self.add("root_write", root);
            }
            if wider {
                self.add("root_wider", root);
            }
            if !newly_writable && !wider {
                self.add("root_added", root);
            }
        }
    }

    fn reach(&mut self, prev: &Grants<'_>, next: &Grants<'_>) {
        if let Some((rank, kind, id)) = next.audience.map(audience)
            && prev
                .audience
                .map(audience)
                .is_none_or(|(old_rank, _, old_id)| {
                    rank > old_rank || (rank == old_rank && id != old_id)
                })
        {
            self.add("audience_wider", kind);
        }
        for provider in next.private_content_providers {
            if !prev.private_content_providers.contains(provider) {
                self.add("private_provider_added", provider);
            }
        }
        let old_claims: BTreeSet<_> = prev.claims.iter().map(claim_identity).collect();
        for claim in next.claims {
            if !old_claims.contains(&claim_identity(claim)) {
                self.add(
                    "claims_added",
                    serde_json::to_string(claim).expect("claim serializes"),
                );
            }
        }
    }

    fn triggers_and_template(&mut self, prev: &Grants<'_>, next: &Grants<'_>) {
        let old_modules = trigger_modules(prev.trigger);
        for module in trigger_modules(next.trigger).difference(&old_modules) {
            self.add("event_trigger_added", *module);
        }
        if prev.params != next.params {
            self.add("template_changed", "params");
        }
        if prev.template != next.template {
            self.add("template_changed", "template");
        }
    }
}

fn any_added(prev: &[String], next: &[String]) -> bool {
    next.iter().any(|entry| !prev.contains(entry))
}

type SecretIdentity<'a> = (&'static str, &'a str, String);

fn secret_scope(secret: &Secret) -> (SecretIdentity<'_>, BTreeSet<&str>) {
    let SecretGrant {
        selector: (field, value),
        target,
        methods,
    } = secret.grant();
    // Include all target fields in the identity and keep the serialized target
    // in the item shown on a review card.
    let target = match target {
        Target::Api(
            api @ ApiTarget {
                scheme: _,
                host: _,
                port: _,
                path: _,
            },
        ) => serde_json::to_string(api),
        Target::Login(login @ LoginTarget { origin: _ }) => serde_json::to_string(login),
    }
    .expect("secret target serializes");
    ((field, value, target), method_set(methods))
}

fn method_set(methods: Option<&[String]>) -> BTreeSet<&str> {
    match methods {
        Some(methods) => methods.iter().map(String::as_str).collect(),
        None => basal_host::builtins::net::DEFAULT_METHODS
            .iter()
            .copied()
            .collect(),
    }
}

fn fetches(grant: Option<&NetGrant>) -> &[FetchGrant] {
    match grant {
        Some(NetGrant { fetch }) => fetch,
        None => &[],
    }
}

fn fs_roots(grant: Option<&FsGrant>) -> (&[String], &[String]) {
    match grant {
        Some(FsGrant { read, write }) => (read, write),
        None => (&[], &[]),
    }
}

fn git_roots(grant: Option<&GitGrant>) -> &[String] {
    match grant {
        Some(GitGrant { read }) => read,
        None => &[],
    }
}

fn root_covered(path: &str, roots: &[String]) -> bool {
    roots.iter().any(|root| root_contains(root, path))
}

fn root_contains(root: &str, path: &str) -> bool {
    // Compare validated path components without resolving symlinks or binding
    // `~` to this computer. Template placeholders only cover themselves.
    root == path
        || (!crate::templates::is_placeholder(root)
            && !crate::templates::is_placeholder(path)
            && Path::new(path).starts_with(root))
}

#[derive(Default)]
struct Sinks<'a> {
    digest: BTreeMap<&'a str, (DigestAction, bool)>,
    rooms: BTreeMap<&'a str, &'a [String]>,
    wait: bool,
    notice: Option<&'a str>,
}

impl<'a> From<&'a [SinkGrant]> for Sinks<'a> {
    fn from(sinks: &'a [SinkGrant]) -> Self {
        let mut grants = Self::default();
        for sink in sinks {
            match sink {
                SinkGrant::Digest(DigestGrant {
                    agent,
                    digest_max,
                    status_group: _,
                    break_through,
                }) => {
                    grants.digest.insert(agent, (*digest_max, *break_through));
                }
                SinkGrant::Room(RoomGrant {
                    kind: RoomTag::Room,
                    room_id,
                    mentions,
                }) => {
                    grants.rooms.insert(room_id, mentions);
                }
                SinkGrant::Wait(WaitGrant::Wait {}) => grants.wait = true,
                SinkGrant::Notice(NoticeGrant {
                    kind: NoticeTag::Notice,
                    severity_max,
                }) => {
                    grants.notice = Some(severity_max);
                }
            }
        }
        grants
    }
}

fn board_target(BoardGrant { agent, title: _ }: &BoardGrant) -> &str {
    agent
}

fn audience(audience: &Audience) -> (u8, &'static str, Option<&str>) {
    match audience {
        Audience::Agent { id } => (0, "agent", Some(id)),
        Audience::Workspace { id } => (1, "workspace", Some(id)),
        Audience::Global {} => (2, "global", None),
    }
}

fn claim_identity(Claim { agent, source_kind }: &Claim) -> (&str, &str) {
    (agent, source_kind)
}

fn trigger_modules(
    Trigger {
        events,
        schedule: _,
        on_create: _,
    }: &Trigger,
) -> BTreeSet<&str> {
    // The trigger grant is access to the publisher module; the remaining
    // event fields choose which of that module's events start a run.
    events
        .iter()
        .flatten()
        .map(
            |EventRef {
                 module,
                 name: _,
                 version: _,
                 header_match: _,
                 max_age: _,
             }| module.as_str(),
        )
        .collect()
}

fn op_grants(ops: &[OpRef]) -> BTreeMap<(String, String), bool> {
    ops.iter()
        .map(
            |OpRef {
                 module,
                 op,
                 for_target,
             }| {
                let delegates = match for_target {
                    None => false,
                    Some(TargetAuthority::Delegate) => true,
                };
                ((module.clone(), op.clone()), delegates)
            },
        )
        .collect()
}

fn observed_kind(version: &GrantVersion<'_>, key: &(String, String)) -> Option<OpKind> {
    match version.kinds.and_then(|kinds| kinds.get(key)) {
        Some(OpObservation::Resolved {
            kind,
            model_tool: _,
        }) => Some(*kind),
        Some(OpObservation::Unresolved) | None => None,
    }
}

fn model_tool(version: &GrantVersion<'_>, key: &(String, String)) -> bool {
    match version.policies.get(key) {
        Some(ToolPolicy::Classify) => true,
        Some(ToolPolicy::Ordinary | ToolPolicy::LegacyOrdinary) | None => false,
    }
}

fn positive_cap(
    ModelCostCap {
        per_run,
        usd,
        window: _,
    }: &ModelCostCap,
) -> bool {
    *per_run > 0.0 && *usd > 0.0
}

#[cfg(test)]
#[path = "grant_growth_tests.rs"]
mod tests;
