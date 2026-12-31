//! Serial Catalog refresh while restored copies are held. Neither the ordinary
//! activation loop nor copy reconciliation belongs on this path.

use super::*;
use basal_core::catalog_consumer::held::{
    EvidenceWrite, GenerationEvidence, HeldAckAction, HeldCommit, HeldProgress, HeldWriteRefusal,
    flow_incarnation,
};
use basal_core::restore_at_rest::{self, FinishDecision, FinishOutcome};
use std::collections::BTreeMap;
use std::sync::MutexGuard;
use std::sync::atomic::{AtomicBool, Ordering};

#[derive(Default)]
pub(crate) struct Handoff {
    turn: Mutex<Turn>,
    closed: AtomicBool,
    #[cfg(test)]
    pub(super) on_contended_reply: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    #[cfg(test)]
    pub(super) before_evidence: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

#[derive(Default)]
struct Turn {
    // The serial reader retains the reply in Refresh::unsaved, even while the
    // turn is free during backoff.
    evidence_unsaved: bool,
}

impl Handoff {
    /// Once the release commits, health can report it without waiting for SQLite.
    pub(crate) fn release_recorded(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    fn reply_turn(&self) -> MutexGuard<'_, Turn> {
        #[cfg(test)]
        if let Some(hook) = lock(&self.on_contended_reply).take() {
            assert!(matches!(
                self.turn.try_lock(),
                Err(std::sync::TryLockError::WouldBlock)
            ));
            hook();
        }
        lock(&self.turn)
    }

    pub(super) fn finish(
        &self,
        store: &basal_core::Store,
        run: &str,
        decision: FinishDecision<'_>,
    ) -> basal_core::Result<FinishOutcome> {
        let busy = || {
            basal_core::CoreError::Unavailable("Catalog restore refresh has not finished".into())
        };
        let Ok(turn) = self.turn.try_lock() else {
            return Err(busy());
        };
        if turn.evidence_unsaved {
            return Err(busy());
        }
        let outcome = restore_at_rest::finish(store, run, decision)?;
        if matches!(
            outcome,
            FinishOutcome::Recorded { .. } | FinishOutcome::Repeat { .. }
        ) {
            self.closed.store(true, Ordering::Release);
        }
        Ok(outcome)
    }
}

struct Read {
    position: HeldProgress,
    reply: Result<Value, WireError>,
}

#[derive(Default)]
pub(super) struct Refresh {
    // Keep the entire read on a local write failure: a later read might no
    // longer report a denial that has not made it into the marker yet.
    unsaved: Option<Read>,
}

impl Refresh {
    pub(super) fn read_and_apply(
        &mut self,
        rt: &Runtime,
        transport: &dyn Transport,
        findings: &Mutex<Findings>,
        wake: &Wake,
        handoff: &Handoff,
    ) -> Result<(), Retry> {
        let store = rt.store();
        loop {
            let status_revision = wake.begin_refresh();
            let retrying = self.unsaved.is_some();
            let (
                mut turn,
                Read {
                    mut position,
                    reply,
                },
            ) = if let Some(read) = self.unsaved.take() {
                (lock(&handoff.turn), read)
            } else {
                let Some(position) = store
                    .held_catalog_progress()
                    .map_err(|error| Retry::new(None, error))?
                else {
                    return Ok(());
                };
                let reply = wire::install_generation(transport);
                // A slow lookup cannot hold up release. Once a reply arrives,
                // keep the turn through evidence, installation and ack.
                let turn = handoff.reply_turn();
                if handoff.release_recorded() {
                    return Ok(());
                }
                store.mark_held_catalog_evidence_unsaved();
                (turn, Read { position, reply })
            };
            #[cfg(test)]
            if let Some(hook) = lock(&handoff.before_evidence).take() {
                hook();
            }
            let evidence = reply.as_ref().map_or_else(
                |_| GenerationEvidence::default(),
                GenerationEvidence::decode,
            );
            let evidence = if retrying {
                evidence.denials_only()
            } else {
                evidence
            };
            match store.record_held_catalog_evidence(&position, &evidence, wake.omissions_held()) {
                Ok(EvidenceWrite::Saved { omissions_held }) => {
                    turn.evidence_unsaved = false;
                    if retrying {
                        // A wake can be consumed during backoff. Get current
                        // evidence before preparing or acknowledging any target.
                        continue;
                    }
                    wake.hold_held_omissions(omissions_held)
                }
                Ok(EvidenceWrite::Refused(refusal)) => {
                    turn.evidence_unsaved = false;
                    match refusal {
                        HeldWriteRefusal::Superseded => continue,
                        HeldWriteRefusal::Unavailable => return Ok(()),
                    }
                }
                Err(error) => {
                    self.unsaved = Some(Read { position, reply });
                    turn.evidence_unsaved = true;
                    return Err(Retry::new(None, error));
                }
            }

            let raw = reply
                .as_ref()
                .map_err(|error| Retry::new(None, error.clone()))?;
            let Some(journal) = raw["generation"].as_i64() else {
                return Err(Retry::new(
                    None,
                    WireError::Unreadable("install generation has no journal position".into()),
                ));
            };
            match apply_target(rt, transport, findings, wake, &mut position, raw, &evidence) {
                Ok(Some(HeldWriteRefusal::Superseded)) => continue,
                Ok(Some(HeldWriteRefusal::Unavailable)) => return Ok(()),
                Ok(None) => {}
                Err(retry) => {
                    let Failure::Content(refusal) = retry.failure.as_ref() else {
                        return Err(retry);
                    };
                    lock(findings).bad_generation = Some((
                        Finding {
                            generation: journal,
                            at_ms: rt.config().clock.now_ms(),
                            kind: FindingKind::BadGeneration {
                                field: refusal.field.clone(),
                                package: None,
                            },
                        },
                        retry.generation_id,
                    ));
                    return Ok(());
                }
            }
            // Only a fresh read reaches this point, with the position returned
            // by its commit if it installed a new selection.
            match acknowledge(
                rt,
                transport,
                findings,
                status_revision,
                &position,
                &evidence,
            )? {
                Some(HeldWriteRefusal::Superseded) => continue,
                Some(HeldWriteRefusal::Unavailable) | None => return Ok(()),
            }
        }
    }
}

fn acknowledge(
    rt: &Runtime,
    transport: &dyn Transport,
    findings: &Mutex<Findings>,
    status_revision: u64,
    position: &HeldProgress,
    evidence: &GenerationEvidence<'_>,
) -> Result<Option<HeldWriteRefusal>, Retry> {
    let progress = position.progress();
    clear_settled_block(findings, progress.acked);
    let Some(id) = progress
        .committed_id
        .as_deref()
        .filter(|_| progress.committed > progress.acked)
    else {
        return Ok(None);
    };
    let blocked = lock(findings)
        .activation_blocked
        .as_ref()
        .is_some_and(|(finding, revision)| {
            *revision == status_revision
                && finding.generation == progress.committed
                && matches!(&finding.kind, FindingKind::ActivationBlocked { generation_id } if generation_id == id)
        });
    let store = rt.store();
    // Recheck the durable binding, progress and package identities outside
    // the writer. Nothing in the cached restore hold authorizes a send.
    match store
        .held_catalog_ack_action(position, evidence)
        .map_err(|error| Retry::new(Some(id), error))?
    {
        HeldAckAction::Refused(refusal) => return Ok(Some(refusal)),
        HeldAckAction::None => return Ok(None),
        HeldAckAction::Settle => {}
        HeldAckAction::Send if blocked => return Ok(None),
        HeldAckAction::Send => match wire::ack_install(transport, id) {
            Ok(()) => {}
            Err(error) if error.refusal_code() == Some("activation_blocked") => {
                lock(findings).activation_blocked = Some((
                    Finding {
                        generation: progress.committed,
                        at_ms: rt.config().clock.now_ms(),
                        kind: FindingKind::ActivationBlocked {
                            generation_id: id.to_owned(),
                        },
                    },
                    status_revision,
                ));
                return Ok(None);
            }
            // A refusal or a lost reply leaves the debt intact. The worker's
            // backoff leads to a fresh read, never a resend from this reply.
            Err(error) => return Err(Retry::new(Some(id), error)),
        },
    }
    match store
        .settle_held_catalog_ack(position)
        .map_err(|error| Retry::new(Some(id), error))?
    {
        Ok(_) => {
            clear_settled_block(findings, progress.committed);
            Ok(None)
        }
        Err(refusal) => Ok(Some(refusal)),
    }
}

fn apply_target(
    rt: &Runtime,
    transport: &dyn Transport,
    findings: &Mutex<Findings>,
    wake: &Wake,
    position: &mut HeldProgress,
    raw: &Value,
    evidence: &GenerationEvidence<'_>,
) -> Result<Option<HeldWriteRefusal>, Retry> {
    let (value, active) = match raw["ready"].as_array().map(Vec::as_slice) {
        Some([ready]) => (ready, false),
        Some([]) => {
            let active = &raw["active"];
            if !matches!(active["state"].as_str(), Some("active" | "degraded")) {
                return Ok(None);
            }
            (active, true)
        }
        _ => {
            return Err(Retry::new(
                None,
                content(
                    "",
                    "generation",
                    "expected at most one readable ready target",
                ),
            ));
        }
    };
    let id = value["generation_id"].as_str().filter(|id| !id.is_empty());
    let fail = |failure| Retry::new(id, failure);
    let target = Target::deserialize(value)
        .map_err(|_| fail(content("", "generation", "invalid install target")))?;
    if active
        && !target
            .consumers
            .as_ref()
            .is_some_and(|ids| ids.iter().any(|id| id == MODULE_ID))
    {
        return Ok(None);
    }
    // Validate the entire envelope and resolve every incarnation before the
    // first archive read. A missing kind cannot be treated as a non-flow.
    target
        .flow_ids()
        .map_err(|error| fail(content("", "closure", error.to_string())))?;
    let locks = decode_locks(&raw["locked"]).ok_or_else(|| {
        fail(WireError::Unreadable("install lock list is unreadable".into()).into())
    })?;
    let Some(packages) = packages_with_incarnations(&target, &locks).map_err(fail)? else {
        // A lock can change without a new generation id. Never cache this
        // refusal or skip the incarnation preflight on a later read.
        tracing::debug!(target: "catalog_consumer", code = "incarnation_conflict", "held catalog install target refused");
        return Ok(None);
    };

    let id = target.generation_id.as_str();
    if position.progress().committed_id.as_deref() == Some(id)
        || lock(findings)
            .bad_generation
            .as_ref()
            .is_some_and(|(_, refused_id)| refused_id.as_deref() == Some(id))
    {
        return Ok(None);
    }
    let mut roots = Vec::with_capacity(packages.len());
    for (package, incarnation) in packages {
        let (root, _) = package
            .fetch(
                |sha256| wire::read_blob(transport, sha256, MAX_ARCHIVE_BYTES).map(Arc::new),
                incarnation,
            )
            .map_err(fail)?;
        let Some(prepared) = rt
            .prepare_held_catalog_root(position, root)
            .map_err(|error| fail(core_failure(&package.name, error)))?
        else {
            return Ok(Some(HeldWriteRefusal::Superseded));
        };
        roots.push(prepared.with_generation_connect_ref(package.connect_ref));
    }
    let commit = if active {
        rt.commit_held_active_catalog_generation(
            position,
            id,
            &roots,
            evidence,
            wake.omissions_held(),
        )
    } else {
        rt.commit_held_catalog_generation(position, id, &roots, evidence)
    };
    match commit.map_err(|error| fail(core_failure("", error)))? {
        HeldCommit::Ignored => {}
        HeldCommit::Refused(refusal) => return Ok(Some(refusal)),
        HeldCommit::Applied {
            position: committed,
            observation_changed,
            omissions_held,
        } => {
            *position = committed;
            wake.hold_held_omissions(omissions_held);
            if observation_changed {
                lock(findings).observation_changed = Some(Finding {
                    generation: raw["generation"]
                        .as_i64()
                        .expect("journal already validated"),
                    at_ms: rt.config().clock.now_ms(),
                    kind: FindingKind::ObservationChanged,
                });
            }
        }
    }
    Ok(None)
}

type Locks<'a> = BTreeMap<&'a str, Vec<&'a str>>;

fn decode_locks(value: &Value) -> Option<Locks<'_>> {
    let mut locks = Locks::new();
    for entry in value.as_array()? {
        let name = entry["name"].as_str().filter(|name| !name.is_empty())?;
        let incarnations = locks.entry(name).or_default();
        if let Some(value) = entry.get("incarnation").filter(|value| !value.is_null()) {
            incarnations.push(value.as_str()?);
        }
    }
    Some(locks)
}

fn packages_with_incarnations(
    target: &Target,
    locks: &Locks<'_>,
) -> Result<Option<Vec<(Package, String)>>, Failure> {
    let mut packages = Vec::new();
    for entry in target
        .entries()?
        .iter()
        .filter(|entry| entry["kind"] == "flow")
    {
        let package = Package::decode(entry.clone())?;
        let from_lock = locks
            .get(package.name.as_str())
            .into_iter()
            .flatten()
            .copied();
        let Some(incarnation) = flow_incarnation(
            entry["root"].as_bool().expect("validated root flag"),
            package.incarnation.as_deref(),
            from_lock,
        )
        .map(str::to_owned) else {
            return Ok(None);
        };
        packages.push((package, incarnation));
    }
    Ok(Some(packages))
}
