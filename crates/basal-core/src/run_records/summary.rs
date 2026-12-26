//! What the driver asks about a run's calls on every pass and before every new
//! call: totals and small sets of positions, so that it need not walk the whole
//! call history each time. A summary is kept beside the state and never stored.
//! Appending a record updates it for the calls which that record names, and
//! recovery builds it from the recovered state with the same code.

use std::collections::{BTreeMap, BTreeSet};

use basal_proto::{CallKind, Settlement};

use super::{CallState, State};

#[cfg(test)]
thread_local! {
    /// Call records looked up through [`visited`] on this thread, so that a
    /// test can show that these lookups do not grow with the run's history.
    pub(crate) static CALLS_VISITED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// The lookups of single calls in the activation loop, in preparation and in a
/// release pass their call through here. Code that walks all calls, such as the
/// accounting of each new call, does not, so a count of these lookups says
/// nothing about it.
pub(crate) fn visited(call: &CallState) -> &CallState {
    #[cfg(test)]
    CALLS_VISITED.with(|visited| visited.set(visited.get() + 1));
    call
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Summary {
    journal_bytes: u64,
    last_clock_ms: Option<i64>,
    unresolved: BTreeSet<u64>,
    unsettled: BTreeSet<u64>,
    control_refusals: BTreeSet<u64>,
    /// Target agents of `OpFor` calls, each with the number of its calls.
    op_for_targets: BTreeMap<String, usize>,
}

impl Summary {
    pub fn of(state: &State) -> Self {
        let mut summary = Self::default();
        for (position, call) in &state.calls {
            summary.replace(*position, None, call);
        }
        summary
    }

    /// Takes over the calls that one record changed. `before` holds each of
    /// them as it was, or `None` for a call the record issued.
    pub(super) fn update(&mut self, before: &[(u64, Option<CallState>)], state: &State) {
        for (n, (position, call)) in before.iter().enumerate() {
            // A decision with an observed outcome names its call twice.
            if before[..n].iter().any(|(earlier, _)| earlier == position) {
                continue;
            }
            if let Some(after) = state.calls.get(position) {
                self.replace(*position, call.as_ref(), after);
            }
        }
    }

    fn replace(&mut self, position: u64, before: Option<&CallState>, after: &CallState) {
        self.journal_bytes = self.journal_bytes - before.map_or(0, bytes) + bytes(after);
        // A recorded clock sample never changes, so the latest only grows.
        self.last_clock_ms = self
            .last_clock_ms
            .max(after.sync.as_ref().and_then(|sync| sync.clock_ms));
        let keep = |positions: &mut BTreeSet<u64>, member: bool| {
            if member {
                positions.insert(position);
            } else {
                positions.remove(&position);
            }
        };
        keep(
            &mut self.unresolved,
            after.unknown.is_some() && after.arrival.is_none(),
        );
        keep(
            &mut self.unsettled,
            after.arrival.is_none() && after.sync.is_none() && after.accepted.is_none(),
        );
        keep(&mut self.control_refusals, control_refusal(after).is_some());
        // Reading the target means parsing the request, which most records
        // leave as it was.
        let (old, new) = (before.and_then(targeted_request), targeted_request(after));
        if old != new {
            if let Some(agent) = old.and_then(target_agent)
                && let Some(calls) = self.op_for_targets.get_mut(&agent)
            {
                *calls -= 1;
                if *calls == 0 {
                    self.op_for_targets.remove(&agent);
                }
            }
            if let Some(agent) = new.and_then(target_agent) {
                *self.op_for_targets.entry(agent).or_default() += 1;
            }
        }
    }

    /// Bytes of the recorded calls that a replay needs: arguments, frozen
    /// requests and outcome values.
    pub fn journal_bytes(&self) -> u64 {
        self.journal_bytes
    }

    /// The latest time the script has been told.
    pub fn last_clock_ms(&self) -> Option<i64> {
        self.last_clock_ms
    }

    /// Calls that may have been sent, whose outcome a person must decide.
    pub fn unresolved(&self) -> &BTreeSet<u64> {
        &self.unresolved
    }

    /// Calls with neither an outcome nor a provider's acceptance. Only these
    /// can need another preparation or another send.
    pub fn unsettled(&self) -> &BTreeSet<u64> {
        &self.unsettled
    }

    /// Target agents of the `OpFor` calls prepared so far.
    pub fn op_for_targets(&self) -> BTreeSet<String> {
        self.op_for_targets.keys().cloned().collect()
    }

    /// The error of the first call whose refusal ends the whole run.
    pub(super) fn control_failure(&self, state: &State) -> Option<(&'static str, String)> {
        let position = self.control_refusals.first()?;
        control_refusal(visited(state.calls.get(position)?))
    }
}

fn bytes(call: &CallState) -> u64 {
    (call.identity.args.len()
        + call.intent.as_ref().map_or(0, |i| i.frozen_request.len())
        + call.arrival.as_ref().map_or(0, |a| a.value.len())
        + call.sync.as_ref().map_or(0, |s| s.value.len())) as u64
}

fn targeted_request(call: &CallState) -> Option<&str> {
    matches!(call.identity.kind, CallKind::OpFor { .. })
        .then_some(call.intent.as_ref())
        .flatten()
        .map(|intent| intent.frozen_request.as_str())
}

fn target_agent(request: &str) -> Option<String> {
    let value: serde_json::Value = serde_json::from_str(request).ok()?;
    value["agent"].as_str().map(str::to_owned)
}

/// The error with which the whole run must end, if this call was refused
/// because its agent retired or its version was revoked.
pub(crate) fn control_refusal(call: &CallState) -> Option<(&'static str, String)> {
    if !call
        .arrival
        .as_ref()
        .is_some_and(|a| a.settlement == Settlement::Rejected)
    {
        return None;
    }
    let deferred = call.deferred.as_ref()?;
    if let Ok(refusal) =
        serde_json::from_str::<basal_host::flow_refusal::FlowRefusal>(&deferred.cause)
        && refusal.reason == basal_host::flow_refusal::RefusalReason::AgentRetired
    {
        return Some(("agent_retired", refusal.message().to_owned()));
    }
    if let Ok(value) = serde_json::from_str::<serde_json::Value>(&deferred.cause)
        && value["code"] == "version_revoked"
    {
        return Some((
            "version_revoked",
            value["message"]
                .as_str()
                .unwrap_or("version revoked")
                .into(),
        ));
    }
    None
}

/// The same facts read from the whole call history, one walk for each, without
/// the code above that keeps them up to date.
#[cfg(test)]
pub(super) fn recomputed(state: &State) -> Summary {
    let calls = || state.calls.values();
    let positions = |member: fn(&CallState) -> bool| {
        calls()
            .filter(|c| member(c))
            .map(|c| c.identity.position)
            .collect()
    };
    let mut op_for_targets = BTreeMap::<String, usize>::new();
    for call in calls().filter(|c| matches!(c.identity.kind, CallKind::OpFor { .. })) {
        if let Some(intent) = &call.intent
            && let Ok(value) =
                serde_json::from_str::<serde_json::Value>(intent.frozen_request.as_str())
            && let Some(agent) = value["agent"].as_str()
        {
            *op_for_targets.entry(agent.to_owned()).or_default() += 1;
        }
    }
    Summary {
        journal_bytes: calls().map(|c| c.identity.args.len() as u64).sum::<u64>()
            + calls()
                .filter_map(|c| c.intent.as_ref())
                .map(|i| i.frozen_request.len() as u64)
                .sum::<u64>()
            + calls()
                .filter_map(|c| c.arrival.as_ref())
                .map(|a| a.value.len() as u64)
                .sum::<u64>()
            + calls()
                .filter_map(|c| c.sync.as_ref())
                .map(|s| s.value.len() as u64)
                .sum::<u64>(),
        last_clock_ms: calls()
            .filter_map(|c| c.sync.as_ref().and_then(|s| s.clock_ms))
            .max(),
        unresolved: positions(|c| c.unknown.is_some() && c.arrival.is_none()),
        unsettled: positions(|c| c.arrival.is_none() && c.sync.is_none() && c.accepted.is_none()),
        control_refusals: positions(|c| control_refusal(c).is_some()),
        op_for_targets,
    }
}
