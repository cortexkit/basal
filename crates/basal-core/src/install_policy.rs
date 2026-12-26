//! Local install policy and stored approval provenance.

use basal_host::install_settings::{
    DaemonInstallSettings, InstallMode, InstallSettings, WorkspaceAuthority, WorkspaceCheck,
};
use rusqlite::{Connection, OptionalExtension};
use serde_json::{Value, json};
use std::collections::BTreeMap;

use crate::manifest::{Audience, Manifest, TargetAuthority};
use crate::persona::Persona;
use crate::{Result, install};

/// Operator choices carried over from prefrontal with its version approvals.
pub const IMPORTED_INSTALL_SETTINGS_KEY: &str = "flow_install_policy";

pub struct PolicyIntake {
    installer: String,
    daemon: Option<InstallSettings>,
    workspace: Option<(String, WorkspaceCheck)>,
}

/// A persona declaration and the approval setting captured for this request.
#[derive(Clone, Copy)]
pub struct PersonaIntake<'a> {
    pub persona: &'a Persona,
    pub mode: InstallMode,
}

impl<'a> PersonaIntake<'a> {
    pub fn read(persona: &'a Persona, settings: &DaemonInstallSettings) -> Self {
        Self {
            persona,
            mode: settings.persona_mode(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Rule {
    SelfInstall,
    Workspace,
}

impl Rule {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::SelfInstall => "self",
            Self::Workspace => "workspace",
        }
    }
}

#[derive(Default)]
pub(crate) struct PolicyDecision {
    pub(crate) rule: Option<Rule>,
    pub(crate) facts: Vec<Value>,
}

impl PolicyDecision {
    /// The automation can do more than report to the Fonso that installs it, so
    /// the settings can't waive its card. `reason` is for the person.
    fn reaches_further(&mut self, reason: &str) {
        self.facts
            .push(json!({"label":"Why you're asked", "value":reason}));
    }

    fn fail(&mut self, guard: &str, reason: &str) {
        self.facts
            .push(json!({"label":format!("Failed guard: {guard}"), "value":reason}));
    }
}

impl PolicyIntake {
    /// Capture the daemon view and any network evidence before SQLite takes
    /// its writer. The transaction reads the stored fallback settings itself.
    pub fn read(
        manifest: &Manifest,
        installer: &str,
        daemon: Option<InstallSettings>,
        authority: &dyn WorkspaceAuthority,
    ) -> Self {
        let workspace = match (&manifest.audience, &daemon) {
            (Some(Audience::Workspace { id }), Some(settings))
                if settings.workspace != Some(InstallMode::Ask)
                    && !manifest.secrets.as_ref().is_some_and(|s| !s.is_empty()) =>
            {
                Some((id.clone(), authority.verify(installer, id)))
            }
            _ => None,
        };
        Self {
            installer: installer.into(),
            daemon,
            workspace,
        }
    }

    /// Whether the workspace of the installer could not be read, so that a
    /// decision now would ask the person although the settings may allow it.
    pub fn workspace_unread(&self) -> bool {
        matches!(&self.workspace, Some((_, WorkspaceCheck::Unavailable(_))))
    }

    pub(crate) fn decide(
        &self,
        conn: &Connection,
        manifest: &Manifest,
        author: &str,
        changes_elsewhere: bool,
    ) -> Result<PolicyDecision> {
        let mut decision = PolicyDecision::default();
        if self.installer != author || manifest.secrets.as_ref().is_some_and(|s| !s.is_empty()) {
            return Ok(decision);
        }
        let Some(daemon) = &self.daemon else {
            return Ok(decision);
        };
        let imported: Option<String> = conn
            .query_row(
                "SELECT value FROM meta WHERE key=?1",
                [IMPORTED_INSTALL_SETTINGS_KEY],
                |r| r.get(0),
            )
            .optional()?;
        let imported: InstallSettings =
            match imported.as_deref().map(serde_json::from_str).transpose() {
                Ok(settings) => settings.unwrap_or_default(),
                Err(_) => {
                    decision.fail("settings", "imported install settings unreadable");
                    return Ok(decision);
                }
            };
        let self_install = daemon
            .self_install
            .or(imported.self_install)
            .unwrap_or(InstallMode::Allow);
        let workspace = daemon
            .workspace
            .or(imported.workspace)
            .unwrap_or(InstallMode::Ask);
        let hosts = daemon
            .net_hosts
            .as_deref()
            .or(imported.net_hosts.as_deref())
            .unwrap_or_default();
        if manifest
            .net
            .as_ref()
            .is_some_and(|net| net.fetch.iter().any(|grant| !hosts.contains(&grant.host)))
        {
            decision.fail(
                "net_hosts",
                "every net.fetch[].host must exactly match flow_install.net_hosts",
            );
        }
        let fs = manifest.fs.as_ref();
        if fs.is_some_and(|fs| !fs.write.is_empty()) {
            decision.reaches_further("It can write files on this computer.");
        } else if fs.is_some_and(|fs| !fs.read.is_empty())
            || manifest
                .git
                .as_ref()
                .is_some_and(|git| !git.read.is_empty())
        {
            decision.reaches_further("It can read files on this computer.");
        }
        if manifest.model_cost_usd.is_some() {
            decision.reaches_further("It can spend money on AI models.");
        }
        if changes_elsewhere {
            decision.reaches_further("It can change something through another part of CortexKit.");
        }
        if matches!(
            manifest.audience,
            Some(Audience::Workspace { .. } | Audience::Global {})
        ) && manifest
            .ops
            .iter()
            .any(|op| op.for_target == Some(TargetAuthority::Delegate))
        {
            decision.fail(
                "delegation",
                "workspace/global for_target: delegate can act as other agents",
            );
        }
        let rule = match &manifest.audience {
            Some(Audience::Agent { id })
                if id == &self.installer && self_install == InstallMode::Allow =>
            {
                Some(Rule::SelfInstall)
            }
            Some(Audience::Workspace { id }) if workspace == InstallMode::Allow => {
                match &self.workspace {
                    Some((verified_id, WorkspaceCheck::Verified { project }))
                        if verified_id == id && !project.is_empty() =>
                    {
                        Some(Rule::Workspace)
                    }
                    Some((
                        checked_id,
                        WorkspaceCheck::Refused(reason) | WorkspaceCheck::Unavailable(reason),
                    )) if checked_id == id => {
                        decision.fail("workspace_membership", reason);
                        None
                    }
                    _ => {
                        decision.fail(
                            "workspace_membership",
                            "installing head's workspace membership was not resolved",
                        );
                        None
                    }
                }
            }
            _ => None,
        };
        // Settings waive the card for flows the operator has not judged. One
        // that the operator removed comes back only with their own approval.
        if decision.facts.is_empty()
            && !install::fixed_recipients(manifest)
            && !install::uninstalled(conn, &manifest.id)?
        {
            decision.rule = rule;
        }
        Ok(decision)
    }
}

/// An approved version's stored approval as replies show it.
pub fn approval_view(kind: Option<String>, rule: Option<String>) -> Value {
    match kind.as_deref() {
        Some("policy") => json!({"kind":"policy", "rule":rule}),
        Some("card") => json!({"kind":"card"}),
        Some("import") => json!({"kind":"import"}),
        _ => json!({"kind":"unknown"}),
    }
}

/// The check errors of each flow in a JSON array of flow ids. A flow without
/// any is left out.
pub fn check_errors_of(conn: &Connection, flows: &str) -> Result<BTreeMap<String, Vec<Value>>> {
    let mut errors = BTreeMap::<_, Vec<_>>::new();
    let mut statement = conn.prepare(
        "SELECT flow_id,version,install_check_error FROM installs
         WHERE flow_id IN (SELECT value FROM json_each(?1)) AND install_check_error IS NOT NULL
         ORDER BY flow_id,version",
    )?;
    let mut rows = statement.query([flows])?;
    while let Some(r) = rows.next()? {
        errors
            .entry(r.get(0)?)
            .or_default()
            .push(json!({"version":r.get::<_, u32>(1)?, "error":r.get::<_, String>(2)?}));
    }
    Ok(errors)
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Away;
    impl WorkspaceAuthority for Away {
        fn verify(&self, _: &str, _: &str) -> WorkspaceCheck {
            WorkspaceCheck::Unavailable("Agents and Projects gave no answer".into())
        }
    }

    #[test]
    fn an_unread_workspace_is_told_apart_only_where_the_settings_could_allow_it() {
        let manifest = Manifest::parse_ordinary(
            r#"{"id":"shared-watch","version":1,"purpose":"Watch over the queue",
                "explanation":"Reports to the Fonsos of a workspace.",
                "trigger":{"schedule":{"interval":"1h"}},
                "audience":{"kind":"workspace","id":"ws_1"},
                "sinks":[{"agent":"$audience","digest_max":"piggyback"}]}"#,
        )
        .unwrap();
        for (mode, unread) in [(InstallMode::Allow, true), (InstallMode::Ask, false)] {
            let settings = InstallSettings {
                workspace: Some(mode),
                ..InstallSettings::default()
            };
            let policy = PolicyIntake::read(&manifest, "agent_a", Some(settings), &Away);
            assert_eq!(policy.workspace_unread(), unread);
        }
        let policy = PolicyIntake::read(&manifest, "agent_a", None, &Away);
        assert!(!policy.workspace_unread());
    }
}
