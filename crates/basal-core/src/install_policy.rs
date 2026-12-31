//! Local install policy and stored approval provenance.

use basal_host::install_settings::{
    DaemonInstallSettings, InstallMode, InstallSettings, WORKSPACE_DEFAULT, WorkspaceAuthority,
    WorkspaceCheck,
};
use rusqlite::{Connection, OptionalExtension};
use serde_json::{Value, json};
use std::collections::BTreeMap;

use crate::manifest::{Audience, Manifest, TargetAuthority};
use crate::persona::Persona;
use crate::{Result, install};

/// Operator choices carried over from prefrontal with its version approvals.
pub const IMPORTED_INSTALL_SETTINGS_KEY: &str = "flow_install_policy";

const SETTINGS_UNREAD: &str = "Automations couldn't read your approval settings.";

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
    /// What the card tells the person about why the settings didn't waive it.
    pub(crate) facts: Vec<Value>,
    /// Something in the automation or the settings requires the card. Some of
    /// that has no line in `facts`, so an empty list doesn't mean approval.
    needs_card: bool,
}

impl PolicyDecision {
    /// The automation can do more than report to the Fonso that installs it, so
    /// the settings can't waive its card. `reason` is for the person.
    fn reaches_further(&mut self, reason: &str) {
        self.check_failed(true, reason);
    }

    /// A check on the way to waiving the card failed. The person gets the
    /// reason only if their choice for this kind of automation would otherwise
    /// waive the card (`waivable`); if not, the check isn't why they're asked.
    fn check_failed(&mut self, waivable: bool, reason: &str) {
        self.needs_card = true;
        if waivable {
            self.facts
                .push(json!({"label":"Why you're asked", "value":reason}));
        }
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

    pub(crate) fn verified_project(&self) -> Option<&str> {
        match &self.workspace {
            Some((_, WorkspaceCheck::Verified { project })) => Some(project),
            _ => None,
        }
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
        // Settings waive the card for flows the operator has not judged. One
        // that the operator removed comes back only with their own approval.
        let always_asks =
            install::fixed_recipients(manifest) || install::uninstalled(conn, &manifest.id)?;
        // Whether these choices for the two kinds of automation that a setting
        // covers would let this one start without a card.
        let waivable = |self_install: InstallMode, workspace: InstallMode| {
            !always_asks
                && match &manifest.audience {
                    Some(Audience::Agent { id }) => {
                        (id == &self.installer || id == "$self")
                            && self_install == InstallMode::Allow
                    }
                    Some(Audience::Workspace { .. }) => workspace == InstallMode::Allow,
                    _ => false,
                }
        };
        let Some(daemon) = &self.daemon else {
            decision.check_failed(
                waivable(InstallMode::Allow, InstallMode::Allow),
                SETTINGS_UNREAD,
            );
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
                    // A choice made in the current settings overrides the
                    // imported one, so only a missing choice is unknown here.
                    decision.check_failed(
                        waivable(
                            daemon.self_install.unwrap_or(InstallMode::Allow),
                            daemon.workspace.unwrap_or(InstallMode::Allow),
                        ),
                        SETTINGS_UNREAD,
                    );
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
            .unwrap_or(WORKSPACE_DEFAULT);
        let hosts = daemon
            .net_hosts
            .as_deref()
            .or(imported.net_hosts.as_deref())
            .unwrap_or_default();
        let waivable = waivable(self_install, workspace);
        let mut unlisted = manifest
            .net
            .iter()
            .flat_map(|net| &net.fetch)
            .filter(|grant| !hosts.contains(&grant.host))
            .map(|grant| grant.host.as_str())
            .peekable();
        if unlisted.peek().is_some() {
            // Only a valid DNS name is shown: it can't carry control characters,
            // and a parameter's placeholder isn't a website. The card's
            // permissions list every host.
            match unlisted.find(|h| basal_host::builtins::net::host_problem(h).is_none()) {
                Some(host) => decision.check_failed(
                    waivable,
                    &format!("It reaches {host}, which isn't on your list of allowed websites."),
                ),
                None => decision.needs_card = true,
            }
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
            decision.check_failed(waivable, "It can act for other Fonsos.");
        }
        let rule = match &manifest.audience {
            Some(Audience::Agent { id })
                if (id == &self.installer || id == "$self")
                    && self_install == InstallMode::Allow =>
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
                    _ => {
                        decision.check_failed(
                            waivable,
                            "Automations couldn't confirm that this Fonso belongs to the workspace.",
                        );
                        None
                    }
                }
            }
            _ => None,
        };
        if !decision.needs_card && !always_asks {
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
    fn own_flow_self_audience_uses_the_same_approval_policy_as_the_full_id() {
        let fixture = crate::runtime_authorization_regressions::TestRuntime::new();
        let raw = |agent| {
            json!({"id":"own-watch","version":1,"purpose":"Watch the queue.",
                "explanation":"Reports only to the Fonso who installed it.",
                "trigger":{"schedule":{"interval":"1h"}},
                "audience":{"kind":"agent","id":agent},
                "sinks":[{"agent":"$audience","digest_max":"wake"}]})
            .to_string()
        };
        for id in ["agent_a", "$self", "agent_b"] {
            let manifest = Manifest::parse_ordinary(&raw(id)).unwrap();
            let policy = PolicyIntake::read(
                &manifest,
                "agent_a",
                Some(InstallSettings::default()),
                &Away,
            );
            let choice = fixture
                .rt
                .store()
                .read(|conn| policy.decide(conn, &manifest, "agent_a", false))
                .unwrap();
            assert_eq!(choice.rule, (id != "agent_b").then_some(Rule::SelfInstall));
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
