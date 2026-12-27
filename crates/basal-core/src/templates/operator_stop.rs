use rusqlite::{Transaction, params};
use serde_json::Value;
use std::borrow::Cow;

pub(crate) const REASON: &str = "recreated_after_operator_removal";
const CATALOG_PREFIX: &str = "cortexkit--flow-";

pub(super) enum Removal {
    None,
    Matched(String),
    Unreadable,
}

/// Finds an operator uninstall for the same target under a different set of
/// settings. An operator's `removed_by` comes from uninstall; a pause reason
/// is free text.
pub(super) fn matching_removal(
    tx: &Transaction<'_>,
    template: &str,
    agent: &str,
    values: &Value,
) -> crate::Result<Removal> {
    let Some(target) = Target::from_params(template, values) else {
        return Ok(Removal::None);
    };
    // Both names for this built-in target have their own bounded primary-key
    // range. Do not look up removals from other template families.
    let alternate = match template.strip_prefix(CATALOG_PREFIX) {
        Some(builtin) => Cow::Borrowed(builtin),
        None => Cow::Owned(format!("{CATALOG_PREFIX}{template}")),
    };
    let mut statement = tx.prepare_cached(
        "SELECT f.removed_by,t.params FROM flows f
         CROSS JOIN template_instances t ON t.flow_id=f.flow_id
         WHERE f.flow_id>=?1 AND f.flow_id<?2 AND f.package=?3 AND f.owner=?4
           AND (f.removed_by='operator' OR f.removed_by GLOB 'operator:*')",
    )?;
    let mut result = Removal::None;
    for name in [template, alternate.as_ref()] {
        // In the binary ordering, the byte after '_' is '`'.
        let mut rows =
            statement.query(params![format!("{name}_"), format!("{name}`"), name, agent])?;
        while let Some(row) = rows.next()? {
            let stored: String = row.get(1)?;
            let parsed = serde_json::from_str::<Value>(&stored).ok();
            let Some(previous) = parsed.as_ref().and_then(|v| Target::from_params(name, v)) else {
                // Remember unreadable removals, but let a definite match in
                // either range bring the copy back paused for the operator.
                result = Removal::Unreadable;
                continue;
            };
            if target.overlaps(&previous) {
                return Ok(Removal::Matched(row.get(0)?));
            }
        }
    }
    Ok(result)
}

#[derive(PartialEq, Eq)]
enum Target<'a> {
    File(&'a str),
    GitRepo(&'a str),
    GitHubItem {
        repo: &'a str,
        kind: &'a str,
        number: Option<i64>,
    },
    GitHubRepo(&'a str),
    Reminder {
        at: &'a str,
        note: &'a str,
    },
}

impl<'a> Target<'a> {
    fn from_params(template: &str, values: &'a Value) -> Option<Self> {
        let setting = |key| values.get(key).and_then(Value::as_str);
        let name = template.strip_prefix(CATALOG_PREFIX).unwrap_or(template);
        Some(match name {
            "watch-file" => Self::File(setting("path")?),
            "watch-git" => Self::GitRepo(setting("repo")?),
            "watch-github" => {
                let kind = setting("kind")?;
                Self::GitHubItem {
                    repo: setting("repo")?,
                    kind,
                    number: match kind {
                        "release" => None,
                        "issue" | "pr" => Some(values.get("number")?.as_i64()?),
                        _ => return None,
                    },
                }
            }
            "github-ci-watch" | "github-repo-events" | "review-findings" => {
                let repo = setting("repo")?;
                if !crate::manifest::valid_header_pattern(repo) {
                    return None;
                }
                Self::GitHubRepo(repo)
            }
            "remind-at" => Self::Reminder {
                at: setting("at")?,
                note: setting("note")?,
            },
            _ => return None,
        })
    }

    fn overlaps(&self, other: &Self) -> bool {
        match (self, other) {
            (
                Self::GitHubItem { repo, kind, number },
                Self::GitHubItem {
                    repo: other_repo,
                    kind: other_kind,
                    number: other_number,
                },
            ) => {
                kind == other_kind
                    && number == other_number
                    && repo.eq_ignore_ascii_case(other_repo)
            }
            (Self::GitHubRepo(a), Self::GitHubRepo(b)) => repo_patterns_overlap(a, b),
            _ => self == other,
        }
    }
}

/// Whether one nonempty repository header could pass both filters. Like the
/// event matcher, `*` consumes any bytes (including `/`), and only ASCII case
/// is folded. Both inputs are nonempty, so if both can match empty (all stars),
/// they can also match a nonempty header.
fn repo_patterns_overlap(a: &str, b: &str) -> bool {
    if !a.contains('*') && !b.contains('*') {
        return a.eq_ignore_ascii_case(b);
    }
    let (a, b) = (a.as_bytes(), b.as_bytes());
    let mut overlaps = vec![vec![false; b.len() + 1]; a.len() + 1];
    // At each pair of suffixes a star either stops or consumes the other
    // filter's next byte. Two stars can both consume bytes, but doing so
    // leaves the same pair of suffixes, so only their stops need checking.
    for i in (0..=a.len()).rev() {
        for j in (0..=b.len()).rev() {
            overlaps[i][j] = match (a.get(i), b.get(j)) {
                (None, None) => true,
                (Some(b'*'), Some(b'*')) => overlaps[i + 1][j] || overlaps[i][j + 1],
                (Some(b'*'), next) => overlaps[i + 1][j] || next.is_some() && overlaps[i][j + 1],
                (next, Some(b'*')) => overlaps[i][j + 1] || next.is_some() && overlaps[i + 1][j],
                (Some(a), Some(b)) => a.eq_ignore_ascii_case(b) && overlaps[i + 1][j + 1],
                _ => false,
            };
        }
    }
    overlaps[0][0]
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn operator_removal_uses_the_canonical_target_for_both_template_forms() {
        let cases = [
            (
                "watch-file",
                json!({"path":"/project/a","condition":"exists"}),
                json!({"path":"/project/a","condition":"contains"}),
                json!({"path":"/project/b"}),
            ),
            (
                "watch-git",
                json!({"repo":"/project/a","ref":"main"}),
                json!({"repo":"/project/a","ref":"release"}),
                json!({"repo":"/project/b"}),
            ),
            (
                "watch-github",
                json!({"repo":"Acme/A","kind":"issue","number":7,"state":"closed"}),
                json!({"repo":"acme/a","kind":"issue","number":7,"state":"any_change"}),
                json!({"repo":"acme/a","kind":"pr","number":7}),
            ),
            (
                "watch-github",
                json!({"repo":"Acme/A","kind":"release","number":1}),
                json!({"repo":"acme/a","kind":"release","number":2}),
                json!({"repo":"acme/b","kind":"release","number":1}),
            ),
            (
                "github-ci-watch",
                json!({"repo":"acme/*-api","branch":"main"}),
                json!({"repo":"ACME/app-*","branch":"feature"}),
                json!({"repo":"other/*-api"}),
            ),
            (
                "github-repo-events",
                json!({"repo":"Acme/A"}),
                json!({"repo":"acme/a"}),
                json!({"repo":"acme/b"}),
            ),
            (
                "review-findings",
                json!({"repo":"Acme/A"}),
                json!({"repo":"acme/a"}),
                json!({"repo":"acme/b"}),
            ),
            (
                "remind-at",
                json!({"at":"2026-06-02T09:00:00Z","note":"Check mail"}),
                json!({"at":"2026-06-02T09:00:00Z","note":"Check mail"}),
                json!({"at":"2026-06-02T09:00:00Z","note":"check mail"}),
            ),
        ];
        for (template, removed, same, other) in cases {
            for name in [template.to_owned(), format!("cortexkit--flow-{template}")] {
                let target = Target::from_params(&name, &removed).unwrap();
                assert!(
                    target.overlaps(&Target::from_params(&name, &same).unwrap()),
                    "{name}: {same}"
                );
                assert!(
                    !target.overlaps(&Target::from_params(&name, &other).unwrap()),
                    "{name}: {other}"
                );
            }
        }
        let other_number = json!({"repo":"acme/a","kind":"issue","number":8});
        let same_kind = json!({"repo":"acme/a","kind":"issue","number":7});
        assert!(
            !Target::from_params("watch-github", &same_kind)
                .unwrap()
                .overlaps(&Target::from_params("watch-github", &other_number).unwrap())
        );
        let earlier = json!({"at":"2026-06-02T09:00:00Z","note":"Check mail"});
        let later = json!({"at":"2026-06-02T09:00:01Z","note":"Check mail"});
        assert!(
            !Target::from_params("remind-at", &earlier)
                .unwrap()
                .overlaps(&Target::from_params("remind-at", &later).unwrap())
        );
        assert!(Target::from_params("custom-watch", &same_kind).is_none());
    }

    #[test]
    fn operator_removal_repo_filters_overlap_only_when_they_share_a_match() {
        for (a, b, expected) in [
            ("acme/*", "ACME/a", true),
            ("acme/*-api", "ACME/app-*", true),
            ("acme/*-api", "acme/*-web", false),
            ("acme/*x*", "acme/*y*", true),
            ("*/a", "acme/*", true),
            ("*", "**", true),
            ("acme/repo*", "acme/repo", true),
            ("acme/a?", "acme/ab", false),
            ("acme/Ä*", "acme/ä", false),
            ("acme/a", "acme/b", false),
        ] {
            assert_eq!(repo_patterns_overlap(a, b), expected, "{a} vs {b}");
            assert_eq!(repo_patterns_overlap(b, a), expected, "{b} vs {a}");
        }
    }
}
