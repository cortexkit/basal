//! What an update may do beyond the approved version, in the sentences that the
//! Catalog's review in the Alfonso app shows for the same comparison. Keep the
//! two alike: a person can meet both for one update.

use cortexkit_causes::{Phrase, Text, Value as PhraseValue};
use serde_json::Value;

use super::structure::clean;
use super::words;
use crate::grant_growth::TemplateChange;
use crate::manifest::Claim;

/// One line of the card for a [`Growth`](crate::grant_growth::Growth) entry. An
/// entry without a sentence of its own keeps its kind and item, so that nothing
/// new is ever left out of the card.
pub(super) fn sentence(kind: &str, item: &str, catalog: &[Value]) -> String {
    let words = described(kind, item, catalog)
        .or_else(|| plain(kind, item, catalog))
        .unwrap_or_else(|| format!("{}: {item}", kind.replace('_', " ")));
    clean(&words, false)
}

const MAX_TEMPLATE_WORDS: usize = 32;
const TEMPLATE_RULE_CHANGED: &str = "template_rule_changed";

pub(super) fn template_sentences(
    changes: &[TemplateChange],
    include_words: bool,
) -> Option<(String, Vec<Phrase>)> {
    changes.first()?;
    let overflow = changes.len() > MAX_TEMPLATE_WORDS;
    let phrase_limit = MAX_TEMPLATE_WORDS - usize::from(overflow);
    let mut phrases = Vec::new();
    let lines: Vec<_> = changes
        .iter()
        .enumerate()
        .map(|(index, change)| {
            let (line, phrase) = template_change(change, include_words && index < phrase_limit);
            if let Some(phrase) = phrase {
                phrases.push(checked_phrase(phrase).unwrap_or_else(rule_changed_phrase));
            }
            line
        })
        .collect();
    // The phrase list has its own limit, independent of the English text budget.
    if include_words && overflow {
        phrases.push(rule_changed_phrase());
    }
    Some((fit_template_sentences(&lines), phrases))
}

fn fit_template_sentences(lines: &[String]) -> String {
    let text = lines.join(" ");
    if text.chars().count() <= super::GROWTH_TEXT_MAX_CHARS {
        return text;
    }
    // Keep complete sentences when the entries sharing one kind and item do
    // not all fit in the review's text field.
    let tail = " Other template rules also changed.";
    let mut kept = String::new();
    for line in lines {
        let separator = if kept.is_empty() { "" } else { " " };
        if kept.chars().count() + separator.len() + line.chars().count() + tail.len()
            > super::GROWTH_TEXT_MAX_CHARS
        {
            break;
        }
        kept.push_str(separator);
        kept.push_str(line);
    }
    format!("{kept}{tail}").trim_start().to_owned()
}

fn checked_phrase(phrase: Phrase) -> Option<Phrase> {
    // Entorhinal passes these words on; without an explicit module the app
    // would look for the phrase in Entorhinal's list instead of Basal's.
    let phrase = phrase.with_module("basal");
    Text::Phrase(phrase.clone()).check().ok().map(|()| phrase)
}

fn rule_changed_phrase() -> Phrase {
    checked_phrase(Phrase::new(TEMPLATE_RULE_CHANGED)).expect("valid built-in template phrase")
}

fn template_change(change: &TemplateChange, include_words: bool) -> (String, Option<Phrase>) {
    let phrase = |code| include_words.then(|| Phrase::new(code));
    let count = |n: u32| PhraseValue::count(u64::from(n));
    match change {
        TemplateChange::CopiesPerAgent { before, after } => (
            format!("A Fonso can have up to {after} copies, before {before}."),
            phrase("template_copies_per_fonso").map(|phrase| {
                phrase
                    .with_value("after", count(*after))
                    .with_value("before", count(*before))
            }),
        ),
        TemplateChange::CopiesInAll {
            before,
            after: Some(after),
        } => (
            format!("Up to {after} copies can run in all, before {before}."),
            phrase("template_copies_in_all").map(|phrase| {
                phrase
                    .with_value("after", count(*after))
                    .with_value("before", count(*before))
            }),
        ),
        TemplateChange::CopiesInAll {
            before,
            after: None,
        } => (
            format!(
                "There is no longer a total limit on copies. Before, up to {before} could run in all."
            ),
            phrase("template_copies_no_total_limit")
                .map(|phrase| phrase.with_value("before", count(*before))),
        ),
        TemplateChange::DueDate(true) => (
            "Board items that wait for it now show its time as their due date.".into(),
            phrase("template_due_date_shown"),
        ),
        TemplateChange::DueDate(false) => (
            "Board items that wait for it no longer show its time as their due date.".into(),
            phrase("template_due_date_not_shown"),
        ),
        TemplateChange::NoLongerCopied => (
            "It no longer runs as copies that Fonsos start themselves.".into(),
            phrase("template_no_longer_copied"),
        ),
        TemplateChange::CopiesAllowed => (
            "Fonsos can now start copies of it themselves.".into(),
            phrase("template_copies_allowed"),
        ),
        TemplateChange::Setting(title) => {
            let title = clean(title, false);
            (
                format!("The setting \"{title}\" allows more than before."),
                phrase("template_setting_wider")
                    .map(|phrase| phrase.with_value("setting", PhraseValue::quote(title))),
            )
        }
        TemplateChange::Unclassified => (
            "A template rule changed and may allow more than before.".into(),
            phrase(TEMPLATE_RULE_CHANGED),
        ),
    }
}

/// A change to one operation, in its provider's own words.
fn described(kind: &str, item: &str, catalog: &[Value]) -> Option<String> {
    let text = super::growth_text(kind, item, catalog)?;
    // A text cut short ends in "…".
    let end = if text.ends_with(char::is_alphanumeric) {
        "."
    } else {
        ""
    };
    Some(match kind {
        "op_added" => format!("New: {text}{end}"),
        "op_mutate" => format!("Can now change data with this: {text}{end}"),
        "op_model_spend" => format!("Can spend money on model calls with this: {text}{end}"),
        "delegate_added" => format!("Can do this on behalf of another Fonso: {text}{end}"),
        _ => return None,
    })
}

fn operation(item: &str, catalog: &[Value]) -> String {
    match item.split_once('.') {
        Some((module, name)) if !item.starts_with('$') => format!(
            "{}: {}",
            words::module_name(catalog, module),
            name.replace('_', " ")
        ),
        _ => item.to_owned(),
    }
}

fn recipient(item: &str) -> &str {
    match item {
        "$self" => "the Fonso running this automation",
        "$audience" => "the Fonsos in its audience",
        _ => item,
    }
}

fn plain(kind: &str, item: &str, catalog: &[Value]) -> Option<String> {
    Some(match (kind, item) {
        ("op_added", _) => format!("Can use a new operation of {}", operation(item, catalog)),
        ("op_mutate", _) => format!("Can now change data with {}", operation(item, catalog)),
        ("op_model_spend", "model_cost_usd") => "Can spend money on model calls.".into(),
        ("op_model_spend", _) => format!(
            "Can spend money on model calls with {}",
            operation(item, catalog)
        ),
        ("delegate_added", _) => format!(
            "Can use {} on behalf of another Fonso.",
            operation(item, catalog)
        ),
        ("target_added", "board") => "Can act on additional boards.".into(),
        ("target_added", "board_read") => "Can read additional boards.".into(),
        ("target_added", "status") => "Can check the status of additional Fonsos.".into(),
        ("max_targets_higher", _) => format!("Can now act on up to {item} Fonsos per run."),
        ("audience_wider", "agent") => "Can reach a different Fonso.".into(),
        ("audience_wider", "workspace") => "Can reach Fonsos in a new workspace.".into(),
        ("audience_wider", "global") => "Can reach Fonsos across all workspaces.".into(),
        ("sink_added", "digest") => "Can send summaries to an additional recipient.".into(),
        ("sink_added", "room") => "Can post in an additional room.".into(),
        ("sink_added", "wait") => "Can end waits on a board.".into(),
        ("digest_louder", "wake") => "Can wake a Fonso to deliver a summary.".into(),
        ("digest_louder", "piggyback") => {
            "Can include a summary with another message without waking the Fonso.".into()
        }
        ("digest_louder", "silent") => "Can store a summary silently.".into(),
        ("notice_sink_added", "notice") => "Can send notices to the owner.".into(),
        ("notice_louder", "attention") => "Can mark notices as needing attention.".into(),
        ("break_through", _) => format!("Can wake {} during quiet hours.", recipient(item)),
        ("room_mentions_added", _) => format!("Can mention additional Fonsos in {item}."),
        ("facts_added", "facts") => "Can read facts about Fonsos.".into(),
        ("facts_target_added", _) => format!("Can read facts about {}.", recipient(item)),
        ("facts_text", "text") => "Can read the private text of facts.".into(),
        ("claims_added", _) => {
            let claim: Claim = serde_json::from_str(item).ok()?;
            format!(
                "Requests a claim for {} for {}. Agent Coordination does not act on this claim.",
                claim.source_kind,
                recipient(&claim.agent)
            )
        }
        ("root_added", _) => format!("Can access an additional folder: {item}"),
        ("root_wider", _) => format!("Has more access to this folder: {item}"),
        ("root_write", _) => format!("Can now write to this folder: {item}"),
        ("web_host_added", _) => format!("Can contact another site: {item}"),
        ("web_method_added", _) => {
            let (host, method) = item.split_once(' ')?;
            format!("Can now use {method} on {host}")
        }
        // The item holds the key's target as JSON, not a name to read.
        ("secret_added", _) => "Can use an additional key.".into(),
        ("secret_changed", _) => "Can use a key for more types of requests.".into(),
        ("private_provider_added", _) => {
            format!("Can send private content to another model provider: {item}")
        }
        ("spend_cap_higher", "removed") => "A model spending limit was removed.".into(),
        ("spend_cap_higher", "per_run") => "Can spend more on model calls per run.".into(),
        ("spend_cap_higher", "usd") => "Can spend more on model calls.".into(),
        ("spend_cap_higher", "window") => "Can spend the allowed amount again sooner.".into(),
        ("event_trigger_added", _) => format!(
            "Can start when {} reports an event.",
            if item.starts_with('$') {
                item.to_owned()
            } else {
                words::module_name(catalog, item)
            }
        ),
        ("template_changed", "params") => "The template settings changed.".into(),
        ("template_changed", "template") => "The automation template changed.".into(),
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn template_sentences_have_a_phrase_for_each_change_in_order() {
        use TemplateChange::*;

        let changes = [
            CopiesPerAgent {
                before: 2,
                after: 5,
            },
            CopiesInAll {
                before: 7,
                after: Some(11),
            },
            CopiesInAll {
                before: 13,
                after: None,
            },
            DueDate(true),
            DueDate(false),
            NoLongerCopied,
            CopiesAllowed,
            Setting("Retry\n\u{202e}limit".into()),
            Unclassified,
        ];
        let (english, words) = template_sentences(&changes, true).unwrap();
        assert_eq!(template_sentences(&changes, false), Some((english, vec![])));
        assert_eq!(
            json!(words),
            json!([
                {"module":"basal","code":"template_copies_per_fonso","values":{"after":5,"before":2}},
                {"module":"basal","code":"template_copies_in_all","values":{"after":11,"before":7}},
                {"module":"basal","code":"template_copies_no_total_limit","values":{"before":13}},
                {"module":"basal","code":"template_due_date_shown"},
                {"module":"basal","code":"template_due_date_not_shown"},
                {"module":"basal","code":"template_no_longer_copied"},
                {"module":"basal","code":"template_copies_allowed"},
                {"module":"basal","code":"template_setting_wider","values":{"setting":{"text":"Retry limit"}}},
                {"module":"basal","code":"template_rule_changed"},
            ])
        );
        for phrase in words {
            Text::Phrase(phrase).check().unwrap();
        }
    }

    #[test]
    fn an_unrepresentable_setting_title_does_not_change_the_english_text() {
        let changes = [TemplateChange::Setting("a".repeat(401))];
        let (english, words) = template_sentences(&changes, true).unwrap();
        assert_eq!(english, "Other template rules also changed.");
        assert_eq!(
            json!(words),
            json!([{"module":"basal","code":"template_rule_changed"}])
        );
    }

    #[test]
    fn exactly_32_template_phrases_fit_and_only_31_are_kept_if_there_are_more() {
        let changes: Vec<_> = (1..=33)
            .map(|n| TemplateChange::Setting(format!("Limit {n}")))
            .collect();
        let (_, full) = template_sentences(&changes[..32], true).unwrap();
        let (_, overflow) = template_sentences(&changes, true).unwrap();
        assert_eq!(full.len(), 32);
        assert_eq!(overflow.len(), 32);
        assert_eq!(full[..31], overflow[..31]);
        assert_eq!(
            json!(full[31]),
            json!({"module":"basal","code":"template_setting_wider","values":{"setting":{"text":"Limit 32"}}})
        );
        assert_eq!(
            json!(overflow[31]),
            json!({"module":"basal","code":"template_rule_changed"})
        );
    }

    #[test]
    fn a_change_is_a_sentence_and_an_unknown_one_is_still_shown() {
        let catalog = [json!({
            "module_id":"plexus","display_name":"Service Connections",
            "roles":[{"role":"tool_provider","tools":[
                {"name":"github_read","execution_mode":"pure","description":"Read from GitHub. More."},
                {"name":"plain_read","execution_mode":"pure"}
            ]}]
        })];
        for (kind, item, expected) in [
            (
                "break_through",
                "$self",
                "Can wake the Fonso running this automation during quiet hours.",
            ),
            (
                "op_added",
                "plexus.github_read",
                "New: Service Connections: Read from GitHub.",
            ),
            (
                "op_mutate",
                "plexus.github_read",
                "Can now change data with this: Service Connections: Read from GitHub.",
            ),
            (
                "op_added",
                "plexus.plain_read",
                "Can use a new operation of Service Connections: plain read",
            ),
            (
                "web_host_added",
                "api.example.com",
                "Can contact another site: api.example.com",
            ),
            (
                "claims_added",
                r#"{"agent":"$self","source_kind":"mail"}"#,
                "Requests a claim for mail for the Fonso running this automation. Agent Coordination does not act on this claim.",
            ),
            (
                "event_trigger_added",
                "plexus",
                "Can start when Service Connections reports an event.",
            ),
            ("new_kind", "thing", "new kind: thing"),
        ] {
            assert_eq!(sentence(kind, item, &catalog), expected);
        }
    }
}
