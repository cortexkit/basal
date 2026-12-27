//! Reads an approval card sample from before cards said "automation".
//!
//! Apps pin those samples, so their bytes stay. This changes only the words that
//! the cards changed, and only in the members that show them, so that comparing
//! the result with today's card still finds every other difference.

use serde_json::{Value, json};

const TITLES: [(&str, &str); 2] = [
    ("New flow", "New automation"),
    ("Flow update", "Automation update"),
];
const FACT_LABELS: [(&str, &str); 1] = [("Flow", "Automation")];
const OPTION_LABELS: [(&str, &str); 1] = [("Re-enable the flow", "Re-enable the automation")];

fn reword(member: Option<&mut Value>, words: &[(&str, &str)]) {
    if let Some(member) = member
        && let Some((_, new)) = words.iter().find(|(old, _)| *member == *old)
    {
        *member = json!(new);
    }
}

/// `params` are the parameters of a pinned `consent.request`.
pub fn say_automation(params: &mut Value) {
    reword(params.get_mut("title"), &TITLES);
    for (rows, words) in [
        ("facts", FACT_LABELS.as_slice()),
        ("options", OPTION_LABELS.as_slice()),
    ] {
        for row in params
            .get_mut(rows)
            .and_then(Value::as_array_mut)
            .into_iter()
            .flatten()
        {
            reword(row.get_mut("label"), words);
        }
    }
}
