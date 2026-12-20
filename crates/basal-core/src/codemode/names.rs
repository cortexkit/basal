use std::{borrow::Cow, collections::BTreeMap};

pub(super) fn program_name(original: &str) -> Cow<'_, str> {
    if original.contains(['-', '.']) {
        Cow::Owned(original.replace(['-', '.'], "_"))
    } else {
        Cow::Borrowed(original)
    }
}

pub(super) enum Claim<S> {
    Unique(S),
    Clash(Vec<S>),
}

/// Group all spellings before validating a claim so no colliding name can win.
pub(super) fn group_claims<S: AsRef<str>>(
    originals: impl IntoIterator<Item = S>,
) -> BTreeMap<String, Claim<S>> {
    use std::collections::btree_map::Entry;

    let mut claims = BTreeMap::new();
    for original in originals {
        match claims.entry(program_name(original.as_ref()).into_owned()) {
            Entry::Vacant(slot) => {
                slot.insert(Claim::Unique(original));
            }
            Entry::Occupied(mut slot) => match slot.get_mut() {
                Claim::Clash(originals) => originals.push(original),
                claim => {
                    let Claim::Unique(first) = std::mem::replace(claim, Claim::Clash(Vec::new()))
                    else {
                        unreachable!()
                    };
                    *claim = Claim::Clash(vec![first, original]);
                }
            },
        }
    }
    claims
}
