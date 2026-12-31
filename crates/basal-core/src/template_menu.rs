//! The templates an agent can start, as the `flow` tool offers them: a short id,
//! a few words and the parameters that a call must give.

use std::collections::BTreeMap;

use rusqlite::{Connection, params};

use crate::manifest::Manifest;
use crate::{CoreError, Result, catalog_consumer, packages, templates};

/// The start of the package ids of CortexKit's own templates in the Catalog.
/// The tool leaves it out, and [`start_id`] puts it back.
const OWN_PREFIX: &str = "cortexkit--flow-";

/// What CortexKit's own templates do, by short id, in the order the tool lists
/// them. The words are here and not in the packages' manifests, because older
/// builds of Basal refuse a manifest with a member they don't know.
const OWN: [(&str, &str); 10] = [
    ("remind-at", "wake once"),
    ("remind-every", "wake again and again"),
    ("daily-check-in", "once a day, if something changed"),
    ("watch-file", "a file appears, or has or loses a text"),
    ("watch-git", "a branch, tag or commit arrives"),
    ("watch-github", "one PR, issue or release changes"),
    ("github-repo-events", "all news of a repository"),
    ("github-ci-watch", "failed tests of a repository"),
    ("github-commit-ci", "tests of one commit end"),
    ("review-findings", "review feedback on PRs of a repository"),
];

fn own_place(package: &str) -> Option<usize> {
    let short = package.strip_prefix(OWN_PREFIX)?;
    OWN.iter().position(|(id, _)| *id == short)
}

/// The newest usable version of a template.
pub struct Available {
    pub package: String,
    pub version: u32,
    pub manifest: String,
    /// How many live copies it has.
    pub copies: i64,
    owner: Option<String>,
    superseded: bool,
    /// Copies of it come by themselves: a registered package is bound to a
    /// persona, and one from the Catalog has copies that a module keeps.
    comes_by_itself: bool,
}

/// The newest installed version of every template, sorted by package id. With
/// `startable_only` it leaves out Catalog templates that wait for their check
/// on this computer, and shows no registered template in the place of one.
pub fn available(conn: &Connection, now: i64, startable_only: bool) -> Result<Vec<Available>> {
    let mut statement = conn.prepare(
        "WITH newest AS (
            SELECT a.package, MAX(a.version) AS version FROM package_approvals a
            JOIN package_versions v USING(package,version)
            WHERE a.state='approved' AND a.code_hash=v.code_hash
              AND NOT EXISTS(SELECT 1 FROM package_owners o WHERE o.package=a.package AND o.superseded_by IS NOT NULL)
            GROUP BY a.package
         ), available AS (
            SELECT package,version,manifest FROM newest JOIN package_versions USING(package,version)
            WHERE NOT ?2 OR NOT EXISTS(SELECT 1 FROM catalog_installs i
                WHERE i.package=newest.package AND i.installed=1 AND i.awaiting_local_check=1)
            UNION ALL
            SELECT package,version,manifest FROM catalog_installs
            WHERE installed=1 AND revoked_at IS NULL AND json_type(manifest,'$.params')='object'
              AND (NOT ?2 OR awaiting_local_check=0)
         ), live AS (
            SELECT f.package, COUNT(*) AS copies FROM flows f
            LEFT JOIN template_instances t USING(flow_id)
            WHERE f.package IS NOT NULL AND f.removed=0 AND (t.expires_at IS NULL OR t.expires_at>?1)
            GROUP BY f.package
         )
         SELECT package,version,manifest,COALESCE(live.copies,0),o.owner,o.superseded_by IS NOT NULL,
                EXISTS(SELECT 1 FROM package_personas pp
                       WHERE pp.package=available.package AND pp.version=available.version)
                OR EXISTS(SELECT 1 FROM catalog_copies c WHERE c.package=available.package)
         FROM available LEFT JOIN live USING(package) LEFT JOIN package_owners o USING(package)
         ORDER BY package",
    )?;
    let rows = statement.query_map(params![now, startable_only], |r| {
        Ok(Available {
            package: r.get(0)?,
            version: r.get(1)?,
            manifest: r.get(2)?,
            copies: r.get(3)?,
            owner: r.get(4)?,
            superseded: r.get(5)?,
            comes_by_itself: r.get(6)?,
        })
    })?;
    Ok(rows.collect::<rusqlite::Result<_>>()?)
}

impl Available {
    /// The manifest, if an agent can start this template.
    pub fn startable(&self) -> Result<Option<Manifest>> {
        let manifest = Manifest::parse_stored(&self.manifest)
            .map_err(|e| CoreError::Corrupt(e.to_string()))?;
        Ok(templates::agent_instantiable(&manifest).then_some(manifest))
    }

    /// Whether the tool offers the template to agents. One that isn't offered
    /// can still be started: its copies normally come by themselves, from a
    /// module or a persona, or it has moved to another package.
    fn offered(&self) -> bool {
        if self.superseded {
            return false;
        }
        own_place(&self.package).is_some()
            || !(self.comes_by_itself
                || self
                    .owner
                    .as_deref()
                    .is_some_and(|owner| owner.starts_with("reserved:")))
    }
}

/// One template on offer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Offer {
    /// The id to start it with.
    pub id: String,
    /// A few words, or its title. `None` if it has neither.
    pub words: Option<String>,
    /// Each parameter, and whether a call without it is refused.
    pub params: Vec<(String, bool)>,
}

/// The templates the tool offers, CortexKit's own first.
pub fn offers(conn: &Connection, now: i64) -> Result<Vec<Offer>> {
    let mut offers = Vec::new();
    for template in available(conn, now, true)?.iter().filter(|t| t.offered()) {
        let Some(manifest) = template.startable()? else {
            continue;
        };
        let place = own_place(&template.package);
        offers.push((
            place.unwrap_or(OWN.len()),
            Offer {
                id: short_id(conn, &template.package)?,
                words: match place {
                    Some(place) => Some(OWN[place].1.to_owned()),
                    None => manifest.title.clone(),
                },
                params: templates::parameter_needs(&manifest),
            },
        ));
    }
    // The sort keeps the order by package id among those outside the table.
    offers.sort_by_key(|(place, _)| *place);
    Ok(offers.into_iter().map(|(_, offer)| offer).collect())
}

/// The ids of [`offers`] in a sentence, for the refusal of an unknown template.
pub(crate) fn offered_ids(conn: &Connection) -> Result<String> {
    // The time only decides how many live copies there are.
    let ids: Vec<_> = offers(conn, 0)?.into_iter().map(|offer| offer.id).collect();
    Ok(if ids.is_empty() {
        "There is no template to start here.".into()
    } else {
        format!("The templates here: {}.", ids.join(", "))
    })
}

/// The package that an agent means by `requested`: that id itself, unless there
/// is none or it has a successor, and otherwise CortexKit's own template with
/// this short id. An id that fits neither comes back unchanged.
pub fn start_id(conn: &Connection, requested: &str) -> Result<String> {
    let exists = |package: &str| -> Result<bool> {
        Ok(packages::is_registered(conn, package)? || catalog_consumer::owns(conn, package)?)
    };
    if exists(requested)? && packages::superseded_by(conn, requested)?.is_none() {
        return Ok(requested.to_owned());
    }
    let own = format!("{OWN_PREFIX}{requested}");
    Ok(if exists(&own)? {
        own
    } else {
        requested.to_owned()
    })
}

/// The shortest id that [`start_id`] resolves to `package`.
fn short_id(conn: &Connection, package: &str) -> Result<String> {
    if let Some(short) = package.strip_prefix(OWN_PREFIX)
        && start_id(conn, short)? == package
    {
        return Ok(short.to_owned());
    }
    Ok(package.to_owned())
}

/// What the manifest of a flow has to say about it in a list.
#[derive(Debug, Default)]
pub struct ListFacts {
    pub title: Option<String>,
    pub package: Option<String>,
    /// The values a copy runs with (see [`crate::display::BOUND_PARAMS`]).
    pub values: serde_json::Value,
    /// Its next scheduled run, unless its agent is moving or archived.
    pub next_due_ms: Option<i64>,
    /// It has one scheduled run and no other trigger.
    pub once: bool,
    pub events: bool,
    /// When it was switched off. For one that never ran, when its newest
    /// version was submitted.
    pub off_since_ms: Option<i64>,
}

/// The [`ListFacts`] of every flow in the JSON array `flows`.
pub fn list_facts(conn: &Connection, flows: &str) -> Result<BTreeMap<String, ListFacts>> {
    let mut statement = conn.prepare(&format!(
        "WITH listed AS (
            SELECT f.flow_id,f.package,{} AS params,s.next_due_ms,
                COALESCE(i.manifest,ci.manifest,p.manifest,
                    (SELECT manifest FROM installs n WHERE n.flow_id=f.flow_id ORDER BY n.version DESC LIMIT 1)) AS manifest,
                COALESCE(f.disabled_at,(SELECT MAX(n.installed_at) FROM installs n WHERE n.flow_id=f.flow_id)) AS off_since
            FROM flows f
            LEFT JOIN template_instances t ON t.flow_id=f.flow_id
            LEFT JOIN schedules s ON s.flow_id=f.flow_id AND s.state='active' AND {}
            LEFT JOIN installs i ON i.flow_id=f.flow_id AND i.version=f.approved_version
            LEFT JOIN catalog_installs ci ON ci.package=f.package AND ci.version=f.approved_version
            LEFT JOIN package_versions p ON p.package=f.package AND p.version=f.approved_version
            WHERE f.flow_id IN (SELECT value FROM json_each(?1))
         )
         SELECT flow_id,package,params,next_due_ms,json_extract(manifest,'$.title'),
             json_type(manifest,'$.trigger.schedule.at')='text',
             COALESCE(json_array_length(manifest,'$.trigger.events'),0)>0,off_since FROM listed",
        crate::display::BOUND_PARAMS,
        crate::agent_move::not_held("f.flow_id"),
    ))?;
    let mut rows = statement.query([flows])?;
    let mut facts = BTreeMap::new();
    while let Some(r) = rows.next()? {
        let values: Option<String> = r.get(2)?;
        let events: bool = r.get(6)?;
        facts.insert(
            r.get(0)?,
            ListFacts {
                package: r.get(1)?,
                values: values
                    .map(|text| serde_json::from_str(&text))
                    .transpose()
                    .map_err(|e| CoreError::Corrupt(e.to_string()))?
                    .unwrap_or_default(),
                next_due_ms: r.get(3)?,
                title: r.get(4)?,
                once: r.get::<_, Option<bool>>(5)?.unwrap_or(false) && !events,
                events,
                off_since_ms: r.get(7)?,
            },
        );
    }
    Ok(facts)
}

/// A flow of somebody else that may write to an agent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Writer {
    pub flow_id: String,
    pub title: Option<String>,
    pub owner: Option<String>,
}

/// The enabled flows of others whose approved manifest lets them write to
/// `agent`: they name it, or they reach every agent. A flow for a workspace is
/// left out, because only another module knows who is in it. So is one that
/// reaches every agent if a module or a persona keeps it.
pub fn writers_to(conn: &Connection, agent: &str, now: i64) -> Result<Vec<Writer>> {
    // The text search only spares parsing manifests that can't match.
    let mut statement = conn.prepare(
        "WITH others AS (
            SELECT f.flow_id,COALESCE(f.owner,i.author) AS owner,
                COALESCE(i.manifest,ci.manifest,p.manifest) AS manifest,
                (json_extract(f.made_by,'$.kind') IS 'module' OR f.persona_id IS NOT NULL
                 OR EXISTS(SELECT 1 FROM catalog_copies c WHERE c.flow_id=f.flow_id)
                 OR EXISTS(SELECT 1 FROM instance_generations g WHERE g.package=f.package AND g.agent_id=f.owner
                        AND g.operation='ensure' AND json_extract(g.reply,'$.flow_id')=f.flow_id)) AS managed
            FROM flows f
            LEFT JOIN template_instances t ON t.flow_id=f.flow_id
            LEFT JOIN installs i ON i.flow_id=f.flow_id AND i.version=f.approved_version
            LEFT JOIN catalog_installs ci ON ci.package=f.package AND ci.version=f.approved_version
            LEFT JOIN package_versions p ON p.package=f.package AND p.version=f.approved_version
            WHERE f.state='enabled' AND f.removed=0 AND f.approved_version IS NOT NULL
              AND (t.expires_at IS NULL OR t.expires_at>?2)
              AND COALESCE(f.owner,i.author,'')<>?1
         )
         SELECT flow_id,owner,manifest,managed FROM others
         WHERE instr(manifest,?1)>0 OR json_extract(manifest,'$.audience.kind')='global'
         ORDER BY flow_id",
    )?;
    let mut rows = statement.query(params![agent, now])?;
    let mut writers = Vec::new();
    while let Some(r) = rows.next()? {
        // One unreadable manifest of somebody else must not break the list.
        let Ok(manifest) = Manifest::parse_stored(&r.get::<_, String>(2)?) else {
            continue;
        };
        let managed: bool = r.get(3)?;
        match reach(&manifest, agent) {
            Some(Reach::Named) => {}
            Some(Reach::Everyone) if !managed => {}
            _ => continue,
        }
        writers.push(Writer {
            flow_id: r.get(0)?,
            title: manifest.title,
            owner: r.get(1)?,
        });
    }
    Ok(writers)
}

#[derive(Debug, PartialEq, Eq)]
enum Reach {
    Named,
    Everyone,
}

/// How `manifest` may write to `agent`: into its digest, status line or board,
/// or with a mention in a room.
fn reach(manifest: &Manifest, agent: &str) -> Option<Reach> {
    use crate::manifest::{AUDIENCE_TARGET, Audience};

    let targets: Vec<&str> = manifest
        .digest_sinks()
        .map(|sink| sink.agent.as_str())
        .chain(manifest.status.iter().map(String::as_str))
        .chain(manifest.board.iter().map(|board| board.agent.as_str()))
        .collect();
    let mentioned = manifest
        .room_sinks()
        .any(|room| room.mentions.iter().any(|mention| mention == agent));
    if mentioned || targets.contains(&agent) {
        return Some(Reach::Named);
    }
    if !targets.contains(&AUDIENCE_TARGET) {
        return None;
    }
    match &manifest.audience {
        Some(Audience::Agent { id }) if id == agent => Some(Reach::Named),
        Some(Audience::Global {}) => Some(Reach::Everyone),
        _ => None,
    }
}

#[cfg(test)]
#[path = "template_menu_tests.rs"]
mod tests;
