use serde_json::{Value, json};

use super::*;
use crate::runtime_authorization_regressions::TestRuntime;

/// The one template of CortexKit whose source isn't in this repository: it is
/// published in the Catalog from another one.
const ELSEWHERE: &str = "github-commit-ci";

fn shipped(id: &str) -> Manifest {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../templates")
        .join(id)
        .join("manifest.json");
    let text = std::fs::read_to_string(&path)
        .unwrap_or_else(|error| panic!("{id} is no template of this repository: {error}"));
    Manifest::parse_stored(&text).unwrap()
}

#[test]
fn the_table_names_only_templates_of_this_repository() {
    for (id, words) in OWN.iter().filter(|(id, _)| *id != ELSEWHERE) {
        let manifest = shipped(id);
        assert_eq!(manifest.id, *id);
        assert!(templates::agent_instantiable(&manifest), "{id}");
        assert!(!words.is_empty() && !words.ends_with('.'), "{id}");
    }
}

/// Asks the check that refuses a call, one parameter at a time.
#[test]
fn a_parameter_is_needed_exactly_where_a_call_without_it_is_refused() {
    let mut seen = [0, 0];
    for (id, _) in OWN.iter().filter(|(id, _)| *id != ELSEWHERE) {
        let manifest = shipped(id);
        for (name, needed) in templates::parameter_needs(&manifest) {
            let mut alone = manifest.clone();
            let params = alone.params.as_mut().unwrap();
            params.retain(|param, _| *param == name);
            let refused = templates::validate_values(&alone, &json!({}), 0)
                .err()
                .map(|refusal| refusal.code);
            assert_eq!(refused, needed.then_some("param_missing"), "{id}.{name}");
            seen[usize::from(needed)] += 1;
        }
    }
    assert!(seen[0] > 0 && seen[1] > 0, "{seen:?}");
}

#[test]
fn an_exact_id_wins_over_the_short_one_unless_it_has_a_successor() {
    let fixture = TestRuntime::new();
    let manifest = |id: &str| {
        json!({"id":id,"version":1,"purpose":"Test.","trigger":{"schedule":{"interval":"1h"}},
            "params":{},"template":{"max_per_agent":1,"max_lifetime":"1d"}})
        .to_string()
    };
    fixture
        .rt
        .store()
        .write(|tx| {
            for package in ["watch-git", "remind-at", "local"] {
                tx.execute(
                    "INSERT INTO package_versions(package,version,code_hash,manifest,script,registered_at)
                     VALUES (?1,1,zeroblob(32),?2,'return 1',0)",
                    params![package, manifest(package)],
                )?;
            }
            for package in ["watch-git", "remind-at", "watch-file"] {
                let package = format!("{OWN_PREFIX}{package}");
                tx.execute(
                    "INSERT INTO catalog_installs(package,version,code_hash,manifest,script,item_id,incarnation,
                         state_epoch,op_kinds,generation,installed)
                     VALUES (?1,1,zeroblob(32),?2,'return 1',?1,'incarnation',1,'[]',1,1)",
                    params![package, manifest(&package)],
                )?;
            }
            tx.execute_batch(
                "INSERT INTO package_owners(package,owner,superseded_by) VALUES
                     ('remind-at','operator','somewhere-else'),('local','operator','somewhere-else')",
            )?;
            Ok(())
        })
        .unwrap();
    fixture
        .rt
        .store()
        .read(|conn| {
            for (requested, package) in [
                ("watch-git", "watch-git"),
                ("cortexkit--flow-watch-git", "cortexkit--flow-watch-git"),
                ("remind-at", "cortexkit--flow-remind-at"),
                ("watch-file", "cortexkit--flow-watch-file"),
                ("local", "local"),
                ("unknown", "unknown"),
            ] {
                assert_eq!(start_id(conn, requested)?, package, "{requested}");
            }
            // The list must never print a short id that starts something else.
            let ids: Vec<_> = offers(conn, 0)?.into_iter().map(|offer| offer.id).collect();
            assert_eq!(
                ids,
                ["remind-at", "watch-file", "cortexkit--flow-watch-git"]
            );
            Ok(())
        })
        .unwrap();
}

#[test]
fn a_flow_reaches_an_agent_by_name_or_with_everybody() {
    let reach_of = |fields: Value| {
        let mut manifest = json!({"id":"news","version":1,"purpose":"Test.",
            "trigger":{"schedule":{"interval":"1h"}}});
        for (key, value) in fields.as_object().unwrap() {
            manifest[key] = value.clone();
        }
        reach(
            &Manifest::parse_stored(&manifest.to_string()).unwrap(),
            "agent_kiwi",
        )
    };
    let digest = |agent: &str| json!([{"agent":agent,"digest_max":"silent"}]);
    let room = |mention: &str| json!([{"kind":"room","room_id":"rm_shop","mentions":[mention]}]);
    let everybody = json!({"kind":"global"});
    let room_owner = json!({"kind":"agent","id":"agent_mango"});
    for (fields, expected) in [
        (json!({"sinks":digest("agent_kiwi")}), Some(Reach::Named)),
        (json!({"status":["agent_kiwi"]}), Some(Reach::Named)),
        (
            json!({"board":[{"agent":"agent_kiwi","title":"News"}]}),
            Some(Reach::Named),
        ),
        (
            json!({"sinks":room("agent_kiwi"),"audience":room_owner}),
            Some(Reach::Named),
        ),
        (
            json!({"sinks":digest("$audience"),"audience":{"kind":"agent","id":"agent_kiwi"}}),
            Some(Reach::Named),
        ),
        (
            json!({"board":[{"agent":"$audience","title":"News"}],"audience":everybody}),
            Some(Reach::Everyone),
        ),
        // It may only read about everybody.
        (
            json!({"audience":everybody,"board_read":["$audience"]}),
            None,
        ),
        (json!({"sinks":digest("agent_mango")}), None),
        (
            json!({"sinks":room("agent_mango"),"audience":room_owner}),
            None,
        ),
        (json!({"board_read":["agent_kiwi"]}), None),
        (
            json!({"sinks":digest("$audience"),"audience":{"kind":"workspace","id":"ws"}}),
            None,
        ),
    ] {
        assert_eq!(reach_of(fields.clone()), expected, "{fields}");
    }
}
