mod common;

use basal_module::caller::Caller;
use common::{Fixture, Options, events_manifest, fixture, schedule_manifest};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

const AT: &str = "2026-05-01T00:30:00Z";

fn register(f: &Fixture, mut manifest: Value, title: &str, params: Value) {
    manifest["title"] = json!(title);
    manifest["sinks"][0]["agent"] = json!("$self");
    manifest["params"] = params;
    manifest["template"] = json!({"max_per_agent":8,"max_lifetime":"1d"});
    f.module
        .rt
        .register_approved_package_fixture("return 1;", &manifest.to_string())
        .unwrap();
}

fn instantiate(f: &Fixture, package: &str, params: Value) -> String {
    f.module
        .rt
        .instantiate(package, 1, "SYNAPSE", &params, "1h")
        .unwrap()["flow_id"]
        .as_str()
        .unwrap()
        .to_owned()
}

fn check_samples(samples: [(&str, Value); 3]) {
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/flows-phone-v1-instance-titles-pretag");
    let record =
        std::env::var_os("BASAL_RECORD_INSTANCE_TITLE_VECTORS").map(std::path::PathBuf::from);
    let mut sums = String::new();
    let check = |name, bytes: String| {
        if let Some(record) = &record {
            std::fs::write(record.join(name), bytes).unwrap();
        } else {
            assert_eq!(
                std::fs::read_to_string(dir.join(name)).unwrap(),
                bytes,
                "{name}"
            );
        }
    };
    for (name, mut reply) in samples {
        common::phone_vector_rows::strip_new_phone_fields(&mut reply);
        let bytes = serde_json::to_string_pretty(&reply).unwrap() + "\n";
        sums.push_str(&format!("{:x}  {name}\n", Sha256::digest(bytes.as_bytes())));
        check(name, bytes);
    }
    check("SHA256SUMS", sums);
}

#[test]
fn installed_instance_titles_agree_across_flow_readers() {
    let f = fixture("instance-titles", Options::default());
    let reminder = "remind-at";
    let mut m = schedule_manifest(reminder, json!({"at":"$params.at"}));
    m["display"] = json!({"icon":"bell","name":["{at}: {note}"]});
    register(
        &f,
        m,
        "Reminder",
        json!({"note":{"type":"string","max_bytes":4096},"at":{"type":"timestamp","max_ahead":"1d"}}),
    );
    let first = instantiate(
        &f,
        reminder,
        json!({"note":"  Order  replacement\u{2003}filters  ","at":AT}),
    );
    let second = instantiate(&f, reminder, json!({"note":"Email the team","at":AT}));
    assert_ne!(first, second);

    let github = "cortexkit--flow-watch-github";
    register(
        &f,
        events_manifest(github),
        "Watch a pull request, issue or release",
        json!({"repo":{"type":"string","max_bytes":200},"kind":{"type":"enum","values":["issue","pr","release"]},"number":{"type":"integer","min":1,"max":1000},"note":{"type":"string","max_bytes":4096}}),
    );
    let watch = instantiate(
        &f,
        github,
        json!({"repo":"example/lanterns","kind":"issue","number":42,"note":"A private watch note"}),
    );
    let fallback = instantiate(
        &f,
        github,
        json!({"repo":"  ","kind":"issue","number":1,"note":"Not a title"}),
    );

    let overview = f
        .module
        .handle(&Caller::OperatorApp, "flow.overview", json!({}))
        .unwrap();
    let mut samples = None;
    for (flow, title, named) in [
        (&first, "Order replacement filters", true),
        (&second, "Email the team", true),
        (&watch, "example/lanterns issue #42", true),
        (&fallback, "Watch a pull request, issue or release", false),
    ] {
        let row = overview["flows"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["flow_id"] == *flow)
            .unwrap();
        let details = f
            .module
            .handle(
                &Caller::OperatorApp,
                "flow.details",
                json!({"flow_id":flow}),
            )
            .unwrap();
        for result in [row, &details] {
            assert_eq!(result["title"], title);
            if named {
                assert_eq!(
                    result["name"],
                    json!({"text":title,"parts":[{"text":title}]})
                );
            } else {
                assert!(result.get("name").is_none());
            }
            if flow == &first {
                assert_eq!(
                    result["when"],
                    json!({"schedule":{"at":AT},"repeats":false})
                );
                assert_eq!(
                    result["params"]["note"],
                    "  Order  replacement\u{2003}filters  "
                );
            }
        }
        let display = f
            .module
            .handle(&Caller::Operator, "flow.display", json!({"flow_id":flow}))
            .unwrap();
        assert_eq!(display, json!({"title":title}));
        assert_eq!(
            f.module
                .rt
                .shown_flow_name(flow, &jiff::tz::TimeZone::UTC)
                .unwrap(),
            title,
        );
        if flow == &first {
            samples = Some((details, display));
        }
    }
    let (details, display) = samples.unwrap();
    check_samples([
        ("details-reminder.json", details),
        ("display-reminder.json", display),
        ("overview-instance-titles.json", overview),
    ]);
}
