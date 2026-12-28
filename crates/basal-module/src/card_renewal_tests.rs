//! What each answer of the vault and of Approvals means for the next card of an
//! automation with keys, which Basal asks for by itself after the last one expired.

use std::time::{Duration, Instant};

use basal_core::cards::{CardState, Filing};
use basal_host::consent::{CarriedApproval, InstallKind, PreparedStatement};
use basal_host::transport::WireError;
use basal_host::{Consent, ConsentError, DecisionPath, DecisionSink, InstallCard};
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;

use super::*;
use crate::ops::InstallFiler;

const FLOW: &str = "weekly-report";
const PROVIDER: &str = "cingulate";

#[derive(Clone, Debug)]
enum Answer {
    /// The vault prepares no statement.
    Vault(ConsentError),
    /// The vault prepares a statement that Approvals can't show yet.
    Unsupported,
    /// Each key is in another vault.
    TwoVaults,
    /// Approvals doesn't take the card.
    Approvals(WireError),
}

struct Peers(Answer);

impl Consent for Peers {
    fn install_catalog(&self) -> Result<(String, Vec<Value>), ConsentError> {
        Ok((PROVIDER.into(), Vec::new()))
    }

    fn prepare_install_statement(
        &self,
        flow: &Value,
        secret: &Value,
        _: Option<&str>,
    ) -> Result<PreparedStatement, ConsentError> {
        if let Answer::Vault(error) = &self.0 {
            return Err(error.clone());
        }
        let name = secret["name"].as_str().unwrap();
        let vault = if matches!(self.0, Answer::TwoVaults) {
            name
        } else {
            "vault"
        };
        let statement = json!({"flow":flow,"member_id":vault}).to_string();
        Ok(PreparedStatement {
            request_id: format!("request-{name}"),
            carried: CarriedApproval::Statement {
                statement_b64url: URL_SAFE_NO_PAD.encode(statement),
            },
            expires_at_ms: 100_000_000,
            requires_entry_card: matches!(self.0, Answer::Unsupported),
            requires_fleet_statement_card: false,
            fleet_key: None,
        })
    }

    fn file_install(&self, _: &str, _: &Value, _: &InstallCard) -> Result<String, WireError> {
        match &self.0 {
            Answer::Approvals(error) => Err(error.clone()),
            _ => Ok("card-2".into()),
        }
    }

    fn attach(&self, _: Arc<dyn DecisionSink>) {}
}

/// The module has a filing worker of its own, whose vault and Approvals are other
/// stand-ins than [`Peers`]. It looks for cards once at its start. Wait for that,
/// so that it doesn't take the card of a test.
fn wait_for_the_worker(on: &Computer) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while on.module.catalog_filer_passes() == 0 {
        assert!(Instant::now() < deadline, "the filing worker didn't start");
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// Installs an automation with two keys, whose card then expires.
fn with_an_expired_card(on: &Computer) {
    let key = |name: &str| {
        json!({"name":name,"methods":["GET"],
            "target":{"scheme":"https","host":"x.test","path":"/"}})
    };
    let manifest = json!({"id":FLOW,"version":1,"purpose":"Report the week.",
        "explanation":"Reads the numbers of the week and reports them.",
        "trigger":{"schedule":{"interval":"1h"}},"secrets":[key("one"),key("two")]});
    let rt = &on.module.rt;
    rt.install(&InstallRequest {
        script: "return 1;".into(),
        manifest: manifest.to_string(),
        author: AGENT.into(),
        loop_override: false,
    })
    .unwrap();
    let fields = json!({"wire_author":{"operator":true},"warnings":[],
        "dry_run_summary":{"error":"no worker"}});
    let Filing::Send(attempt) = rt
        .begin_install_filing(
            InstallKind::Flow,
            FLOW,
            1,
            PROVIDER,
            &fields,
            basal_core::cards::FilingOrigin::Basal,
        )
        .unwrap()
    else {
        panic!("a new install has a card to send");
    };
    let request = json!({"dedup_key":"first","binding":{}});
    assert!(rt.store_install_request(&attempt, &request, &[]).unwrap());
    assert!(rt.mark_install_sending(&attempt).unwrap().is_some());
    rt.finish_install_send(&attempt, &Ok("card-1".into()))
        .unwrap();
    let approvals = DecisionPath::Consent(PROVIDER.into());
    assert!(rt.expire_install_on(&approvals, "card-1").unwrap());
}

fn filer(on: &Computer, consent: Arc<dyn Consent>) -> InstallFiler {
    let own = &on.module.install_filer;
    InstallFiler {
        rt: own.rt.clone(),
        dry: own.dry.clone(),
        consent,
        catalog: own.catalog.clone(),
        fatal: own.fatal.clone(),
        install_settings: Default::default(),
        transport: own.transport.clone(),
        serial: Default::default(),
    }
}

#[test]
fn only_a_permanent_answer_about_the_key_ends_the_next_card() {
    use basal_core::agent_move::restored_use::{State, read, seed_unused_for_test};

    let vault = |code: &str, retryable: bool| {
        Answer::Vault(ConsentError::Secret {
            code: code.into(),
            retryable,
            vault_message: None,
            vault_detail: None,
        })
    };
    // The attempt is 2 if the same one goes on, and 3 if a new one took its
    // place because the vault may have prepared something for the old one.
    let ends = (CardState::Refused, 2);
    let same = (CardState::Pending, 2);
    let anew = (CardState::Pending, 3);
    for (answer, expected, at_vault) in [
        (vault("not_found", false), ends, true),
        (vault("limit_exceeded", false), ends, true),
        (vault("needs_connect", false), ends, true),
        (vault("secret_vault_choice_required", false), ends, true),
        (Answer::TwoVaults, ends, true),
        (vault("vault_locked", true), same, true),
        (vault("pending_limit", true), same, true),
        (
            Answer::Vault(ConsentError::NeverSent("not listed".into())),
            same,
            true,
        ),
        (
            Answer::Vault(ConsentError::Unavailable("no reply".into())),
            anew,
            true,
        ),
        (vault("secret_card_unsupported", false), anew, true),
        (vault("secret_statement_mismatch", false), anew, true),
        (vault("secret_setup_incomplete", false), anew, true),
        (vault("mode_changed", false), anew, true),
        (Answer::Unsupported, anew, true),
        (
            Answer::Approvals(WireError::NeverSent("not up yet".into())),
            same,
            false,
        ),
        (
            Answer::Approvals(WireError::Refused {
                code: "secret_card_unsupported".into(),
                message: "not yet".into(),
            }),
            anew,
            false,
        ),
    ] {
        let door = FakeDoor::new();
        let computer = Computer::new("card-renewal", &door);
        wait_for_the_worker(&computer);
        with_an_expired_card(&computer);
        let store = computer.module.rt.store();
        store.write(|tx| seed_unused_for_test(tx, AGENT)).unwrap();
        let filer = filer(&computer, Arc::new(Peers(answer.clone())));

        let (kind, id, version, card) = filer.cards_to_send().unwrap().remove(0);
        let failure = filer.send_card(kind, &id, version, &card).unwrap_err();
        assert_eq!(failure.at_vault, at_vault, "{answer:?}: {failure:?}");
        let card = computer.module.rt.cards(FLOW).unwrap().remove(0);
        assert_eq!(
            (card.state, card.attempt.unwrap()),
            expected,
            "{answer:?}: {failure:?}"
        );
        assert_eq!(
            filer.cards_to_send().unwrap().len(),
            usize::from(card.state == CardState::Pending),
            "{answer:?}"
        );
        assert_eq!(
            store.read(|conn| read(conn, AGENT)).unwrap(),
            Some(State::Unused)
        );
    }
}
