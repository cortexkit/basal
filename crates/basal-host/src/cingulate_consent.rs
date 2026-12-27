//! Decision and install cards go to consent providers. A stored card keeps its provider for updates,
//! withdrawals and answers even if the daemon catalog later changes. With no
//! provider in the catalog a new card stays pending and is raised again later.
#[cfg(any(test, feature = "test-support"))]
use crate::InstallOutcome;
use crate::core_consent::{CoreConsent, decision_request_for_provider, error};
use crate::transport::{Transport, WireError};
use crate::{Consent, ConsentError, DecisionCard, DecisionPath, DecisionSink, InstallCard};
use serde_json::json;
use std::sync::Arc;

pub struct CingulateConsent {
    transport: Arc<dyn Transport>,
    core: CoreConsent,
}

impl CingulateConsent {
    pub fn new(transport: Arc<dyn Transport>) -> Self {
        Self {
            core: CoreConsent::new(transport.clone()),
            transport,
        }
    }

    pub fn with_polling(mut self) -> Self {
        self.core = self.core.with_polling();
        self
    }

    /// Read and apply settlement pages immediately, without a polling timer.
    /// Saved providers remain pollable when absent from the daemon catalog.
    #[cfg(any(test, feature = "test-support"))]
    pub fn poll_once(&self) -> Result<(), ConsentError> {
        self.core.poll_once()
    }
}

impl Consent for CingulateConsent {
    fn supports_card_presence(&self, provider: &str) -> bool {
        self.core.supports_card_presence(provider)
    }

    fn supports_entry_statement_cards(&self, provider: &str) -> bool {
        self.core.supports_entry_statement_cards(provider)
    }

    fn supports_fleet_statement_cards(&self, provider: &str) -> bool {
        self.core.supports_fleet_statement_cards(provider)
    }

    fn supports_flow_install_grants(&self, provider: &str) -> bool {
        self.core.supports_flow_install_grants(provider)
    }

    fn set_machine_id(&self, machine_id: &str) {
        self.core.set_machine_id(machine_id);
    }

    fn bind_restore_store(&self, store_id: Option<&str>) -> Result<(), ConsentError> {
        self.core.bind_restore_store(store_id)
    }

    fn install_catalog(&self) -> Result<(String, Vec<serde_json::Value>), ConsentError> {
        self.core.install_catalog()
    }

    fn prepare_install_statement(
        &self,
        flow: &serde_json::Value,
        secret: &serde_json::Value,
        connect_ref: Option<&str>,
    ) -> Result<crate::consent::PreparedStatement, ConsentError> {
        self.core
            .prepare_install_statement(flow, secret, connect_ref)
    }

    fn file_install(
        &self,
        provider: &str,
        request: &serde_json::Value,
        local_card: &InstallCard,
    ) -> Result<String, crate::transport::WireError> {
        self.core.file_install(provider, request, local_card)
    }

    #[cfg(any(test, feature = "test-support"))]
    fn raise(&self, card: &InstallCard) -> Result<InstallOutcome, ConsentError> {
        self.core.raise(card)
    }

    fn decision_path(&self) -> Result<DecisionPath, ConsentError> {
        let catalog = self.transport.catalog().map_err(error)?;
        let modules = catalog["modules"]
            .as_array()
            .ok_or_else(|| ConsentError::Unavailable("catalog modules missing".into()))?;
        for module in modules {
            if module["capabilities"]["provides"]
                .as_array()
                .is_some_and(|caps| caps.iter().any(|c| c == "consent/v1"))
            {
                let provider = module["module_id"]
                    .as_str()
                    .filter(|s| !s.trim().is_empty())
                    .ok_or_else(|| {
                        ConsentError::Unavailable("consent provider identity missing".into())
                    })?;
                return Ok(DecisionPath::Consent(provider.to_owned()));
            }
        }
        Err(ConsentError::Unavailable(
            "no provider advertises consent/v1".into(),
        ))
    }

    fn raise_decision_on(
        &self,
        path: &DecisionPath,
        card: &DecisionCard,
    ) -> Result<String, ConsentError> {
        let DecisionPath::Consent(provider) = path;
        // Validate the full decision body even though Cingulate stores it opaquely.
        let request = decision_request_for_provider(
            card,
            self.core.supports_card_no_answer(provider),
            self.core.restore_store(),
        )?;
        // The engine records the decision's endpoint before calling this method.
        // Wake the shared answer poller before sending: a lost reply must not
        // leave those durable pending cards unpolled.
        self.core.raised();
        let reply = self
            .transport
            .management(provider, "consent.request", request)
            .map_err(error)?;
        let id = reply["elicitation_id"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| ConsentError::Unavailable("missing elicitation id".into()))?
            .to_owned();
        Ok(id)
    }

    fn withdraw_decision_on(&self, path: &DecisionPath, id: &str) -> Result<(), ConsentError> {
        let DecisionPath::Consent(provider) = path;
        let reply = match self.transport.management(
            provider,
            "consent.withdraw",
            json!({"elicitation_id":id}),
        ) {
            Ok(reply) => reply,
            Err(
                WireError::Refused { code, message }
                | WireError::RefusedDetails { code, message, .. },
            ) => {
                return Err(ConsentError::WithdrawalRefused { code, message });
            }
            Err(e) => return Err(error(e)),
        };
        if reply["withdrawn"].as_bool().is_none()
            && !matches!(
                reply["state"].as_str(),
                Some("withdrawn" | "answered" | "expired")
            )
        {
            return Err(ConsentError::Unavailable(
                "withdrawal returned no settled card".into(),
            ));
        }
        Ok(())
    }

    fn answers_read(&self, path: &DecisionPath) -> bool {
        self.core.answers_read(path)
    }

    fn attach(&self, sink: Arc<dyn DecisionSink>) {
        self.core.attach(sink);
    }

    fn card_settled(&self) {
        self.core.card_settled();
    }

    fn card_settled_on(&self, path: DecisionPath) {
        self.core.card_settled_on(path);
    }

    fn card_notices_lost(&self) {
        self.core.card_notices_lost();
    }
}

#[cfg(test)]
#[path = "cingulate_consent_tests.rs"]
mod tests;
