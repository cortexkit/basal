//! Read the JetStream pull consumer `m_basal`, which ck-bus provisions on the
//! event stream. This reader never creates or modifies the stream or consumer.
use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};
use std::time::{Duration, Instant};

use async_nats::jetstream::{self, consumer::PullConsumer};
use basal_core::{
    Runtime,
    events::{Notice, Report, parse_subject, parse_subject_identity},
};
use basal_host::{Catalog, Consent, transport::Transport};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use cortexkit_bus_naming::AccountNames;
use cortexkit_bus_nats::{ConnectConfig, NatsConnection, NatsConnectionState};
use cortexkit_bus_trait::{ContentDigest, Register, Stream};
use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::catalog_consumer::{INSTALL_MARKER_KEY, follow_install_markers, recheck_after_startup};

mod mail;
mod malformed;
pub use mail::{MailBatch, MailHint, MailSignals, MailWait};
use malformed::{DecodeError, MalformedNotices};

pub const BATCH: usize = 32;
const PULL_WAIT: Duration = Duration::from_secs(60);
const BACKLOG_REFRESH: Duration = Duration::from_secs(60);
const BUS_OUTAGE_GRACE: Duration = Duration::from_secs(60);
const DURABLE: &str = "m_basal";
// cortexkit-bus-nats reserves these for the transport id and SHA-256 body digest.
// Its private codec does not export their names, so batch decoding names them here.
const MESSAGE_ID: &str = "Nats-Msg-Id";
const CONTENT_DIGEST: &str = "Ck-Content-Digest";
const EVENT_KEY: &str = "event_key";

#[derive(Debug, Clone, Default, Serialize)]
pub struct Health {
    pub skipped_before_install: u64,
    pub filtered_out: u64,
    pub stale_dropped: u64,
    pub connected: bool,
    /// When the reader last went from connected to not connected, in Unix
    /// milliseconds; `None` while connected. The planned reconnect before each
    /// bus credential expires is down for well under a second, so diagnostics
    /// use this to tell that apart from an outage.
    pub disconnected_since_ms: Option<i64>,
    pub error: Option<String>,
    #[serde(skip)]
    pub(crate) service: ServiceHealth,
    pub retry_in_ms: u64,
    /// Estimated pending plus delivered-but-unacknowledged notices: sampled
    /// before a nonempty batch or every 60 seconds at idle, then reduced by
    /// successfully committed/acknowledged notices. Poll failures retain the
    /// estimate; arrivals between polls can make it stale. Not a liveness probe.
    pub backlog: u64,
    pub batches: u64,
    /// Deliveries accepted by the bound consumer's subscription check.
    pub notices: u64,
    pub admitted: u64,
    pub queued: u64,
    pub overflow: u64,
    /// In-subscription notices basal could not decode: for example, inline
    /// notices relevant to a flow, invalid subjects or headers, or undeclared
    /// versions. Also counts invalid control notices: a result from an earlier
    /// call is ready, a consent card has settled, or a flow install has changed.
    /// Reader-scoped wakes addressed to other readers are ignored.
    pub malformed: u64,
    /// Inline events with no cached enabled flow subscription, ignored by the reader.
    pub inline_skipped: u64,
    /// Pull deliveries rejected before decoding because their ACK metadata or
    /// subject did not match the bound consumer. They are never acknowledged.
    pub off_subscription: u64,
    pub first_batch_notices: Option<usize>,
    /// Processing time after the first notices arrive, including the backlog
    /// poll and durable commit, but not the preceding idle pull wait.
    pub first_batch_elapsed_ms: Option<u64>,
    pub first_batch_oldest_age_ms: Option<i64>,
    /// The last lifecycle-event publish failure, cleared by the next pass that
    /// publishes without error. Publishing never stops event delivery.
    pub outbox_error: Option<String>,
    #[cfg(any(test, feature = "test-support"))]
    #[serde(skip)]
    pub outbox_passes_for_test: u64,
    #[cfg(any(test, feature = "test-support"))]
    #[serde(skip)]
    pub pull_requests_for_test: u64,
    #[cfg(any(test, feature = "test-support"))]
    #[serde(skip)]
    pub backlog_polls_for_test: u64,
    #[cfg(any(test, feature = "test-support"))]
    #[serde(skip)]
    pub disconnect_wakes_for_test: u64,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct ServiceHealth {
    bus_disconnected: Option<(Instant, i64)>,
    pub(crate) reader_error: bool,
}

impl ServiceHealth {
    pub(crate) fn bus_unreachable_since_ms(&self, now: Instant) -> Option<i64> {
        let (since, since_ms) = self.bus_disconnected?;
        (now.duration_since(since) >= BUS_OUTAGE_GRACE).then_some(since_ms)
    }

    /// How long the bus has been unreachable, once the outage has lasted past
    /// the grace period; the same condition as `bus_unreachable_since_ms`.
    pub(crate) fn bus_unreachable_for(&self, now: Instant) -> Option<Duration> {
        let (since, _) = self.bus_disconnected?;
        let outage = now.duration_since(since);
        (outage >= BUS_OUTAGE_GRACE).then_some(outage)
    }
}

impl Health {
    /// Record the reader as not connected, keeping the start of an outage that
    /// is already under way.
    fn mark_down(&mut self) {
        self.connected = false;
        self.disconnected_since_ms.get_or_insert_with(now_ms);
    }

    fn finish_session(
        &mut self,
        result: Result<(), SessionError>,
        stopped: bool,
        retry_in_ms: u64,
        now: Instant,
        timestamp_ms: i64,
    ) {
        self.mark_down();
        // A successful rotation ends the old session without starting an outage.
        // Failed retries keep the time of the first loss until a connection succeeds.
        if stopped {
            self.service.bus_disconnected = None;
        } else if matches!(result, Err(SessionError::Bus(_))) {
            self.service
                .bus_disconnected
                .get_or_insert((now, timestamp_ms));
        }
        self.service.reader_error = !stopped && matches!(result, Err(SessionError::Reader(_)));
        self.error = result.err().map(SessionError::into_message);
        self.retry_in_ms = retry_in_ms;
    }

    fn observe_bus_state(&mut self, state: &NatsConnectionState) {
        if matches!(state, NatsConnectionState::Connected) {
            self.service.bus_disconnected = None;
        }
    }
}

pub struct Reader {
    health: Arc<Mutex<Health>>,
    stop: Arc<AtomicBool>,
    cancel: Arc<tokio::sync::Notify>,
    thread: Option<std::thread::JoinHandle<()>>,
}

// Clear connection health during unwinding as well as ordinary reader exit,
// before the supervisor has a chance to observe the stopped reader.
struct ReaderStopped<'a>(&'a Mutex<Health>, &'a AtomicBool);

impl Drop for ReaderStopped<'_> {
    fn drop(&mut self) {
        let mut h = self.0.lock().unwrap_or_else(|p| p.into_inner());
        h.mark_down();
        let stopped = self.1.load(Ordering::Acquire);
        if stopped {
            h.service.bus_disconnected = None;
        }
        h.service.reader_error = !stopped;
        h.error = Some("reader stopped".into());
    }
}

/// Runs the reader again whenever it stops. `notices_lost` is told each time,
/// because no notice arrives until the next one reads.
fn supervise(
    health: Arc<Mutex<Health>>,
    stop: Arc<AtomicBool>,
    notices_lost: impl Fn(),
    mut run: impl FnMut(),
) {
    let mut delay = 250u64;
    while !stop.load(Ordering::Acquire) {
        let result = catch_unwind(AssertUnwindSafe(|| {
            let _stopped = ReaderStopped(&health, &stop);
            run();
        }));
        let reason = match result {
            Ok(()) => "reader stopped: loop exited".into(),
            Err(panic) => {
                let reason = panic
                    .downcast_ref::<String>()
                    .map(String::as_str)
                    .or_else(|| panic.downcast_ref::<&str>().copied())
                    .unwrap_or("unknown panic");
                format!("reader stopped: panic: {reason}")
            }
        };
        {
            let mut h = health.lock().unwrap_or_else(|p| p.into_inner());
            h.mark_down();
            h.error = Some(reason);
            h.retry_in_ms = delay;
        }
        if !stop.load(Ordering::Acquire) {
            notices_lost();
        }
        let until = Instant::now() + Duration::from_millis(delay);
        while !stop.load(Ordering::Acquire) && Instant::now() < until {
            std::thread::sleep(Duration::from_millis(25));
        }
        delay = (delay * 2).min(30_000);
    }
}

async fn until_cancelled(cancel: &tokio::sync::Notify, work: impl Future<Output = ()>) {
    // Synchronous SQLite work finishes its poll (and transaction) before this
    // select can observe shutdown. Dropping an async bus wait cannot cut it.
    tokio::select! {
        biased;
        _ = cancel.notified() => {},
        _ = work => {},
    }
}

async fn until_disconnected(state: &mut tokio::sync::watch::Receiver<NatsConnectionState>) {
    // Check the current value as well as later changes: a disconnect during
    // setup must not be lost before the session starts waiting. Unknown future
    // states and a closed watch also end the session rather than claiming health.
    let _ = state
        .wait_for(|state| !matches!(state, NatsConnectionState::Connected))
        .await;
}

impl Reader {
    pub fn start(rt: Runtime, transport: Arc<dyn Transport>) -> Self {
        Self::start_with_custody(rt, transport, None, None)
    }

    pub fn start_with_custody(
        rt: Runtime,
        transport: Arc<dyn Transport>,
        custody: Option<basal_core::codemode::supervisor::Supervisor>,
        consent: Option<Arc<dyn Consent>>,
    ) -> Self {
        Self::start_with_catalog(rt, transport, custody, consent, None)
    }

    pub(crate) fn start_with_catalog(
        rt: Runtime,
        transport: Arc<dyn Transport>,
        custody: Option<basal_core::codemode::supervisor::Supervisor>,
        consent: Option<Arc<dyn Consent>>,
        catalog: Option<Arc<crate::catalog_consumer::Wake>>,
    ) -> Self {
        Self::start_with_wakes(
            rt,
            transport,
            custody,
            ReaderWakes {
                consent,
                catalog,
                mail: None,
            },
        )
    }

    /// Also listen for private Mail invalidations on this reader's bus session.
    /// The caller owns the inbox and decides when to read the authoritative state.
    pub fn start_with_mail(
        rt: Runtime,
        transport: Arc<dyn Transport>,
        custody: Option<basal_core::codemode::supervisor::Supervisor>,
        consent: Option<Arc<dyn Consent>>,
        mail: Arc<MailSignals>,
    ) -> Self {
        Self::start_with_wakes(
            rt,
            transport,
            custody,
            ReaderWakes {
                consent,
                catalog: None,
                mail: Some(mail),
            },
        )
    }

    fn start_with_wakes(
        rt: Runtime,
        transport: Arc<dyn Transport>,
        custody: Option<basal_core::codemode::supervisor::Supervisor>,
        wakes: ReaderWakes,
    ) -> Self {
        let health = Arc::new(Mutex::new(Health::default()));
        let stop = Arc::new(AtomicBool::new(false));
        let cancel = Arc::new(tokio::sync::Notify::new());
        let thread_health = health.clone();
        let thread_stop = stop.clone();
        let thread_cancel = cancel.clone();
        let thread = std::thread::spawn(move || {
            let _stopped = ReaderStopped(&thread_health, &thread_stop);
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .expect("event reader runtime");
            if let Some(wake) = &wakes.catalog {
                runtime.spawn(recheck_after_startup(wake.clone()));
            }
            let mut diagnostics = ReaderDiagnostics::default();
            runtime.spawn(malformed::summarize_periodically(
                diagnostics.malformed.clone(),
            ));
            let notices_lost = || {
                if let Some(consent) = &wakes.consent {
                    consent.card_notices_lost();
                }
            };
            supervise(
                thread_health.clone(),
                thread_stop.clone(),
                notices_lost,
                || {
                    runtime.block_on(until_cancelled(
                        &thread_cancel,
                        reader_loop(
                            rt.clone(),
                            custody.clone(),
                            &wakes,
                            transport.clone(),
                            thread_health.clone(),
                            thread_stop.clone(),
                            &mut diagnostics,
                        ),
                    ));
                },
            );
        });
        Self {
            health,
            stop,
            cancel,
            thread: Some(thread),
        }
    }

    pub fn health(&self) -> Health {
        self.health
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }
}

impl Drop for Reader {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        self.cancel.notify_one();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

fn now_ms() -> i64 {
    i64::try_from(basal_proto::util::unix_millis()).unwrap_or(i64::MAX)
}

#[derive(Clone, Deserialize)]
struct Credential {
    jwt: String,
    exp: i64,
    acct: String,
    inbox_prefix: String,
    server_url: String,
    credential_public: String,
    spawn_generation: u64,
    credential_epoch: u64,
}

enum SessionError {
    Bus(String),
    Reader(String),
}

impl SessionError {
    fn into_message(self) -> String {
        match self {
            Self::Bus(message) | Self::Reader(message) => message,
        }
    }
}

impl From<String> for SessionError {
    fn from(message: String) -> Self {
        Self::Bus(message)
    }
}

impl From<&str> for SessionError {
    fn from(message: &str) -> Self {
        Self::Bus(message.into())
    }
}

impl Credential {
    fn validate(&self) -> Result<(), String> {
        AccountNames::derive(&self.acct).map_err(|e| e.to_string())?;
        let config = ConnectConfig::new(&self.credential_public).map_err(|e| e.to_string())?;
        let port = self
            .server_url
            .strip_prefix("nats://127.0.0.1:")
            .and_then(|p| p.parse::<u16>().ok())
            .filter(|p| *p > 0);
        if port.is_none()
            || self.exp <= now_ms() / 1000
            || config.inbox_prefix() != self.inbox_prefix
        {
            return Err("invalid or expired ckbus credential".into());
        }
        Ok(())
    }
}

async fn credential_call(
    transport: Arc<dyn Transport>,
    method: &'static str,
    params: Value,
) -> Result<Value, SessionError> {
    tokio::task::spawn_blocking(move || {
        transport
            .management("ckbus", method, params)
            .map_err(|e| SessionError::Bus(format!("ckbus {method}: {e:?}")))
    })
    .await
    .map_err(|e| SessionError::Reader(format!("reader stopped: credential worker {e}")))?
}

/// Renews the last credential, or asks for a fresh one if there is none or the
/// last one can't go on.
async fn credential(
    transport: Arc<dyn Transport>,
    last: &mut Option<Credential>,
) -> Result<Credential, SessionError> {
    let value = if let Some(prior) = last.clone() {
        match credential_call(
            transport.clone(),
            "ckbus.credential_renew",
            json!({"credential_public":prior.credential_public}),
        )
        .await
        {
            Ok(value) => {
                if value["credential_public"] != prior.credential_public
                    || value["spawn_generation"].as_u64() != Some(prior.spawn_generation)
                    || value["credential_epoch"].as_u64() != Some(prior.credential_epoch)
                {
                    return Err("ckbus renewal changed credential identity".into());
                }
                let exp = value["exp"].as_i64().ok_or("renewal expiry missing")?;
                if exp > prior.exp {
                    let mut renewed = prior;
                    renewed.jwt = value["jwt"].as_str().ok_or("renewal JWT missing")?.into();
                    renewed.exp = exp;
                    renewed.validate()?;
                    return Ok(renewed);
                }
                // The bus counts from the present, so the clock was put back
                // since the last credential. Every renewal would end too early
                // until the clock has caught up. Forget that credential, also
                // if the request for a fresh one fails.
                *last = None;
                credential_call(transport, "ckbus.credential", json!({})).await?
            }
            Err(SessionError::Bus(e))
                if e.contains("ckbus_credential_superseded")
                    || e.contains("ckbus_credential_revoked") =>
            {
                credential_call(transport, "ckbus.credential", json!({})).await?
            }
            Err(e) => return Err(e),
        }
    } else {
        credential_call(transport, "ckbus.credential", json!({})).await?
    };
    let credential: Credential = serde_json::from_value(value).map_err(|e| e.to_string())?;
    credential.validate()?;
    Ok(credential)
}

async fn connect(
    transport: Arc<dyn Transport>,
    credential: &Credential,
) -> Result<NatsConnection, String> {
    let key = credential.credential_public.clone();
    let jwt = credential.jwt.clone();
    let options = async_nats::ConnectOptions::with_auth_callback(move |nonce| {
        let transport = transport.clone();
        let key = key.clone();
        let jwt = jwt.clone();
        async move {
            let value = credential_call(
                transport,
                "ckbus.nonce_sign",
                json!({"credential_public":key,"nonce_b64":STANDARD.encode(nonce)}),
            )
            .await
            .map_err(|error| async_nats::AuthError::new(error.into_message()))?;
            let signature = value["signature_b64"]
                .as_str()
                .ok_or_else(|| async_nats::AuthError::new("signature missing"))?;
            let signature = STANDARD
                .decode(signature)
                .map_err(|e| async_nats::AuthError::new(e.to_string()))?;
            if signature.len() != 64 {
                return Err(async_nats::AuthError::new("signature must be 64 bytes"));
            }
            let mut auth = async_nats::Auth::new();
            auth.jwt = Some(jwt);
            auth.signature = Some(signature);
            Ok(auth)
        }
    })
    // The reader session owns reconnects for both intake and publishing.
    // async-nats gives up once attempts exceed max_reconnects, and `0`
    // means unlimited, so `1` is the smallest working bound: the client
    // makes one immediate retry, then its task ends and the state watch
    // stays Disconnected. The session replaces the connection with a fresh
    // credential instead of leaving the old client retrying with its old one.
    .max_reconnects(1)
    .connection_timeout(Duration::from_secs(2));
    NatsConnection::connect(
        &credential.server_url,
        options,
        ConnectConfig::new(&credential.credential_public).map_err(|e| e.to_string())?,
    )
    .await
    .map_err(|e| e.to_string())
}

/// Only bind the pre-existing durable. Basal has no authority to provision or
/// change a named consumer, including when the stream or durable is absent.
pub async fn bind(connection: &NatsConnection, stream: &str) -> Result<PullConsumer, String> {
    jetstream::new(connection.client())
        .get_consumer_from_stream(DURABLE, stream)
        .await
        .map_err(|e| e.to_string())
}

pub fn decode(message: &jetstream::Message, catalog: &dyn Catalog) -> Result<Notice, String> {
    decode_flow_notice(message, catalog).map_err(|error| error.detail.into_owned())
}

fn decode_flow_notice(
    message: &jetstream::Message,
    catalog: &dyn Catalog,
) -> Result<Notice, DecodeError> {
    // Flow bodies must be fetched under the flow's own scope so the publisher
    // can check access; an inline body would bypass that check for subscribers.
    if !message.payload.is_empty() {
        return Err(DecodeError::new(
            "inline_body",
            "event notice carries a body",
        ));
    }
    decode_metadata(message, catalog, false)
}

/// Whether `id` is `base`, or `base` with a further part behind a dot. A
/// publisher announces one event several times that way, for example once for each
/// project it belongs to, with other headers. The event key stays the same, so a
/// flow that accepts more than one of them still runs once.
fn is_transport_id(id: &str, base: &str) -> bool {
    id.strip_prefix(base)
        .is_some_and(|rest| rest.is_empty() || (rest.len() > 1 && rest.starts_with('.')))
}

fn decode_metadata(
    message: &jetstream::Message,
    catalog: &dyn Catalog,
    inline_control: bool,
) -> Result<Notice, DecodeError> {
    let headers = message
        .headers
        .as_ref()
        .ok_or_else(|| DecodeError::new("missing_headers", "notice headers absent"))?;
    let get = |name: &'static str, class| {
        headers
            .get_last(name)
            .map(|v| v.as_str().to_owned())
            .ok_or_else(|| DecodeError::new(class, format!("notice {name} absent")))
    };
    // Control bodies are for basal itself, not subscribing flows. Inline bodies
    // need no digest, but a supplied digest must match; empty claim-check notices
    // still require their digest to identify the publisher's stored body.
    let digest = if inline_control && !message.payload.is_empty() {
        get(CONTENT_DIGEST, "missing_digest")
            .unwrap_or_else(|_| ContentDigest::of_bytes(&message.payload).to_string())
    } else {
        get(CONTENT_DIGEST, "missing_digest")?
    };
    // Notices accept bare lowercase hex or `sha256:<lowercase hex>`, as
    // described in docs/script.md. Retain the exact notice spelling here;
    // body verification strips only that prefix and requires bare reply hex.
    let hex = basal_core::events::digest_hex(&digest)
        .ok_or_else(|| DecodeError::new("invalid_digest", "invalid notice digest"))?;
    hex.parse::<ContentDigest>()
        .map_err(|e| DecodeError::new("invalid_digest", e.to_owned()))?;
    let mut labels = BTreeMap::new();
    for (name, values) in headers.iter() {
        let name: &str = name.as_ref();
        if !name.eq_ignore_ascii_case(MESSAGE_ID)
            && !name.eq_ignore_ascii_case(CONTENT_DIGEST)
            && let Some(value) = values.last()
        {
            labels.insert(name.to_owned(), value.as_str().to_owned());
        }
    }
    let published_at_ms = i64::try_from(
        message
            .info()
            .map_err(|e| DecodeError::new("invalid_delivery_metadata", e.to_string()))?
            .published
            .unix_timestamp_nanos()
            .div_euclid(1_000_000),
    )
    .map_err(|e| DecodeError::new("invalid_publish_time", e.to_string()))?;
    let mut notice = Notice {
        subject: message.subject.to_string(),
        event_key: get(MESSAGE_ID, "missing_message_id")?,
        digest,
        headers: labels,
        published_at_ms,
    };
    let (_, _, version) = notice
        .subject_identity()
        .map_err(|e| DecodeError::new("invalid_subject", e.to_string()))?;
    // Versions beyond v1 use distinct transport ids so stream-wide
    // deduplication does not suppress another version of the same event.
    // Only the bare key in the header can resolve the stored body.
    if version != 1 {
        let id = std::mem::replace(&mut notice.event_key, get(EVENT_KEY, "missing_event_key")?);
        if !is_transport_id(&id, &format!("{}.v{version}", notice.event_key)) {
            return Err(DecodeError::new(
                "message_id_mismatch",
                "versioned notice transport id does not match event_key",
            ));
        }
    } else if let Some(key) = notice.headers.get(EVENT_KEY)
        && is_transport_id(&notice.event_key, key)
    {
        notice.event_key = key.clone();
    }
    let (module, name, version) = notice
        .identity()
        .map_err(|e| DecodeError::new("invalid_event_key", e.to_string()))?;
    // Only a listed module that leaves this version out makes the notice
    // malformed. A malformed notice is acknowledged and never sent again, so a
    // publisher that is still starting, or a catalog that cannot be read, must
    // not decide here. Admission matches the exact version, and a run waits for
    // a module that is not back yet when it fetches the body.
    if version != 1 && catalog.event_undeclared(module, name, version) {
        return Err(DecodeError::new(
            "undeclared_version",
            "undeclared event version",
        ));
    }
    notice
        .target_flow()
        .map_err(|e| DecodeError::new("missing_flow_id", e.to_string()))?;
    Ok(notice)
}

// A late-result wake only says "read the feed": the result itself comes from
// `late_results`. The tool-provider crate's LateResultReady decoder ignores
// unknown members; neither the call key nor the outcome settles a call without
// fetching its feed entry.
use cortexkit_role_tool_provider::LateResultReady;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CardSettled {
    elicitation_id: String,
    #[serde(rename = "feed")]
    _feed: AnswerFeed,
    #[serde(rename = "seq")]
    _seq: std::num::NonZeroU64,
}

#[derive(Deserialize)]
enum AnswerFeed {
    #[serde(rename = "answers")]
    Answers,
}

pub(crate) fn wake_settled_cards(
    rt: &Runtime,
    consent: &dyn Consent,
    ids: &[String],
) -> basal_core::Result<()> {
    for id in ids {
        if rt.catalog_answer_may_need_cleanup("cingulate", id)? {
            // A late approval can issue a grant even after the last open
            // card closed. Read this provider once from Basal's saved cursor.
            consent.card_settled_on(basal_host::DecisionPath::Consent("cingulate".into()));
            return Ok(());
        }
    }
    if !ids.is_empty() {
        consent.card_settled();
    }
    Ok(())
}

fn control_payload<T: serde::de::DeserializeOwned>(
    message: &jetstream::Message,
    catalog: &dyn Catalog,
) -> Result<T, String> {
    let notice =
        decode_metadata(message, catalog, true).map_err(|error| error.detail.into_owned())?;
    let digest = basal_core::events::digest_hex(&notice.digest).ok_or("invalid notice digest")?;
    if ContentDigest::of_bytes(&message.payload).to_string() != digest {
        return Err("control notice digest mismatch".into());
    }
    serde_json::from_slice(&message.payload).map_err(|_| "invalid control payload".into())
}

#[cfg(any(test, feature = "test-support"))]
pub fn test_control_payload(
    message: &jetstream::Message,
    catalog: &dyn Catalog,
) -> Result<Value, String> {
    control_payload(message, catalog)
}

pub async fn pull(consumer: &PullConsumer) -> Result<Vec<jetstream::Message>, String> {
    let mut stream = consumer
        .fetch()
        .max_messages(BATCH)
        .expires(Duration::from_secs(1))
        .messages()
        .await
        .map_err(|e| e.to_string())?;
    let mut messages = Vec::new();
    while let Some(message) = stream.next().await {
        messages.push(message.map_err(|e| e.to_string())?);
    }
    Ok(messages)
}

/// Commit all valid notices in one store transaction. Every five seconds while
/// SQLite is busy, tell JetStream the batch is still in progress, extending its
/// redelivery timer. Acknowledge completion only after the transaction commits.
/// `acknowledge=false` leaves committed messages unacknowledged so a test can
/// restart the runtime as if the process crashed between commit and final ack.
pub async fn commit_batch(
    rt: Runtime,
    messages: &[jetstream::Message],
    acknowledge: bool,
) -> Result<Report, String> {
    commit_batch_report(rt, None, None, messages, acknowledge, Default::default())
        .await
        .map(|(report, _)| report)
}

#[cfg(any(test, feature = "test-support"))]
pub async fn commit_batch_with_custody(
    rt: Runtime,
    custody: basal_core::codemode::supervisor::Supervisor,
    messages: &[jetstream::Message],
    acknowledge: bool,
) -> Result<Report, String> {
    commit_batch_report(
        rt,
        Some(custody),
        None,
        messages,
        acknowledge,
        Default::default(),
    )
    .await
    .map(|(report, _)| report)
}

#[cfg(any(test, feature = "test-support"))]
pub async fn commit_batch_with_consent(
    rt: Runtime,
    consent: Arc<dyn Consent>,
    messages: &[jetstream::Message],
    acknowledge: bool,
) -> Result<(Report, usize), String> {
    commit_batch_report(
        rt,
        None,
        Some(consent),
        messages,
        acknowledge,
        Default::default(),
    )
    .await
    .map(|(report, counts)| (report, counts.malformed))
}

#[derive(Default)]
struct DecodeCounts {
    malformed: usize,
    inline_skipped: usize,
}
type CommitResult = Result<(Report, DecodeCounts), String>;

async fn commit_batch_report(
    rt: Runtime,
    custody: Option<basal_core::codemode::supervisor::Supervisor>,
    consent: Option<Arc<dyn Consent>>,
    messages: &[jetstream::Message],
    acknowledge: bool,
    malformed_notices: Arc<Mutex<MalformedNotices>>,
) -> Result<(Report, DecodeCounts), String> {
    let owned_messages = messages.to_vec();
    // Decoding consults the synchronous daemon catalog. Keep it with SQLite
    // admission on the blocking pool, while the async task sends progress acks.
    let mut commit = tokio::task::spawn_blocking(move || -> CommitResult {
        let mut notices = Vec::new();
        let mut counts = DecodeCounts::default();
        let mut settled_ids = Vec::new();
        for m in &owned_messages {
            if let Ok(subject) = parse_subject(&m.subject) {
                if let Some(reader) = subject.reader.as_deref() {
                    if reader == "basal"
                        && subject.event == "late_result_ready"
                        && subject.version == 1
                    {
                        match control_payload::<LateResultReady>(m, rt.catalog()) {
                            Ok(_) => {
                                if let Some(custody) = &custody {
                                    custody.late_result_ready(&subject.module);
                                }
                            }
                            Err(reason) => {
                                counts.malformed += 1;
                                tracing::warn!(target:"events", subject=%m.subject, %reason, "refusing malformed late-result wake before acknowledgement");
                            }
                        }
                    }
                    if reader == "basal"
                        && subject.module == "cingulate"
                        && subject.event == "card_settled"
                        && subject.version == 1
                    {
                        match control_payload::<CardSettled>(m, rt.catalog()) {
                            Ok(pointer) => settled_ids.push(pointer.elicitation_id),
                            Err(reason) => {
                                counts.malformed += 1;
                                tracing::warn!(target:"events", subject=%m.subject, %reason, "refusing malformed card-settled wake before acknowledgement");
                            }
                        }
                    }
                    continue;
                }
                // Basal's own inline publications are messages for peer
                // modules, not flow triggers. Acknowledge them without counting
                // them as malformed notices.
                if subject.module == "basal"
                    && subject.version == 1
                    && matches!(
                        subject.event.as_str(),
                        "flow_owner_notice"
                            | "attribution_fact"
                            | basal_core::bus_outbox::FLOW_COPY_CHANGED
                            | basal_core::owner_cards::OWNER_CARDS
                    )
                {
                    continue;
                }
            }
            // Parse the subject before decoding so a body error still leaves the event identity
            // available to check whether the malformed notice could matter to a consumer.
            let identity = parse_subject_identity(&m.subject).ok();
            match decode_flow_notice(m, rt.catalog()) {
                Ok(notice) => notices.push(notice),
                Err(error) => {
                    // An inline payload cannot trigger a flow: subscribers must fetch
                    // the body under their own scope. Only suppress it when the cached
                    // subscription lookup confirms no enabled flow needs the event.
                    let inline_relevant = (error.class == "inline_body").then(|| {
                        identity.is_none_or(|(module, name, _)| {
                            rt.has_enabled_event_subscription(module, name)
                                .unwrap_or(true)
                        })
                    });
                    let recorded = basal_proto::util::lock(&malformed_notices)
                        .record_or_skip_inline(
                            identity,
                            error.class,
                            inline_relevant == Some(false),
                        );
                    match recorded {
                        None => counts.inline_skipped += 1,
                        Some(first) => {
                            counts.malformed += 1;
                            if first {
                                malformed::log_first(
                                    &rt,
                                    identity,
                                    &m.subject,
                                    error,
                                    inline_relevant,
                                );
                            }
                        }
                    }
                }
            }
        }
        // A batch can cover several settled cards; one reread covers all of
        // them from the reader's own cursor, without trusting the pointer seq.
        if let Some(consent) = &consent {
            wake_settled_cards(&rt, consent.as_ref(), &settled_ids)
                .map_err(|error| error.to_string())?;
        }
        if notices.is_empty() {
            return Ok((Report::default(), counts));
        }
        let report = rt.admit_events(&notices).map_err(|e| e.to_string())?;
        Ok((report, counts))
    });
    let mut progress = tokio::time::interval_at(
        tokio::time::Instant::now() + Duration::from_secs(5),
        Duration::from_secs(5),
    );
    let report = loop {
        tokio::select! {
            result = &mut commit => break result.map_err(|e| format!("reader stopped: batch worker {e}"))??,
            _ = progress.tick() => {
                for message in messages { message.ack_with(jetstream::AckKind::Progress).await.map_err(|e| e.to_string())?; }
            }
        }
    };
    if acknowledge {
        for message in messages {
            message.double_ack().await.map_err(|e| e.to_string())?;
        }
    }
    Ok(report)
}

/// Publish only immutable, committed outbox rows. Either a fresh receipt or a
/// duplicate acknowledges the same body; errors keep the row for durable retry.
pub async fn publish_outbox(
    rt: &Runtime,
    connection: &NatsConnection,
    account: &str,
) -> Result<usize, String> {
    publish_outbox_pass(rt, connection, account)
        .await
        .map_err(|error| error.message)
}

struct OutboxError {
    message: String,
    retry_unavailable: bool,
}

impl From<basal_core::CoreError> for OutboxError {
    fn from(error: basal_core::CoreError) -> Self {
        Self {
            retry_unavailable: matches!(
                error,
                basal_core::CoreError::Store(_) | basal_core::CoreError::Cut
            ),
            message: error.to_string(),
        }
    }
}

impl From<String> for OutboxError {
    fn from(message: String) -> Self {
        Self {
            message,
            retry_unavailable: false,
        }
    }
}

async fn publish_outbox_pass(
    rt: &Runtime,
    connection: &NatsConnection,
    account: &str,
) -> Result<usize, OutboxError> {
    let names = AccountNames::derive(account).map_err(|e| e.to_string())?;
    let stream = connection.stream(&names.streams().event);
    let lifecycle = rt.pending_template_events(BATCH)?;
    let versions = rt.pending_version_events(BATCH)?;
    let mut published = 0;
    for event in lifecycle.into_iter().chain(versions) {
        let subject = names
            .event_subject("basal", &event.event_name, 1)
            .map_err(|e| e.to_string())?;
        let mut headers = BTreeMap::from([
            ("flow_id".into(), event.flow_id.clone()),
            ("seq".into(), event.seq.to_string()),
        ]);
        if event.event_name != basal_core::template_events::FLOW_VERSION_CHANGED {
            headers.insert("agent".into(), event.agent_id.clone());
        }
        let receipt = stream
            .publish(
                &subject,
                &event.event_key(),
                ContentDigest::of_bytes(event.body.as_bytes()),
                headers,
            )
            .await;
        match receipt {
            Ok(receipt) => {
                tracing::debug!(target: "events", event_key=%event.event_key(), duplicate=receipt.duplicate(), "lifecycle event acknowledged");
                rt.claim_check_event_published(&event)?;
                published += 1;
            }
            Err(error) => {
                rt.claim_check_event_retry(&event)?;
                return Err(error.to_string().into());
            }
        }
    }
    for event in rt.pending_bus_events(BATCH)? {
        let subject = match event.reader.as_deref() {
            Some(reader) => names.event_subject_with_reader("basal", event.name, 1, reader),
            None => names.event_subject("basal", event.name, 1),
        }
        .map_err(|e| e.to_string())?;
        let mut headers = async_nats::HeaderMap::new();
        headers.insert(MESSAGE_ID, event.message_id.as_str());
        headers.insert(
            CONTENT_DIGEST,
            ContentDigest::of_bytes(event.body.as_bytes())
                .to_string()
                .as_str(),
        );
        let receipt = async {
            jetstream::new(connection.client())
                .publish_with_headers(subject, headers, event.body.clone().into())
                .await
                .map_err(|e| e.to_string())?
                .await
                .map_err(|e| e.to_string())
        }
        .await;
        match receipt {
            Ok(_) => {
                rt.bus_event_published(&event)?;
                published += 1;
            }
            Err(error) => {
                rt.bus_event_retry(&event)?;
                return Err(error.into());
            }
        }
    }
    Ok(published)
}

async fn refresh_backlog(health: &Mutex<Health>, poll: impl Future<Output = Result<u64, String>>) {
    let backlog = match tokio::time::timeout(Duration::from_secs(2), poll).await {
        Ok(Ok(backlog)) => backlog,
        Ok(Err(error)) => {
            tracing::debug!(target: "events", %error, "event backlog poll failed; retaining last value");
            return;
        }
        Err(error) => {
            tracing::debug!(target: "events", %error, "event backlog poll timed out; retaining last value");
            return;
        }
    };
    health.lock().unwrap_or_else(|p| p.into_inner()).backlog = backlog;
}

async fn outbox_loop(
    rt: &Runtime,
    connection: &NatsConnection,
    account: &str,
    health: &Mutex<Health>,
) -> Result<(), String> {
    loop {
        // Drain a prior commit permit before querying. A commit during the pass
        // leaves a permit for the wait below, so no newly committed row is lost.
        let changes = rt.store().overview_changes();
        let changed = changes.outbox_changed();
        tokio::pin!(changed);
        let _ = futures_util::poll!(&mut changed);
        let outbox = publish_outbox_pass(rt, connection, account).await;
        let retry_unavailable = outbox
            .as_ref()
            .err()
            .is_some_and(|error| error.retry_unavailable);
        {
            let mut h = health.lock().unwrap_or_else(|p| p.into_inner());
            #[cfg(any(test, feature = "test-support"))]
            {
                h.outbox_passes_for_test += 1;
            }
            match outbox {
                Ok(_) => h.outbox_error = None,
                Err(error) => {
                    let error = error.message;
                    if h.outbox_error.as_deref() != Some(error.as_str()) {
                        tracing::warn!(target: "events", "lifecycle event publish failed: {error}");
                    }
                    h.outbox_error = Some(error);
                }
            }
        }
        if retry_unavailable {
            // A broken store cannot persist backoff. Ignore commit permits for
            // one second before trying again; the outer cancellation still wins.
            tokio::time::sleep(Duration::from_secs(1)).await;
            continue;
        }
        let next = rt.next_bus_event_at().map_err(|e| e.to_string())?;
        let retry = async {
            match next {
                Some(at) => {
                    tokio::time::sleep(Duration::from_millis(
                        at.saturating_sub(rt.config().clock.now_ms()).max(0) as u64,
                    ))
                    .await
                }
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            _ = changes.outbox_changed() => {},
            _ = retry => {},
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum DeliveryRejection {
    AckOrigin,
    SubjectFilter,
}

impl DeliveryRejection {
    fn reason(self) -> &'static str {
        match self {
            Self::AckOrigin => "ACK metadata does not name the bound stream and durable",
            Self::SubjectFilter => "subject does not match the bound consumer filter",
        }
    }
}

struct DeliveryGuard<'a> {
    stream: &'a str,
    filters: Vec<String>,
    diagnostics: &'a mut ReaderDiagnostics,
}

#[derive(Default)]
struct ReaderDiagnostics {
    warned: BTreeSet<DeliveryRejection>,
    malformed: Arc<Mutex<MalformedNotices>>,
}

impl<'a> DeliveryGuard<'a> {
    async fn bind(
        consumer: &mut PullConsumer,
        stream: &'a str,
        diagnostics: &'a mut ReaderDiagnostics,
    ) -> Result<Self, String> {
        let config = &consumer.info().await.map_err(|e| e.to_string())?.config;
        let mut filters = config.filter_subjects.clone();
        if !config.filter_subject.is_empty() {
            filters.push(config.filter_subject.clone());
        }
        // The event reader's durable is provisioned with a filter. Never
        // accept arbitrary subjects if it disappears; a rebind reads it again.
        if filters.is_empty() {
            return Err(format!("event consumer {DURABLE} has no subject filter"));
        }
        Ok(Self {
            stream,
            filters,
            diagnostics,
        })
    }

    fn rejection(&self, message: &jetstream::Message) -> Option<DeliveryRejection> {
        // Use the same checks as cortexkit-bus-nats's pull cursor, which
        // supports only one in-flight delivery. Basal commits batches.
        if !message
            .info()
            .is_ok_and(|info| info.stream == self.stream && info.consumer == DURABLE)
        {
            return Some(DeliveryRejection::AckOrigin);
        }
        if !self
            .filters
            .iter()
            .any(|filter| subject_matches(filter, &message.subject))
        {
            return Some(DeliveryRejection::SubjectFilter);
        }
        None
    }

    async fn commit_batch(
        &mut self,
        rt: Runtime,
        custody: Option<basal_core::codemode::supervisor::Supervisor>,
        consent: Option<Arc<dyn Consent>>,
        health: &Mutex<Health>,
        mut messages: Vec<jetstream::Message>,
        start: Instant,
    ) -> Result<(), String> {
        let fetched = messages.len();
        messages.retain(|message| {
            let Some(rejection) = self.rejection(message) else {
                return true;
            };
            if self.diagnostics.warned.insert(rejection) {
                tracing::warn!(target: "events", subject=%message.subject, reason=rejection.reason(), "dropping off-subscription delivery");
            }
            // Do not use the rejected delivery's reply subject, even for an
            // ACK: it might belong to a different consumer.
            false
        });
        if messages.len() < fetched {
            health
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .off_subscription += (fetched - messages.len()) as u64;
        }
        if messages.is_empty() {
            return Ok(());
        }

        let oldest = messages
            .iter()
            .filter_map(|m| m.info().ok())
            .map(|i| {
                now_ms()
                    .saturating_sub(i.published.unix_timestamp_nanos().div_euclid(1_000_000) as i64)
            })
            .max();
        let (report, counts) = commit_batch_report(
            rt,
            custody,
            consent,
            &messages,
            true,
            self.diagnostics.malformed.clone(),
        )
        .await?;
        let elapsed = u64::try_from(start.elapsed().as_millis()).unwrap_or(u64::MAX);
        let mut h = health.lock().unwrap_or_else(|p| p.into_inner());
        h.backlog = h.backlog.saturating_sub(messages.len() as u64);
        if h.first_batch_notices.is_none() {
            h.first_batch_notices = Some(messages.len());
            h.first_batch_elapsed_ms = Some(elapsed);
            h.first_batch_oldest_age_ms = oldest;
            tracing::info!(target: "events", notices=messages.len(), elapsed_ms=elapsed, oldest_age_ms=oldest, admitted=report.admitted, queued=report.queued, overflow=report.overflow, "first retained event batch committed");
        }
        h.batches += 1;
        h.notices += messages.len() as u64;
        h.admitted += report.admitted as u64;
        h.queued += report.queued as u64;
        h.overflow += report.overflow as u64;
        h.malformed += counts.malformed as u64;
        h.inline_skipped += counts.inline_skipped as u64;
        h.skipped_before_install += report.skipped_before_install as u64;
        h.filtered_out += report.filtered_out as u64;
        h.stale_dropped += report.stale_dropped as u64;
        Ok(())
    }
}

// NATS `*` matches exactly one token; a terminal `>` needs at least one.
fn subject_matches(filter: &str, subject: &str) -> bool {
    let mut filter = filter.split('.');
    let mut subject = subject.split('.');
    loop {
        match (filter.next(), subject.next()) {
            (Some(">"), Some(_)) => return true,
            (Some("*"), Some(_)) => {}
            (Some(expected), Some(token)) if expected == token => {}
            (None, None) => return true,
            _ => return false,
        }
    }
}

#[cfg(any(test, feature = "test-support"))]
pub async fn commit_fetched_batch_for_test(
    rt: Runtime,
    consumer: &mut PullConsumer,
    stream: &str,
    messages: Vec<jetstream::Message>,
) -> Result<Health, String> {
    let mut diagnostics = ReaderDiagnostics::default();
    let health = Mutex::new(Health::default());
    let mut guard = DeliveryGuard::bind(consumer, stream, &mut diagnostics).await?;
    guard
        .commit_batch(rt, None, None, &health, messages, Instant::now())
        .await?;
    Ok(health.into_inner().unwrap_or_else(|p| p.into_inner()))
}

struct ReaderWakes {
    consent: Option<Arc<dyn Consent>>,
    catalog: Option<Arc<crate::catalog_consumer::Wake>>,
    mail: Option<Arc<MailSignals>>,
}

impl ReaderWakes {
    /// A session that ended with an error took the notices with it. One that
    /// only renews its credential is back at once.
    fn session_ended(&self, session: &Result<(), SessionError>, stopped: bool) {
        if !stopped
            && session.is_err()
            && let Some(consent) = &self.consent
        {
            consent.card_notices_lost();
        }
    }
}

fn catalog_marker(message: &jetstream::Message) -> bool {
    parse_subject(&message.subject).is_ok_and(|subject| {
        subject.module == "entorhinal"
            && subject.event == "changes"
            && subject.version == 1
            && subject
                .reader
                .as_deref()
                .is_none_or(|reader| reader == "basal")
    })
}

async fn reader_loop(
    rt: Runtime,
    custody: Option<basal_core::codemode::supervisor::Supervisor>,
    wakes: &ReaderWakes,
    transport: Arc<dyn Transport>,
    health: Arc<Mutex<Health>>,
    stop: Arc<AtomicBool>,
    diagnostics: &mut ReaderDiagnostics,
) {
    let mut prior = None;
    let mut delay = 250u64;
    while !stop.load(Ordering::Acquire) {
        let session = async {
            let credential = credential(transport.clone(), &mut prior).await?;
            prior = Some(credential.clone());
            let connection = connect(transport.clone(), &credential)
                .await
                .map_err(SessionError::Bus)?;
            let mut connection_state = connection.connection_state();
            health.lock().unwrap_or_else(|p| p.into_inner())
                .observe_bus_state(&connection_state.borrow());
            let names = AccountNames::derive(&credential.acct).map_err(|e| e.to_string())?;
            let catalog_watch = async {
                if let Some(wake) = &wakes.catalog {
                    let bucket = names.module_bucket_name("entorhinal", "changes")
                        .map_err(|e| e.to_string())?;
                    follow_install_markers(wake, async || {
                        connection.register(&bucket).await?.watch(INSTALL_MARKER_KEY).await
                    }).await;
                }
                std::future::pending().await
            };
            let mail_watch = async {
                if let Some(signals) = &wakes.mail {
                    mail::follow(signals, &connection, &names).await;
                }
                // Stopping the Mail inbox must not end the bus session.
                std::future::pending().await
            };
            let work = async {
            let stream = &names.streams().event;
            let mut consumer = bind(&connection, stream).await?;
            let mut guard = DeliveryGuard::bind(&mut consumer, stream, diagnostics).await?;
            {
                let mut h = health.lock().unwrap_or_else(|p| p.into_inner());
                h.connected = true; h.disconnected_since_ms = None; h.error = None; h.retry_in_ms = 0;
                h.service.reader_error = false;
            }
            delay = 250;
            let intake = async {
            let mut refresh_at = tokio::time::Instant::now();
            while !stop.load(Ordering::Acquire) {
                if now_ms() / 1000 >= credential.exp.saturating_sub(60) { break; }
                #[cfg(any(test, feature = "test-support"))]
                { health.lock().unwrap_or_else(|p| p.into_inner()).pull_requests_for_test += 1; }
                let stream = consumer.fetch().max_messages(BATCH).expires(PULL_WAIT).messages().await.map_err(|e| e.to_string())?;
                // Yield the first available notice without waiting for the pull
                // expiry; retain the stream so the rest of the fetch is not lost.
                let mut batches = stream.ready_chunks(BATCH);
                loop {
                let messages = tokio::select! {
                    batch = batches.next() => match batch {
                        Some(batch) => batch.into_iter().collect::<Result<Vec<_>, _>>().map_err(|e| e.to_string())?,
                        None => break,
                    },
                    _ = tokio::time::sleep_until(refresh_at) => Vec::new(),
                };
                let start = Instant::now();
                if !messages.is_empty() || tokio::time::Instant::now() >= refresh_at {
                #[cfg(any(test, feature = "test-support"))]
                { health.lock().unwrap_or_else(|p| p.into_inner()).backlog_polls_for_test += 1; }
                refresh_backlog(&health, async {
                    consumer.info().await
                        .map(|info| info.num_pending.saturating_add(u64::try_from(info.num_ack_pending).unwrap_or(u64::MAX)))
                        .map_err(|e| e.to_string())
                }).await;
                refresh_at = tokio::time::Instant::now() + BACKLOG_REFRESH;
                }
                if messages.is_empty() { continue; }
                // The marker is only a wake; Entorhinal supplies the actual
                // generation and root bytes over the authenticated route.
                if let Some(catalog) = &wakes.catalog && messages.iter().any(catalog_marker) {
                    catalog.marker();
                }
                guard.commit_batch(rt.clone(), custody.clone(), wakes.consent.clone(), &health, messages, start).await?;
                }
            }
            Ok::<_, String>(())
            };
            // Publisher failures keep their durable retries and never stall
            // intake. Shutdown drops both waits only outside SQLite work.
            tokio::select! {
                result = intake => result,
                result = outbox_loop(&rt, &connection, &credential.acct, &health) => result,
            }
            };
            // A disconnect cancels the watches, event intake, and publishing.
            // The next session attaches using its fresh credential.
            tokio::select! {
                biased;
                _ = until_disconnected(&mut connection_state) => {
                    #[cfg(any(test, feature = "test-support"))]
                    { health.lock().unwrap_or_else(|p| p.into_inner()).disconnect_wakes_for_test += 1; }
                    Err(SessionError::Bus("event bus disconnected".into()))
                },
                result = work => result.map_err(SessionError::Reader),
                result = catalog_watch => result,
                result = mail_watch => result,
            }
        }.await;
        wakes.session_ended(&session, stop.load(Ordering::Acquire));
        {
            let mut h = health.lock().unwrap_or_else(|p| p.into_inner());
            h.finish_session(
                session,
                stop.load(Ordering::Acquire),
                delay,
                Instant::now(),
                now_ms(),
            );
            if let Some(error) = &h.error {
                tracing::warn!(target: "events", retry_in_ms=delay, "event reader: {error}");
            }
        }
        if stop.load(Ordering::Acquire) {
            break;
        }
        let until = tokio::time::Instant::now() + Duration::from_millis(delay);
        while !stop.load(Ordering::Acquire) && tokio::time::Instant::now() < until {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        delay = (delay * 2).min(30_000);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use subc_client_rs::{HealthAnswer, HealthReport, HealthStatus};

    fn bus_answer(health: &Health, now: Instant) -> HealthAnswer {
        crate::serve::ready_health(json!({}), None, 0, Some(health.clone()), now).into_answer()
    }

    fn bus_health(health: &Health, now: Instant) -> HealthReport {
        bus_answer(health, now).into_parts().0
    }

    fn assert_cause(answer: &HealthAnswer, expected: Value) {
        assert_eq!(json!(answer.causes()), json!([expected]));
    }

    #[test]
    fn refused_permissions_degrade_health_and_say_how_many_automations() {
        let now = Instant::now();
        let health =
            |refused| crate::serve::ready_health(json!({}), None, refused, None, now).into_answer();
        let healthy = health(0);
        assert_eq!(healthy.report().status, HealthStatus::Ok);
        assert!(healthy.causes().is_none());
        let answer = health(2);
        assert_cause(
            &answer,
            json!({"code": "permissions_refused", "group": "permission", "values": {"count": 2}}),
        );
        let report = answer.report();
        assert_eq!(report.status, HealthStatus::Degraded);
        assert_eq!(
            report.detail.as_deref(),
            Some("scope_attribute_not_permitted")
        );
        assert_eq!(
            report.summary.as_deref(),
            Some(
                "This computer's service refuses the permissions of 2 automations, so they cannot act"
            )
        );
    }

    #[test]
    fn bus_health_stays_ok_until_60_seconds_and_recovers_on_connect() {
        let lost = Instant::now();
        let mut health = Health::default();
        health.finish_session(
            Err(SessionError::Bus("credential request timed out".into())),
            false,
            250,
            lost,
            1_000,
        );
        health.finish_session(
            Err(SessionError::Bus("connection refused".into())),
            false,
            500,
            lost + Duration::from_secs(30),
            31_000,
        );

        let (before, causes) =
            bus_answer(&health, lost + Duration::from_millis(59_999)).into_parts();
        assert!(causes.is_none());
        assert_eq!(
            before.status,
            HealthStatus::Ok,
            "a brief bus loss must not flap health"
        );
        assert!(before.detail.is_none());
        assert!(before.summary.is_none(), "healthy sends no summary");
        let metrics = before.metrics.unwrap();
        assert!(metrics.get("bus_disconnected_since_ms").is_none());
        assert_eq!(metrics["events"]["error"], "connection refused");

        let at_grace = lost + Duration::from_secs(60);
        let answer = bus_answer(&health, at_grace);
        assert_cause(
            &answer,
            json!({"code": "bus_unreachable", "group": "connection", "values": {"duration": 60_000}}),
        );
        let outage = answer.into_parts().0;
        assert_eq!(outage.status, HealthStatus::Degraded);
        assert_eq!(outage.detail.as_deref(), Some("bus_unreachable"));
        assert_eq!(
            outage.summary.as_deref(),
            Some("Message bus unreachable for 1 minute")
        );
        let later_outage = bus_health(&health, lost + Duration::from_secs(3 * 60));
        assert_eq!(
            later_outage.summary.as_deref(),
            Some("Message bus unreachable for 3 minutes")
        );
        assert_eq!(outage.metrics.unwrap()["bus_disconnected_since_ms"], 1_000);

        health.observe_bus_state(&NatsConnectionState::Disconnected);
        assert_eq!(bus_health(&health, at_grace).status, HealthStatus::Degraded);

        health.observe_bus_state(&NatsConnectionState::Connected);
        let (reconnected, causes) = bus_answer(&health, at_grace).into_parts();
        assert!(causes.is_none());
        assert_eq!(reconnected.status, HealthStatus::Ok);
        assert!(reconnected.detail.is_none());
        assert!(reconnected.summary.is_none());
        assert!(
            reconnected
                .metrics
                .unwrap()
                .get("bus_disconnected_since_ms")
                .is_none()
        );
    }

    #[test]
    fn bus_health_ignores_shutdown_and_credential_rotation() {
        let started = Instant::now();
        let later = started + Duration::from_secs(60);
        let mut health = Health::default();
        // A clean credential rotation does not count as a failed connection attempt.
        health.finish_session(Ok(()), false, 250, started, 1_000);
        assert_eq!(bus_health(&health, later).status, HealthStatus::Ok);

        // Even a connection error reported as shutdown starts is not an outage.
        health.finish_session(
            Err(SessionError::Bus("connection closed".into())),
            true,
            250,
            started,
            1_000,
        );
        assert_eq!(bus_health(&health, later).status, HealthStatus::Ok);

        health.finish_session(
            Err(SessionError::Bus("connection refused".into())),
            false,
            250,
            started,
            1_000,
        );
        assert_eq!(bus_health(&health, later).status, HealthStatus::Degraded);
        let health = Mutex::new(health);
        let stop = AtomicBool::new(false);
        let guard = ReaderStopped(&health, &stop);
        stop.store(true, Ordering::Release);
        drop(guard);
        let report = bus_health(&health.into_inner().unwrap(), later);
        assert_eq!(report.status, HealthStatus::Ok);
        assert!(
            report
                .metrics
                .unwrap()
                .get("bus_disconnected_since_ms")
                .is_none()
        );
    }

    #[test]
    fn only_a_failed_session_reports_its_notices_as_lost() {
        #[derive(Default)]
        struct Losses(std::sync::atomic::AtomicUsize);
        impl Consent for Losses {
            fn attach(&self, _: Arc<dyn basal_host::DecisionSink>) {}
            fn card_notices_lost(&self) {
                self.0.fetch_add(1, Ordering::AcqRel);
            }
        }
        let consent = Arc::new(Losses::default());
        let wakes = ReaderWakes {
            consent: Some(consent.clone()),
            catalog: None,
            mail: None,
        };
        wakes.session_ended(&Ok(()), false);
        wakes.session_ended(&Err("stopping".into()), true);
        assert_eq!(consent.0.load(Ordering::Acquire), 0);
        wakes.session_ended(&Err(SessionError::Bus("gone".into())), false);
        wakes.session_ended(&Err(SessionError::Reader("no consumer".into())), false);
        assert_eq!(consent.0.load(Ordering::Acquire), 2);
    }

    #[test]
    fn bus_health_keeps_reader_and_pool_error_precedence() {
        let lost = Instant::now();
        let mut health = Health::default();
        health.finish_session(
            Err(SessionError::Bus("connection refused".into())),
            false,
            250,
            lost,
            1_000,
        );
        let health = Mutex::new(health);
        let stop = AtomicBool::new(false);
        drop(ReaderStopped(&health, &stop));
        let health = health.into_inner().unwrap();
        let later = lost + Duration::from_secs(60);
        let answer = bus_answer(&health, later);
        assert_cause(
            &answer,
            json!({"code": "event_reader_retrying", "group": "wait"}),
        );
        let reader = answer.into_parts().0;
        assert_eq!(reader.detail.as_deref(), Some("reader stopped"));
        assert_eq!(
            reader.summary.as_deref(),
            Some(
                "Event reader stopped and is retrying; event-triggered automations may be delayed"
            )
        );
        assert_eq!(reader.metrics.unwrap()["bus_disconnected_since_ms"], 1_000);

        let permissions =
            crate::serve::ready_health(json!({}), None, 2, Some(health.clone()), later)
                .into_answer();
        assert_cause(
            &permissions,
            json!({"code": "permissions_refused", "group": "permission", "values": {"count": 2}}),
        );
        assert_eq!(
            permissions.report().detail.as_deref(),
            Some("scope_attribute_not_permitted")
        );

        let answer = crate::serve::ready_health(
            json!({}),
            Some("worker spawn failed".into()),
            2,
            Some(health),
            later,
        )
        .into_answer();
        #[cfg(all(windows, target_arch = "x86_64"))]
        let x64_on_arm = crate::windows::x64_on_arm();
        #[cfg(not(all(windows, target_arch = "x86_64")))]
        let x64_on_arm = false;
        let (code, group, summary) = if x64_on_arm {
            (
                "worker_needs_native_program",
                "not_supported",
                "Automations can't run because the x64 version of CortexKit is installed on an Arm computer. Install the Arm64 version of CortexKit.",
            )
        } else {
            (
                "worker_start_failed",
                "defect",
                "Cannot start automation workers, so automations may not run",
            )
        };
        assert_cause(&answer, json!({"code": code, "group": group}));
        let pool = answer.into_parts().0;
        assert_eq!(pool.detail.as_deref(), Some("worker spawn failed"));
        assert_eq!(pool.summary.as_deref(), Some(summary));
        assert_eq!(pool.metrics.unwrap()["bus_disconnected_since_ms"], 1_000);
    }

    #[tokio::test]
    async fn disconnect_watch_observes_current_and_future_connection_loss() {
        for lost in [
            NatsConnectionState::Disconnected,
            NatsConnectionState::Closed,
        ] {
            let (sender, mut state) = tokio::sync::watch::channel(NatsConnectionState::Connected);
            let disconnected = until_disconnected(&mut state);
            tokio::pin!(disconnected);
            assert!(futures_util::poll!(&mut disconnected).is_pending());
            sender.send(lost).unwrap();
            tokio::time::timeout(Duration::from_secs(1), disconnected)
                .await
                .expect("connection loss must wake a parked session");

            let (_sender, mut state) = tokio::sync::watch::channel(lost);
            tokio::time::timeout(Duration::from_secs(1), until_disconnected(&mut state))
                .await
                .expect("connection loss before setup must not be missed");
        }
    }

    #[tokio::test]
    async fn disconnect_watch_closure_ends_the_session() {
        let (sender, mut state) = tokio::sync::watch::channel(NatsConnectionState::Connected);
        drop(sender);
        tokio::time::timeout(Duration::from_secs(1), until_disconnected(&mut state))
            .await
            .expect("a closed connection watch must not leave the session parked");
    }

    #[tokio::test]
    async fn shutdown_cancels_a_parked_bus_wait() {
        let cancel = Arc::new(tokio::sync::Notify::new());
        let dropped = Arc::new(AtomicBool::new(false));
        struct Dropped(Arc<AtomicBool>);
        impl Drop for Dropped {
            fn drop(&mut self) {
                self.0.store(true, Ordering::Release);
            }
        }
        let (entered, waiting) = tokio::sync::oneshot::channel();
        let stopped = cancel.clone();
        let observed = dropped.clone();
        let session = tokio::spawn(async move {
            until_cancelled(&stopped, async {
                let _dropped = Dropped(observed);
                entered.send(()).unwrap();
                std::future::pending::<()>().await;
            })
            .await;
        });
        waiting.await.unwrap();
        cancel.notify_one();
        tokio::time::timeout(Duration::from_secs(1), session)
            .await
            .expect("shutdown must not wait for an idle bus peer")
            .unwrap();
        assert!(dropped.load(Ordering::Acquire));
    }

    #[tokio::test]
    async fn backlog_poll_error_keeps_reader_session_health() {
        check_failed_backlog_poll(async { Err("consumer info unavailable".into()) }).await;
    }

    #[tokio::test]
    async fn backlog_poll_timeout_keeps_reader_session_health() {
        check_failed_backlog_poll(std::future::pending()).await;
    }

    async fn check_failed_backlog_poll(poll: impl Future<Output = Result<u64, String>>) {
        let health = Mutex::new(Health {
            connected: true,
            backlog: 7,
            batches: 1,
            ..Default::default()
        });
        let before = serde_json::to_value(health.lock().unwrap().clone()).unwrap();
        refresh_backlog(&health, poll).await;
        assert_eq!(
            serde_json::to_value(health.lock().unwrap().clone()).unwrap(),
            before
        );
        refresh_backlog(&health, async { Ok(3) }).await;
        let h = health.lock().unwrap();
        assert_eq!(h.backlog, 3);
        assert!(h.connected);
        assert!(h.error.is_none());
        assert_eq!(h.retry_in_ms, 0);
    }

    #[tokio::test]
    async fn backlog_poll_success_updates_metric_only() {
        let health = Mutex::new(Health {
            connected: true,
            backlog: 7,
            batches: 1,
            ..Default::default()
        });
        let mut expected = serde_json::to_value(health.lock().unwrap().clone()).unwrap();
        expected["backlog"] = json!(11);
        refresh_backlog(&health, async { Ok(11) }).await;
        assert_eq!(
            serde_json::to_value(health.lock().unwrap().clone()).unwrap(),
            expected
        );
    }

    #[test]
    fn reader_supervisor_reports_panic_and_restarts() {
        check_restart(true);
    }

    #[test]
    fn reader_supervisor_reports_unexpected_exit_and_restarts() {
        check_restart(false);
    }

    fn check_restart(panic: bool) {
        let health = Arc::new(Mutex::new(Health::default()));
        let stop = Arc::new(AtomicBool::new(false));
        let mut attempts = 0;
        let start = Instant::now();
        let mut stopped_health = None;
        let losses = std::cell::Cell::new(0);
        let lost = || losses.set(losses.get() + 1);
        supervise(health.clone(), stop.clone(), lost, || {
            attempts += 1;
            if attempts == 1 {
                health.lock().unwrap().connected = true;
                assert!(!panic, "injected reader loop panic");
            } else {
                stopped_health = Some(health.lock().unwrap().clone());
                stop.store(true, Ordering::Release);
            }
        });
        assert_eq!(attempts, 2);
        assert_eq!(losses.get(), 1);
        let h = stopped_health.unwrap();
        assert!(!h.connected);
        let expected = if panic {
            "reader stopped: panic: injected reader loop panic"
        } else {
            "reader stopped: loop exited"
        };
        assert_eq!(h.error.as_deref(), Some(expected));
        assert_eq!(h.retry_in_ms, 250);
        assert!(start.elapsed() >= Duration::from_millis(250));
    }

    /// The bus after the clock was put back by an hour: every end it sets lies
    /// before the end of a credential from the time before.
    #[derive(Default)]
    struct EarlierTransport {
        ops: Mutex<Vec<String>>,
        refuse_fresh: AtomicBool,
    }

    impl basal_host::transport::Transport for EarlierTransport {
        fn catalog(&self) -> Result<Value, basal_host::transport::WireError> {
            panic!("a credential needs no catalog");
        }

        fn management(
            &self,
            _: &str,
            op: &str,
            _: Value,
        ) -> Result<Value, basal_host::transport::WireError> {
            self.ops.lock().unwrap().push(op.into());
            let fresh = op == "ckbus.credential";
            if fresh && self.refuse_fresh.load(Ordering::SeqCst) {
                return Err(basal_host::transport::WireError::NeverSent("down".into()));
            }
            let public = if fresh { "FRESH" } else { "OLD" };
            Ok(json!({
                "jwt": op, "exp": now_ms() / 1000 + 900, "acct": "account",
                "inbox_prefix": ConnectConfig::new(public).unwrap().inbox_prefix(),
                "server_url": "nats://127.0.0.1:4222", "credential_public": public,
                "spawn_generation": 1, "credential_epoch": 1,
            }))
        }

        fn tool(
            &self,
            _: &str,
            _: &str,
            _: Value,
            _: &str,
        ) -> Result<Value, basal_host::transport::WireError> {
            panic!("a credential needs no tool");
        }
    }

    #[tokio::test]
    async fn a_renewal_that_ends_earlier_is_replaced_by_a_fresh_credential() {
        let transport = Arc::new(EarlierTransport::default());
        let old: Credential = serde_json::from_value(json!({
            "jwt": "old", "exp": now_ms() / 1000 + 4500, "acct": "account",
            "inbox_prefix": ConnectConfig::new("OLD").unwrap().inbox_prefix(),
            "server_url": "nats://127.0.0.1:4222", "credential_public": "OLD",
            "spawn_generation": 1, "credential_epoch": 1,
        }))
        .unwrap();

        transport.refuse_fresh.store(true, Ordering::SeqCst);
        let mut last = Some(old.clone());
        assert!(credential(transport.clone(), &mut last).await.is_err());
        assert_eq!(
            std::mem::take(&mut *transport.ops.lock().unwrap()),
            ["ckbus.credential_renew", "ckbus.credential"]
        );
        assert!(last.is_none(), "the old credential is not tried again");

        transport.refuse_fresh.store(false, Ordering::SeqCst);
        let mut last = Some(old);
        let fresh = credential(transport.clone(), &mut last)
            .await
            .map_err(SessionError::into_message)
            .unwrap();
        assert_eq!(fresh.credential_public, "FRESH");
        assert_eq!(
            *transport.ops.lock().unwrap(),
            ["ckbus.credential_renew", "ckbus.credential"]
        );
    }

    /// A transport that only answers the bus credential calls, with a fixed
    /// credential pointing at the test server.
    struct ReconnectTransport {
        url: String,
    }

    impl basal_host::transport::Transport for ReconnectTransport {
        fn catalog(&self) -> Result<Value, basal_host::transport::WireError> {
            panic!("the reconnect bound test needs no catalog");
        }

        fn management(
            &self,
            module: &str,
            op: &str,
            _: Value,
        ) -> Result<Value, basal_host::transport::WireError> {
            assert_eq!(module, "ckbus");
            match op {
                "ckbus.credential" | "ckbus.credential_renew" => Ok(json!({
                    "jwt": "",
                    "exp": now_ms() / 1000 + 3600,
                    "acct": "account",
                    "inbox_prefix": ConnectConfig::new("TEST").unwrap().inbox_prefix(),
                    "server_url": self.url,
                    "credential_public": "TEST",
                    "spawn_generation": 1,
                    "credential_epoch": 1,
                })),
                "ckbus.nonce_sign" => {
                    use base64::Engine as _;
                    Ok(json!({"signature_b64": STANDARD.encode([0u8; 64])}))
                }
                _ => panic!("unexpected credential op {op}"),
            }
        }

        fn tool(
            &self,
            _: &str,
            _: &str,
            _: Value,
            _: &str,
        ) -> Result<Value, basal_host::transport::WireError> {
            panic!("the reconnect bound test resolves no event bodies");
        }
    }

    /// A real NATS server for the reconnect bound, killed and removed on
    /// drop even when the test panics.
    struct ReconnectServer {
        child: std::process::Child,
        dir: std::path::PathBuf,
        url: String,
    }

    impl ReconnectServer {
        /// Starts a plain server: a free port on first start, the same port
        /// afterwards.
        async fn start(dir: std::path::PathBuf, port: Option<String>) -> Self {
            std::fs::create_dir_all(&dir).unwrap();
            let log = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(dir.join("server.log"))
                .unwrap();
            let mut command = std::process::Command::new("nats-server");
            command.args(["-a", "127.0.0.1", "-p", port.as_deref().unwrap_or("-1")]);
            if port.is_none() {
                command.arg("--ports_file_dir").arg(&dir);
            }
            let mut child = command
                .stdout(log.try_clone().unwrap())
                .stderr(log)
                .spawn()
                .expect("the reconnect bound test needs nats-server on PATH");
            let url = match port {
                Some(port) => format!("nats://127.0.0.1:{port}"),
                None => {
                    let until = Instant::now() + Duration::from_secs(10);
                    loop {
                        if let Some(url) = ports_url(&dir) {
                            break url;
                        }
                        if Instant::now() >= until || child.try_wait().unwrap().is_some() {
                            let _ = child.kill();
                            panic!("real NATS server failed to start");
                        }
                        tokio::time::sleep(Duration::from_millis(25)).await;
                    }
                }
            };
            Self { child, dir, url }
        }

        fn stop(&mut self) {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }

    impl Drop for ReconnectServer {
        fn drop(&mut self) {
            self.stop();
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }

    fn ports_url(dir: &std::path::Path) -> Option<String> {
        let entry = std::fs::read_dir(dir)
            .ok()?
            .filter_map(Result::ok)
            .find(|e| e.path().extension().is_some_and(|x| x == "ports"))?;
        let ports: Value = serde_json::from_slice(&std::fs::read(entry.path()).ok()?).ok()?;
        ports["nats"][0].as_str().map(str::to_owned)
    }

    static RECONNECT_DIR_NEXT: std::sync::atomic::AtomicUsize =
        std::sync::atomic::AtomicUsize::new(0);

    /// The bound on the client's own retries, shown through the connection
    /// state basal watches: after the server stops, the replaced client
    /// makes its single retry and then stays Disconnected, and a new
    /// connection works once the server is back. With `max_reconnects(0)`
    /// the old client reconnects on its own instead.
    #[cfg(unix)]
    #[tokio::test]
    async fn bounded_client_gives_up_and_reconnect_uses_a_new_connection() {
        let dir = std::env::temp_dir().join(format!(
            "basal-reconnect-{}-{}",
            std::process::id(),
            RECONNECT_DIR_NEXT.fetch_add(1, Ordering::SeqCst)
        ));
        let mut server = ReconnectServer::start(dir.clone(), None).await;
        let transport = Arc::new(ReconnectTransport {
            url: server.url.clone(),
        });
        let initial = credential(transport.clone(), &mut None)
            .await
            .map_err(SessionError::into_message)
            .expect("credential issuance needs no bus");
        let connection = connect(transport.clone(), &initial)
            .await
            .expect("initial connect");
        assert!(matches!(
            *connection.connection_state().borrow(),
            NatsConnectionState::Connected
        ));
        server.stop();
        // The state watch basal's session waits on must report the loss.
        let until = Instant::now() + Duration::from_secs(10);
        while matches!(
            *connection.connection_state().borrow(),
            NatsConnectionState::Connected
        ) {
            assert!(
                Instant::now() < until,
                "disconnect did not reach the state watch"
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        // Hold the outage past the old client's whole retry budget: one
        // immediate attempt, then its task ends while the server is down.
        tokio::time::sleep(Duration::from_secs(2)).await;
        let port = server.url.rsplit(':').next().unwrap().to_owned();
        drop(server);
        let _restarted = ReconnectServer::start(dir, Some(port)).await;
        // With the server back, any retry would succeed, so staying
        // Disconnected proves the bound ended the old client's task.
        let until = Instant::now() + Duration::from_secs(8);
        loop {
            assert!(
                !matches!(
                    *connection.connection_state().borrow(),
                    NatsConnectionState::Connected
                ),
                "the replaced client reconnected with its old credential"
            );
            if Instant::now() >= until {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        // A new connection, as the rebuilt session makes, works at once.
        let fresh = credential(transport.clone(), &mut None)
            .await
            .map_err(SessionError::into_message)
            .expect("fresh credential issuance needs no bus");
        let rebuilt = connect(transport, &fresh)
            .await
            .expect("rebuilt session connection");
        assert!(matches!(
            *rebuilt.connection_state().borrow(),
            NatsConnectionState::Connected
        ));
    }
}
