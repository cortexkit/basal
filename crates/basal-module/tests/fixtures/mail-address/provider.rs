use std::{
    collections::VecDeque,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
};

use basal_host::mock::MockHost;
use basal_host::{
    CallClass, CallRequest, CompletionSink, Dispatched, Host, HostOutcome, TransportError,
};
use basal_proto::{CallKind, JsonText};
use serde_json::{Value, json};

pub const MODULE: &str = "cerebellum";
pub const OP: &str = "mail_address_new";
pub const ADDRESS: &str = "billing@example.com";

#[derive(Clone, Copy)]
pub enum Interruption {
    Off,
    Unavailable,
    UnexpectedOutcome,
    Rejected,
    NotRetained,
}

pub fn cursor(grant: u32, at: u32) -> Value {
    json!(format!("grant{grant}/{at}"))
}

/// One queued reply: the `arguments` the call must carry and the bare object to return.
pub struct ScriptedReply {
    pub arguments: Value,
    pub reply: Value,
}

pub struct Inbox {
    pub total: u32,
    pub grant: u32,
    pub address: Value,
    /// Calls that only get past other people's mail: `more` stays true. They come after
    /// all new mail is counted, and the cursor names how many are left.
    pub empty_pages: u32,
    pub interrupt_after: Option<(usize, Interruption)>,
    /// When set, each call must carry the next `arguments` and gets its `reply` instead
    /// of a reply synthesized from the fields above. Used to replay recorded replies.
    pub scripted: Option<VecDeque<ScriptedReply>>,
    pub calls: Vec<Value>,
}

impl Default for Inbox {
    fn default() -> Self {
        Self {
            total: 0,
            grant: 1,
            address: json!(ADDRESS),
            empty_pages: 0,
            interrupt_after: None,
            scripted: None,
            calls: Vec::new(),
        }
    }
}

fn text(value: Value) -> JsonText {
    JsonText::new(value.to_string()).unwrap()
}

impl Inbox {
    fn reply(&mut self, args: Value) -> HostOutcome {
        assert_eq!(
            args.as_object().unwrap().len(),
            usize::from(args.get("cursor").is_some())
        );
        self.calls.push(args.clone());
        if let Some(scripted) = &mut self.scripted {
            let step = scripted
                .pop_front()
                .expect("mail_address_new called more times than scripted");
            assert_eq!(
                args, step.arguments,
                "mail_address_new arguments differ from the scripted request"
            );
            return HostOutcome::fulfilled(text(step.reply));
        }
        if let Some((remaining, _)) = &mut self.interrupt_after {
            if *remaining == 0 {
                let (_, interruption) = self.interrupt_after.take().unwrap();
                let value = match interruption {
                    Interruption::Off => json!({"outcome":"mail_address_off"}),
                    Interruption::Unavailable => {
                        json!({"outcome":"mail_unavailable","reason":"not_running"})
                    }
                    Interruption::UnexpectedOutcome => json!({"outcome":"unknown_error"}),
                    Interruption::NotRetained => {
                        return HostOutcome::rejected(text(json!({
                            "code":"call_result_not_retained", "message":"The result is gone"
                        })));
                    }
                    Interruption::Rejected => {
                        return HostOutcome::rejected(text(json!({
                            "code":"unknown_error", "message":"Mail check failed"
                        })));
                    }
                };
                return HostOutcome::fulfilled(text(value));
            }
            *remaining -= 1;
        }

        let resume = args.get("cursor").map(|requested| {
            let requested = requested.as_str().unwrap().split('+').next().unwrap();
            (0..=self.total).find(|at| cursor(self.grant, *at) == requested)
        });
        let at = resume.flatten().unwrap_or(self.total);
        let count = (self.total - at).min(50);
        let next = at + count;
        let mut reply = json!({
            "address": self.address,
            "cursor": cursor(self.grant, next),
            "count": count,
            "more": next < self.total
        });
        if next == self.total && self.empty_pages > 0 {
            reply["cursor"] = json!(format!("grant{}/{next}+{}", self.grant, self.empty_pages));
            reply["more"] = json!(true);
            self.empty_pages -= 1;
        }
        if resume == Some(None) {
            reply["reset"] = json!(true);
        }
        HostOutcome::fulfilled(text(reply))
    }
}

#[derive(Default)]
pub struct MailHost {
    pub inbox: Mutex<Inbox>,
    pub mock: MockHost,
    pub clock: AtomicU64,
}

impl Host for MailHost {
    fn classify(&self, kind: &CallKind) -> CallClass {
        self.mock.classify(kind)
    }

    fn dispatch(&self, request: &CallRequest) -> Result<Dispatched, TransportError> {
        match &request.kind {
            CallKind::Op { module, op } if module == MODULE && op == OP => {
                let args = serde_json::from_str(request.args.as_str()).unwrap();
                Ok(Dispatched::Completed(
                    self.inbox.lock().unwrap().reply(args),
                ))
            }
            _ => self.mock.dispatch(request),
        }
    }

    fn now_ms(&self) -> f64 {
        self.clock.load(Ordering::Relaxed) as f64
    }

    fn random(&self) -> f64 {
        self.mock.random()
    }

    fn attach(&self, sink: Arc<dyn CompletionSink>) {
        self.mock.attach(sink);
    }
}
