use crate::transport::{WireError, map_error};
use serde_json::Value;
use std::{future, time::Instant};
use tokio::sync::watch;

pub(crate) const WATCH: &str = "agent.where_watch";

#[derive(Debug, PartialEq, Eq)]
pub enum Next {
    /// Residence may have changed; the notice itself proves no location.
    Resync,
    /// Local work became due without a notice from the peer.
    Wake,
    Deadline,
    Stop,
}

pub trait Subscription: Send {
    /// Wait for a resync notice, a change to the control channel, or the deadline.
    fn next(
        &mut self,
        stop: &mut watch::Receiver<bool>,
        deadline: Option<Instant>,
    ) -> Result<Next, WireError>;
}

pub(crate) struct SubcWatch {
    pub handle: tokio::runtime::Handle,
    pub subscription: subc_client_rs::consumer::Subscription,
}

impl Subscription for SubcWatch {
    fn next(
        &mut self,
        stop: &mut watch::Receiver<bool>,
        deadline: Option<Instant>,
    ) -> Result<Next, WireError> {
        self.handle.block_on(wait_for_notice(stop, deadline, async {
            match self.subscription.events().recv().await {
                Some(bytes) => decode_notice(&bytes),
                None => {
                    let cause = self.subscription.closed().await.map_err(map_error);
                    Err(stream_ended(cause))
                }
            }
        }))
    }
}

async fn wait_for_notice(
    stop: &mut watch::Receiver<bool>,
    deadline: Option<Instant>,
    receive: impl Future<Output = Result<Next, WireError>>,
) -> Result<Next, WireError> {
    if *stop.borrow() {
        return Ok(Next::Stop);
    }
    tokio::select! {
        biased;
        changed = stop.changed() => Ok(if changed.is_err() || *stop.borrow() {
            Next::Stop
        } else {
            Next::Wake
        }),
        result = receive => result,
        () = async {
            match deadline {
                Some(at) => tokio::time::sleep_until(at.into()).await,
                None => future::pending().await,
            }
        } => Ok(Next::Deadline),
    }
}

fn stream_ended(result: Result<(), WireError>) -> WireError {
    result
        .err()
        .unwrap_or_else(|| WireError::Unknown("Entorhinal residence watch ended".into()))
}

fn decode_notice(bytes: &[u8]) -> Result<Next, WireError> {
    let malformed = || WireError::Unreadable("invalid Entorhinal residence watch notice".into());
    let body: Value = serde_json::from_slice(bytes).map_err(|_| malformed())?;
    let cursor = &body["cursor"];
    if body["kind"] != "resync"
        || !cursor["incarnation"]
            .as_str()
            .is_some_and(|s| !s.is_empty())
        || cursor["seq"].as_u64().is_none()
    {
        return Err(malformed());
    }
    Ok(Next::Resync)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::time::Duration;

    const INITIAL: &[u8] =
        br#"{"cursor":{"incarnation":"0123456789abcdef","seq":0},"kind":"resync"}"#;

    #[tokio::test]
    async fn initial_and_later_notices_only_request_a_resync() {
        let (_sender, mut stop) = watch::channel(false);
        // A move and an archival both prompt a fresh read without saying what changed.
        for bytes in [
            INITIAL,
            br#"{"cursor":{"incarnation":"fedcba9876543210fedcba9876543210","seq":2},"kind":"resync"}"#,
            br#"{"cursor":{"incarnation":"fedcba9876543210fedcba9876543210","seq":3},"kind":"resync"}"#,
        ] {
            let result = wait_for_notice(&mut stop, None, async { decode_notice(bytes) }).await;
            assert_eq!(result.unwrap(), Next::Resync);
        }
    }

    #[test]
    fn malformed_notices_are_errors() {
        assert!(matches!(decode_notice(b"{"), Err(WireError::Unreadable(_))));
        for body in [
            json!({"kind":"changes","cursor":{"incarnation":"x","seq":0}}),
            json!({"cursor":{"incarnation":"x","seq":0}}),
            json!({"kind":"resync"}),
            json!({"kind":"resync","cursor":{"seq":0}}),
            json!({"kind":"resync","cursor":{"incarnation":7,"seq":0}}),
            json!({"kind":"resync","cursor":{"incarnation":"","seq":0}}),
            json!({"kind":"resync","cursor":{"incarnation":"x"}}),
            json!({"kind":"resync","cursor":{"incarnation":"x","seq":-1}}),
            json!({"kind":"resync","cursor":{"incarnation":"x","seq":"0"}}),
        ] {
            assert!(matches!(
                decode_notice(&serde_json::to_vec(&body).unwrap()),
                Err(WireError::Unreadable(_))
            ));
        }
    }

    #[tokio::test]
    async fn closed_stream_is_an_error_not_a_resync() {
        let (_sender, mut stop) = watch::channel(false);
        let result = wait_for_notice(&mut stop, None, async { Err(stream_ended(Ok(()))) }).await;
        assert!(matches!(result, Err(WireError::Unknown(_))));

        let error = WireError::TimedOut("subscription timed out".into());
        let result = wait_for_notice(&mut stop, None, async {
            Err(stream_ended(Err(error.clone())))
        })
        .await;
        assert_eq!(result, Err(error));
    }

    #[tokio::test]
    async fn shutdown_wakes_a_pending_read_and_takes_priority_over_a_notice() {
        let (sender, mut stop) = watch::channel(false);
        let (result, ()) = tokio::join!(
            wait_for_notice(
                &mut stop,
                Some(Instant::now() + Duration::from_secs(2)),
                future::pending(),
            ),
            async {
                tokio::task::yield_now().await;
                sender.send(true).unwrap();
            },
        );
        assert_eq!(result.unwrap(), Next::Stop);
        let result = wait_for_notice(&mut stop, None, async { decode_notice(INITIAL) }).await;
        assert_eq!(result.unwrap(), Next::Stop);
    }

    #[tokio::test]
    async fn deadline_without_a_notice_does_not_fabricate_a_resync() {
        let (_sender, mut stop) = watch::channel(false);
        let result = wait_for_notice(&mut stop, Some(Instant::now()), future::pending()).await;
        assert_eq!(result.unwrap(), Next::Deadline);
    }

    #[tokio::test]
    async fn local_work_wakes_a_silent_watch_without_fabricating_a_resync() {
        let (sender, mut stop) = watch::channel(false);
        let (result, ()) =
            tokio::join!(wait_for_notice(&mut stop, None, future::pending()), async {
                tokio::task::yield_now().await;
                sender.send_replace(false);
            },);
        assert_eq!(result.unwrap(), Next::Wake);
    }
}
