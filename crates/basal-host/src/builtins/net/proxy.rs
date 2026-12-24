//! `net.fetch` through the proxy from the computer's network settings.
//!
//! In many company networks a program reaches the internet only through a
//! proxy. `cortexkit-tls` finds the proxy and speaks to it; the socket stays
//! basal's own, so a fetch's deadline and a shutdown end the talk with a proxy
//! like any other wait.
//!
//! The proxy resolves the host's name again, so basal can't pin the connection
//! to an address it checked. What protects then is TLS: it runs end to end
//! with the approved host, and no byte of a request leaves before the
//! certificate is verified for that host's name.

use std::collections::VecDeque;
use std::io::{Error, ErrorKind};
use std::net::{IpAddr, SocketAddr, TcpStream};
use std::time::{Duration, Instant};

use basal_proto::util::lock;
pub use cortexkit_tls::proxy::{Proxy, ProxyScript, ProxySetting};
use cortexkit_tls::proxy::{ProxyAddress, ProxyError, ProxyKind, connect_over, for_target, status};

use super::{
    Client, Connection, Failure, Interruptible, MAX_ADDRESS_ATTEMPTS, STOPPED, Url, unsent,
};

/// How long the lookup of a host may take when a proxy will connect to it.
/// Behind a proxy a computer often can't resolve public names, so waiting
/// longer would rarely bring an answer and would use up the hop's time.
const LOOKUP_TIMEOUT: Duration = Duration::from_secs(2);
/// How long a host's lookup is left out after it didn't end in time. Such a
/// lookup can't be cancelled and holds one of the few resolver threads.
pub(super) const UNANSWERED_FOR: Duration = Duration::from_secs(5 * 60);
/// How many of those hosts are remembered; the oldest makes room.
pub(super) const MAX_UNANSWERED: usize = 256;

/// How the detail of every failure of a proxy begins.
const FAILED: &str = "the computer's proxy: ";
/// How the detail of a failed direct connection ends when a script would have
/// chosen a proxy.
const SCRIPT_HINT: &str = "; this computer chooses its proxy by a script, which Automations can't run. Set the proxy's address for CortexKit (`proxy` in daemon.jsonc)";

/// `otherwise` in place of `detail`, which may hold a server's words, but with
/// what basal itself says about the proxy: the library's code with the proxy's
/// status, or the hint about a script.
pub(super) fn own_text(detail: String, otherwise: &str) -> String {
    if detail.starts_with(FAILED) {
        detail
    } else if detail.ends_with(SCRIPT_HINT) {
        format!("{otherwise}{SCRIPT_HINT}")
    } else {
        otherwise.into()
    }
}

/// Where `net.fetch` learns which proxy a connection has to take.
pub trait Proxies: Send + Sync {
    /// The proxy for an HTTPS connection to `host:port`, or `None` for a direct
    /// one. May block for a few seconds.
    fn for_target(&self, host: &str, port: u16) -> Option<Proxy>;
    /// What is set for HTTPS connections. Asked only to explain why a direct
    /// connection failed. May block like [`Proxies::for_target`].
    fn setting(&self) -> ProxySetting;
}

/// The proxy variables and the network settings of this computer.
#[derive(Debug, Clone, Copy, Default)]
pub struct ComputerProxies;

impl Proxies for ComputerProxies {
    fn for_target(&self, host: &str, port: u16) -> Option<Proxy> {
        for_target("https", host, port)
    }
    fn setting(&self) -> ProxySetting {
        status().https
    }
}

/// Every connection goes direct, so that a test doesn't depend on the settings
/// of the computer it runs on.
#[derive(Debug, Clone, Copy, Default)]
#[cfg(any(test, feature = "test-support"))]
pub struct NoProxy;

#[cfg(any(test, feature = "test-support"))]
impl Proxies for NoProxy {
    fn for_target(&self, _host: &str, _port: u16) -> Option<Proxy> {
        None
    }
    fn setting(&self) -> ProxySetting {
        ProxySetting::NotSet
    }
}

/// The hosts whose lookup didn't end in time while a proxy counted, oldest
/// first. Only a connection through a proxy may go without the lookup, so
/// nothing else reads this.
#[derive(Debug, Default)]
pub(super) struct Unanswered(VecDeque<(String, Instant)>);

impl Unanswered {
    pub(super) fn contains(&self, host: &str, now: Instant) -> bool {
        self.0.iter().any(|(name, since)| {
            name == host && now.saturating_duration_since(*since) < UNANSWERED_FOR
        })
    }

    pub(super) fn remember(&mut self, host: &str, now: Instant) {
        self.0.retain(|(name, _)| name != host);
        if self.0.len() >= MAX_UNANSWERED {
            self.0.pop_front();
        }
        self.0.push_back((host.to_owned(), now));
    }
}

impl Client {
    /// A socket that leads through `proxy` to `url`'s host. The time since
    /// `started` counts towards the connect timeout, which covers the lookup,
    /// the connection to the proxy and the talk with it together.
    pub(super) fn connect_through(
        &self,
        proxy: &Proxy,
        url: &Url,
        started: Instant,
        fetch_deadline: Instant,
    ) -> Result<(TcpStream, Connection<'_>), Failure> {
        let deadline = fetch_deadline.min(started + self.config.connect_timeout);
        self.refuse_private_name(url, deadline)?;
        let failed = |error: &ProxyError| self.proxy_failure(proxy.address(), error);
        let (socket, connection) = self
            .connect_to_proxy(proxy.address(), deadline)
            .map_err(|error| failed(&ProxyError::not_reached(proxy, error)))?;
        let mut stream = Interruptible {
            socket,
            client: self,
            deadline,
        };
        connect_over(&mut stream, proxy, &url.host, url.port).map_err(|error| failed(&error))?;
        Ok((stream.socket, connection))
    }

    /// Refuses a host that this computer resolves to a private address. A
    /// lookup without an answer refuses nothing: behind a proxy it's normal
    /// that the computer can't resolve a public name.
    fn refuse_private_name(&self, url: &Url, deadline: Instant) -> Result<(), Failure> {
        let now = Instant::now();
        if self.stopped() || lock(&self.unanswered).contains(&url.host, now) {
            return Ok(());
        }
        let deadline = deadline.min(now + LOOKUP_TIMEOUT);
        match (self.config.resolver).resolve_until(&url.host, url.port, deadline) {
            Ok(addresses) => self.require_public(url, &addresses)?,
            Err(error) if error.kind() == ErrorKind::TimedOut => {
                lock(&self.unanswered).remember(&url.host, Instant::now());
            }
            Err(_) => {}
        }
        Ok(())
    }

    /// Connects to the proxy itself. Its address may be private: it comes from
    /// the computer's settings, never from a script.
    fn connect_to_proxy(
        &self,
        proxy: &ProxyAddress,
        deadline: Instant,
    ) -> std::io::Result<(TcpStream, Connection<'_>)> {
        // `connect_over` refuses any other kind, so don't bother its server.
        if !matches!(proxy.kind(), ProxyKind::Http | ProxyKind::Socks5) {
            return Err(ErrorKind::Unsupported.into());
        }
        let mut addresses = match proxy.host().parse::<IpAddr>() {
            Ok(ip) => vec![SocketAddr::new(ip, proxy.port())],
            Err(_) => (self.config.resolver).resolve_until(proxy.host(), proxy.port(), deadline)?,
        };
        addresses.truncate(MAX_ADDRESS_ATTEMPTS);
        let mut last_error = Error::new(ErrorKind::NotFound, "the proxy's name has no address");
        for (tried, address) in addresses.iter().enumerate() {
            let left = deadline.saturating_duration_since(Instant::now());
            // The addresses share the time that is left, so one that never
            // answers doesn't keep the next one from being tried.
            let share = left / u32::try_from(addresses.len() - tried).unwrap_or(u32::MAX);
            if self.stopped() || share.is_zero() {
                return Err(ErrorKind::TimedOut.into());
            }
            match TcpStream::connect_timeout(address, share) {
                Ok(socket) => {
                    let connection = self.connection(&socket)?;
                    return Ok((socket, connection));
                }
                Err(error) => last_error = error,
            }
        }
        Err(last_error)
    }

    /// Nothing was sent to the host whenever a proxy fails, so this is a failed
    /// connection like any other. The script learns what went wrong but not
    /// which proxy it was; that stands in the log, without its password.
    fn proxy_failure(&self, proxy: &ProxyAddress, error: &ProxyError) -> Failure {
        if self.stopped() {
            return unsent(STOPPED.into());
        }
        let mut reason = error.code().as_str().to_owned();
        if let Some(status) = error.status() {
            reason.push_str(&format!(" ({status})"));
        }
        tracing::info!(target: "builtins", %proxy, %reason, "the computer's proxy failed");
        unsent(format!("{FAILED}{reason}"))
    }

    /// `detail` of a failed direct connection. A computer that chooses its
    /// proxy by a script may have no direct way out, and basal runs no such
    /// script, so the detail then says what helps.
    pub(super) fn explain_direct_failure(&self, detail: String) -> String {
        if !self.stopped()
            && self.config.proxies.setting() == ProxySetting::OnlyScript(ProxyScript::Address)
        {
            format!("{detail}{SCRIPT_HINT}")
        } else {
            detail
        }
    }
}
