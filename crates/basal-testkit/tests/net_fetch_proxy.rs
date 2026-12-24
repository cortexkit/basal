//! `net.fetch` through the computer's proxy, against stand-in proxies on the
//! loopback interface and the local HTTPS server.
//!
//! The library that finds the proxy reads the environment of the process. So
//! each of these tests runs its body in a process of its own, where the
//! variables are set before it starts. They name the proxy `proxy.test`, and
//! the test's resolver says where it listens. A variable that names a proxy
//! wins over the computer's settings, so those are never read.

use std::io::{ErrorKind, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::process::Command;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::time::{Duration, Instant};

use basal_host::builtins::net::{
    self, Client, ComputerProxies, HostRule, NetConfig, Proxies, Proxy, ProxyScript, ProxySetting,
    Resolve, StaticResolver,
};
use basal_host::builtins::{BuiltinConfig, BuiltinHost, Failure, Grant, codes, envelope};
use basal_host::test_support::logs::CapturedLogs;
use basal_host::{CallRequest, Host, Sent, TransportError};
use basal_proto::{CallKind, JsonText, Primitive};
use basal_testkit::https::{Reply, TEST_HOSTS, TestServer};
use serde_json::{Value, json};

const CHILD: &str = "BASAL_TEST_PROXY_CHILD";
const PROXY: &str = "proxy.test";
/// The one test host that `NO_PROXY` leaves out.
const DIRECT: &str = "other.test";
/// `reader:correct horse` as it stands in the variable and in the request.
const SIGN_IN: &str = "cmVhZGVyOmNvcnJlY3QgaG9yc2U=";
const PASSWORD_FORMS: [&str; 3] = ["correct horse", "correct%20horse", SIGN_IN];

/// Runs `body` as `test` in a process of its own with the proxy variables set,
/// and requires that the password stands nowhere in what it prints.
fn with_a_proxy_set(test: &str, body: impl FnOnce()) {
    with_a_proxy_of_kind("http", test, body);
}

fn with_a_proxy_of_kind(scheme: &str, test: &str, body: impl FnOnce()) {
    if std::env::var_os(CHILD).is_some() {
        return body();
    }
    let mut child = Command::new(std::env::current_exe().unwrap());
    child.args([test, "--exact", "--nocapture"]).env(CHILD, "1");
    for name in ["HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "NO_PROXY"] {
        child.env_remove(name).env_remove(name.to_ascii_lowercase());
    }
    child
        .env(
            "HTTPS_PROXY",
            format!("{scheme}://reader:correct%20horse@{PROXY}:3128"),
        )
        .env("NO_PROXY", DIRECT);
    let output = child.output().unwrap();
    let text = String::from_utf8_lossy(&output.stdout) + String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{text}");
    assert!(text.contains("1 passed"), "{test} did not run: {text}");
    for form in PASSWORD_FORMS {
        assert!(!text.contains(form), "the password was printed: {text}");
    }
}

/// What a stand-in proxy does after it has read a request.
#[derive(Clone, Copy)]
enum Answer {
    /// Connects to this address, whatever the request names.
    Tunnel(SocketAddr),
    /// Says this and closes.
    Say(&'static str),
    /// Says nothing until the client leaves.
    Nothing,
}

/// Which side ended a connection on which the proxy said nothing.
#[derive(Debug, PartialEq, Eq)]
enum Ended {
    ClientLeft,
    ProxyGaveUp,
}

/// How long a silent proxy waits for the client to leave. Only a broken client
/// ever makes it wait that long.
const PATIENCE: Duration = Duration::from_secs(30);

struct StandInProxy {
    addr: SocketAddr,
    /// The complete head of every request, in the order they came.
    heads: Arc<Mutex<Vec<String>>>,
    /// What clients sent through tunnels.
    tunnelled: Arc<Mutex<Vec<u8>>>,
    asked: mpsc::Receiver<()>,
    ended: mpsc::Receiver<Ended>,
}

impl StandInProxy {
    fn start(answer: Answer) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let heads = Arc::new(Mutex::new(Vec::new()));
        let tunnelled = Arc::new(Mutex::new(Vec::new()));
        let (ask, asked) = mpsc::channel();
        let (end, ended) = mpsc::channel();
        // Ends with the test's process.
        std::thread::spawn({
            let (heads, tunnelled) = (heads.clone(), tunnelled.clone());
            move || {
                for client in listener.incoming() {
                    let mut client = client.unwrap();
                    client.set_read_timeout(Some(PATIENCE)).unwrap();
                    let mut head = Vec::new();
                    let mut byte = [0];
                    while !head.ends_with(b"\r\n\r\n") {
                        client.read_exact(&mut byte).unwrap();
                        head.push(byte[0]);
                    }
                    (heads.lock().unwrap()).push(String::from_utf8(head).unwrap());
                    let _ = ask.send(());
                    match answer {
                        Answer::Tunnel(target) => tunnel(client, target, tunnelled.clone()),
                        Answer::Say(text) => client.write_all(text.as_bytes()).unwrap(),
                        Answer::Nothing => {
                            let _ = end.send(match client.read(&mut byte) {
                                Err(e)
                                    if matches!(
                                        e.kind(),
                                        ErrorKind::WouldBlock | ErrorKind::TimedOut
                                    ) =>
                                {
                                    Ended::ProxyGaveUp
                                }
                                _ => Ended::ClientLeft,
                            });
                        }
                    }
                }
            }
        });
        Self {
            addr,
            heads,
            tunnelled,
            asked,
            ended,
        }
    }

    fn heads(&self) -> Vec<String> {
        self.heads.lock().unwrap().clone()
    }
}

fn tunnel(mut client: TcpStream, target: SocketAddr, tunnelled: Arc<Mutex<Vec<u8>>>) {
    let mut server = TcpStream::connect(target).unwrap();
    // The pause is longer than the interval in which a waiting fetch looks for a
    // shutdown on Windows. Such a look must not end the talk with the proxy.
    client.write_all(b"HTTP/1.1 200 ").unwrap();
    std::thread::sleep(Duration::from_millis(150));
    client.write_all(b"Connection established\r\n\r\n").unwrap();
    let mut from_server = server.try_clone().unwrap();
    let mut to_client = client.try_clone().unwrap();
    std::thread::spawn(move || {
        let _ = std::io::copy(&mut from_server, &mut to_client);
        let _ = to_client.shutdown(Shutdown::Write);
    });
    std::thread::spawn(move || {
        let mut buffer = [0; 4096];
        while let Ok(n @ 1..) = client.read(&mut buffer) {
            tunnelled.lock().unwrap().extend_from_slice(&buffer[..n]);
            if server.write_all(&buffer[..n]).is_err() {
                break;
            }
        }
        let _ = server.shutdown(Shutdown::Write);
    });
}

/// Answers from a table, records every lookup, and doesn't answer in time for
/// the hosts in `hanging`.
#[derive(Default)]
struct Names {
    table: StaticResolver,
    hanging: Vec<&'static str>,
    /// Each host asked for, with the time the caller gave.
    asked: Mutex<Vec<(String, Duration)>>,
}

impl Names {
    fn of(entries: &[(&str, SocketAddr)]) -> Self {
        Self {
            table: StaticResolver(
                (entries.iter())
                    .map(|(host, addr)| ((*host).to_owned(), vec![*addr]))
                    .collect(),
            ),
            ..Self::default()
        }
    }

    fn asked(&self) -> Vec<String> {
        (self.asked.lock().unwrap().iter())
            .map(|(host, _)| host.clone())
            .collect()
    }
}

impl Resolve for Names {
    fn resolve(&self, _: &str, _: u16) -> std::io::Result<Vec<SocketAddr>> {
        panic!("a lookup without a deadline")
    }

    fn resolve_until(
        &self,
        host: &str,
        port: u16,
        deadline: Instant,
    ) -> std::io::Result<Vec<SocketAddr>> {
        let given = deadline.saturating_duration_since(Instant::now());
        self.asked.lock().unwrap().push((host.to_owned(), given));
        if self.hanging.contains(&host) {
            return Err(ErrorKind::TimedOut.into());
        }
        self.table.resolve(host, port)
    }
}

fn server() -> TestServer {
    TestServer::start(|_| {
        [
            ("/hello", Reply::text(200, "hello")),
            ("/to-evil", Reply::redirect(302, "https://evil.test/hello")),
            (
                "/to-direct",
                Reply::redirect(302, "https://other.test/hello"),
            ),
        ]
        .into_iter()
        .map(|(path, reply)| (path.to_owned(), reply))
        .collect()
    })
}

/// The default settings, and so the library's own proxy lookup, with the test
/// server trusted and allowed to stand on the loopback interface.
fn config(server: &TestServer, names: &Arc<Names>) -> NetConfig {
    NetConfig {
        resolver: names.clone(),
        trust_anchors: Some(vec![server.trust_der()]),
        private_hosts: TEST_HOSTS.iter().map(|h| (*h).to_owned()).collect(),
        ..NetConfig::default()
    }
}

fn rules(hosts: &[&str]) -> Vec<HostRule> {
    (hosts.iter())
        .map(|host| HostRule {
            host: (*host).to_owned(),
            methods: vec!["GET".into()],
        })
        .collect()
}

fn get(client: &Client, hosts: &[&str], url: &str) -> Result<Value, Failure> {
    let args = json!({ "url": url, "options": { "headers": { "X-Token": "for-the-host-only" } } });
    client.fetch(&net::parse_request(&args).unwrap(), &rules(hosts))
}

fn refused(result: Result<Value, Failure>) -> &'static str {
    match result {
        Err(Failure::Refused(denial)) => denial.code,
        other => panic!("expected a refusal, got {other:?}"),
    }
}

/// The detail of a failure that provably sent nothing. The runtime gives a
/// script this failure as `unavailable`, with this text as `data.detail`.
fn unsent(result: Result<Value, Failure>) -> String {
    match result {
        Err(Failure::Transport(TransportError::Unavailable {
            sent: Sent::Never,
            detail,
        })) => detail,
        other => panic!("expected an unsent failure, got {other:?}"),
    }
}

/// An address on which nothing listens.
fn closed_port() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap()
}

fn connect_request(host: &str) -> String {
    format!(
        "CONNECT {host}:443 HTTP/1.1\r\nHost: {host}:443\r\nProxy-Authorization: Basic {SIGN_IN}\r\n\r\n"
    )
}

#[test]
fn a_named_proxy_gets_only_the_connect_request() {
    with_a_proxy_set("a_named_proxy_gets_only_the_connect_request", || {
        let server = server();
        let proxy = StandInProxy::start(Answer::Tunnel(server.addr()));
        let names = Arc::new(Names::of(&[
            ("api.test", server.addr()),
            (PROXY, proxy.addr),
        ]));
        let client = Client::new(config(&server, &names));
        let got = get(&client, &["api.test"], "https://api.test/hello").unwrap();
        assert_eq!(got["body"], "hello");
        assert!(proxy.heads() == [connect_request("api.test")]);
        assert_eq!(names.asked(), ["api.test", PROXY]);
        assert_eq!(server.connections(), 1);
        assert_eq!(
            server.seen()[0].header("x-token"),
            Some("for-the-host-only")
        );

        let tunnelled = proxy.tunnelled.lock().unwrap();
        assert_eq!(tunnelled[0], 0x16, "the first byte starts a TLS handshake");
        let text = String::from_utf8_lossy(&tunnelled).to_ascii_lowercase();
        for part in ["/hello", "x-token", "for-the-host-only", "user-agent"] {
            assert!(!text.contains(part), "the proxy could read {part}");
        }
    });
}

#[test]
fn a_name_the_computer_cannot_look_up_goes_through_the_proxy() {
    with_a_proxy_set(
        "a_name_the_computer_cannot_look_up_goes_through_the_proxy",
        || {
            let server = server();
            let proxy = StandInProxy::start(Answer::Tunnel(server.addr()));
            let mut names = Names::of(&[(PROXY, proxy.addr)]);
            // `api.test` is unknown, and the answer for `evil.test` is empty.
            names.table.0.insert("evil.test".into(), Vec::new());
            let names = Arc::new(names);
            let client = Client::new(config(&server, &names));
            for host in ["api.test", "evil.test"] {
                let got = get(&client, &[host], &format!("https://{host}/hello")).unwrap();
                assert_eq!(got["body"], "hello");
            }
            assert!(proxy.heads() == [connect_request("api.test"), connect_request("evil.test")]);
            assert_eq!(names.asked(), ["api.test", PROXY, "evil.test", PROXY]);
        },
    );
}

#[test]
fn a_certificate_for_another_name_behind_the_proxy_gets_no_request() {
    with_a_proxy_set(
        "a_certificate_for_another_name_behind_the_proxy_gets_no_request",
        || {
            let server = server();
            let proxy = StandInProxy::start(Answer::Tunnel(server.addr()));
            let names = Arc::new(Names::of(&[(PROXY, proxy.addr)]));
            let client = Client::new(config(&server, &names));
            // The certificate is trusted, but it names only the test hosts.
            let result = get(&client, &["inner.test"], "https://inner.test/hello");
            assert_eq!(refused(result), codes::TLS);
            assert!(proxy.heads() == [connect_request("inner.test")]);
            assert_eq!(server.connections(), 1, "the tunnel led to the server");
            assert_eq!(server.seen(), []);
        },
    );
}

#[test]
fn a_private_address_is_refused_before_the_proxy_is_asked() {
    with_a_proxy_set(
        "a_private_address_is_refused_before_the_proxy_is_asked",
        || {
            let server = server();
            let proxy = StandInProxy::start(Answer::Tunnel(server.addr()));
            let names = Arc::new(Names::of(&[
                ("api.test", SocketAddr::from(([10, 0, 0, 7], 443))),
                (PROXY, proxy.addr),
            ]));
            let client = Client::new(NetConfig {
                private_hosts: Default::default(),
                ..config(&server, &names)
            });
            let result = get(&client, &["api.test"], "https://api.test/hello");
            assert_eq!(refused(result), codes::DENIED);
            assert_eq!(
                names.asked(),
                ["api.test"],
                "the proxy's name was looked up"
            );
            assert!(proxy.heads().is_empty());
        },
    );
}

#[test]
fn a_failing_proxy_fails_the_fetch_unsent_and_nothing_goes_direct() {
    with_a_proxy_set(
        "a_failing_proxy_fails_the_fetch_unsent_and_nothing_goes_direct",
        || {
            let server = server();
            for (answer, reason) in [
                (
                    Some(Answer::Say("HTTP/1.1 403 Forbidden\r\n\r\n")),
                    "proxy_refused (403)",
                ),
                (
                    Some(Answer::Say(
                        "HTTP/1.1 407 No\r\nProxy-Authenticate: Basic realm=\"x\"\r\n\r\n",
                    )),
                    "proxy_sign_in_required (407)",
                ),
                (
                    Some(Answer::Say(
                        "HTTP/1.1 407 No\r\nProxy-Authenticate: NTLM\r\n\r\n",
                    )),
                    "proxy_sign_in_unsupported (407)",
                ),
                (Some(Answer::Say("")), "proxy_no_answer"),
                (Some(Answer::Nothing), "proxy_no_answer"),
                (None, "proxy_no_answer"),
            ] {
                let proxy = answer.map(StandInProxy::start);
                let addr = proxy.as_ref().map_or_else(closed_port, |proxy| proxy.addr);
                // The host's own address is known and allowed, so only the rule
                // against going past the proxy keeps the server from a request.
                let names = Arc::new(Names::of(&[("api.test", server.addr()), (PROXY, addr)]));
                let client = Client::new(NetConfig {
                    connect_timeout: Duration::from_secs(2),
                    total_timeout: PATIENCE * 2,
                    ..config(&server, &names)
                });
                let result = get(&client, &["api.test"], "https://api.test/hello");
                assert_eq!(unsent(result), format!("the computer's proxy: {reason}"));
                assert_eq!(server.connections(), 0, "{reason}: a direct attempt");
                if let Some(proxy) = &proxy {
                    assert!(proxy.heads() == [connect_request("api.test")]);
                }
                if let (Some(Answer::Nothing), Some(proxy)) = (answer, &proxy) {
                    let ended = proxy.ended.recv_timeout(PATIENCE * 2).unwrap();
                    assert_eq!(ended, Ended::ClientLeft, "the hop had no limit");
                }
            }
        },
    );
}

/// Neither the proxy's name is looked up nor a connection made to it, because
/// its password could only go there unencrypted.
#[test]
fn a_proxy_of_an_unusable_kind_fails_the_fetch_without_a_connection() {
    with_a_proxy_of_kind(
        "https",
        "a_proxy_of_an_unusable_kind_fails_the_fetch_without_a_connection",
        || {
            let server = server();
            let proxy = StandInProxy::start(Answer::Tunnel(server.addr()));
            let names = Arc::new(Names::of(&[
                ("api.test", server.addr()),
                (PROXY, proxy.addr),
            ]));
            let client = Client::new(config(&server, &names));
            let result = get(&client, &["api.test"], "https://api.test/hello");
            assert_eq!(unsent(result), "the computer's proxy: proxy_unsupported");
            assert_eq!(names.asked(), ["api.test"]);
            assert_eq!(server.connections(), 0);
        },
    );
}

/// The computer's proxy until `direct` is set, and none afterwards.
#[derive(Default)]
struct Switch {
    direct: AtomicBool,
}

impl Proxies for Switch {
    fn for_target(&self, host: &str, port: u16) -> Option<Proxy> {
        let direct = self.direct.load(Ordering::SeqCst);
        (!direct)
            .then(|| ComputerProxies.for_target(host, port))
            .flatten()
    }
    fn setting(&self) -> ProxySetting {
        ProxySetting::NotSet
    }
}

#[test]
fn a_lookup_that_timed_out_is_left_out_only_behind_the_proxy() {
    with_a_proxy_set(
        "a_lookup_that_timed_out_is_left_out_only_behind_the_proxy",
        || {
            let server = server();
            let proxy = StandInProxy::start(Answer::Tunnel(server.addr()));
            let names = Arc::new(Names {
                hanging: vec!["api.test"],
                ..Names::of(&[(PROXY, proxy.addr)])
            });
            let switch = Arc::new(Switch::default());
            let client = Client::new(NetConfig {
                proxies: switch.clone(),
                ..config(&server, &names)
            });
            let fetch = || get(&client, &["api.test"], "https://api.test/hello");
            for _ in 0..2 {
                assert_eq!(fetch().unwrap()["body"], "hello");
            }
            assert_eq!(names.asked(), ["api.test", PROXY, PROXY]);
            let given = names.asked.lock().unwrap()[0].1;
            assert!(given <= Duration::from_secs(2), "{given:?}");

            // Without a proxy the address has to be known and checked again.
            switch.direct.store(true, Ordering::SeqCst);
            for _ in 0..2 {
                assert!(unsent(fetch()).starts_with("resolving api.test"));
            }
            assert_eq!(
                names.asked()[3..],
                ["api.test", "api.test"],
                "a direct connection went without its lookup"
            );
            assert_eq!(proxy.heads().len(), 2);
            assert_eq!(server.connections(), 2, "both through the proxy");
        },
    );
}

#[test]
fn every_redirect_is_checked_and_asks_for_its_own_proxy() {
    with_a_proxy_set(
        "every_redirect_is_checked_and_asks_for_its_own_proxy",
        || {
            let server = server();
            let proxy = StandInProxy::start(Answer::Tunnel(server.addr()));
            let names = Arc::new(Names::of(&[(DIRECT, server.addr()), (PROXY, proxy.addr)]));
            let client = Client::new(config(&server, &names));
            let result = get(&client, &["api.test"], "https://api.test/to-evil");
            assert_eq!(refused(result), codes::DENIED);
            assert!(proxy.heads() == [connect_request("api.test")]);
            assert_eq!(names.asked(), ["api.test", PROXY]);

            let hosts = ["api.test", DIRECT];
            let got = get(&client, &hosts, "https://api.test/to-direct").unwrap();
            assert_eq!(got["body"], "hello");
            assert!(proxy.heads() == [connect_request("api.test"), connect_request("api.test")]);
            assert_eq!(names.asked()[2..], ["api.test", PROXY, DIRECT]);
            let seen = server.seen();
            let hosts: Vec<_> = seen.iter().map(|s| s.header("host").unwrap()).collect();
            assert_eq!(hosts, ["api.test", "api.test", DIRECT]);
            assert_eq!(server.connections(), 3);
        },
    );
}

#[test]
fn shutdown_ends_the_talk_with_the_proxy() {
    with_a_proxy_set("shutdown_ends_the_talk_with_the_proxy", || {
        let server = server();
        let proxy = StandInProxy::start(Answer::Nothing);
        let names = Arc::new(Names::of(&[(PROXY, proxy.addr)]));
        // No limit of the fetch may end the talk before the shutdown does.
        let client = Arc::new(Client::new(NetConfig {
            connect_timeout: PATIENCE * 4,
            total_timeout: PATIENCE * 4,
            ..config(&server, &names)
        }));
        let fetch = std::thread::spawn({
            let client = client.clone();
            move || get(&client, &["api.test"], "https://api.test/hello")
        });
        proxy.asked.recv_timeout(PATIENCE).unwrap();
        client.shutdown();
        let ended = proxy.ended.recv_timeout(PATIENCE * 2).unwrap();
        assert_eq!(ended, Ended::ClientLeft);
        assert_eq!(unsent(fetch.join().unwrap()), "HTTP client stopped");
    });
}

/// `with_a_proxy_set` checks everything printed here for the password.
#[test]
fn the_sign_in_reaches_the_proxy_and_no_error_or_log_line() {
    with_a_proxy_set(
        "the_sign_in_reaches_the_proxy_and_no_error_or_log_line",
        || {
            let logs = CapturedLogs::all_threads();
            let server = server();
            let proxy = StandInProxy::start(Answer::Say("HTTP/1.1 407 No\r\n\r\n"));
            let names = Arc::new(Names::of(&[(PROXY, proxy.addr)]));
            let host = BuiltinHost::new(BuiltinConfig {
                net: config(&server, &names),
            });
            let grant = Grant {
                hosts: rules(&["api.test"]),
                ..Grant::default()
            };
            let args = envelope(&json!({ "url": "https://api.test/hello" }), &grant);
            let error = host
                .dispatch(&CallRequest {
                    flow_version: None,
                    flow_id: "f".into(),
                    run_id: "r".into(),
                    position: 0,
                    kind: CallKind::Primitive(Primitive::NetFetch),
                    args: JsonText::new(args.to_string()).unwrap(),
                    idempotency_key: "k".into(),
                    attempt: 1,
                })
                .unwrap_err();
            assert!(proxy.heads() == [connect_request("api.test")]);

            println!("{error} {error:?}");
            let detail = "the computer's proxy: proxy_sign_in_required (407)";
            assert_eq!(error, TransportError::unsent(detail));
            println!("{:?}", ComputerProxies.for_target("api.test", 443));
            let logs = logs.0.lock().unwrap();
            println!("{logs:?}");
            // The address stands in the log, though not in the script's error.
            assert!(
                (logs.iter()).any(|(_, line)| line.contains("http://proxy.test:3128")
                    && line.contains("proxy_sign_in_required (407)")),
                "{logs:?}"
            );
        },
    );
}

/// A computer without a named proxy, whose settings hold what the test says.
struct NoneNamed {
    setting: ProxySetting,
    targets: AtomicUsize,
    settings: AtomicUsize,
}

impl NoneNamed {
    fn with(setting: ProxySetting) -> Arc<Self> {
        Arc::new(Self {
            setting,
            targets: AtomicUsize::new(0),
            settings: AtomicUsize::new(0),
        })
    }
}

impl Proxies for NoneNamed {
    fn for_target(&self, _: &str, _: u16) -> Option<Proxy> {
        self.targets.fetch_add(1, Ordering::SeqCst);
        None
    }
    fn setting(&self) -> ProxySetting {
        self.settings.fetch_add(1, Ordering::SeqCst);
        self.setting.clone()
    }
}

#[test]
fn a_failed_direct_connection_names_the_script_that_would_choose_a_proxy() {
    const HINT: &str = "; this computer chooses its proxy by a script, which Automations can't run. Set the proxy's address for CortexKit (`proxy` in daemon.jsonc)";
    let server = server();
    // Accepts and hangs up, as a firewall in front of a proxy may.
    let hanging_up = TcpListener::bind("127.0.0.1:0").unwrap();
    let names = Arc::new(Names::of(&[
        ("api.test", server.addr()),
        ("evil.test", closed_port()),
        (DIRECT, hanging_up.local_addr().unwrap()),
    ]));
    std::thread::spawn(move || hanging_up.incoming().for_each(drop));
    for (setting, has_hint) in [
        (ProxySetting::OnlyScript(ProxyScript::Address), true),
        (ProxySetting::OnlyScript(ProxyScript::Detection), false),
        (ProxySetting::NotSet, false),
        (ProxySetting::Unreadable, false),
    ] {
        let proxies = NoneNamed::with(setting.clone());
        let client = Client::new(NetConfig {
            proxies: proxies.clone(),
            ..config(&server, &names)
        });
        // Refused by its rule, so nobody has to know the proxy for it.
        let result = get(&client, &["api.test"], "https://evil.test/hello");
        assert_eq!(refused(result), codes::DENIED);
        assert_eq!(proxies.targets.load(Ordering::SeqCst), 0);

        let got = get(&client, &["api.test"], "https://api.test/hello").unwrap();
        assert_eq!(got["body"], "hello");
        assert_eq!(proxies.targets.load(Ordering::SeqCst), 1);
        assert_eq!(proxies.settings.load(Ordering::SeqCst), 0);

        for (host, start) in [
            ("unknown.test", "resolving unknown.test"),
            ("evil.test", "connecting to 127.0.0.1"),
            (DIRECT, "TLS with other.test"),
        ] {
            let detail = unsent(get(&client, &[host], &format!("https://{host}/hello")));
            assert!(detail.starts_with(start), "{detail}");
            assert_eq!(detail.ends_with(HINT), has_hint, "{setting:?}: {detail}");
            assert_eq!(detail.contains("script"), has_hint, "{setting:?}: {detail}");
        }
        assert_eq!(proxies.settings.load(Ordering::SeqCst), 3);
    }
}
