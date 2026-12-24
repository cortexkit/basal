use super::*;

#[path = "response_corpus.rs"]
mod response_corpus;

fn tls_server_config() -> (rustls::ServerConfig, Vec<u8>) {
    let provider = rustls::crypto::aws_lc_rs::default_provider();
    let _ = provider.clone().install_default();
    let certified = rcgen::generate_simple_self_signed(vec!["api.test".into()]).unwrap();
    let certificate = certified.cert.der().clone();
    let config = rustls::ServerConfig::builder_with_provider(Arc::new(provider))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(
            vec![certificate.clone()],
            rustls::pki_types::PrivatePkcs8KeyDer::from(certified.key_pair.serialize_der()).into(),
        )
        .unwrap();
    (config, certificate.to_vec())
}

#[test]
fn fetch_prefers_hybrid_tls_with_x25519_fallback() {
    use rustls::NamedGroup;

    let client = Client::new(NetConfig::default());
    let config = client.tls().unwrap();
    let groups = &config.crypto_provider().kx_groups;
    assert_eq!(
        groups.first().map(|group| group.name()),
        Some(NamedGroup::X25519MLKEM768)
    );
    assert!(
        groups
            .iter()
            .any(|group| group.name() == NamedGroup::X25519)
    );
}

/// A network that inspects connections signs them with a certificate that only
/// the computer's list knows. `SSL_CERT_FILE` stands in for that list, and it
/// must be set before the process starts, so the fetch runs in a child process.
#[test]
fn fetch_accepts_an_issuer_that_only_the_computers_list_knows() {
    const CHILD: &str = "BASAL_TEST_COMPUTER_LIST_CHILD";
    const NAME: &str =
        "builtins::net::tests::fetch_accepts_an_issuer_that_only_the_computers_list_knows";
    let fetch = |address| {
        Client::new(NetConfig {
            resolver: Arc::new(StaticResolver(BTreeMap::from([(
                "api.test".into(),
                vec![address],
            )]))),
            proxies: Arc::new(NoProxy),
            private_hosts: BTreeSet::from(["api.test".into()]),
            ..NetConfig::default()
        })
        .fetch(
            &parse_request(&json!({"url":"https://api.test/"})).unwrap(),
            &[HostRule {
                host: "api.test".into(),
                methods: vec!["GET".into()],
            }],
        )
    };
    if let Ok(address) = std::env::var(CHILD) {
        assert_eq!(fetch(address.parse().unwrap()).unwrap()["body"], "hello");
        return;
    }

    let (config, certificate) = tls_server_config();
    let config = Arc::new(config);
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let server = std::thread::spawn(move || {
        // One connection without the computer's list, one with it.
        for _ in 0..2 {
            let (socket, _) = listener.accept().unwrap();
            socket
                .set_read_timeout(Some(Duration::from_secs(30)))
                .unwrap();
            let connection = rustls::ServerConnection::new(config.clone()).unwrap();
            let mut stream = rustls::StreamOwned::new(connection, socket);
            let mut input = Vec::new();
            let mut byte = [0];
            while !input.ends_with(b"\r\n\r\n") && stream.read_exact(&mut byte).is_ok() {
                input.push(byte[0]);
            }
            let _ = stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nhello");
            stream.conn.send_close_notify();
            let _ = stream.flush();
        }
    });
    let list_file = std::env::temp_dir().join(format!("basal-tls-list-{}.pem", std::process::id()));
    let run = |list: &str| {
        std::fs::write(&list_file, list).unwrap();
        std::process::Command::new(std::env::current_exe().unwrap())
            .args([NAME, "--exact", "--nocapture"])
            .env(CHILD, address.to_string())
            .env("SSL_CERT_FILE", &list_file)
            .env_remove("SSL_CERT_DIR")
            .output()
            .unwrap()
    };
    let without = run("");
    let text = String::from_utf8_lossy(&without.stderr);
    assert!(!without.status.success(), "{text}");
    assert!(text.contains(codes::TLS), "{text}");
    let pem = format!(
        "-----BEGIN CERTIFICATE-----\n{}\n-----END CERTIFICATE-----\n",
        base64::Engine::encode(&base64::engine::general_purpose::STANDARD, &certificate)
    );
    let with = run(&pem);
    let _ = std::fs::remove_file(&list_file);
    assert!(
        with.status.success(),
        "{}",
        String::from_utf8_lossy(&with.stderr)
    );
    server.join().unwrap();
}

#[test]
fn shutdown_interrupts_a_fetch_waiting_for_its_http_response() {
    let (config, certificate) = tls_server_config();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let (received, request_received) = mpsc::channel();
    let (release, released) = mpsc::channel();
    let server = std::thread::spawn(move || {
        let (socket, _) = listener.accept().unwrap();
        socket
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let connection = rustls::ServerConnection::new(Arc::new(config)).unwrap();
        let mut stream = rustls::StreamOwned::new(connection, socket);
        let mut input = Vec::new();
        while !input.ends_with(b"\r\n\r\n") {
            let mut byte = [0];
            stream.read_exact(&mut byte).unwrap();
            input.push(byte[0]);
        }
        received.send(()).unwrap();
        // Keep the response pending until the test has observed cancellation.
        let _ = released.recv_timeout(Duration::from_secs(5));
    });
    let client = Arc::new(Client::new(NetConfig {
        resolver: Arc::new(StaticResolver(BTreeMap::from([(
            "api.test".into(),
            vec![address],
        )]))),
        trust_anchors: Some(vec![certificate.to_vec()]),
        proxies: Arc::new(NoProxy),
        private_hosts: BTreeSet::from(["api.test".into()]),
        total_timeout: Duration::from_secs(30),
        ..NetConfig::default()
    }));
    let fetching = client.clone();
    let (finished, outcome) = mpsc::channel();
    let fetch = std::thread::spawn(move || {
        finished
            .send(fetching.fetch(
                &parse_request(&json!({"url":"https://api.test/"})).unwrap(),
                &[HostRule {
                    host: "api.test".into(),
                    methods: vec!["GET".into()],
                }],
            ))
            .unwrap();
    });
    request_received
        .recv_timeout(Duration::from_secs(5))
        .expect("HTTPS peer received the request");
    client.shutdown();
    let result = outcome.recv_timeout(Duration::from_secs(1));
    release.send(()).unwrap();
    server.join().unwrap();
    fetch.join().unwrap();
    assert!(matches!(
        result.expect("shutdown must interrupt HTTP before the 30-second timeout"),
        Err(Failure::Transport(TransportError::Unavailable {
            sent: crate::Sent::Maybe(UnknownReason::ConnectionLost),
            ..
        }))
    ));
    assert!(client.connections.lock().unwrap().sockets.is_empty());
}

#[test]
fn polling_timeouts_preserve_partial_tls_records() {
    let (config, certificate) = tls_server_config();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let server = std::thread::spawn(move || {
        let (socket, _) = listener.accept().unwrap();
        socket
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        // Exercise polling during the handshake as well as the response.
        std::thread::sleep(READ_POLL_INTERVAL * 3);
        let connection = rustls::ServerConnection::new(Arc::new(config)).unwrap();
        let mut stream = rustls::StreamOwned::new(connection, socket);
        let mut input = Vec::new();
        while !input.ends_with(b"\r\n\r\n") {
            let mut byte = [0];
            stream.read_exact(&mut byte).unwrap();
            input.push(byte[0]);
        }
        stream
            .conn
            .writer()
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nhello")
            .unwrap();
        let mut record = Vec::new();
        while stream.conn.wants_write() {
            stream.conn.write_tls(&mut record).unwrap();
        }
        let middle = record.len() / 2;
        assert!(
            middle > 5,
            "response contains a TLS record header and payload"
        );
        // Pause in the TLS header, then in the encrypted payload. Neither
        // polling timeout may become a TLS error or discard buffered bytes.
        stream.sock.write_all(&record[..3]).unwrap();
        std::thread::sleep(READ_POLL_INTERVAL * 3);
        stream.sock.write_all(&record[3..middle]).unwrap();
        std::thread::sleep(READ_POLL_INTERVAL * 3);
        stream.sock.write_all(&record[middle..]).unwrap();
    });
    let client = Client::new(NetConfig {
        resolver: Arc::new(StaticResolver(BTreeMap::from([(
            "api.test".into(),
            vec![address],
        )]))),
        trust_anchors: Some(vec![certificate]),
        proxies: Arc::new(NoProxy),
        private_hosts: BTreeSet::from(["api.test".into()]),
        total_timeout: Duration::from_secs(5),
        ..NetConfig::default()
    });
    let result = client.fetch(
        &parse_request(&json!({"url":"https://api.test/"})).unwrap(),
        &[HostRule {
            host: "api.test".into(),
            methods: vec!["GET".into()],
        }],
    );
    server.join().unwrap();
    assert_eq!(result.unwrap()["body"], "hello");
}

#[test]
fn polling_reads_remain_bounded_by_the_fetch_deadline() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let socket = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let (peer, _) = listener.accept().unwrap();
    let (finished, outcome) = mpsc::channel();
    let reading = std::thread::spawn(move || {
        let client = Client::new(NetConfig::default());
        let mut transport = Interruptible {
            socket,
            client: &client,
            deadline: Instant::now() + READ_POLL_INTERVAL * 3,
        };
        let error = transport.read(&mut [0]).unwrap_err();
        finished
            .send((error.kind(), Instant::now() >= transport.deadline))
            .unwrap();
    });
    let result = outcome.recv_timeout(Duration::from_secs(1));
    drop(peer);
    reading.join().unwrap();
    assert_eq!(result.unwrap(), (std::io::ErrorKind::TimedOut, true));
}

#[test]
fn stopped_transport_cannot_send_or_read_even_without_a_socket_shutdown() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let socket = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let (mut peer, _) = listener.accept().unwrap();
    let client = Client::new(NetConfig::default());
    let mut transport = Interruptible {
        socket,
        client: &client,
        deadline: Instant::now() + Duration::from_secs(30),
    };
    // No registered clone can mask the transport's own stopped checks.
    client.shutdown();
    assert_eq!(
        transport.write(b"request").unwrap_err().kind(),
        std::io::ErrorKind::ConnectionAborted
    );
    assert_eq!(
        transport.read(&mut [0]).unwrap_err().kind(),
        std::io::ErrorKind::ConnectionAborted
    );
    peer.set_nonblocking(true).unwrap();
    assert_eq!(
        peer.read(&mut [0]).unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
}

#[test]
fn review_secret_partial_responses_are_final_refusals() {
    for (status, headers) in [
        (206, Vec::new()),
        (206, vec![("Content-Range".into(), "bytes 0-2/30".into())]),
    ] {
        let result = finish_secret(
            Response {
                status,
                headers,
                body: b"abc".to_vec(),
                body_error: None,
                effect_possible: false,
            },
            b"complete-secret-key",
            "key",
        );
        assert!(
            matches!(result, Err(Failure::Refused(denial)) if denial.code == "secret_partial_response")
        );
    }
    assert_eq!(
        finish(Response {
            status: 206,
            headers: Vec::new(),
            body: b"abc".to_vec(),
            body_error: None,
            effect_possible: false
        })
        .unwrap()["status"],
        206
    );
}

#[test]
fn review_secret_response_integrity_metadata_is_dropped_only_for_secret_fetches() {
    let headers = ["Content-Length", "ETag", "Digest", "Content-MD5"];
    let response = || Response {
        status: 200,
        headers: headers
            .iter()
            .map(|name| (name.to_string(), "metadata".into()))
            .chain([("Accept-Ranges".into(), "none".into())])
            .collect(),
        body: Vec::new(),
        body_error: None,
        effect_possible: false,
    };
    let ordinary = finish(response()).unwrap();
    let secret = finish_secret(response(), b"complete-secret-key", "key").unwrap();
    for header in headers {
        assert!(
            ordinary["headers"]
                .get(header.to_ascii_lowercase())
                .is_some()
        );
        assert!(secret["headers"].get(header.to_ascii_lowercase()).is_none());
    }
    assert_eq!(secret["headers"]["accept-ranges"], "none");
}

#[test]
fn review_escaped_secret_echoes_are_withheld_after_exact_redaction() {
    use base64::Engine;
    let key = "Opaque/Key \"Quoted\" Space Token";
    let percent = key.bytes().map(|b| format!("%{b:02x}")).collect::<String>();
    let encoded = base64::engine::general_purpose::STANDARD.encode(key.to_ascii_lowercase());
    let mut forms = vec![
        key.replace('/', "\\/"),
        key.chars()
            .map(|c| format!("\\u{:04x}", c as u32))
            .collect::<String>(),
        key.replace('/', "&sol;")
            .replace('"', "&quot;")
            .replace(' ', "&#32;"),
        key.bytes()
            .map(|b| format!("&#x{b:x};"))
            .collect::<String>(),
        key.replace('"', "\\\""),
        key.replace(' ', "+"),
        percent.replace('%', "%25"),
        key.to_ascii_lowercase(),
        format!("A{}\r\n{}", &encoded[..7], &encoded[7..]),
        format!("AB{}\\n{}", &encoded[..7], &encoded[7..]),
        format!("ABC{encoded}"),
    ];
    forms.push(
        key.replace("Opaque", "&#79;paque")
            .replace('/', "\\/")
            .replace(' ', "%2520"),
    );
    for form in forms {
        let value = finish_secret(
            Response {
                status: 200,
                headers: vec![("x-echo".into(), form.clone())],
                body: form.into_bytes(),
                body_error: None,
                effect_possible: false,
            },
            key.as_bytes(),
            "key",
        )
        .unwrap();
        assert!(value["body"].is_null(), "escaped echo was delivered");
        assert_eq!(value["body_error"], "secret_echoed");
        assert!(value["headers"].get("x-echo").is_none());
        assert_eq!(value["headers_error"], "secret_echoed");
    }
    let value = finish_secret(
        Response {
            status: 200,
            headers: Vec::new(),
            body: b"Opaque/Key".to_vec(),
            body_error: None,
            effect_possible: false,
        },
        key.as_bytes(),
        "key",
    )
    .unwrap();
    assert_eq!(
        value["body"], "Opaque/Key",
        "partial key substrings are not withheld"
    );
}

#[test]
fn review_echo_normalization_handles_named_entities_malformed_prefixes_and_limits() {
    for (key, body) in [
        ("opaque-fj-key", "opaque-&fjlig;-key"),
        ("secret", "&&#115;ecret"),
        ("secret", "%5Cu0073ecret"),
        ("A+B", "A%252BB"),
        ("a\"b\\c/d", "a\\\"b\\\\c\\/d"),
        ("secret", "eHNl\\nY3JldA=="),
    ] {
        let value = finish_secret(
            Response {
                status: 200,
                headers: Vec::new(),
                body: body.as_bytes().to_vec(),
                body_error: None,
                effect_possible: false,
            },
            key.as_bytes(),
            "key",
        )
        .unwrap();
        assert!(value["body"].is_null());
        assert_eq!(value["body_error"], "secret_echoed");
    }
    let mut guard = crate::secrets::EchoGuard::new(b"secret");
    assert!(guard.unsafe_echo(&vec![b'x'; 8 * 1024 * 1024 + 1]));
}

#[test]
fn review_echo_detection_does_not_treat_ordinary_identifiers_as_nested_payloads() {
    let body = serde_json::to_string(
        &(0..96)
            .map(|i| format!("{}{:016x}", "a".repeat(48), i))
            .collect::<Vec<_>>(),
    )
    .unwrap();
    let value = finish_secret(
        Response {
            status: 200,
            headers: Vec::new(),
            body: body.as_bytes().to_vec(),
            body_error: None,
            effect_possible: false,
        },
        b"opaque-credential-key",
        "key",
    )
    .unwrap();
    assert_eq!(value["body"], body);
    assert!(value.get("body_error").is_none());
}

#[test]
fn review_html_ascii_prefixes_of_combining_entities_are_withheld() {
    for (key, body) in [
        ("secret<", "secret&nvlt;"),
        ("secret>", "secret&nvgt;"),
        ("secret=", "secret&bne;"),
    ] {
        let value = finish_secret(
            Response {
                status: 200,
                headers: Vec::new(),
                body: body.as_bytes().to_vec(),
                body_error: None,
                effect_possible: false,
            },
            key.as_bytes(),
            "key",
        )
        .unwrap();
        assert!(value["body"].is_null());
        assert_eq!(value["body_error"], "secret_echoed");
    }
}

#[test]
fn review_nested_selective_fragments_preserve_literal_escape_text() {
    for (key, body) in [
        ("a%41b", "a%41%2562"),
        ("a%41b", "a%41%25%36%32"),
        ("a&amp;b", "a&amp;&amp;#98;"),
        (r"a\u0041b", r"a\u0041\u005cu0062"),
    ] {
        let value = finish_secret(
            Response {
                status: 200,
                headers: Vec::new(),
                body: body.as_bytes().to_vec(),
                body_error: None,
                effect_possible: false,
            },
            key.as_bytes(),
            "key",
        )
        .unwrap();
        assert!(value["body"].is_null());
        assert_eq!(value["body_error"], "secret_echoed");
    }
}

#[test]
fn review_base64_space_and_tab_wrapping_is_withheld() {
    for body in ["c2Vj cmV0", "c2Vj\tcmV0", "c2Vj&Tab;cmV0"] {
        let value = finish_secret(
            Response {
                status: 200,
                headers: Vec::new(),
                body: body.as_bytes().to_vec(),
                body_error: None,
                effect_possible: false,
            },
            b"secret",
            "key",
        )
        .unwrap();
        assert!(value["body"].is_null());
        assert_eq!(value["body_error"], "secret_echoed");
    }
}

#[test]
fn review_exact_redaction_is_bounded_and_does_not_mask_literal_partial_keys() {
    let mut key = vec![b'A'; 8192];
    key[8191] = b'B';
    let body = vec![b'A'; 64 * 1024];
    let mut remaining = 32;
    assert!(crate::secrets::redact_with_budget(&body, &key, "key", &mut remaining).is_err());
    let value = finish_secret(
        Response {
            status: 200,
            headers: Vec::new(),
            body: body.clone(),
            body_error: None,
            effect_possible: false,
        },
        &key,
        "key",
    )
    .unwrap();
    assert_eq!(value["body"].as_str().unwrap().as_bytes(), body);
    assert!(value.get("body_error").is_none());
}

#[test]
fn review_encoded_header_names_are_dropped_before_case_normalization() {
    use base64::Engine;
    let key = b"Opaque-Credential-Header";
    let name = format!(
        "A{}",
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(key.to_ascii_lowercase())
    );
    let value = finish_secret(
        Response {
            status: 200,
            headers: vec![(name, "safe-value".into())],
            body: Vec::new(),
            body_error: None,
            effect_possible: false,
        },
        key,
        "key",
    )
    .unwrap();
    assert_eq!(value["headers"], serde_json::json!({}));
    assert_eq!(value["headers_error"], "secret_echoed");
}

#[test]
fn flow_secrets_header_join_cannot_reassemble_a_released_key() {
    let response = Response {
        status: 200,
        headers: vec![
            ("X-Echo".into(), "opaque-prefix".into()),
            ("x-echo".into(), "opaque-suffix".into()),
        ],
        body: Vec::new(),
        body_error: None,
        effect_possible: false,
    };
    let value = finish_secret(response, b"opaque-prefix, opaque-suffix", "key").unwrap();
    assert_eq!(value["headers"]["x-echo"], "{{ck-secret:key}}");
}

#[test]
fn flow_secrets_header_names_are_scrubbed_before_case_normalization() {
    let key = "MixedCaseVaultKey";
    let (status, headers) =
        parse_head(format!("HTTP/1.1 200 OK\r\n{key}: value\r\n\r\n").as_bytes()).unwrap();
    assert_eq!(header(&headers, "mixedcasevaultkey"), Some("value"));
    let value = finish_secret(
        Response {
            status,
            headers,
            body: Vec::new(),
            body_error: None,
            effect_possible: false,
        },
        key.as_bytes(),
        "key",
    )
    .unwrap();
    assert_eq!(value["headers"]["{{ck-secret:key}}"], "value");
    assert!(value["headers"].get(key.to_ascii_lowercase()).is_none());
}

#[test]
fn flow_secrets_header_redaction_cannot_make_set_cookie_visible() {
    let response = Response {
        status: 200,
        headers: vec![("Set-Cookie".into(), "private-session".into())],
        body: Vec::new(),
        body_error: None,
        effect_possible: false,
    };
    let value = finish_secret(response, b"Set-Cookie", "key").unwrap();
    assert_eq!(value["headers"], serde_json::json!({}));
}

#[test]
fn relative_redirects_keep_embedded_urls_and_the_current_query_path() {
    let base = parse_url("https://api.test/dir/page?old=1").unwrap();
    for (location, expected) in [
        ("/login?next=https://x", "/login?next=https://x"),
        ("?page=2", "/dir/page?page=2"),
        ("#anchor", "/dir/page?old=1"),
        ("../next", "/next"),
    ] {
        assert_eq!(resolve_location(&base, location).unwrap().target, expected);
    }
}

#[test]
fn response_header_count_is_bounded_by_bytes_not_128_slots() {
    let mut head = b"HTTP/1.1 200 OK\r\n".to_vec();
    for _ in 0..200 {
        head.extend_from_slice(b"x: y\r\n");
    }
    head.extend_from_slice(b"\r\n");
    assert_eq!(parse_head(&head).unwrap().1.len(), 200);
}

#[test]
fn nonstandard_https_port_is_refused_before_dns() {
    let client = Client::new(NetConfig::default());
    let rules = [HostRule {
        host: "api.test".into(),
        methods: vec!["GET".into()],
    }];
    let req = parse_request(&json!({"url":"https://api.test:8443/"})).unwrap();
    let Err(Failure::Refused(denial)) = client.fetch(&req, &rules) else {
        panic!("port was not refused")
    };
    assert_eq!(denial.code, codes::DENIED);
    assert!(denial.message.contains("8443"));
}

#[test]
fn redirect_headers_require_the_same_https_origin() {
    let first = parse_url("https://api.test/").unwrap();
    assert!(same_origin(
        &first,
        &parse_url("https://API.test:443/next").unwrap()
    ));
    assert!(!same_origin(
        &first,
        &parse_url("https://api.test:8443/next").unwrap()
    ));
    assert!(!same_origin(
        &first,
        &parse_url("https://other.test/next").unwrap()
    ));
}

#[test]
fn a_lookup_has_time_for_a_second_name_server() {
    // What Linux waits for the first server if `resolv.conf` sets nothing else.
    let first_server = Duration::from_secs(5);
    assert!(SystemResolver::default().timeout >= 2 * first_server);
    assert!(SystemResolver::default().timeout < NetConfig::default().total_timeout);
}

#[test]
fn dns_receives_the_fetch_deadline() {
    struct Resolver(Mutex<Option<Instant>>);
    use std::sync::Mutex;
    impl Resolve for Resolver {
        fn resolve(&self, _: &str, _: u16) -> std::io::Result<Vec<SocketAddr>> {
            panic!("unbounded resolver path")
        }
        fn resolve_until(
            &self,
            _: &str,
            _: u16,
            deadline: Instant,
        ) -> std::io::Result<Vec<SocketAddr>> {
            *self.0.lock().unwrap() = Some(deadline);
            Ok(vec![])
        }
    }
    let resolver = Arc::new(Resolver(Mutex::new(None)));
    let client = Client::new(NetConfig {
        resolver: resolver.clone(),
        ..NetConfig::default()
    });
    let deadline = Instant::now();
    assert!(
        client
            .addresses(&parse_url("https://api.test/").unwrap(), deadline)
            .is_err()
    );
    assert_eq!(*resolver.0.lock().unwrap(), Some(deadline));
}

#[test]
fn second_review_content_range_on_success_is_metadata_not_a_partial_reply() {
    for effect_possible in [false, true] {
        let value = finish_secret(
            Response {
                status: 200,
                headers: vec![
                    ("Content-Range".into(), "0-24/*".into()),
                    ("X-Result".into(), "complete".into()),
                ],
                body: b"ordinary result".to_vec(),
                body_error: None,
                effect_possible,
            },
            b"ghp_R4nd0mT0k3nV4lu3",
            "key",
        )
        .unwrap();
        assert_eq!(value["status"], 200);
        assert_eq!(value["body"], "ordinary result");
        assert_eq!(value["headers"]["x-result"], "complete");
        assert!(value["headers"].get("content-range").is_none());
        assert!(value.get("body_error").is_none());
    }
}

#[test]
fn second_review_partial_response_after_possible_effect_keeps_the_reply() {
    let value = finish_secret(
        Response {
            status: 206,
            headers: vec![
                ("X-Result".into(), "applied".into()),
                ("Content-Range".into(), "0-24/*".into()),
            ],
            body: b"partial result".to_vec(),
            body_error: None,
            effect_possible: true,
        },
        b"ghp_R4nd0mT0k3nV4lu3",
        "key",
    )
    .unwrap();
    assert_eq!(value["status"], 206);
    assert_eq!(value["headers"]["x-result"], "applied");
    assert!(value["headers"].get("content-range").is_none());
    assert!(value["body"].is_null());
    assert_eq!(value["body_error"], "secret_partial_response");
}

/// Flows on the same schedule fetch at the same moment. While the resolver's
/// workers are busy, further lookups wait for one instead of failing as busy.
#[test]
fn simultaneous_lookups_queue_for_a_resolver_worker() {
    let gate = Arc::new((Mutex::new(false), std::sync::Condvar::new()));
    let started = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let lookup: Arc<Lookup> = {
        let (gate, started) = (gate.clone(), started.clone());
        Arc::new(move |_: &str, port: u16| {
            started.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let (open, wake) = &*gate;
            let mut open = open.lock().unwrap();
            while !*open {
                open = wake.wait(open).unwrap();
            }
            Ok(vec![SocketAddr::from(([127, 0, 0, 1], port))])
        })
    };
    let pool = Arc::new(DnsPool::new(DNS_WORKERS, DNS_QUEUE, lookup));
    let lookups = DNS_WORKERS + 4;
    let deadline = Instant::now() + Duration::from_secs(30);
    let callers: Vec<_> = (0..lookups)
        .map(|i| {
            let pool = pool.clone();
            std::thread::spawn(move || pool.resolve("api.test", 443 + i as u16, deadline))
        })
        .collect();
    // Every worker holds a lookup, so the rest are waiting in the queue.
    while started.load(std::sync::atomic::Ordering::SeqCst) < DNS_WORKERS {
        std::thread::yield_now();
    }
    {
        let (open, wake) = &*gate;
        *open.lock().unwrap() = true;
        wake.notify_all();
    }
    for (i, caller) in callers.into_iter().enumerate() {
        let addresses = caller.join().unwrap().expect("a queued lookup resolves");
        assert_eq!(
            addresses,
            vec![SocketAddr::from(([127, 0, 0, 1], 443 + i as u16))]
        );
    }
}

#[test]
fn a_host_without_an_answer_is_remembered_for_five_minutes_among_at_most_256() {
    use proxy::{MAX_UNANSWERED, UNANSWERED_FOR, Unanswered};

    let start = Instant::now();
    let second = Duration::from_secs(1);
    let mut hosts = Unanswered::default();
    hosts.remember("api.test", start);
    assert!(hosts.contains("api.test", start + UNANSWERED_FOR - second));
    assert!(!hosts.contains("api.test", start + UNANSWERED_FOR));
    assert!(!hosts.contains("other.test", start));

    // Remembered again, it is the newest and not a second entry.
    hosts.remember("other.test", start);
    let again = start + UNANSWERED_FOR;
    hosts.remember("api.test", again);
    assert!(hosts.contains("api.test", again + second));
    for i in 0..MAX_UNANSWERED - 1 {
        assert!(hosts.contains("api.test", again), "{i} newer hosts");
        hosts.remember(&format!("host{i}.test"), again);
    }
    assert!(!hosts.contains("other.test", start), "the oldest stayed");
    assert!(hosts.contains("api.test", again));
    hosts.remember("one-more.test", again);
    assert!(!hosts.contains("api.test", again));
    assert!(hosts.contains("host0.test", again));
}

/// A computer that chooses its proxy by a script.
struct OnlyAScript;

impl Proxies for OnlyAScript {
    fn for_target(&self, _: &str, _: u16) -> Option<Proxy> {
        None
    }
    fn setting(&self) -> ProxySetting {
        ProxySetting::OnlyScript(ProxyScript::Address)
    }
}

/// A fetch with a key hides a server's words, but what basal itself says about
/// the computer's proxy has to reach the person who can change it.
#[test]
fn a_fetch_with_a_key_still_names_the_trouble_with_the_proxy() {
    let client = Client::new(NetConfig {
        resolver: Arc::new(StaticResolver::default()),
        proxies: Arc::new(OnlyAScript),
        ..NetConfig::default()
    });
    let mut request =
        parse_request(&serde_json::json!({"url": "https://api.test/", "options": {}})).unwrap();
    let rules = [HostRule {
        host: "api.test".into(),
        methods: vec!["GET".into()],
    }];
    let failure = client
        .fetch_secret(
            &mut request,
            &rules,
            "service",
            &mut b"key".to_vec(),
            "authorization_bearer",
        )
        .unwrap_err();
    let Failure::Transport(TransportError::Unavailable { sent, detail }) = failure else {
        panic!("expected a failed connection, got {failure:?}");
    };
    assert_eq!(sent, crate::Sent::Never);
    assert_eq!(
        detail,
        "authenticated HTTP transport failed; this computer chooses its proxy by a script, which Automations can't run. Set the proxy's address for CortexKit (`proxy` in daemon.jsonc)"
    );

    let refused = "the computer's proxy: proxy_refused (403)";
    assert_eq!(proxy::own_text(refused.into(), "failed"), refused);
    let reflected = format!("a server said {refused}");
    assert_eq!(proxy::own_text(reflected, "failed"), "failed");
}
