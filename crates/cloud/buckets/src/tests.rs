#![cfg(test)]
use super::*;
use ahadb_archive::Fault::*;
use http::{HeaderMap, HeaderValue, Method, StatusCode, header};
use std::{
    collections::BTreeMap,
    io::{self, BufRead, BufReader, Read, Write},
    net::TcpListener,
    sync::Arc,
    thread,
};

const WAIT: Duration = Duration::from_secs(8);
fn after() -> Instant {
    Instant::now() + WAIT
}
fn amazon() -> Service {
    Service::S3 {
        region: "us-west-2".into(),
        account: "123456789012".into(),
    }
}
fn tos() -> Service {
    Service::Tos {
        region: "cn-beijing".into(),
        private: false,
    }
}
fn fixture(service: Service) -> Target {
    Target {
        bucket: "ahadb-contract".into(),
        service,
        stream: [7; 32],
        backup: None,
        policy_epoch: NonZeroU64::new(3).unwrap(),
    }
}
fn key(bytes: &[u8]) -> String {
    format!(
        "ahadb/archive/1/{}/payload/{}",
        hex(&[7; 32]),
        hex(&Sha256::digest(bytes))
    )
}
fn fresh() -> Budget {
    Budget {
        requests: 100,
        bytes: 16 * 1024 * 1024,
        deadline: after(),
        timeout: WAIT,
    }
}
fn grant(t: &Target, access: Access) -> Grant {
    Grant {
        target: t.clone(),
        access,
        until: after(),
        versioning: Versioning::Never,
        standard_multi_az: true,
        conditional_put_checked: true,
        exclusive_writers: true,
        protected_lifecycle: true,
        credential: Credential::Synthetic,
    }
}
fn fake(key: &str, secret: &str, token: &str) -> Credential {
    Credential::Temporary {
        key: key.into(),
        secret: secret.into(),
        token: token.into(),
    }
}
fn cloud(t: &Target) -> Config {
    Config {
        target: t.clone(),
        budget: fresh(),
        route: Route::Regional,
    }
}

#[test]
fn only_named_regional_hosts_no_endpoints_from_requests() {
    let t = fixture(amazon());
    assert_eq!(
        t.host().unwrap(),
        "ahadb-contract.s3.us-west-2.amazonaws.com"
    );
    let mut other = t.clone();
    for bucket in [
        "no",
        "-a9",
        "abc-",
        "A.B",
        "../",
        "xn--test",
        "sthree-archive",
        "amzn-s3-demo-archive",
        "foo--x-s3",
        "foo--table-s3",
        "foo-s3alias",
        "foo--ol-s3",
        "foo.mrap",
        "foo-an",
        "ahadb-123456789013-us-west-2-an",
        "ahadb-123456789012-us-east-1-an",
        "us-1.example.org",
        "bad@key",
        &"x".repeat(64),
    ] {
        other.bucket = bucket.into();
        assert_eq!(other.host(), Err(Credentials))
    }
    assert!(matches!(cloud(&other).writer(|_| None), Err(Credentials)));
    other.bucket = "ahadb-123456789012-us-west-2-an".into();
    assert!(other.host().is_ok());
    other.service = tos();
    other.bucket = "local-s3alias".into();
    assert!(other.host().is_ok());
    for (region, account) in [
        ("us/q", "123456789012"),
        ("us-west-2", "1111"),
        ("us-west-2", "000a00000000"),
    ] {
        assert_eq!(
            fixture(Service::S3 {
                region: region.into(),
                account: account.into()
            })
            .host(),
            Err(Credentials)
        )
    }
    let china = Service::S3 {
        region: "cn-north-1".into(),
        account: "123456789012".into(),
    };
    assert!(
        fixture(china)
            .host()
            .unwrap()
            .ends_with(".amazonaws.com.cn")
    );
    let endpoint = |region: &str, private| {
        fixture(Service::Tos {
            region: region.into(),
            private,
        })
        .host()
    };
    assert_eq!(
        endpoint("cn-beijing", false).unwrap(),
        "ahadb-contract.tos-cn-beijing.volces.com"
    );
    assert_eq!(
        endpoint("cn-shanghai", true).unwrap(),
        "ahadb-contract.tos-cn-shanghai.ivolces.com"
    );
    for region in ["cn-foo/bar", "s3-cn-beijing"] {
        assert_eq!(endpoint(region, true), Err(Credentials))
    }
}

#[test]
fn absolute_key_scope_and_backup_operation_are_pinned() {
    let mut t = fixture(tos());
    let payload = key(b"data");
    assert!(matches!(t.key(&"a".repeat(257)), Err(Credentials)));
    let prefix = payload.split("payload").next().unwrap();
    assert!(t.key(&payload.replace("payload", "manifest")).is_ok());
    for path in [
        payload.replace("payload", "head"),
        payload.replace("07", "00"),
        format!("{prefix}payload"),
        format!("{prefix}payload/lower"),
        format!("{prefix}manifest/{}", "A".repeat(64)),
        format!("{prefix}payload/{}", "%".repeat(64)),
        format!("{payload}/.."),
        format!("{payload}?signature=x"),
    ] {
        assert!(matches!(t.key(&path), Err(Credentials)));
    }
    let locator = format!("ahadb/backup/1/{:032x}/{:032x}", 4, 5);
    assert!(t.key(&locator).is_err());
    t.backup = Some((NonZeroU128::new(4).unwrap(), NonZeroU128::new(5).unwrap()));
    assert!(matches!(t.key(&locator), Ok(Object::Ticket)));
    assert_eq!(t.key(&locator).unwrap().verify(b"opaque"), Ok(()));
    assert!(t.key(&format!("{locator}0")).is_err());
    assert_eq!(t.key(&payload).unwrap().verify(b"other"), Err(Unavailable));
}

#[test]
fn bytes_requests_and_deadlines_are_distinct_limits() {
    let mut b = fresh();
    b.bytes = MAX_PAYLOAD as u32;
    assert!(b.reserve(MAX_PAYLOAD).is_ok());
    assert_eq!(b.reserve(1), Err(Throttled));
    let mut b = fresh();
    b.requests = 1;
    assert_eq!(b.reserve(0), Err(Throttled));
    assert_eq!(b.reserve(MAX_PAYLOAD + 1), Err(Throttled));
    assert!(b.reserve(1).is_ok());
    assert_eq!(b.reserve(1), Err(Throttled));
    for timeout in [Duration::ZERO, Duration::from_secs(61)] {
        let mut b = fresh();
        b.timeout = timeout;
        assert_eq!(b.reserve(1), Err(Throttled));
    }
    let mut b = fresh();
    b.deadline = Instant::now();
    assert_eq!(b.reserve(1), Err(Throttled));
}

#[test]
fn drifted_or_unknown_provider_evidence_blocks_every_operation() {
    let t = fixture(amazon());
    let changes: [fn(&mut Grant); 14] = [
        |g| g.target.stream[0] ^= 1,
        |g| g.target.policy_epoch = NonZeroU64::new(4).unwrap(),
        |g| g.target.service = tos(),
        |g| g.target.backup = Some((NonZeroU128::MIN, NonZeroU128::MIN)),
        |g| g.target.bucket.push('x'),
        |g| g.access = Access::Create,
        |g| g.until = Instant::now(),
        |g| g.versioning = Versioning::Enabled,
        |g| g.versioning = Versioning::Suspended,
        |g| g.versioning = Versioning::Unknown,
        |g| g.standard_multi_az = false,
        |g| g.conditional_put_checked = false,
        |g| g.exclusive_writers = false,
        |g| g.protected_lifecycle = false,
    ];
    for change in changes {
        let mut g = grant(&t, Access::Read);
        change(&mut g);
        assert_eq!(g.check(&t, Access::Read, true), Err(Credentials));
    }
    // Even negative wire tests have no route to a service endpoint.
    let (cert, _) = pin(&t);
    let cfg = || local(&t, "127.0.0.1:5000".parse().unwrap(), cert.clone());
    let mut reader = cfg().reader(|_| None).unwrap();
    assert_eq!(reader.get_exact("not-a-key", 1), Err(Credentials));
    assert_eq!(reader.get_exact(&key(b"a"), 0), Err(Throttled));
    assert_eq!(reader.get_exact(&key(b"a"), 1), Err(Credentials));
    let mut lease = grant(&t, Access::Create);
    assert_eq!(lease.check(&t, Access::Create, false), Err(Credentials));
    lease.credential = fake("fake", "fake", "fake");
    assert_eq!(lease.check(&t, Access::Create, true), Err(Credentials));
    assert_eq!(lease.check(&t, Access::Create, false), Ok(()));
    let mut writer = cfg()
        .writer(move |_| Some(grant(&fixture(amazon()), Access::Read)))
        .unwrap();
    assert_eq!(writer.create_if_absent(&key(b"a"), b"a"), Err(Credentials));
}

#[test]
fn tos_official_v4_single_part_vector() {
    // Volcano Engine, "Signature mechanism for single-part upload", GET
    // example, request date 2022-01-01. Public dummy secret only.
    let empty = hex(&Sha256::digest([]));
    let signed = BTreeMap::from([
        ("host", "examplebucket.tos-cn-beijing.volces.com"),
        ("x-tos-content-sha256", empty.as_str()),
        ("x-tos-date", "20220101T000000Z"),
    ]);
    let (names, hash) = sign::canonical(&Method::GET, "exampleobject", &signed, &empty);
    assert_eq!(names, "host;x-tos-content-sha256;x-tos-date");
    assert_eq!(
        hash,
        "c5b4f2fac36f0a3351d91753998bd811d1c446c186a2b3fb2b9e420630f13534"
    );
    let to_sign =
        format!("TOS4-HMAC-SHA256\n20220101T000000Z\n20220101/cn-beijing/tos/request\n{hash}");
    assert_eq!(
        sign::signature("testSK", "cn-beijing", "20220101", &to_sign),
        "d40b66cf0054d1642843670d10fa095e1609c7896f25df217770b0abe717693b"
    );
}

#[test]
fn independent_signers_cover_condition_temporary_token_and_body() {
    for (s, prefix, algorithm) in [(amazon(), "amz", "AWS4"), (tos(), "tos", "TOS4")] {
        let host = fixture(s.clone()).host().unwrap();
        for body in [None, Some(b"message".as_slice())] {
            let signed = sign::request(
                &host,
                &s,
                fake("sample-id_1", "test", "private"),
                "object",
                body,
            )
            .unwrap();
            assert_eq!(signed.url, format!("https://{host}/object"));
            let h = signed.headers;
            let auth = h[header::AUTHORIZATION].to_str().unwrap();
            assert!(auth.starts_with(algorithm));
            assert!(h[header::AUTHORIZATION].is_sensitive());
            let token = format!("x-{prefix}-security-token");
            assert!(auth.contains(&token));
            assert!(h[&token].is_sensitive());
            assert_eq!(auth.contains("if-none-match"), body.is_some());
            let class = format!("x-{prefix}-storage-class");
            assert_eq!(auth.contains(&class), body.is_some());
            assert_eq!(
                h.get("if-none-match").map(|v| v.as_bytes()),
                body.map(|_| &b"*"[..])
            );
            assert_eq!(
                h.get(&class).map(|v| v.as_bytes()),
                body.map(|_| &b"STANDARD"[..])
            );
            assert_eq!(h[&token], "private");
            let owner = "x-amz-expected-bucket-owner";
            assert_eq!(auth.contains(owner), prefix == "amz");
            assert_eq!(
                h.get(owner).map(|v| v.as_bytes()),
                (prefix == "amz").then_some(&b"123456789012"[..])
            );
            assert_eq!(
                h[format!("x-{prefix}-content-sha256")].as_bytes(),
                hex(&Sha256::digest(body.unwrap_or_default())).as_bytes()
            );
        }
    }
    for c in [
        fake("", "s", "t"),
        fake("x/y", "s", "t"),
        fake("id", "", "t"),
        fake("id", "s", "bad\nvalue"),
    ] {
        assert!(matches!(
            sign::request("test", &tos(), c, "k", None),
            Err(Credentials)
        ))
    }
    assert!(matches!(
        sign::request("bad\nhost", &amazon(), Credential::Synthetic, "k", None),
        Err(Credentials)
    ));
    assert!(matches!(
        sign::request("bad\nhost", &tos(), Credential::Synthetic, "k", None),
        Err(Credentials)
    ));
    let temp = object_store::aws::AwsCredential {
        key_id: "test".into(),
        secret_key: "dummy".into(),
        token: Some("bad\n".into()),
    };
    assert!(matches!(
        sign::aws(
            "https://bucket.invalid/key",
            Method::GET,
            "us-west-2",
            "123456789012",
            &temp,
            [0; 32]
        ),
        Err(Credentials)
    ));
}

#[test]
fn http_errors_are_not_missing_or_success() {
    for (code, role, fault) in [
        (401, Access::Read, Credentials),
        (403, Access::Create, Credentials),
        (404, Access::Read, Missing),
        (404, Access::Create, Unavailable),
        (503, Access::Read, Throttled),
        (429, Access::Create, Throttled),
        (409, Access::Create, Unavailable),
        (412, Access::Read, Unavailable),
        (408, Access::Read, Timeout),
        (504, Access::Create, Timeout),
        (301, Access::Create, Unavailable),
    ] {
        assert_eq!(
            transport::status(StatusCode::from_u16(code).unwrap(), role),
            fault
        );
    }
    let mut h = HeaderMap::new();
    assert_eq!(transport::attributes(&h), Err(Unavailable));
    for bad in ["\"\"", "abc\"", "\"abc", "\"a\"b\"", "\"a b\""] {
        h.insert(header::ETAG, HeaderValue::from_static(bad));
        assert_eq!(transport::attributes(&h), Err(Unavailable));
    }
    h.insert(header::ETAG, HeaderValue::from_static("\"opaque-3\""));
    assert_eq!(transport::attributes(&h), Ok(()));
    for name in [
        "content-encoding",
        "transfer-encoding",
        "content-range",
        "x-tos-object-type",
        "x-tos-symlink-target",
        "x-amz-delete-marker",
        "x-tos-delete-marker",
        "x-tos-version-id",
        "x-amz-version-id",
        "x-amz-storage-class",
        "x-tos-storage-class",
    ] {
        h.insert(name, HeaderValue::from_static("ARCHIVE"));
        assert_eq!(transport::attributes(&h), Err(Unavailable));
        h.remove(name);
    }
    h.insert("x-amz-storage-class", HeaderValue::from_static("STANDARD"));
    assert_eq!(transport::attributes(&h), Ok(()));
    for name in ["x-amz-storage-class", "x-tos-storage-class"] {
        let mut repeated = h.clone();
        repeated.append(name, HeaderValue::from_static("STANDARD"));
        assert_eq!(transport::attributes(&repeated), Err(Unavailable));
    }
    h.append(header::ETAG, HeaderValue::from_static("\"duplicate\""));
    assert_eq!(transport::attributes(&h), Err(Unavailable));
}

fn pin(t: &Target) -> (Vec<u8>, Arc<rustls::ServerConfig>) {
    use rustls::pki_types::PrivatePkcs8KeyDer;
    let cert =
        rcgen::generate_simple_self_signed(vec![format!("{}.invalid", t.host().unwrap())]).unwrap();
    let key = PrivatePkcs8KeyDer::from(cert.signing_key.serialize_der());
    let cert = cert.cert.der().clone();
    let server = rustls::ServerConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_protocol_versions(&[&rustls::version::TLS13])
    .unwrap()
    .with_no_client_auth()
    .with_single_cert(vec![cert.clone()], key.into())
    .unwrap();
    (cert.to_vec(), Arc::new(server))
}

fn local(t: &Target, address: SocketAddr, certificate: Vec<u8>) -> Config {
    Config {
        target: t.clone(),
        budget: fresh(),
        route: Route::Loopback {
            address,
            certificate,
        },
    }
}

#[test]
fn runtime_initialization_async_reentry_and_invalid_loopback_are_closed() {
    use tokio::runtime::Builder;
    let t = fixture(amazon());
    for (addr, cert) in [
        ("192.0.2.1:5000", vec![]),
        ("127.0.0.1:0", vec![]),
        ("127.0.0.1:5000", vec![0; 16385]),
    ] {
        assert!(matches!(
            local(&t, addr.parse().unwrap(), cert).reader(|_| None),
            Err(Credentials)
        ));
    }
    assert!(matches!(
        local(&t, "127.0.0.1:5000".parse().unwrap(), vec![0; 32]).reader(|_| None),
        Err(Unavailable)
    ));
    assert!(matches!(
        Channel::attach(
            "mock.invalid".into(),
            true,
            reqwest::Client::new(),
            Err(io::Error::other("runtime"))
        ),
        Err(Unavailable)
    ));
    let ch = Channel::open("mock.invalid".into(), Route::Regional).unwrap();
    let probe = || std::future::ready(Err::<(), _>(Missing));
    assert_eq!(ch.run(Instant::now(), probe()), Err(Throttled));
    assert_eq!(ch.run(after(), probe()), Err(Missing));
    assert_eq!(
        ch.run(
            Instant::now() + Duration::from_millis(100),
            std::future::pending::<Result<()>>()
        ),
        Err(Timeout)
    );
    Builder::new_current_thread()
        .build()
        .unwrap()
        .block_on(async {
            assert_eq!(ch.run(after(), probe()), Err(Unavailable));
            drop(ch)
        });
}

#[test]
fn before_dispatch_and_after_network_authorizations_each_matter() {
    let t = fixture(amazon());
    let (cert, _) = pin(&t);
    let config = || local(&t, "127.0.0.1:5000".parse().unwrap(), cert.clone());
    let mut writer = config()
        .writer(|_| Some(grant(&fixture(amazon()), Access::Create)))
        .unwrap();
    assert_eq!(
        writer.create_if_absent(&key(b"abc"), b"bad"),
        Err(Unavailable)
    );
    writer.0.channel.host = "bad\n.invalid".into();
    assert_eq!(
        writer.create_if_absent(&key(b"abc"), b"abc"),
        Err(Credentials)
    );
    let mut reader = config()
        .reader(|_| Some(grant(&fixture(amazon()), Access::Read)))
        .unwrap();
    reader.0.channel.host = "bad\n.invalid".into();
    assert_eq!(reader.get_exact(&key(b"abc"), 3), Err(Credentials));
    // The first authorization succeeds. Even a valid network response must
    // be suppressed if the reader or writer grant was revoked in flight.
    let (cfg, server) = scripted(&t, vec![EXACT]);
    let mut ticket = Some(grant(&t, Access::Read));
    let mut reader = cfg.reader(move |_| ticket.take()).unwrap();
    assert_eq!(reader.get_exact(&key(b"abc"), 3), Err(Credentials));
    server.join().unwrap();

    let (cfg, server) = scripted(&t, vec![OK]);
    let mut ticket = Some(grant(&t, Access::Create));
    let mut writer = cfg.writer(move |_| ticket.take()).unwrap();
    assert_eq!(writer.create_if_absent("outside", b"x"), Err(Credentials));
    assert_eq!(writer.create_if_absent(&key(b""), b""), Err(Throttled));
    assert_eq!(
        writer.create_if_absent(&key(b"abc"), b"abc"),
        Err(Credentials)
    );
    server.join().unwrap();
    let now = Instant::now();
    assert_eq!(complete(Ok(()), now, after(), now), Err(Credentials));
    assert_eq!(complete(Ok(()), after(), now, now), Err(Timeout));
    assert_eq!(complete(Ok(()), after(), after(), now), Ok(()));
}

fn accept(listener: &TcpListener) -> std::net::TcpStream {
    let until = after();
    loop {
        match listener.accept() {
            Ok((stream, _)) => {
                stream.set_nonblocking(false).unwrap();
                stream.set_read_timeout(Some(WAIT)).unwrap();
                stream.set_write_timeout(Some(WAIT)).unwrap();
                return stream;
            }
            Err(e) if e.kind() == io::ErrorKind::WouldBlock && Instant::now() < until => {
                thread::sleep(Duration::from_millis(1))
            }
            other => panic!("{other:?}"),
        }
    }
}

// One scripted response per connection. No network path outside loopback.
fn scripted(t: &Target, fixtures: Vec<&'static str>) -> (Config, thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let (cert, server) = pin(t);
    let cfg = local(t, listener.local_addr().unwrap(), cert);
    let handle = thread::spawn(move || {
        for reply in fixtures {
            let socket = accept(&listener);
            if reply == "close-before-tls" {
                continue;
            }
            let tls = rustls::ServerConnection::new(server.clone()).unwrap();
            let mut input = BufReader::new(rustls::StreamOwned::new(tls, socket));
            let mut size = 0;
            loop {
                let mut line = String::new();
                assert!(input.read_line(&mut line).unwrap() > 0);
                if line == "\r\n" {
                    break;
                }
                if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length: ") {
                    size = value.trim().parse().unwrap()
                }
            }
            input.read_exact(&mut vec![0; size]).unwrap();
            let wire = input.get_mut();
            if !reply.is_empty() {
                write!(wire, "HTTP/1.1 {reply}").unwrap();
            }
            wire.conn.send_close_notify();
            wire.flush().unwrap();
        }
    });
    (cfg, handle)
}
const OK: &str = "200 OK\r\nETag: \"opaque\"\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
const BAD: &str = "200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
const MISSING: &str = "404 Missing\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
const EXACT: &str =
    "200 OK\r\nETag: \"opaque\"\r\nContent-Length: 3\r\nConnection: close\r\n\r\nabc";

#[test]
fn conditional_requests_distinguish_loss_disconnect_conflict_and_precondition() {
    let exists = "412 Exists\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
    let conflict = "409 Conflict\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
    let t = fixture(amazon());
    let (cfg, server) = scripted(&t, vec![OK, exists, conflict, BAD, "", "close-before-tls"]);
    let mut w = cfg
        .writer(move |_| Some(grant(&t, Access::Create)))
        .unwrap();
    for expected in [
        Ok(Creation::Created),
        Ok(Creation::Exists),
        Err(Unavailable),
        Err(Unavailable),
        Err(Timeout),
        Err(Unavailable),
    ] {
        assert_eq!(w.create_if_absent(&key(b"abc"), b"abc"), expected);
    }
    server.join().unwrap();
}

#[test]
fn read_exactly_one_full_nonversioned_body() {
    let truncated =
        "200 OK\r\nETag: \"opaque\"\r\nContent-Length: 3\r\nConnection: close\r\n\r\nab";
    let t = fixture(tos());
    let (cfg, server) = scripted(&t, vec![EXACT, EXACT, OK, BAD, MISSING, truncated, ""]);
    let mut r = cfg.reader(move |_| Some(grant(&t, Access::Read))).unwrap();
    assert_eq!(r.get_exact(&key(b"abc"), 3), Ok(b"abc".to_vec()));
    assert_eq!(r.get_exact(&key(b"xxx"), 3), Err(Unavailable));
    for expected in [Unavailable, Unavailable, Missing, Unavailable, Unavailable] {
        assert_eq!(r.get_exact(&key(b"abc"), 3), Err(expected));
    }
    server.join().unwrap();
}

#[test]
fn reject_frames_that_disagree_with_the_length_header() {
    let ch = Channel::open("mock.invalid".into(), Route::Regional).unwrap();
    for length in [1, 2, 3] {
        let r = http::Response::builder()
            .header(header::CONTENT_LENGTH, length)
            .body(vec![0; 2])
            .unwrap();
        let actual = ch.run(after(), transport::receive(r.into(), length));
        if length == 2 {
            assert_eq!(actual, Ok(vec![0; 2]))
        } else {
            assert_eq!(actual, Err(Unavailable))
        }
    }
    let r = http::Response::builder()
        .header(header::CONTENT_LENGTH, 1)
        .header(header::CONTENT_LENGTH, 1)
        .body(vec![0])
        .unwrap();
    assert_eq!(
        ch.run(after(), transport::receive(r.into(), 1)),
        Err(Unavailable)
    );
}
