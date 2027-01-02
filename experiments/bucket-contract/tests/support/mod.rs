//! Ephemeral TLS endpoint with a single atomic map per isolated vault.
mod signature;
use ahadb_archive::{Digest, MAX_PAYLOAD};
use ahadb_buckets::{
    Access, Budget, Config, Credential, Grant, Reader, Route, Service, Target, Versioning, Writer,
};
use rustls::{ServerConfig, ServerConnection, StreamOwned, pki_types::PrivatePkcs8KeyDer};
use std::{
    collections::{BTreeMap, VecDeque},
    io::{self, BufRead, BufReader, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    num::{NonZeroU64, NonZeroU128},
    sync::{
        Arc, Condvar, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};
const LIMIT: Duration = Duration::from_secs(15);
fn end() -> Instant {
    Instant::now() + LIMIT
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Cloud {
    Aws,
    Tos,
}
pub const SERVICES: [Cloud; 2] = [Cloud::Aws, Cloud::Tos];
impl Cloud {
    fn service(self) -> Service {
        match self {
            Self::Aws => Service::S3 {
                region: "us-west-2".into(),
                account: "123456789012".into(),
            },
            Self::Tos => Service::Tos {
                region: "cn-beijing".into(),
                private: true,
            },
        }
    }
    fn host(self, bucket: &str) -> String {
        let suffix = match self {
            Self::Aws => "s3.us-west-2.amazonaws.com",
            Self::Tos => "tos-cn-beijing.ivolces.com",
        };
        format!("{bucket}.{suffix}.invalid")
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Action {
    CloseBeforeStore,
    CloseAfterStore,
    Status(u16),
    Corrupt,
    Truncate,
    Versioned,
    Redirect,
    Revoke,
    Normal,
}

#[derive(Default)]
struct Data {
    values: BTreeMap<String, Vec<u8>>,
    steps: VecDeque<(&'static str, Action)>,
    requests: Vec<(String, String)>,
}

#[derive(Default)]
struct Pair {
    count: Mutex<u32>,
    cv: Condvar,
}
impl Pair {
    fn arrive(&self) {
        let mut count = self.count.lock().unwrap();
        *count += 1;
        self.cv.notify_all();
        let (now, limit) = self
            .cv
            .wait_timeout_while(count, LIMIT, |n| *n < 2)
            .unwrap();
        assert!(
            !limit.timed_out() && *now >= 2,
            "conditional writes never overlapped"
        );
    }
}

struct Context {
    cloud: Cloud,
    host: String,
    config: Arc<ServerConfig>,
    data: Mutex<Data>,
    racing: AtomicBool,
    race: Pair,
    revoked: AtomicBool,
    done: AtomicBool,
}
pub struct ServiceStub {
    address: SocketAddr,
    certificate: Vec<u8>,
    target: Target,
    context: Arc<Context>,
    listener: Option<JoinHandle<()>>,
}

struct Message {
    verb: String,
    path: String,
    headers: BTreeMap<String, String>,
    body: Vec<u8>,
}

impl Message {
    fn read(input: &mut impl BufRead) -> Self {
        let mut start = String::new();
        assert!(input.read_line(&mut start).unwrap() > 0);
        let mut parts = start.split_whitespace();
        let verb = parts.next().unwrap().to_string();
        let path = parts.next().unwrap().to_string();
        assert!(path.starts_with("/ahadb/"));
        assert_eq!(parts.next(), Some("HTTP/1.1"));
        let mut headers = BTreeMap::new();
        loop {
            let mut line = String::new();
            assert!(input.read_line(&mut line).unwrap() > 0);
            if line == "\r\n" {
                break;
            }
            let (name, value) = line.split_once(':').unwrap();
            assert!(
                headers
                    .insert(name.to_ascii_lowercase(), value.trim().to_owned())
                    .is_none()
            );
        }
        let size = headers
            .get("content-length")
            .map(|n| n.parse().unwrap())
            .unwrap_or(0);
        assert!(size <= MAX_PAYLOAD);
        let mut body = vec![0; size];
        input.read_exact(&mut body).unwrap();
        Self {
            verb,
            path,
            headers,
            body,
        }
    }
}

impl Context {
    fn serve(&self, socket: TcpStream) {
        socket.set_nonblocking(false).unwrap();
        socket.set_read_timeout(Some(LIMIT)).unwrap();
        socket.set_write_timeout(Some(LIMIT)).unwrap();
        let tls = ServerConnection::new(self.config.clone()).unwrap();
        let mut incoming = BufReader::new(StreamOwned::new(tls, socket));
        let request = Message::read(&mut incoming);
        let wire = incoming.get_mut();
        assert_eq!(wire.conn.server_name(), Some(self.host.as_str()));
        signature::verify(&request, self.cloud, &self.host);
        let write = request.verb == "PUT";
        if write && self.racing.load(Ordering::Acquire) {
            self.race.arrive()
        }
        let (action, status, mut bytes) = {
            let mut data = self.data.lock().unwrap();
            data.requests
                .push((request.verb.clone(), request.path.clone()));
            let action = if data
                .steps
                .front()
                .is_some_and(|(verb, _)| *verb == request.verb)
            {
                data.steps.pop_front().unwrap().1
            } else {
                Action::Normal
            };
            match action {
                Action::CloseBeforeStore => return,
                Action::Status(code) => (action, code, vec![]),
                Action::Redirect => (action, 307, vec![]),
                _ if write => {
                    if let std::collections::btree_map::Entry::Vacant(vacant) =
                        data.values.entry(request.path)
                    {
                        vacant.insert(request.body);
                        (action, 200, vec![])
                    } else {
                        (action, 412, vec![])
                    }
                }
                _ => match data.values.get(&request.path) {
                    None => (action, 404, vec![]),
                    Some(bytes) => (action, 200, bytes.clone()),
                },
            }
        };
        if action == Action::CloseAfterStore {
            return;
        }
        if action == Action::Revoke {
            self.revoked.store(true, Ordering::Release)
        }
        let advertised = bytes.len();
        if action == Action::Corrupt {
            bytes[0] ^= 1
        }
        if action == Action::Truncate {
            bytes.pop().unwrap();
        }
        let prefix = match self.cloud {
            Cloud::Aws => "amz",
            Cloud::Tos => "tos",
        };
        let mut extra = String::new();
        if action == Action::Versioned {
            extra = format!("x-{prefix}-version-id: unexpected\r\n")
        }
        if action == Action::Redirect {
            extra = format!("Location: https://{}{}\r\n", self.host, "/forbidden");
        }
        write!(wire,"HTTP/1.1 {status} synthetic\r\nContent-Length: {advertised}\r\nETag: \"opaque-client-id\"\r\nx-{prefix}-storage-class: STANDARD\r\n{extra}Connection: close\r\n\r\n").unwrap();
        wire.write_all(&bytes).unwrap();
        wire.conn.send_close_notify();
        wire.flush().unwrap();
    }
}

impl ServiceStub {
    pub fn new(cloud: Cloud, stream: Digest, backup: Option<(NonZeroU128, NonZeroU128)>) -> Self {
        let bucket = if backup.is_some() {
            "backup-contract"
        } else {
            "primary-contract"
        };
        let host = cloud.host(bucket);
        let identity = rcgen::generate_simple_self_signed(vec![host.clone()]).unwrap();
        let cert = identity.cert.der().clone();
        let key = PrivatePkcs8KeyDer::from(identity.signing_key.serialize_der());
        let config = ServerConfig::builder_with_provider(Arc::new(
            rustls::crypto::aws_lc_rs::default_provider(),
        ))
        .with_protocol_versions(&[&rustls::version::TLS13])
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![cert.clone()], key.into())
        .unwrap();
        let context = Arc::new(Context {
            cloud,
            host,
            config: Arc::new(config),
            data: Mutex::default(),
            racing: AtomicBool::new(false),
            race: Pair::default(),
            revoked: AtomicBool::new(false),
            done: AtomicBool::new(false),
        });
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let address = listener.local_addr().unwrap();
        let shared = context.clone();
        let listener = thread::spawn(move || {
            thread::scope(|pool| {
                while !shared.done.load(Ordering::Acquire) {
                    match listener.accept() {
                        Ok((socket, _)) => {
                            let s = shared.clone();
                            pool.spawn(move || s.serve(socket));
                        }
                        Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                            thread::sleep(Duration::from_millis(1))
                        }
                        Err(e) => panic!("{e}"),
                    }
                }
            })
        });
        let target = Target {
            service: cloud.service(),
            bucket: bucket.into(),
            stream,
            backup,
            policy_epoch: NonZeroU64::new(3).unwrap(),
        };
        Self {
            address,
            certificate: cert.to_vec(),
            target,
            context,
            listener: Some(listener),
        }
    }
    fn config(&self) -> Config {
        Config {
            target: self.target.clone(),
            budget: Budget {
                requests: 300,
                bytes: 64 * 1024 * 1024,
                deadline: end(),
                timeout: LIMIT,
            },
            route: Route::Loopback {
                address: self.address,
                certificate: self.certificate.clone(),
            },
        }
    }
    fn gate(&self, access: Access) -> impl FnMut(&str) -> Option<Grant> + Send + 'static {
        let target = self.target.clone();
        let ctx = self.context.clone();
        move |_| {
            if ctx.revoked.load(Ordering::Acquire) {
                return None;
            }
            Some(Grant {
                target: target.clone(),
                access,
                until: end(),
                versioning: Versioning::Never,
                standard_multi_az: true,
                conditional_put_checked: true,
                exclusive_writers: true,
                protected_lifecycle: true,
                credential: Credential::Synthetic,
            })
        }
    }
    pub fn reader(&self) -> Reader {
        self.config().reader(self.gate(Access::Read)).unwrap()
    }
    pub fn writer(&self) -> Writer {
        self.config().writer(self.gate(Access::Create)).unwrap()
    }
    pub fn script(&self, verb: &'static str, action: Action) {
        self.context
            .data
            .lock()
            .unwrap()
            .steps
            .push_back((verb, action))
    }
    pub fn requests(&self) -> Vec<(String, String)> {
        self.context.data.lock().unwrap().requests.clone()
    }
    pub fn len(&self) -> usize {
        self.context.data.lock().unwrap().values.len()
    }
    pub fn race(&self) {
        self.context.racing.store(true, Ordering::Release)
    }
}
impl Drop for ServiceStub {
    fn drop(&mut self) {
        self.context.done.store(true, Ordering::Release);
        let result = self.listener.take().unwrap().join();
        if !thread::panicking() {
            result.unwrap();
            assert!(
                self.context.data.lock().unwrap().steps.is_empty(),
                "fault injection was not reached"
            );
        }
    }
}
