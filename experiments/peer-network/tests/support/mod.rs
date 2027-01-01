//! Transparent TCP relays can cut a node off from both other voters. They
//! never decrypt a byte. Certificates and physical routes live only here.
use super::{ALL, id, identity};
use ahadb_peer::{Binding, Credentials, Endpoint, Lane, Link, Network, PrivateKeyDer, Remote};
use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair, KeyUsagePurpose};
use std::{collections::BTreeMap, net::SocketAddr, num::NonZeroU32, time::Duration};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::{mpsc, oneshot},
    task::JoinSet,
    time::{sleep, timeout},
};

const PAIRS: [(u64, u64); 3] = [(1, 2), (1, 3), (2, 3)];
const LANES: [Lane; 2] = [Lane::Control, Lane::Replication];
const EPOCH: u32 = 38;
type Switch = mpsc::Sender<(bool, oneshot::Sender<()>)>;

async fn relay(
    listener: TcpListener,
    target: SocketAddr,
    mut changes: mpsc::Receiver<(bool, oneshot::Sender<()>)>,
) {
    let mut live = JoinSet::new();
    let mut enabled = true;
    loop {
        tokio::select! {
            change=changes.recv()=>{
                let Some((next,confirm))=change else{return};
                enabled=next;
                if !enabled{live.shutdown().await;}
                confirm.send(()).unwrap();
            }
            request=listener.accept()=>{
                let (mut incoming,src)=request.unwrap();
                assert!(src.ip().is_loopback());
                if !enabled {continue}
                assert!(live.len()<8);
                live.spawn(async move {
                    incoming.set_nodelay(true).unwrap();
                    let mut outgoing=TcpStream::connect(target).await.unwrap();
                    outgoing.set_nodelay(true).unwrap();
                    let _=tokio::io::copy_bidirectional(&mut incoming,&mut outgoing).await;
                });
            }
            completed=live.join_next(),if !live.is_empty()=>{completed.unwrap().unwrap();}
        }
    }
}

async fn socket() -> TcpListener {
    TcpListener::bind(("127.0.0.1", 0)).await.unwrap()
}

pub struct Fabric {
    pub networks: BTreeMap<u64, Network>,
    relays: BTreeMap<(u64, u64), Switch>,
    _tasks: JoinSet<()>,
    pub isolated: bool,
}

impl Fabric {
    pub async fn create(bindings: &[Binding]) -> Self {
        let mut root = CertificateParams::new(Vec::new()).unwrap();
        root.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        root.key_usages = vec![
            KeyUsagePurpose::KeyCertSign,
            KeyUsagePurpose::DigitalSignature,
            KeyUsagePurpose::CrlSign,
        ];
        let signing = KeyPair::generate().unwrap();
        let authority = root.self_signed(&signing).unwrap().der().clone();
        let issuer = Issuer::new(root, signing);
        let keys: BTreeMap<_, _> = ALL
            .into_iter()
            .map(|n| {
                let host = identity(n);
                let link = Link {
                    local: host.node,
                    deployment: host.deployment,
                    remote: id(u128::from(n % 3 + 1)),
                };
                let cert = CertificateParams::new(vec![link.server_name()]).unwrap();
                let key = KeyPair::generate().unwrap();
                let signed = cert.signed_by(&key, &issuer).unwrap();
                (n, (signed.der().clone(), key))
            })
            .collect();
        let mut tasks = JoinSet::new();
        let mut relays = BTreeMap::new();
        let mut specs = BTreeMap::<u64, Vec<Remote>>::new();
        for (a, b) in PAIRS {
            let accept = socket().await;
            let proxy = socket().await;
            let addr = proxy.local_addr().unwrap();
            let (switch, rx) = mpsc::channel(1);
            tasks.spawn(relay(proxy, accept.local_addr().unwrap(), rx));
            relays.insert((a, b), switch);
            for (me, peer, endpoint) in [
                (a, b, Endpoint::Dial(addr)),
                (b, a, Endpoint::Listen(accept)),
            ] {
                let (certificate, key) = &keys[&me];
                let credentials = Credentials {
                    authority: authority.clone(),
                    certificate: certificate.clone(),
                    key: PrivateKeyDer::Pkcs8(key.serialize_der().into()),
                    peer: keys[&peer].0.clone(),
                };
                specs.entry(me).or_default().push(Remote {
                    node: peer,
                    credentials,
                    epoch: NonZeroU32::new(EPOCH).unwrap(),
                    endpoint,
                });
            }
        }
        let networks = specs
            .into_iter()
            .map(|(n, remote)| {
                let peers = remote
                    .try_into()
                    .unwrap_or_else(|_| panic!("wrong peer count"));
                (n, Network::start(identity(n), bindings, peers).unwrap())
            })
            .collect();
        let fabric = Self {
            networks,
            relays,
            _tasks: tasks,
            isolated: false,
        };
        fabric.wait_connections().await;
        fabric
    }

    pub fn generations(&self, a: u64, b: u64) -> [u64; 2] {
        LANES.map(|lane| self.networks[&a].generation(b, lane).unwrap())
    }

    pub async fn wait_connections(&self) {
        timeout(Duration::from_secs(12), async {
            loop {
                let complete = PAIRS.into_iter().all(|(a, b)| {
                    LANES.into_iter().all(|lane| {
                        let x = self.networks[&a].generation(b, lane);
                        let y = self.networks[&b].generation(a, lane);
                        if self.isolated && a == 1 {
                            x.is_none() && y.is_none()
                        } else {
                            x == y
                                && x.is_some_and(|g| g >> 32 == u64::from(EPOCH) && g as u32 != 0)
                        }
                    })
                });
                if complete {
                    return;
                }
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("links did not reach the requested state");
    }

    pub async fn isolate_first(&mut self, down: bool) {
        for n in [2, 3] {
            let (confirm, rx) = oneshot::channel();
            self.relays[&(1, n)].send((!down, confirm)).await.unwrap();
            rx.await.unwrap();
        }
        self.isolated = down;
        self.wait_connections().await;
    }

    pub async fn notified(&self) {
        let [a, b, c] = ALL.map(|n| self.networks[&n].notifier());
        tokio::select! {_=a.notified()=>(),_=b.notified()=>(),_=c.notified()=>()}
    }
}
