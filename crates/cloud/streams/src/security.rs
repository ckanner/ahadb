//! A dedicated TLS 1.3 configuration, independent of feature unification in
//! other clients. Both sides verify the chain and the provisioned peer leaf.
use crate::{Error, Link, Result};
use rustls::pki_types::ServerName;
pub use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::{
    ClientConfig, RootCertStore, ServerConfig, crypto::aws_lc_rs, server::WebPkiClientVerifier,
};
use std::sync::Arc;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio_rustls::{TlsAcceptor, TlsConnector, TlsStream};

pub struct Credentials {
    pub authority: CertificateDer<'static>,
    pub certificate: CertificateDer<'static>,
    pub key: PrivateKeyDer<'static>,
    /// Exact leaf certificate of the other node, from the trusted roster.
    pub peer: CertificateDer<'static>,
}

impl Link {
    pub(super) fn remote_name(self) -> String {
        Link {
            local: self.remote,
            remote: self.local,
            ..self
        }
        .server_name()
    }

    /// Required server DNS SAN for the local identity.
    pub fn server_name(self) -> String {
        format!(
            "n{:032x}.d{:032x}.ahadb.internal",
            self.local.get(),
            self.deployment.get()
        )
    }
}

pub(super) trait Duplex: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Duplex for T {}
pub(super) type Socket = Box<dyn Duplex>;
pub(super) type Secure = TlsStream<Socket>;

enum Mode {
    Client(TlsConnector, ServerName<'static>),
    Server(TlsAcceptor),
}

pub(super) struct Auth {
    mode: Mode,
    expected: CertificateDer<'static>,
}

impl Auth {
    pub fn new(link: Link, credentials: Credentials) -> Result<Self> {
        let Credentials {
            authority,
            certificate,
            key,
            peer,
        } = credentials;
        if certificate == peer {
            return Err(Error::Authentication);
        }
        let mut roots = RootCertStore::empty();
        roots.add(authority).map_err(|_| Error::Authentication)?;
        let provider = Arc::new(aws_lc_rs::default_provider());
        let versions = &[&rustls::version::TLS13];
        let mode = if link.local < link.remote {
            let name = link.remote_name();
            let mut cfg = ClientConfig::builder_with_provider(provider)
                .with_protocol_versions(versions)
                .expect("AWS-LC TLS 1.3")
                .with_root_certificates(roots)
                .with_client_auth_cert(vec![certificate], key)
                .map_err(|_| Error::Authentication)?;
            cfg.alpn_protocols = vec![b"h2".to_vec()];
            cfg.resumption = rustls::client::Resumption::disabled();
            cfg.enable_early_data = false;
            Mode::Client(
                TlsConnector::from(Arc::new(cfg)),
                ServerName::try_from(name).expect("fixed DNS labels"),
            )
        } else {
            let verifier =
                WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider.clone())
                    .build()
                    .expect("nonempty validated CA");
            let mut cfg = ServerConfig::builder_with_provider(provider)
                .with_protocol_versions(versions)
                .expect("AWS-LC TLS 1.3")
                .with_client_cert_verifier(verifier)
                .with_single_cert(vec![certificate], key)
                .map_err(|_| Error::Authentication)?;
            cfg.alpn_protocols = vec![b"h2".to_vec()];
            cfg.max_early_data_size = 0;
            cfg.send_tls13_tickets = 0;
            Mode::Server(TlsAcceptor::from(Arc::new(cfg)))
        };
        Ok(Self {
            mode,
            expected: peer,
        })
    }

    pub(super) fn verify(
        &self,
        alpn: Option<&[u8]>,
        leaf: Option<&CertificateDer<'_>>,
    ) -> Result<()> {
        if alpn != Some(b"h2") || leaf != Some(&self.expected) {
            return Err(Error::Authentication);
        }
        Ok(())
    }

    pub async fn handshake(&self, socket: Socket, dial: bool) -> Result<Secure> {
        let secured: Secure = match (&self.mode, dial) {
            (Mode::Client(connector, name), true) => connector
                .connect(name.clone(), socket)
                .await
                .map(Into::into),
            (Mode::Server(acceptor), false) => acceptor.accept(socket).await.map(Into::into),
            _ => return Err(Error::Identity),
        }
        .map_err(|_| Error::Authentication)?;
        let session = secured.get_ref().1;
        self.verify(
            session.alpn_protocol(),
            session.peer_certificates().and_then(|chain| chain.first()),
        )?;
        Ok(secured)
    }
}
