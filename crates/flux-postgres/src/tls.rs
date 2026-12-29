//! Client TLS configuration beyond the transport's verifying default.

use std::sync::{Arc, OnceLock};

use flux_network::tls::rustls::{
    self, ClientConfig, DigitallySignedStruct, SignatureScheme,
    client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier},
    crypto::{CryptoProvider, WebPkiSupportedAlgorithms},
    pki_types::{CertificateDer, ServerName, UnixTime},
};

pub(crate) fn check_server_name(name: &str) {
    ServerName::try_from(name).expect("valid TLS server name");
}

/// Accepts any certificate, as libpq's `sslmode=require` does. Handshake
/// signatures are still checked, so the peer must hold the key it presents.
#[derive(Debug)]
struct AnyCertificate(WebPkiSupportedAlgorithms);

impl ServerCertVerifier for AnyCertificate {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(message, cert, dss, &self.0)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(message, cert, dss, &self.0)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.supported_schemes()
    }
}

/// The shared unverified config, over the same aws-lc-rs provider the transport
/// uses.
pub(crate) fn unverified() -> Arc<ClientConfig> {
    static CONFIG: OnceLock<Arc<ClientConfig>> = OnceLock::new();
    CONFIG
        .get_or_init(|| {
            let provider: Arc<CryptoProvider> =
                Arc::new(rustls::crypto::aws_lc_rs::default_provider());
            let verifier = Arc::new(AnyCertificate(provider.signature_verification_algorithms));
            Arc::new(
                ClientConfig::builder_with_provider(provider)
                    .with_safe_default_protocol_versions()
                    .expect("aws-lc-rs supports standard TLS")
                    .dangerous()
                    .with_custom_certificate_verifier(verifier)
                    .with_no_client_auth(),
            )
        })
        .clone()
}

#[cfg(test)]
mod tests {
    use std::{io, sync::Arc};

    use flux_network::tls::rustls::{
        self, ClientConfig, RootCertStore, ServerConfig, ServerConnection,
        pki_types::PrivatePkcs8KeyDer,
    };

    use crate::{Postgres, SslMode};

    #[test]
    fn custom_tls_roots_verify_the_server_name() {
        let key = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let server = ServerConfig::builder_with_provider(provider.clone())
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(
                vec![key.cert.der().clone()],
                PrivatePkcs8KeyDer::from(key.signing_key.serialize_der()).into(),
            )
            .unwrap();
        let server = Arc::new(server);
        let mut roots = RootCertStore::empty();
        roots.add(key.cert.der().clone()).unwrap();
        let config = ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth();

        let handshake = |pg: &Postgres| -> io::Result<()> {
            let mut client = pg.tls_session();
            let mut peer = ServerConnection::new(server.clone()).unwrap();
            let mut wire = Vec::new();
            client.start(&mut wire);
            while client.is_handshaking() {
                let mut input = wire.as_slice();
                while !input.is_empty() {
                    assert!(peer.read_tls(&mut input)? > 0);
                    peer.process_new_packets().unwrap();
                }
                wire.clear();
                while peer.wants_write() {
                    peer.write_tls(&mut wire)?;
                }
                assert!(!wire.is_empty());
                client.read_plain(&mut wire.as_slice(), &mut [0])?;
                wire.clear();
                client.take_pending(&mut wire);
            }
            Ok(())
        };

        let pg = Postgres::new("127.0.0.1:5432".parse().unwrap())
            .with_ssl_mode(SslMode::Require)
            .with_server_name("localhost");
        assert!(handshake(&pg).is_err());
        let pg = pg.with_tls_config(Arc::new(config));
        handshake(&pg).unwrap();
        assert!(handshake(&pg.with_server_name("wrong.example.com")).is_err());
    }
}
