//! Real mTLS verification, with TLS records exchanged in memory instead of sockets.
use std::io::{Cursor, Read, Write};
use std::sync::{Arc, Mutex};

use dactor::*;
use rcgen::generate_simple_self_signed;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer, ServerName};
use rustls::{ClientConfig, ClientConnection, RootCertStore, ServerConfig, ServerConnection};

// The trusted transport stores its actual rustls connection here. No payload
// or handshake node string is used to construct an authenticated identity.
struct TlsVerifier {
    trusted_client: CertificateDer<'static>,
}
impl RemotePeerVerifier for TlsVerifier {
    fn verify(&self, session: &RemoteSession) -> Result<NodeId, RemoteAuthenticationError> {
        let connection = session
            .evidence::<Mutex<ServerConnection>>()
            .ok_or_else(|| RemoteAuthenticationError::new("not a TLS connection"))?
            .lock()
            .map_err(|_| RemoteAuthenticationError::new("connection lock poisoned"))?;
        if connection.is_handshaking() {
            return Err(RemoteAuthenticationError::new(
                "TLS handshake is not complete",
            ));
        }
        let cert = connection
            .peer_certificates()
            .and_then(|certs| certs.first())
            .ok_or_else(|| RemoteAuthenticationError::new("client certificate missing"))?;
        if cert != &self.trusted_client {
            return Err(RemoteAuthenticationError::new(
                "client certificate has no node mapping",
            ));
        }
        Ok(NodeId("client-node".into()))
    }
}

fn pair(
    client_auth: bool,
    trusted: bool,
) -> (ClientConnection, ServerConnection, CertificateDer<'static>) {
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let server = generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let client = generate_simple_self_signed(vec!["client".into()]).unwrap();
    let other = generate_simple_self_signed(vec!["other".into()]).unwrap();
    let server_cert = server.cert.der().clone();
    let client_cert = client.cert.der().clone();
    let mut client_roots = RootCertStore::empty();
    client_roots.add(server_cert.clone()).unwrap();
    let client_config = ClientConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(client_roots);
    let client_config = if client_auth {
        client_config
            .with_client_auth_cert(
                vec![client_cert.clone()],
                PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(client.signing_key.serialize_der())),
            )
            .unwrap()
    } else {
        client_config.with_no_client_auth()
    };
    let mut server_roots = RootCertStore::empty();
    server_roots
        .add(if trusted {
            client_cert.clone()
        } else {
            other.cert.der().clone()
        })
        .unwrap();
    let verifier = rustls::server::WebPkiClientVerifier::builder_with_provider(
        Arc::new(server_roots),
        provider.clone(),
    )
    .build()
    .unwrap();
    let server_config = ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_client_cert_verifier(verifier)
        .with_single_cert(
            vec![server_cert],
            PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(server.signing_key.serialize_der())),
        )
        .unwrap();
    (
        ClientConnection::new(
            Arc::new(client_config),
            ServerName::try_from("localhost").unwrap(),
        )
        .unwrap(),
        ServerConnection::new(Arc::new(server_config)).unwrap(),
        client_cert,
    )
}

fn handshake(
    client: &mut ClientConnection,
    server: &mut ServerConnection,
) -> Result<(), rustls::Error> {
    for _ in 0..16 {
        let mut records = Vec::new();
        client.write_tls(&mut records).unwrap();
        server.read_tls(&mut Cursor::new(records)).unwrap();
        server.process_new_packets()?;
        let mut records = Vec::new();
        server.write_tls(&mut records).unwrap();
        client.read_tls(&mut Cursor::new(records)).unwrap();
        client.process_new_packets()?;
        if !client.is_handshaking() && !server.is_handshaking() {
            return Ok(());
        }
    }
    Err(rustls::Error::General("handshake did not complete".into()))
}

#[test]
fn completed_mtls_identity_reaches_application_ingress() {
    let (mut client, server, cert) = pair(true, true);
    let server = Arc::new(Mutex::new(server));
    let config = RemoteAuthentication::new(
        true,
        Some(Arc::new(TlsVerifier {
            trusted_client: cert,
        })),
        Some(Arc::new(AllowAuthenticatedPeers)),
    )
    .unwrap();
    let session = RemoteSession::new(server.clone());
    let mut registry = type_registry::TypeRegistry::new().with_remote_authentication(config);
    registry.register("app", |bytes| {
        let bytes: [u8; 8] = bytes
            .try_into()
            .map_err(|_| SerializationError::new("invalid u64 body"))?;
        Ok(Box::new(u64::from_le_bytes(bytes)))
    });
    let mut e = WireEnvelope {
        target: ActorId {
            node: NodeId("server-node".into()),
            local: 1,
        },
        target_name: "app".into(),
        message_type: "app".into(),
        send_mode: SendMode::Tell,
        headers: WireHeaders::new(),
        body: vec![],
        request_id: None,
        version: None,
    };
    assert!(receive_envelope_body_authenticated(&e, &registry, &session).is_err());
    handshake(&mut client, &mut server.lock().unwrap()).unwrap();
    client.writer().write_all(&42_u64.to_le_bytes()).unwrap();
    let mut records = Vec::new();
    client.write_tls(&mut records).unwrap();
    let mut body = [0; 8];
    {
        let mut connection = server.lock().unwrap();
        connection.read_tls(&mut Cursor::new(records)).unwrap();
        connection.process_new_packets().unwrap();
        connection.reader().read_exact(&mut body).unwrap();
    }
    e.body = body.to_vec();
    e.headers
        .insert("claimed-node".into(), b"spoofed-node".to_vec());
    let peer = registry
        .remote_authentication()
        .authorize(Some(&session), RemotePermission::Receive(&e))
        .unwrap()
        .unwrap();
    assert_eq!(peer.node_id(), &NodeId("client-node".into()));
    assert_eq!(
        *receive_envelope_body_authenticated(&e, &registry, &session)
            .unwrap()
            .downcast::<u64>()
            .unwrap(),
        42
    );
    assert!(receive_envelope_body(&e, &registry).is_err());
}

#[test]
fn missing_and_untrusted_client_certificates_fail_tls_verification() {
    for (client_auth, trusted) in [(false, true), (true, false)] {
        let (mut client, mut server, _) = pair(client_auth, trusted);
        assert!(handshake(&mut client, &mut server).is_err());
    }
}
