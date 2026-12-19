use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use dactor::system_actors::*;
use dactor::system_router::authorize_system_envelope;
use dactor::*;
use tracing::{span, Event, Metadata, Subscriber};

fn with_audit_capture(events: Arc<Mutex<Vec<String>>>, action: impl FnOnce()) {
    // Keep a global no-op dispatch so tracing does not cache a parallel test's
    // thread-local default via its single-dispatch optimization.
    static INIT: std::sync::Once = std::sync::Once::new();
    INIT.call_once(|| {
        tracing::subscriber::set_global_default(tracing::subscriber::NoSubscriber::default())
            .unwrap();
    });
    tracing::subscriber::with_default(Capture(events), action);
}

struct Capture(Arc<Mutex<Vec<String>>>);
impl Subscriber for Capture {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        metadata.target() == "dactor::authorization"
    }
    fn new_span(&self, _: &span::Attributes<'_>) -> span::Id {
        span::Id::from_u64(1)
    }
    fn record(&self, _: &span::Id, _: &span::Record<'_>) {}
    fn record_follows_from(&self, _: &span::Id, _: &span::Id) {}
    fn enter(&self, _: &span::Id) {}
    fn exit(&self, _: &span::Id) {}
    fn event(&self, event: &Event<'_>) {
        struct Fields(String);
        impl tracing::field::Visit for Fields {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                use std::fmt::Write;
                write!(&mut self.0, "{}={value:?};", field.name()).unwrap();
            }
        }
        let mut fields = Fields(String::new());
        event.record(&mut fields);
        self.0.lock().unwrap().push(fields.0);
    }
}

// Test-only identity evidence. Production evidence is exercised by the mTLS test.
struct TestVerifier;
impl RemotePeerVerifier for TestVerifier {
    fn verify(&self, session: &RemoteSession) -> Result<NodeId, RemoteAuthenticationError> {
        session
            .evidence::<NodeId>()
            .cloned()
            .ok_or_else(|| RemoteAuthenticationError::new("invalid connection evidence"))
    }
}

struct Restricted;
impl RemoteAuthorizer for Restricted {
    fn allows(&self, peer: &VerifiedPeer, permission: &RemotePermission<'_>) -> bool {
        if peer.node_id().0 != "trusted" {
            return false;
        }
        match permission {
            RemotePermission::Receive(e) => e.message_type != "forbidden",
            RemotePermission::Spawn(r) => r.type_name == "allowed",
            RemotePermission::ConnectPeer { .. } | RemotePermission::DisconnectPeer(_) => false,
            _ => true,
        }
    }
}

fn config() -> RemoteAuthentication {
    RemoteAuthentication::new(
        true,
        Some(Arc::new(TestVerifier)),
        Some(Arc::new(Restricted)),
    )
    .unwrap()
}

fn envelope(message_type: &str, body: Vec<u8>) -> WireEnvelope {
    WireEnvelope {
        target: ActorId {
            node: NodeId("local".into()),
            local: 0,
        },
        target_name: "system".into(),
        message_type: message_type.into(),
        send_mode: SendMode::Ask,
        headers: WireHeaders::new(),
        body,
        request_id: Some(uuid::Uuid::new_v4()),
        version: Some(1),
    }
}

#[test]
fn invalid_configuration_and_evidence_fail_closed() {
    assert!(RemoteAuthentication::new(false, None, Some(Arc::new(Restricted))).is_err());
    assert!(RemoteAuthentication::new(true, None, None).is_err());
    assert!(RemoteAuthentication::new(true, Some(Arc::new(TestVerifier)), None).is_err());
    assert!(RemoteAuthentication::new(true, None, Some(Arc::new(Restricted))).is_err());
    let e = envelope("app", vec![]);
    assert!(config()
        .authorize(None, RemotePermission::Receive(&e))
        .is_err());
    assert!(config()
        .authorize(
            Some(&RemoteSession::new(Arc::new(()))),
            RemotePermission::Receive(&e)
        )
        .is_err());
    assert!(config()
        .authorize(
            Some(&RemoteSession::new(Arc::new(NodeId("untrusted".into())))),
            RemotePermission::Receive(&e)
        )
        .is_err());
    assert!(RemoteAuthentication::default()
        .authorize(None, RemotePermission::Receive(&e))
        .unwrap()
        .is_none());
}

struct DenyAll(Arc<AtomicUsize>);
impl RemoteAuthorizer for DenyAll {
    fn allows(&self, _: &VerifiedPeer, _: &RemotePermission<'_>) -> bool {
        self.0.fetch_add(1, Ordering::Relaxed);
        false
    }
}

#[test]
fn authorization_modes_never_disable_authentication_or_accept_missing_policy() {
    for mode in [
        RemoteAuthorizationMode::Disabled,
        RemoteAuthorizationMode::Audit,
        RemoteAuthorizationMode::Enforce,
    ] {
        let config = RemoteAuthentication::new_with_authorization_mode(
            true,
            mode,
            Some(Arc::new(TestVerifier)),
            Some(Arc::new(Restricted)),
        )
        .unwrap();
        let e = envelope("app", vec![]);
        assert!(config
            .authorize(None, RemotePermission::Receive(&e))
            .is_err());
        for evidence in [
            RemoteSession::new(Arc::new(())),
            RemoteSession::new(Arc::new(NodeId(String::new()))),
        ] {
            assert!(config
                .authorize(Some(&evidence), RemotePermission::Receive(&e))
                .is_err());
        }
        assert!(config.check_legacy_ingress().is_err());
    }
    let disabled = RemoteAuthentication::default();
    assert!(disabled
        .set_authorization_mode(RemoteAuthorizationMode::Audit)
        .is_err());
    assert!(RemoteAuthentication::new_with_authorization_mode(
        false,
        RemoteAuthorizationMode::Audit,
        None,
        None,
    )
    .is_err());
    for mode in [
        RemoteAuthorizationMode::Audit,
        RemoteAuthorizationMode::Enforce,
    ] {
        assert!(RemoteAuthentication::new_with_authorization_mode(
            true,
            mode,
            Some(Arc::new(TestVerifier)),
            None,
        )
        .is_err());
    }
    let authentication_only = RemoteAuthentication::new_with_authorization_mode(
        true,
        RemoteAuthorizationMode::Disabled,
        Some(Arc::new(TestVerifier)),
        None,
    )
    .unwrap();
    assert!(authentication_only
        .set_authorization_mode(RemoteAuthorizationMode::Enforce)
        .is_err());
    let e = envelope("app", vec![]);
    let session = RemoteSession::new(Arc::new(NodeId("trusted".into())));
    assert!(authentication_only
        .authorize(Some(&session), RemotePermission::Receive(&e))
        .unwrap()
        .is_some());
}

#[test]
fn live_authorization_rollout_is_shared_with_existing_registry_and_audits_denials() {
    let evaluated = Arc::new(AtomicUsize::new(0));
    let decoded = Arc::new(AtomicUsize::new(0));
    let authentication = RemoteAuthentication::new_with_authorization_mode(
        true,
        RemoteAuthorizationMode::Disabled,
        Some(Arc::new(TestVerifier)),
        Some(Arc::new(DenyAll(evaluated.clone()))),
    )
    .unwrap();
    let handle = authentication.clone();
    let mut registry =
        type_registry::TypeRegistry::new().with_remote_authentication(authentication);
    let calls = decoded.clone();
    registry.register("app", move |_| {
        calls.fetch_add(1, Ordering::Relaxed);
        Ok(Box::new(42_u64))
    });
    let events = Arc::new(Mutex::new(Vec::new()));
    with_audit_capture(events.clone(), || {
        let e = envelope("app", b"secret body must not enter audit logs".to_vec());
        let session = RemoteSession::new(Arc::new(NodeId("trusted".into())));
        assert!(receive_envelope_body_authenticated(&e, &registry, &session).is_ok());
        assert_eq!(evaluated.load(Ordering::Relaxed), 0);
        handle
            .set_authorization_mode(RemoteAuthorizationMode::Audit)
            .unwrap();
        assert!(receive_envelope_body_authenticated(&e, &registry, &session).is_ok());
        handle
            .set_authorization_mode(RemoteAuthorizationMode::Enforce)
            .unwrap();
        assert!(receive_envelope_body_authenticated(&e, &registry, &session).is_err());
        handle
            .set_authorization_mode(RemoteAuthorizationMode::Audit)
            .unwrap();
        assert!(receive_envelope_body_authenticated(&e, &registry, &session).is_ok());
    });
    assert_eq!(evaluated.load(Ordering::Relaxed), 3);
    assert_eq!(decoded.load(Ordering::Relaxed), 3);
    let events = events.lock().unwrap();
    assert_eq!(events.len(), 2);
    for event in events.iter() {
        assert!(event.contains("permission=\"receive\""));
        assert!(event.contains("peer=Node(trusted)"));
        assert!(event.contains("mode=\"audit\""));
        assert!(event.contains("operation is not authorized"));
        assert!(!event.contains("secret body"));
    }
}

#[test]
fn watcher_ownership_and_system_permissions_follow_authorization_mode() {
    let session = RemoteSession::new(Arc::new(NodeId("trusted".into())));
    let config = config();
    let target = ActorId {
        node: NodeId("local".into()),
        local: 1,
    };
    let events = Arc::new(Mutex::new(Vec::new()));
    with_audit_capture(events.clone(), || {
        for mode in [
            RemoteAuthorizationMode::Disabled,
            RemoteAuthorizationMode::Audit,
            RemoteAuthorizationMode::Enforce,
        ] {
            config.set_authorization_mode(mode).unwrap();
            for watcher_node in ["trusted", "spoofed"] {
                let watcher = ActorId {
                    node: NodeId(watcher_node.into()),
                    local: 2,
                };
                let accepted =
                    mode != RemoteAuthorizationMode::Enforce || watcher_node == "trusted";
                for unwatch in [false, true] {
                    assert_eq!(
                        system_router::authorize_watch(
                            &config,
                            Some(&session),
                            &target,
                            &watcher,
                            unwatch
                        )
                        .is_ok(),
                        accepted
                    );
                    let (kind, body) = if unwatch {
                        (
                            SYSTEM_MSG_TYPE_UNWATCH,
                            proto::encode_unwatch_request(UnwatchRequest {
                                target: target.clone(),
                                watcher: watcher.clone(),
                            }),
                        )
                    } else {
                        (
                            SYSTEM_MSG_TYPE_WATCH,
                            proto::encode_watch_request(WatchRequest {
                                target: target.clone(),
                                watcher: watcher.clone(),
                            }),
                        )
                    };
                    assert_eq!(
                        authorize_system_envelope(&config, &envelope(kind, body), Some(&session))
                            .is_ok(),
                        accepted
                    );
                }
            }
            let e = envelope(
                SYSTEM_MSG_TYPE_CONNECT_PEER,
                proto::encode_connect_peer(&NodeId("other".into()), Some("endpoint")),
            );
            assert_eq!(
                authorize_system_envelope(&config, &e, Some(&session)).is_ok(),
                mode != RemoteAuthorizationMode::Enforce
            );
        }
    });
    let events = events.lock().unwrap();
    for permission in ["watch", "unwatch"] {
        let denials: Vec<_> = events
            .iter()
            .filter(|event| event.contains(&format!("permission=\"{permission}\"")))
            .collect();
        assert_eq!(denials.len(), 2);
        for event in denials {
            assert!(event.contains("peer=Node(trusted)"));
            assert!(event.contains("mode=\"audit\""));
            assert!(event.contains("watcher does not belong to authenticated peer"));
        }
    }
}

struct ReplyPolicy {
    allow_reply: bool,
}
impl RemoteAuthorizer for ReplyPolicy {
    fn allows(&self, _: &VerifiedPeer, permission: &RemotePermission<'_>) -> bool {
        match permission {
            RemotePermission::Receive(_) => true,
            RemotePermission::Reply(_) => self.allow_reply,
            _ => false,
        }
    }
}

#[tokio::test]
async fn authenticated_rpc_requires_request_id_before_transport_dispatch() {
    use transport::{Transport, TransportError};
    struct CountRequests(Arc<AtomicUsize>);
    #[async_trait]
    impl Transport for CountRequests {
        async fn send(&self, _: &NodeId, _: WireEnvelope) -> Result<(), TransportError> {
            Ok(())
        }
        async fn send_request(
            &self,
            _: &NodeId,
            e: WireEnvelope,
        ) -> Result<WireEnvelope, TransportError> {
            self.0.fetch_add(1, Ordering::Relaxed);
            Ok(e)
        }
        async fn send_request_authenticated(
            &self,
            _: &NodeId,
            e: WireEnvelope,
        ) -> Result<(WireEnvelope, RemoteSession), TransportError> {
            self.0.fetch_add(1, Ordering::Relaxed);
            Ok((e, RemoteSession::new(Arc::new(NodeId("trusted".into())))))
        }
        async fn is_reachable(&self, _: &NodeId) -> bool {
            true
        }
    }
    let calls = Arc::new(AtomicUsize::new(0));
    let inner = Arc::new(CountRequests(calls.clone()));
    let config = config();
    let transport = AuthenticatedTransport::new(inner.clone(), config.clone());
    let target = NodeId("trusted".into());
    let mut request = envelope("app", vec![]);
    request.request_id = None;
    for mode in [
        RemoteAuthorizationMode::Disabled,
        RemoteAuthorizationMode::Audit,
        RemoteAuthorizationMode::Enforce,
    ] {
        config.set_authorization_mode(mode).unwrap();
        assert!(transport
            .send_request(&target, request.clone())
            .await
            .is_err());
        assert!(transport
            .send_request_authenticated(&target, request.clone())
            .await
            .is_err());
        assert_eq!(calls.load(Ordering::Relaxed), 0);
    }
    let legacy = AuthenticatedTransport::new(inner, RemoteAuthentication::default());
    assert!(legacy
        .send_request(&target, request.clone())
        .await
        .unwrap()
        .request_id
        .is_none());
    assert!(legacy
        .send_request_authenticated(&target, request)
        .await
        .unwrap()
        .0
        .request_id
        .is_none());
    assert_eq!(calls.load(Ordering::Relaxed), 2);
}

#[test]
fn system_admission_checks_resources_and_watcher_identity() {
    let config = config();
    let session = RemoteSession::new(Arc::new(NodeId("trusted".into())));
    let mut request = SpawnRequest {
        type_name: "denied".into(),
        args_bytes: vec![],
        name: "actor".into(),
        request_id: "request".into(),
    };
    let e = envelope(
        SYSTEM_MSG_TYPE_SPAWN,
        proto::encode_spawn_request(request.clone()),
    );
    assert!(authorize_system_envelope(&config, &e, Some(&session)).is_err());
    assert!(authorize_system_envelope(&config, &e, None).is_err());
    request.type_name = "allowed".into();
    let e = envelope(SYSTEM_MSG_TYPE_SPAWN, proto::encode_spawn_request(request));
    assert!(authorize_system_envelope(&config, &e, Some(&session)).is_ok());

    for kind in [SYSTEM_MSG_TYPE_WATCH, SYSTEM_MSG_TYPE_UNWATCH] {
        let target = ActorId {
            node: NodeId("local".into()),
            local: 1,
        };
        let watcher = ActorId {
            node: NodeId("spoofed".into()),
            local: 2,
        };
        let body = if kind == SYSTEM_MSG_TYPE_WATCH {
            proto::encode_watch_request(WatchRequest { target, watcher })
        } else {
            proto::encode_unwatch_request(UnwatchRequest { target, watcher })
        };
        assert!(authorize_system_envelope(&config, &envelope(kind, body), Some(&session)).is_err());
    }
    let e = envelope(
        SYSTEM_MSG_TYPE_CONNECT_PEER,
        proto::encode_connect_peer(&NodeId("peer".into()), Some("endpoint")),
    );
    assert!(authorize_system_envelope(&config, &e, Some(&session)).is_err());
}

struct Migration(Arc<AtomicUsize>);
impl MessageVersionHandler for Migration {
    fn message_type(&self) -> &'static str {
        "app"
    }
    fn migrate(&self, payload: &[u8], _: u32, _: u32) -> Option<Vec<u8>> {
        self.0.fetch_add(1, Ordering::Relaxed);
        Some(payload.to_vec())
    }
}

#[test]
fn receive_helpers_deny_before_deserialization_or_migration() {
    let calls = Arc::new(AtomicUsize::new(0));
    let migrated = Arc::new(AtomicUsize::new(0));
    let mut registry = type_registry::TypeRegistry::new().with_remote_authentication(config());
    let called = Arc::clone(&calls);
    registry.register("app", move |_| {
        called.fetch_add(1, Ordering::Relaxed);
        Ok(Box::new(42_u64))
    });
    let handlers = std::collections::HashMap::from([(
        "app".to_string(),
        Box::new(Migration(Arc::clone(&migrated))) as Box<dyn MessageVersionHandler>,
    )]);
    let e = envelope("app", vec![]);
    assert!(receive_envelope_body(&e, &registry).is_err());
    assert!(receive_envelope_body_versioned(&e, &registry, &handlers, Some(2)).is_err());
    let bad = RemoteSession::new(Arc::new(NodeId("untrusted".into())));
    assert!(receive_envelope_body_authenticated(&e, &registry, &bad).is_err());
    assert!(
        receive_envelope_body_versioned_authenticated(&e, &registry, &handlers, Some(2), &bad)
            .is_err()
    );
    assert_eq!(calls.load(Ordering::Relaxed), 0);
    assert_eq!(migrated.load(Ordering::Relaxed), 0);
    let good = RemoteSession::new(Arc::new(NodeId("trusted".into())));
    assert!(receive_envelope_body_authenticated(&e, &registry, &good).is_ok());
    assert!(receive_envelope_body_versioned_authenticated(
        &e,
        &registry,
        &handlers,
        Some(2),
        &good
    )
    .is_ok());
    assert_eq!(calls.load(Ordering::Relaxed), 2);
    assert_eq!(migrated.load(Ordering::Relaxed), 1);
}

struct ReplyTransport {
    identity: &'static str,
    wrong_id: bool,
}

struct RpcActor;
#[async_trait]
impl Actor for RpcActor {
    type Args = ();
    type Deps = ();
    fn create(_: (), _: ()) -> Self {
        Self
    }
}
struct Query;
impl Message for Query {
    type Reply = u64;
}
#[async_trait]
impl Handler<Query> for RpcActor {
    async fn handle(&mut self, _: Query, _: &mut ActorContext) -> u64 {
        42
    }
}

#[tokio::test]
async fn denied_rpc_reply_never_reaches_application_reply_codec() {
    use std::any::TypeId;
    let decoded = Arc::new(AtomicUsize::new(0));
    for allow_reply in [false, true] {
        let calls = decoded.clone();
        let authentication = RemoteAuthentication::new(
            true,
            Some(Arc::new(TestVerifier)),
            Some(Arc::new(ReplyPolicy { allow_reply })),
        )
        .unwrap();
        let transport = Arc::new(AuthenticatedTransport::new(
            Arc::new(ReplyTransport {
                identity: "trusted",
                wrong_id: false,
            }),
            authentication,
        ));
        let actor = RemoteActorRefBuilder::<RpcActor>::new(
            ActorId {
                node: NodeId("trusted".into()),
                local: 1,
            },
            "actor",
            transport,
        )
        .register_ask_with(
            TypeId::of::<Query>(),
            "query",
            |_| Ok(vec![]),
            move |_| {
                calls.fetch_add(1, Ordering::Relaxed);
                Ok(Box::new(42_u64))
            },
        )
        .build();
        let result = actor.ask(Query, None).unwrap().await;
        if allow_reply {
            assert_eq!(result.unwrap(), 42);
            assert_eq!(decoded.load(Ordering::Relaxed), 1);
        } else {
            assert!(result.is_err());
            assert_eq!(decoded.load(Ordering::Relaxed), 0);
        }
    }
}

#[test]
fn both_factory_styles_are_gated_before_application_execution() {
    struct Factory(Arc<AtomicUsize>);
    impl type_registry::ErasedActorFactory for Factory {
        fn actor_type_name(&self) -> &'static str {
            "allowed"
        }
        fn create_erased(
            &self,
            _: &[u8],
            _: Box<dyn std::any::Any + Send>,
        ) -> Result<Box<dyn std::any::Any + Send>, SerializationError> {
            self.0.fetch_add(1, Ordering::Relaxed);
            Ok(Box::new(42_u64))
        }
    }
    let calls = Arc::new(AtomicUsize::new(0));
    let counted = calls.clone();
    let authentication = config();
    let mut registry =
        type_registry::TypeRegistry::new().with_remote_authentication(authentication.clone());
    registry.register_factory("allowed", move |_| {
        counted.fetch_add(1, Ordering::Relaxed);
        Ok(Box::new(42_u64))
    });
    registry.register_actor_factory("allowed", Arc::new(Factory(calls.clone())));
    let request = SpawnRequest {
        type_name: "allowed".into(),
        args_bytes: vec![],
        name: "actor".into(),
        request_id: "request".into(),
    };
    assert!(registry.create_remote_actor(&request, None).is_err());
    assert!(registry
        .create_remote_actor_with_deps(&request, Box::new(()), None)
        .is_err());
    let untrusted = RemoteSession::new(Arc::new(NodeId("untrusted".into())));
    assert!(registry
        .create_remote_actor(&request, Some(&untrusted))
        .is_err());
    assert!(registry
        .create_remote_actor_with_deps(&request, Box::new(()), Some(&untrusted))
        .is_err());
    assert_eq!(calls.load(Ordering::Relaxed), 0);
    let trusted = RemoteSession::new(Arc::new(NodeId("trusted".into())));
    assert!(registry
        .create_remote_actor(&request, Some(&trusted))
        .is_ok());
    assert!(registry
        .create_remote_actor_with_deps(&request, Box::new(()), Some(&trusted))
        .is_ok());
    assert_eq!(calls.load(Ordering::Relaxed), 2);
    authentication
        .set_authorization_mode(RemoteAuthorizationMode::Audit)
        .unwrap();
    assert!(registry
        .create_remote_actor(&request, Some(&untrusted))
        .is_ok());
    assert!(registry
        .create_remote_actor_with_deps(&request, Box::new(()), Some(&untrusted))
        .is_ok());
    assert_eq!(calls.load(Ordering::Relaxed), 4);
    authentication
        .set_authorization_mode(RemoteAuthorizationMode::Enforce)
        .unwrap();
    assert!(registry
        .create_remote_actor(&request, Some(&untrusted))
        .is_err());
    assert_eq!(calls.load(Ordering::Relaxed), 4);
}
#[async_trait]
impl transport::Transport for ReplyTransport {
    async fn send(&self, _: &NodeId, _: WireEnvelope) -> Result<(), transport::TransportError> {
        Ok(())
    }
    async fn send_request(
        &self,
        _: &NodeId,
        e: WireEnvelope,
    ) -> Result<WireEnvelope, transport::TransportError> {
        Ok(e)
    }
    async fn send_request_authenticated(
        &self,
        _: &NodeId,
        mut e: WireEnvelope,
    ) -> Result<(WireEnvelope, RemoteSession), transport::TransportError> {
        if self.wrong_id {
            e.request_id = Some(uuid::Uuid::new_v4());
        }
        Ok((
            e,
            RemoteSession::new(Arc::new(NodeId(self.identity.into()))),
        ))
    }
    async fn is_reachable(&self, _: &NodeId) -> bool {
        true
    }
}

#[tokio::test]
async fn rpc_reply_requires_expected_peer_and_request_id() {
    use transport::Transport;
    for (identity, wrong_id, accepted) in [
        ("trusted", false, true),
        ("untrusted", false, false),
        ("trusted", true, false),
    ] {
        let transport =
            AuthenticatedTransport::new(Arc::new(ReplyTransport { identity, wrong_id }), config());
        let result = transport
            .send_request(&NodeId("trusted".into()), envelope("app", vec![]))
            .await;
        assert_eq!(result.is_ok(), accepted);
    }

    let transport = AuthenticatedTransport::new(
        Arc::new(ReplyTransport {
            identity: "trusted",
            wrong_id: false,
        }),
        config(),
    );
    assert!(transport
        .send_request(&NodeId("different".into()), envelope("app", vec![]))
        .await
        .is_err());
    let transport = AuthenticatedTransport::new(
        Arc::new(ReplyTransport {
            identity: "untrusted",
            wrong_id: true,
        }),
        RemoteAuthentication::default(),
    );
    assert!(transport
        .send_request(&NodeId("trusted".into()), envelope("app", vec![]))
        .await
        .is_ok());
}

#[tokio::test]
async fn unsupported_authenticated_transport_never_downgrades() {
    use transport::{Transport, TransportError};
    struct LegacyTransport(Arc<AtomicUsize>);
    #[async_trait]
    impl Transport for LegacyTransport {
        async fn send(&self, _: &NodeId, _: WireEnvelope) -> Result<(), TransportError> {
            Ok(())
        }
        async fn send_request(
            &self,
            _: &NodeId,
            e: WireEnvelope,
        ) -> Result<WireEnvelope, TransportError> {
            self.0.fetch_add(1, Ordering::Relaxed);
            Ok(e)
        }
        async fn is_reachable(&self, _: &NodeId) -> bool {
            true
        }
    }
    let calls = Arc::new(AtomicUsize::new(0));
    let authentication = config();
    let transport = AuthenticatedTransport::new(
        Arc::new(LegacyTransport(calls.clone())),
        authentication.clone(),
    );
    for mode in [
        RemoteAuthorizationMode::Disabled,
        RemoteAuthorizationMode::Audit,
        RemoteAuthorizationMode::Enforce,
    ] {
        authentication.set_authorization_mode(mode).unwrap();
        assert!(transport
            .send_request(&NodeId("trusted".into()), envelope("app", vec![]))
            .await
            .is_err());
    }
    assert_eq!(calls.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn live_reply_authorization_modes_preserve_identity_and_request_correlation() {
    use transport::Transport;
    let authentication = RemoteAuthentication::new(
        true,
        Some(Arc::new(TestVerifier)),
        Some(Arc::new(ReplyPolicy { allow_reply: false })),
    )
    .unwrap();
    let transport = AuthenticatedTransport::new(
        Arc::new(ReplyTransport {
            identity: "trusted",
            wrong_id: false,
        }),
        authentication.clone(),
    );
    for mode in [
        RemoteAuthorizationMode::Disabled,
        RemoteAuthorizationMode::Audit,
        RemoteAuthorizationMode::Enforce,
    ] {
        authentication.set_authorization_mode(mode).unwrap();
        assert_eq!(
            transport
                .send_request(&NodeId("trusted".into()), envelope("app", vec![]))
                .await
                .is_ok(),
            mode != RemoteAuthorizationMode::Enforce
        );
        for (identity, wrong_id) in [("other-node", false), ("trusted", true), ("", false)] {
            let bad = AuthenticatedTransport::new(
                Arc::new(ReplyTransport { identity, wrong_id }),
                authentication.clone(),
            );
            assert!(bad
                .send_request(&NodeId("trusted".into()), envelope("app", vec![]))
                .await
                .is_err());
        }
    }
}
