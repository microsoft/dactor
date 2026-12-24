//! Tests for NA10: transport routing in the ractor adapter.
//!
//! Validates that RactorRuntime's SystemMessageRouter implementation correctly
//! deserializes WireEnvelopes and routes them to native system actor mailboxes.

use dactor::interceptor::SendMode;
use dactor::node::{ActorId, NodeId};
use dactor::remote::{SerializationError, WireEnvelope, WireHeaders};
use dactor::system_actors::*;
use dactor::system_router::{RoutingOutcome, SystemMessageRouter};

use dactor::{
    test_support::conformance::{ConformanceCounter, GetCount},
    ActorRef,
};
use dactor_ractor::RactorRuntime;

fn spawn_test_authentication(enabled: bool) -> dactor::RemoteAuthentication {
    use std::sync::Arc;
    struct Verifier;
    impl dactor::RemotePeerVerifier for Verifier {
        fn verify(
            &self,
            session: &dactor::RemoteSession,
        ) -> Result<NodeId, dactor::RemoteAuthenticationError> {
            session
                .evidence::<NodeId>()
                .cloned()
                .ok_or_else(|| dactor::RemoteAuthenticationError::new("invalid test evidence"))
        }
    }
    if enabled {
        dactor::RemoteAuthentication::new(
            true,
            Some(Arc::new(Verifier)),
            Some(Arc::new(dactor::AllowAuthenticatedPeers)),
        )
        .unwrap()
    } else {
        dactor::RemoteAuthentication::default()
    }
}

#[tokio::test]
async fn watch_admission_shares_native_lifecycle_caps_and_session_cleanup() {
    for authenticated in [false, true] {
        let mut limits = dactor::WatchLimits::default();
        limits.max_subscriptions = 2;
        limits.max_per_target = 1;
        limits.max_per_peer = 1;
        let mut runtime = RactorRuntime::new()
            .with_watch_limits(limits)
            .unwrap()
            .with_remote_authentication(spawn_test_authentication(authenticated))
            .unwrap();
        runtime.start_system_actors().await;
        let actor = runtime
            .spawn::<ConformanceCounter>(&format!("watch-live-{authenticated}"), 0)
            .await
            .unwrap();
        let other = runtime
            .spawn::<ConformanceCounter>(&format!("watch-other-{authenticated}"), 0)
            .await
            .unwrap();
        actor.ask(GetCount, None).unwrap().await.unwrap();
        other.ask(GetCount, None).unwrap().await.unwrap();
        let target = actor.id();
        let watcher = ActorId {
            node: NodeId("peer".into()),
            local: 1,
        };
        let session = dactor::RemoteSession::new(std::sync::Arc::new(watcher.node.clone()));
        let envelope = |t: ActorId, w: ActorId| {
            make_envelope(
                SYSTEM_MSG_TYPE_WATCH,
                dactor::proto::encode_watch_request(WatchRequest {
                    target: t,
                    watcher: w,
                }),
            )
        };
        let mut missing = target.clone();
        missing.local = u64::MAX;
        assert!(runtime
            .route_system_envelope_authenticated(envelope(missing, watcher.clone()), &session)
            .await
            .is_err());
        let mut foreign = target.clone();
        foreign.node = NodeId("elsewhere".into());
        assert!(runtime
            .route_system_envelope_authenticated(envelope(foreign, watcher.clone()), &session)
            .await
            .is_err());
        for _ in 0..2 {
            runtime
                .route_system_envelope_authenticated(
                    envelope(target.clone(), watcher.clone()),
                    &session,
                )
                .await
                .unwrap();
        }
        assert_eq!(runtime.watch_manager().subscription_count(), 1);
        assert!(runtime
            .try_remote_watch(other.id(), watcher.clone(), Some(&session))
            .is_err());
        if authenticated {
            assert!(runtime
                .try_remote_watch(
                    other.id(),
                    ActorId {
                        node: NodeId("spoof".into()),
                        local: 2
                    },
                    Some(&session)
                )
                .is_err());
            let b = dactor::RemoteSession::new(std::sync::Arc::new(NodeId("b".into())));
            runtime
                .try_remote_watch(
                    other.id(),
                    ActorId {
                        node: NodeId("b".into()),
                        local: 2,
                    },
                    Some(&b),
                )
                .unwrap();
            runtime.remove_watch_session(&b);
        }
        runtime
            .confirm_peer_disconnected(&watcher.node, &session)
            .unwrap();
        assert_eq!(runtime.watch_manager().subscription_count(), 0);
        assert!(runtime
            .route_system_envelope_authenticated(
                envelope(target.clone(), watcher.clone()),
                &session
            )
            .await
            .is_err());
        let fresh = dactor::RemoteSession::new(std::sync::Arc::new(watcher.node.clone()));
        runtime
            .try_remote_watch(target.clone(), watcher.clone(), Some(&fresh))
            .unwrap();
        actor.stop();
        tokio::time::timeout(
            std::time::Duration::from_secs(10),
            runtime.await_stop(&target),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(runtime.watch_manager().subscription_count(), 0);
        assert!(runtime
            .try_remote_watch(target.clone(), watcher.clone(), Some(&fresh))
            .is_err());
        let notifications = runtime.take_watch_notifications();
        assert_eq!(notifications.len(), 1);
        assert_eq!(notifications[0].terminated, target);
        runtime
            .try_remote_watch(other.id(), watcher.clone(), Some(&fresh))
            .unwrap();
        runtime
            .try_remote_unwatch(&other.id(), &watcher, Some(&fresh))
            .unwrap();
        other.stop();
        runtime.await_stop(&other.id()).await.unwrap();
    }
}

#[tokio::test]
async fn spawn_encoded_limit_precedes_decode_on_both_router_entry_points() {
    let session = dactor::RemoteSession::new(std::sync::Arc::new(NodeId("peer".into())));
    for authenticated in [false, true] {
        let mut limits = dactor::SpawnLimits::default();
        limits.max_encoded_request_bytes = 2;
        let runtime = RactorRuntime::new()
            .with_remote_authentication(spawn_test_authentication(authenticated))
            .unwrap()
            .with_spawn_limits(limits)
            .unwrap();
        for with_session in [false, true] {
            for (message_type, size, oversized_spawn) in [
                (SYSTEM_MSG_TYPE_SPAWN, 3, true),
                (SYSTEM_MSG_TYPE_SPAWN, 2, false),
                (SYSTEM_MSG_TYPE_WATCH, 3, false),
            ] {
                let envelope = make_envelope(message_type, vec![0xff; size]);
                let error = if with_session {
                    runtime
                        .route_system_envelope_authenticated(envelope, &session)
                        .await
                } else {
                    runtime.route_system_envelope(envelope).await
                }
                .unwrap_err();
                assert_eq!(
                    error
                        .message
                        .contains("spawn envelope exceeds encoded request limit"),
                    oversized_spawn,
                    "{error}"
                );
            }
        }
    }
}

#[tokio::test]
async fn spawn_budgets_are_shared_before_native_pool_and_sync_construction() {
    use dactor_ractor::runtime::SystemActorHandle;
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    };
    for authenticated in [false, true] {
        let mut limits = dactor::SpawnLimits::default();
        limits.max_in_flight = 1;
        limits.max_name_bytes = 8;
        limits.max_history = 2;
        limits.window = std::time::Duration::from_secs(3600);
        let mut runtime = RactorRuntime::new()
            .with_remote_authentication(spawn_test_authentication(authenticated))
            .unwrap()
            .with_spawn_limits(limits)
            .unwrap();
        runtime
            .start_system_actors_with_config(
                dactor::SystemActorConfig::default().with_spawn_manager_pool_size(2),
            )
            .await;
        let calls = Arc::new(AtomicUsize::new(0));
        let counted = calls.clone();
        runtime.register_factory("limited", move |_| {
            counted.fetch_add(1, Ordering::Relaxed);
            Ok(Box::new(42_u64))
        });
        let workers = match &runtime.system_actor_refs().unwrap().spawn_manager {
            SystemActorHandle::Pool(pool) => pool.workers(),
            _ => panic!("expected pool"),
        };
        for worker in workers {
            let (tx, rx) = tokio::sync::oneshot::channel();
            worker
                .cast(dactor_ractor::system_actors::SpawnManagerMsg::GetSpawnedActors { reply: tx })
                .unwrap();
            rx.await.unwrap();
        }
        let request = SpawnRequest {
            type_name: "limited".into(),
            name: "actor".into(),
            args_bytes: vec![],
            request_id: "r".into(),
        };
        let session = dactor::RemoteSession::new(Arc::new(NodeId("peer".into())));
        let evidence = authenticated.then_some(&session);
        let admission = runtime
            .spawn_manager()
            .type_registry()
            .spawn_admission()
            .clone();
        let queued = admission.reserve(&request, None).unwrap();
        let envelope = make_envelope(
            SYSTEM_MSG_TYPE_SPAWN,
            dactor::proto::encode_spawn_request(request.clone()),
        );
        assert!(runtime
            .route_system_envelope_authenticated(envelope.clone(), &session)
            .await
            .is_err());
        if !authenticated {
            assert!(runtime
                .route_system_envelope(envelope.clone())
                .await
                .is_err());
        }
        assert!(runtime
            .handle_spawn_request_with_session(&request, evidence)
            .is_err());
        assert_eq!(calls.load(Ordering::Relaxed), 0);
        drop(queued);
        for _ in 0..6 {
            assert!(matches!(
                runtime
                    .route_system_envelope_authenticated(envelope.clone(), &session)
                    .await
                    .unwrap(),
                RoutingOutcome::SpawnCompleted { .. }
            ));
        }
        let _constructed_actor = runtime
            .handle_spawn_request_with_session(&request, evidence)
            .unwrap();
        let mut oversized = request.clone();
        oversized.name = "too-long-name".into();
        assert!(runtime
            .route_system_envelope_authenticated(
                make_envelope(
                    SYSTEM_MSG_TYPE_SPAWN,
                    dactor::proto::encode_spawn_request(oversized.clone())
                ),
                &session
            )
            .await
            .is_err());
        assert!(runtime
            .handle_spawn_request_with_session(&oversized, evidence)
            .is_err());
        assert_eq!(calls.load(Ordering::Relaxed), 7);
        let workers = match &runtime.system_actor_refs().unwrap().spawn_manager {
            SystemActorHandle::Pool(pool) => pool.workers(),
            _ => panic!("expected pool"),
        };
        let mut retained = runtime.spawn_manager().spawned_actors().len();
        for worker in workers {
            let (tx, rx) = tokio::sync::oneshot::channel();
            worker
                .cast(dactor_ractor::system_actors::SpawnManagerMsg::GetSpawnedActors { reply: tx })
                .unwrap();
            retained += rx.await.unwrap().len();
        }
        assert_eq!(retained, 2);
        assert_eq!(admission.stats().history, 2);
        assert_eq!(admission.stats().in_flight, 0);
    }
}

#[tokio::test]
async fn spawn_rate_uses_verified_peers_or_one_anonymous_bucket() {
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    };
    for authenticated in [false, true] {
        let mut limits = dactor::SpawnLimits::default();
        limits.max_per_peer_starts_per_window = 1;
        limits.window = std::time::Duration::from_secs(3600);
        let mut runtime = RactorRuntime::new()
            .with_remote_authentication(spawn_test_authentication(authenticated))
            .unwrap()
            .with_spawn_limits(limits)
            .unwrap();
        runtime.start_system_actors().await;
        let calls = Arc::new(AtomicUsize::new(0));
        let counted = calls.clone();
        runtime.register_factory("limited", move |_| {
            counted.fetch_add(1, Ordering::Relaxed);
            Ok(Box::new(42_u64))
        });
        let request = SpawnRequest {
            type_name: "limited".into(),
            name: "actor".into(),
            args_bytes: vec![],
            request_id: "r".into(),
        };
        let envelope = make_envelope(
            SYSTEM_MSG_TYPE_SPAWN,
            dactor::proto::encode_spawn_request(request.clone()),
        );
        let a = dactor::RemoteSession::new(Arc::new(NodeId("a".into())));
        let b = dactor::RemoteSession::new(Arc::new(NodeId("b".into())));
        assert!(matches!(
            runtime
                .route_system_envelope_authenticated(envelope.clone(), &a)
                .await
                .unwrap(),
            RoutingOutcome::SpawnCompleted { .. }
        ));
        assert!(runtime
            .route_system_envelope_authenticated(envelope.clone(), &a)
            .await
            .is_err());
        let second = runtime
            .route_system_envelope_authenticated(envelope, &b)
            .await;
        if authenticated {
            assert!(matches!(
                second.unwrap(),
                RoutingOutcome::SpawnCompleted { .. }
            ));
        } else {
            assert!(second.is_err());
        }
        assert!(runtime
            .handle_spawn_request_with_session(&request, authenticated.then_some(&a))
            .is_err());
        assert_eq!(
            calls.load(Ordering::Relaxed),
            if authenticated { 2 } else { 1 }
        );
    }
}

#[tokio::test]
async fn required_authentication_gates_native_and_legacy_ingress() {
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    };
    struct Verifier;
    impl dactor::RemotePeerVerifier for Verifier {
        fn verify(
            &self,
            s: &dactor::RemoteSession,
        ) -> Result<NodeId, dactor::RemoteAuthenticationError> {
            s.evidence::<NodeId>()
                .cloned()
                .ok_or_else(|| dactor::RemoteAuthenticationError::new("invalid test evidence"))
        }
    }
    struct Policy;
    impl dactor::RemoteAuthorizer for Policy {
        fn allows(
            &self,
            p: &dactor::VerifiedPeer,
            permission: &dactor::RemotePermission<'_>,
        ) -> bool {
            p.node_id().0 == "trusted"
                && match permission {
                    dactor::RemotePermission::Spawn(r) => r.type_name == "allowed",
                    dactor::RemotePermission::ConnectPeer { .. } => false,
                    _ => true,
                }
        }
    }
    let config =
        dactor::RemoteAuthentication::new(true, Some(Arc::new(Verifier)), Some(Arc::new(Policy)))
            .unwrap();
    struct Factory(Arc<AtomicUsize>);
    impl dactor::type_registry::ErasedActorFactory for Factory {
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
    let deps_calls = Arc::new(AtomicUsize::new(0));
    let mut runtime = RactorRuntime::new();
    runtime
        .spawn_manager_mut()
        .type_registry_mut()
        .register_actor_factory("allowed", Arc::new(Factory(deps_calls.clone())));
    let mut runtime = runtime.with_remote_authentication(config.clone()).unwrap();
    runtime.start_system_actors().await;
    let calls = Arc::new(AtomicUsize::new(0));
    let called = calls.clone();
    runtime.register_factory("allowed", move |_| {
        called.fetch_add(1, Ordering::Relaxed);
        Ok(Box::new(42_u64))
    });
    let session = dactor::RemoteSession::new(Arc::new(NodeId("trusted".into())));
    let mut request = SpawnRequest {
        type_name: "allowed".into(),
        args_bytes: vec![],
        name: "actor".into(),
        request_id: "request".into(),
    };
    let denied = dactor::RemoteSession::new(Arc::new(NodeId("untrusted".into())));
    let invalid = dactor::RemoteSession::new(Arc::new(()));
    let registry = runtime.spawn_manager().type_registry();
    for session in [None, Some(&denied), Some(&invalid)] {
        assert!(registry.create_remote_actor(&request, session).is_err());
        assert!(registry
            .create_remote_actor_with_deps(&request, Box::new(()), session)
            .is_err());
    }
    assert_eq!(calls.load(Ordering::Relaxed), 0);
    assert_eq!(deps_calls.load(Ordering::Relaxed), 0);
    assert!(registry
        .create_remote_actor_with_deps(&request, Box::new(()), Some(&session))
        .is_ok());
    assert_eq!(deps_calls.load(Ordering::Relaxed), 1);
    assert!(runtime.handle_spawn_request(&request).is_err());
    assert!(runtime
        .handle_spawn_request_with_session(&request, Some(&session))
        .is_ok());
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    let e = make_envelope(
        SYSTEM_MSG_TYPE_SPAWN,
        dactor::proto::encode_spawn_request(request.clone()),
    );
    assert!(runtime.route_system_envelope(e.clone()).await.is_err());
    let invalid = dactor::RemoteSession::new(Arc::new(()));
    assert!(runtime
        .route_system_envelope_authenticated(e.clone(), &invalid)
        .await
        .is_err());
    let outcome = runtime
        .route_system_envelope_authenticated(e, &session)
        .await
        .unwrap();
    assert!(matches!(outcome, RoutingOutcome::SpawnCompleted { .. }));
    assert_eq!(calls.load(Ordering::Relaxed), 2);
    request.type_name = "denied".into();
    let e = make_envelope(
        SYSTEM_MSG_TYPE_SPAWN,
        dactor::proto::encode_spawn_request(request),
    );
    assert!(runtime
        .route_system_envelope_authenticated(e, &session)
        .await
        .is_err());
    assert_eq!(calls.load(Ordering::Relaxed), 2);
    let e = make_envelope(
        SYSTEM_MSG_TYPE_CONNECT_PEER,
        dactor::proto::encode_connect_peer(&NodeId("peer".into()), None),
    );
    assert!(runtime
        .route_system_envelope_authenticated(e, &session)
        .await
        .is_err());
    assert!(!runtime.is_peer_connected(&NodeId("peer".into())));
    let target = ActorId {
        node: NodeId("local".into()),
        local: 1,
    };
    let watcher = ActorId {
        node: NodeId("spoofed".into()),
        local: 2,
    };
    assert!(runtime
        .remote_watch(target.clone(), watcher.clone())
        .is_err());
    assert!(runtime.remote_unwatch(&target, &watcher).is_err());
    assert!(runtime.connect_peer(NodeId("peer".into()), None).is_err());
    assert!(runtime.disconnect_peer(&NodeId("peer".into())).is_err());
    assert!(runtime
        .try_remote_watch(target.clone(), watcher.clone(), Some(&session))
        .is_err());
    assert!(runtime
        .try_remote_unwatch(&target, &watcher, Some(&session))
        .is_err());
    assert!(runtime
        .try_connect_peer(NodeId("peer".into()), None, Some(&session))
        .is_err());
    config
        .set_authorization_mode(dactor::RemoteAuthorizationMode::Audit)
        .unwrap();
    let deps_request = SpawnRequest {
        type_name: "allowed".into(),
        args_bytes: vec![],
        name: "actor".into(),
        request_id: "audited-spawn".into(),
    };
    assert!(runtime
        .spawn_manager()
        .type_registry()
        .create_remote_actor_with_deps(&deps_request, Box::new(()), Some(&denied))
        .is_ok());
    assert_eq!(deps_calls.load(Ordering::Relaxed), 2);
    runtime
        .node_directory()
        .configure_peer(NodeId("audited-peer".into()), None)
        .unwrap();
    let e = make_envelope(
        SYSTEM_MSG_TYPE_CONNECT_PEER,
        dactor::proto::encode_connect_peer(&NodeId("audited-peer".into()), None),
    );
    assert!(matches!(
        runtime
            .route_system_envelope_authenticated(e.clone(), &session)
            .await
            .unwrap(),
        RoutingOutcome::Acknowledged
    ));
    runtime
        .try_connect_peer(NodeId("audited-peer".into()), None, Some(&session))
        .unwrap();
    assert!(!runtime.is_peer_connected(&NodeId("audited-peer".into())));
    let target = runtime
        .node_directory()
        .connection_target(&NodeId("audited-peer".into()))
        .unwrap();
    assert!(runtime.confirm_peer_connected(&target, &session).is_err());
    let actual = dactor::RemoteSession::new(Arc::new(NodeId("audited-peer".into())));
    runtime.confirm_peer_connected(&target, &actual).unwrap();
    assert!(runtime.is_peer_connected(&NodeId("audited-peer".into())));
    assert!(runtime.connect_peer(NodeId("legacy".into()), None).is_err());
    config
        .set_authorization_mode(dactor::RemoteAuthorizationMode::Enforce)
        .unwrap();
    assert!(runtime
        .spawn_manager()
        .type_registry()
        .create_remote_actor_with_deps(&deps_request, Box::new(()), Some(&denied))
        .is_err());
    assert_eq!(deps_calls.load(Ordering::Relaxed), 2);
    assert!(runtime
        .route_system_envelope_authenticated(e, &session)
        .await
        .is_err());
    assert!(runtime.is_peer_connected(&NodeId("audited-peer".into())));
    let token = tokio_util::sync::CancellationToken::new();
    runtime.register_cancel("cancel".into(), token.clone());
    assert!(matches!(
        runtime.cancel_request("cancel"),
        CancelResponse::NotFound { .. }
    ));
    assert!(!token.is_cancelled());
    assert!(runtime
        .cancel_request_with_session("cancel", Some(&session))
        .is_ok());
    assert!(token.is_cancelled());
    let mut legacy = RactorRuntime::new();
    let live_actor = legacy
        .spawn::<ConformanceCounter>("legacy-watch-target", 0)
        .await
        .unwrap();
    let target = live_actor.id();
    legacy
        .remote_watch(target.clone(), watcher.clone())
        .unwrap();
    legacy.remote_unwatch(&target, &watcher).unwrap();
    legacy
        .node_directory()
        .configure_peer(NodeId("peer".into()), None)
        .unwrap();
    legacy.connect_peer(NodeId("peer".into()), None).unwrap();
    assert!(!legacy.is_peer_connected(&NodeId("peer".into())));
    let target = legacy
        .node_directory()
        .connection_target(&NodeId("peer".into()))
        .unwrap();
    let connection = dactor::RemoteSession::new(Arc::new(()));
    legacy.confirm_peer_connected(&target, &connection).unwrap();
    assert!(legacy.is_peer_connected(&NodeId("peer".into())));
    assert!(legacy.disconnect_peer(&NodeId("peer".into())).is_err());
    legacy
        .confirm_peer_disconnected(&NodeId("peer".into()), &connection)
        .unwrap();
    assert!(!legacy.is_peer_connected(&NodeId("peer".into())));
}

/// Build a WireEnvelope with the given message_type and body.
fn make_envelope(message_type: &str, body: Vec<u8>) -> WireEnvelope {
    WireEnvelope {
        target: ActorId {
            node: NodeId("test-node".into()),
            local: 0,
        },
        target_name: "system".into(),
        message_type: message_type.into(),
        send_mode: SendMode::Tell,
        headers: WireHeaders::new(),
        body,
        request_id: None,
        version: None,
    }
}

/// Create a RactorRuntime with system actors started and a factory registered.
async fn setup_runtime() -> RactorRuntime {
    let mut runtime = RactorRuntime::with_node_id(NodeId("test-node".into()));
    runtime.start_system_actors().await;

    // Register a factory via the native actor
    let refs = runtime.system_actor_refs().unwrap();
    let (tx, rx) = tokio::sync::oneshot::channel();
    refs.spawn_manager
        .cast(
            dactor_ractor::system_actors::SpawnManagerMsg::RegisterFactory {
                type_name: "test::Widget".into(),
                factory: Box::new(|bytes: &[u8]| {
                    let val: i32 = serde_json::from_slice(bytes)
                        .map_err(|e| SerializationError::new(e.to_string()))?;
                    Ok(Box::new(val))
                }),
                reply: tx,
            },
        )
        .expect("register factory");
    rx.await.expect("factory registered");

    runtime
}

// ---------------------------------------------------------------------------
// SpawnRequest routing
// ---------------------------------------------------------------------------

#[tokio::test]
async fn na10_route_spawn_request_success() {
    let runtime = setup_runtime().await;

    let request = SpawnRequest {
        type_name: "test::Widget".into(),
        args_bytes: serde_json::to_vec(&99i32).unwrap(),
        name: "widget-1".into(),
        request_id: "req-1".into(),
    };
    let body = dactor::proto::encode_spawn_request(request);
    let envelope = make_envelope(SYSTEM_MSG_TYPE_SPAWN, body);

    let outcome = runtime
        .route_system_envelope(envelope)
        .await
        .expect("routing should succeed");

    match outcome {
        RoutingOutcome::SpawnCompleted {
            request_id,
            actor_id,
        } => {
            assert_eq!(request_id, "req-1");
            assert_eq!(actor_id.node, NodeId("test-node".into()));
        }
        other => panic!("expected SpawnCompleted, got {other:?}"),
    }
}

#[tokio::test]
async fn na10_route_spawn_request_unknown_type() {
    let runtime = setup_runtime().await;

    let request = SpawnRequest {
        type_name: "unknown::Type".into(),
        args_bytes: vec![],
        name: "fail".into(),
        request_id: "req-fail".into(),
    };
    let body = dactor::proto::encode_spawn_request(request);
    let envelope = make_envelope(SYSTEM_MSG_TYPE_SPAWN, body);

    let outcome = runtime
        .route_system_envelope(envelope)
        .await
        .expect("routing should succeed (spawn failure is an outcome, not error)");

    assert!(matches!(outcome, RoutingOutcome::SpawnFailed { .. }));
}

// ---------------------------------------------------------------------------
// WatchRequest routing
// ---------------------------------------------------------------------------

#[tokio::test]
async fn na10_route_watch_request() {
    let runtime = setup_runtime().await;
    let live_actor = runtime
        .spawn::<ConformanceCounter>("watch-target", 0)
        .await
        .unwrap();
    live_actor.ask(GetCount, None).unwrap().await.unwrap();

    let request = WatchRequest {
        target: live_actor.id(),
        watcher: ActorId {
            node: NodeId("remote-node".into()),
            local: 10,
        },
    };
    let body = dactor::proto::encode_watch_request(request);
    let envelope = make_envelope(SYSTEM_MSG_TYPE_WATCH, body);

    let outcome = runtime
        .route_system_envelope(envelope)
        .await
        .expect("routing should succeed");

    assert!(matches!(outcome, RoutingOutcome::Acknowledged));

    // Verify the watch was registered by querying the watch manager
    let refs = runtime.system_actor_refs().unwrap();
    let (tx, rx) = tokio::sync::oneshot::channel();
    refs.watch_manager
        .cast(dactor_ractor::system_actors::WatchManagerMsg::GetWatchedCount { reply: tx })
        .unwrap();
    let count = rx.await.unwrap();
    assert_eq!(count, 1);
}

// ---------------------------------------------------------------------------
// UnwatchRequest routing
// ---------------------------------------------------------------------------

#[tokio::test]
async fn na10_route_unwatch_request() {
    let runtime = setup_runtime().await;
    let live_actor = runtime
        .spawn::<ConformanceCounter>("unwatch-target", 0)
        .await
        .unwrap();
    live_actor.ask(GetCount, None).unwrap().await.unwrap();

    let target = live_actor.id();
    let watcher = ActorId {
        node: NodeId("remote-node".into()),
        local: 10,
    };

    // First watch, then unwatch
    let watch_body = dactor::proto::encode_watch_request(WatchRequest {
        target: target.clone(),
        watcher: watcher.clone(),
    });
    runtime
        .route_system_envelope(make_envelope(SYSTEM_MSG_TYPE_WATCH, watch_body))
        .await
        .unwrap();

    let unwatch_body = dactor::proto::encode_unwatch_request(UnwatchRequest {
        target: target.clone(),
        watcher: watcher.clone(),
    });
    let outcome = runtime
        .route_system_envelope(make_envelope(SYSTEM_MSG_TYPE_UNWATCH, unwatch_body))
        .await
        .unwrap();

    assert!(matches!(outcome, RoutingOutcome::Acknowledged));

    // Verify the watch was removed
    let refs = runtime.system_actor_refs().unwrap();
    let (tx, rx) = tokio::sync::oneshot::channel();
    refs.watch_manager
        .cast(dactor_ractor::system_actors::WatchManagerMsg::GetWatchedCount { reply: tx })
        .unwrap();
    let count = rx.await.unwrap();
    assert_eq!(count, 0);
}

// ---------------------------------------------------------------------------
// CancelRequest routing
// ---------------------------------------------------------------------------

#[tokio::test]
async fn na10_route_cancel_not_found() {
    let runtime = setup_runtime().await;

    let request = CancelRequest {
        target: ActorId {
            node: NodeId("test-node".into()),
            local: 1,
        },
        request_id: Some("nonexistent".into()),
    };
    let body = dactor::proto::encode_cancel_request(request);
    let envelope = make_envelope(SYSTEM_MSG_TYPE_CANCEL, body);

    let outcome = runtime
        .route_system_envelope(envelope)
        .await
        .expect("routing should succeed");

    assert!(matches!(outcome, RoutingOutcome::CancelNotFound { .. }));
}

#[tokio::test]
async fn na10_route_cancel_acknowledged() {
    let runtime = setup_runtime().await;

    // Register a cancellation token first
    let token = tokio_util::sync::CancellationToken::new();
    let token_check = token.clone();
    let refs = runtime.system_actor_refs().unwrap();
    refs.cancel_manager
        .cast(dactor_ractor::system_actors::CancelManagerMsg::Register {
            request_id: "req-42".into(),
            token,
        })
        .unwrap();

    // Confirm registration via request-response (no sleep needed)
    let (tx, rx) = tokio::sync::oneshot::channel();
    refs.cancel_manager
        .cast(dactor_ractor::system_actors::CancelManagerMsg::GetActiveCount { reply: tx })
        .unwrap();
    assert_eq!(rx.await.unwrap(), 1);

    let request = CancelRequest {
        target: ActorId {
            node: NodeId("test-node".into()),
            local: 1,
        },
        request_id: Some("req-42".into()),
    };
    let body = dactor::proto::encode_cancel_request(request);
    let envelope = make_envelope(SYSTEM_MSG_TYPE_CANCEL, body);

    let outcome = runtime
        .route_system_envelope(envelope)
        .await
        .expect("routing should succeed");

    assert!(matches!(outcome, RoutingOutcome::CancelAcknowledged));
    assert!(token_check.is_cancelled());
}

// ---------------------------------------------------------------------------
// ConnectPeer / DisconnectPeer routing
// ---------------------------------------------------------------------------

#[tokio::test]
async fn membership_events_remain_ordered_when_a_join_callback_disconnects() {
    use dactor::{ClusterEvent, ClusterEvents};
    use std::sync::{Arc, Mutex};
    let runtime = Arc::new(setup_runtime().await);
    let node = NodeId("callback-peer".into());
    runtime
        .node_directory()
        .configure_peer(node.clone(), None)
        .unwrap();
    let session = dactor::RemoteSession::new(Arc::new(()));
    let weak = Arc::downgrade(&runtime);
    let evidence = session.clone();
    let events = Arc::new(Mutex::new(Vec::new()));
    let captured = events.clone();
    runtime
        .cluster_events()
        .subscribe(Box::new(move |event| {
            if let ClusterEvent::NodeJoined(node) = &event {
                weak.upgrade()
                    .unwrap()
                    .confirm_peer_disconnected(node, &evidence)
                    .unwrap();
            }
            captured.lock().unwrap().push(event);
        }))
        .unwrap();
    let target = runtime.node_directory().connection_target(&node).unwrap();
    runtime.confirm_peer_connected(&target, &session).unwrap();
    assert_eq!(
        *events.lock().unwrap(),
        vec![
            ClusterEvent::NodeJoined(node.clone()),
            ClusterEvent::NodeLeft(node.clone())
        ]
    );
    assert!(!runtime.is_peer_connected(&node));
}

#[tokio::test]
async fn na10_route_connect_disconnect_peer() {
    let mut runtime = setup_runtime().await;
    use dactor::ClusterEvents;
    let events = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let captured = events.clone();
    runtime
        .cluster_events()
        .subscribe(Box::new(move |event| captured.lock().unwrap().push(event)))
        .unwrap();
    let node = NodeId("peer-node-1".into());
    let directory = runtime.node_directory();
    let advertisement = |address| {
        make_envelope(
            SYSTEM_MSG_TYPE_CONNECT_PEER,
            dactor::proto::encode_connect_peer(&node, address),
        )
    };
    assert!(runtime
        .route_system_envelope(advertisement(Some("10.0.0.1:4697")))
        .await
        .is_err());
    assert_eq!(directory.peer_count(), 0);
    struct Advertisements;
    impl dactor::PeerDirectoryPolicy for Advertisements {
        fn allows_advertisement(
            &self,
            _: Option<&dactor::VerifiedPeer>,
            _: &NodeId,
            _: Option<&dactor::PeerEndpoint>,
        ) -> bool {
            true
        }
    }
    runtime
        .node_directory_mut()
        .set_policy(std::sync::Arc::new(Advertisements))
        .unwrap();
    runtime
        .route_system_envelope(advertisement(Some("10.0.0.1:4697")))
        .await
        .unwrap();
    let directory = runtime.node_directory();
    assert!(!directory.is_connected(&node));
    directory
        .configure_peer(node.clone(), Some("10.0.0.1:4697".into()))
        .unwrap();

    // Connect peer
    let body =
        dactor::proto::encode_connect_peer(&NodeId("peer-node-1".into()), Some("10.0.0.1:4697"));
    let envelope = make_envelope(SYSTEM_MSG_TYPE_CONNECT_PEER, body);

    let outcome = runtime
        .route_system_envelope(envelope)
        .await
        .expect("routing should succeed");
    assert!(matches!(outcome, RoutingOutcome::Acknowledged));

    // Verify peer was registered (no sleep needed — cast ordering is FIFO)
    let refs = runtime.system_actor_refs().unwrap();
    let (tx, rx) = tokio::sync::oneshot::channel();
    refs.node_directory
        .cast(
            dactor_ractor::system_actors::NodeDirectoryMsg::IsConnected {
                peer_id: NodeId("peer-node-1".into()),
                reply: tx,
            },
        )
        .unwrap();
    let connected = rx.await.unwrap();
    assert!(!connected);
    assert!(!runtime.is_peer_connected(&node));
    assert!(events.lock().unwrap().is_empty());
    let target = directory.connection_target(&node).unwrap();
    let session = dactor::RemoteSession::new(std::sync::Arc::new(()));
    runtime.confirm_peer_connected(&target, &session).unwrap();
    runtime.confirm_peer_connected(&target, &session).unwrap();
    assert_eq!(
        *events.lock().unwrap(),
        vec![dactor::ClusterEvent::NodeJoined(node.clone())]
    );
    assert!(runtime.is_peer_connected(&node));
    assert!(!directory.is_authenticated(&node));
    let (tx, rx) = tokio::sync::oneshot::channel();
    refs.node_directory
        .cast(
            dactor_ractor::system_actors::NodeDirectoryMsg::IsConnected {
                peer_id: node.clone(),
                reply: tx,
            },
        )
        .unwrap();
    assert!(
        rx.await.unwrap(),
        "native actor must see synchronous confirmation"
    );
    assert!(runtime
        .route_system_envelope(advertisement(Some("127.0.0.1:1")))
        .await
        .is_err());
    assert_eq!(
        directory.get_peer(&node).unwrap().address.as_deref(),
        Some("10.0.0.1:4697")
    );

    // Disconnect peer
    let body = dactor::proto::encode_disconnect_peer(&NodeId("peer-node-1".into()));
    let envelope = make_envelope(SYSTEM_MSG_TYPE_DISCONNECT_PEER, body);
    assert!(runtime.route_system_envelope(envelope).await.is_err());
    assert!(runtime.is_peer_connected(&node));
    runtime.confirm_peer_disconnected(&node, &session).unwrap();
    runtime.confirm_peer_disconnected(&node, &session).unwrap();
    assert_eq!(
        *events.lock().unwrap(),
        vec![
            dactor::ClusterEvent::NodeJoined(node.clone()),
            dactor::ClusterEvent::NodeLeft(node.clone())
        ]
    );

    // Verify peer was disconnected
    let (tx, rx) = tokio::sync::oneshot::channel();
    refs.node_directory
        .cast(
            dactor_ractor::system_actors::NodeDirectoryMsg::IsConnected {
                peer_id: NodeId("peer-node-1".into()),
                reply: tx,
            },
        )
        .unwrap();
    let connected = rx.await.unwrap();
    assert!(!connected);
    struct Disconnects;
    impl dactor::PeerDirectoryPolicy for Disconnects {
        fn allows_disconnect(&self, _: Option<&dactor::VerifiedPeer>, _: &NodeId) -> bool {
            true
        }
    }
    directory
        .clone()
        .set_policy(std::sync::Arc::new(Disconnects))
        .unwrap();
    let target = directory.connection_target(&node).unwrap();
    let session = dactor::RemoteSession::new(std::sync::Arc::new(()));
    runtime.confirm_peer_connected(&target, &session).unwrap();
    refs.node_directory
        .cast(
            dactor_ractor::system_actors::NodeDirectoryMsg::DisconnectPeer {
                peer_id: node.clone(),
            },
        )
        .unwrap();
    let (tx, rx) = tokio::sync::oneshot::channel();
    refs.node_directory
        .cast(
            dactor_ractor::system_actors::NodeDirectoryMsg::IsConnected {
                peer_id: node.clone(),
                reply: tx,
            },
        )
        .unwrap();
    assert!(!rx.await.unwrap());
    runtime.confirm_peer_disconnected(&node, &session).unwrap();
    assert_eq!(
        *events.lock().unwrap(),
        vec![
            dactor::ClusterEvent::NodeJoined(node.clone()),
            dactor::ClusterEvent::NodeLeft(node.clone()),
            dactor::ClusterEvent::NodeJoined(node.clone()),
            dactor::ClusterEvent::NodeLeft(node.clone()),
        ]
    );
}

// ---------------------------------------------------------------------------
// Error cases
// ---------------------------------------------------------------------------

#[tokio::test]
async fn na10_route_unknown_message_type_rejected() {
    let runtime = setup_runtime().await;

    let envelope = make_envelope("myapp::FooMessage", b"hello".to_vec());

    let result = runtime.route_system_envelope(envelope).await;
    assert!(result.is_err());
    assert!(result
        .unwrap_err()
        .message
        .contains("unknown system message type"));
}

#[tokio::test]
async fn na10_route_cancel_missing_request_id() {
    let runtime = setup_runtime().await;

    let request = CancelRequest {
        target: ActorId {
            node: NodeId("test-node".into()),
            local: 1,
        },
        request_id: None,
    };
    let body = dactor::proto::encode_cancel_request(request);
    let envelope = make_envelope(SYSTEM_MSG_TYPE_CANCEL, body);

    let result = runtime.route_system_envelope(envelope).await;
    assert!(result.is_err());
    assert!(result.unwrap_err().message.contains("missing request_id"));
}

#[tokio::test]
async fn na10_route_connect_invalid_utf8() {
    let runtime = setup_runtime().await;

    let envelope = make_envelope(SYSTEM_MSG_TYPE_CONNECT_PEER, vec![0xFF, 0xFE]);

    let result = runtime.route_system_envelope(envelope).await;
    assert!(result.is_err());
}

#[tokio::test]
async fn na10_route_without_system_actors_fails() {
    let runtime = RactorRuntime::new(); // NOT started

    let request = SpawnRequest {
        type_name: "test::Foo".into(),
        args_bytes: vec![],
        name: "foo".into(),
        request_id: "req-1".into(),
    };
    let body = dactor::proto::encode_spawn_request(request);
    let envelope = make_envelope(SYSTEM_MSG_TYPE_SPAWN, body);

    let result = runtime.route_system_envelope(envelope).await;
    assert!(result.is_err());
    assert!(result
        .unwrap_err()
        .message
        .contains("system actors not started"));
}
