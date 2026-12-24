//! Native kameo actor implementations for dactor system actors.
//!
//! Each system actor (SpawnManager, WatchManager, CancelManager, NodeDirectory)
//! is wrapped in a real `kameo::Actor` with its own mailbox. Messages are
//! defined as separate types implementing `kameo::message::Message`, enabling
//! kameo's native tell/ask semantics.

use dactor::node::{ActorId, NodeId};
use dactor::system_actors::*;
use dactor::type_registry::TypeRegistry;

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

// ---------------------------------------------------------------------------
// NA5: SpawnManager actor
// ---------------------------------------------------------------------------

/// Reply for spawn requests — wraps the outcome as a non-Result type so
/// domain failures (unknown type, bad args) stay as reply data rather than
/// being promoted to kameo's handler error channel.
#[derive(kameo::Reply)]
pub enum SpawnOutcome {
    /// Actor created successfully.
    Success {
        actor_id: ActorId,
        actor: Box<dyn std::any::Any + Send>,
    },
    /// Spawn failed (unknown type, deserialization error).
    Failure(SpawnResponse),
}

/// Reply wrapper for CancelResponse (implements kameo's Reply trait).
#[derive(kameo::Reply)]
pub struct CancelOutcome(pub CancelResponse);

/// Factory function type for creating actors from serialized bytes.
pub type FactoryFn = Box<
    dyn Fn(&[u8]) -> Result<Box<dyn std::any::Any + Send>, dactor::remote::SerializationError>
        + Send
        + Sync,
>;

/// Native kameo actor wrapping [`SpawnManager`].
pub struct SpawnManagerActor {
    manager: SpawnManager,
    node_id: NodeId,
    /// Shared ID counter — must be the same `Arc` used by the runtime
    /// to prevent local/remote ActorId collisions.
    next_local: Arc<AtomicU64>,
}

impl kameo::Actor for SpawnManagerActor {
    type Args = (NodeId, TypeRegistry, Arc<AtomicU64>);
    type Error = kameo::error::Infallible;

    async fn on_start(
        args: Self::Args,
        _actor_ref: kameo::actor::ActorRef<Self>,
    ) -> Result<Self, Self::Error> {
        Ok(Self {
            manager: SpawnManager::new(args.1),
            node_id: args.0,
            next_local: args.2,
        })
    }
}

/// Message: process a remote spawn request.
pub struct HandleSpawnRequest(pub SpawnRequest);

/// Work with shared capacity reserved before mailbox admission.
pub struct HandleAdmittedSpawnRequest {
    pub request: SpawnRequest,
    pub permit: dactor::SpawnPermit,
}

impl SpawnManagerActor {
    fn construct(
        &mut self,
        request: &SpawnRequest,
        permit: Option<dactor::SpawnPermit>,
    ) -> SpawnOutcome {
        let result = match permit {
            Some(permit) => self.manager.create_admitted_actor(request, permit),
            None => self.manager.create_actor(request),
        };
        match result {
            Ok(actor) => {
                let local = self.next_local.fetch_add(1, Ordering::SeqCst);
                let actor_id = ActorId {
                    node: self.node_id.clone(),
                    local,
                };
                self.manager.record_spawn(actor_id.clone());
                SpawnOutcome::Success { actor_id, actor }
            }
            Err(e) => SpawnOutcome::Failure(SpawnResponse::Failure {
                request_id: request.request_id.clone(),
                error: e.to_string(),
            }),
        }
    }
}

impl kameo::message::Message<HandleSpawnRequest> for SpawnManagerActor {
    type Reply = SpawnOutcome;

    async fn handle(
        &mut self,
        msg: HandleSpawnRequest,
        _ctx: &mut kameo::message::Context<Self, Self::Reply>,
    ) -> Self::Reply {
        self.construct(&msg.0, None)
    }
}

impl kameo::message::Message<HandleAdmittedSpawnRequest> for SpawnManagerActor {
    type Reply = SpawnOutcome;

    async fn handle(
        &mut self,
        msg: HandleAdmittedSpawnRequest,
        _ctx: &mut kameo::message::Context<Self, Self::Reply>,
    ) -> Self::Reply {
        self.construct(&msg.request, Some(msg.permit))
    }
}

/// Message: register a factory for a type name.
pub struct RegisterFactory {
    pub type_name: String,
    pub factory: FactoryFn,
}

impl kameo::message::Message<RegisterFactory> for SpawnManagerActor {
    type Reply = ();

    async fn handle(
        &mut self,
        msg: RegisterFactory,
        _ctx: &mut kameo::message::Context<Self, Self::Reply>,
    ) {
        self.manager
            .type_registry_mut()
            .register_factory(msg.type_name, msg.factory);
    }
}

/// Message: query spawned actors list.
pub struct GetSpawnedActors;

impl kameo::message::Message<GetSpawnedActors> for SpawnManagerActor {
    type Reply = Vec<ActorId>;

    async fn handle(
        &mut self,
        _msg: GetSpawnedActors,
        _ctx: &mut kameo::message::Context<Self, Self::Reply>,
    ) -> Self::Reply {
        self.manager.spawned_actors().to_vec()
    }
}

// ---------------------------------------------------------------------------
// NA6: WatchManager actor
// ---------------------------------------------------------------------------

/// Native kameo actor wrapping [`WatchManager`].
pub struct WatchManagerActor {
    manager: WatchManager,
}

impl kameo::Actor for WatchManagerActor {
    type Args = ();
    type Error = kameo::error::Infallible;

    async fn on_start(
        _args: Self::Args,
        _actor_ref: kameo::actor::ActorRef<Self>,
    ) -> Result<Self, Self::Error> {
        Ok(Self {
            manager: WatchManager::new(),
        })
    }
}

/// Message: register a remote watch.
pub struct ConfigureWatchManager(pub WatchManager);

impl kameo::message::Message<ConfigureWatchManager> for WatchManagerActor {
    type Reply = ();

    async fn handle(
        &mut self,
        msg: ConfigureWatchManager,
        _ctx: &mut kameo::message::Context<Self, Self::Reply>,
    ) {
        self.manager = msg.0;
    }
}

/// Message: register a remote watch.
pub struct RemoteWatch {
    pub target: ActorId,
    pub watcher: ActorId,
}

/// Fallible trusted-local watch admission against shared live inventory.
pub struct TryRemoteWatch(pub RemoteWatch);

impl kameo::message::Message<TryRemoteWatch> for WatchManagerActor {
    type Reply = Result<(), dactor::SerializationError>;

    async fn handle(
        &mut self,
        msg: TryRemoteWatch,
        _ctx: &mut kameo::message::Context<Self, Self::Reply>,
    ) -> Self::Reply {
        self.manager
            .try_watch(msg.0.target, msg.0.watcher, None, None)
    }
}

impl kameo::message::Message<RemoteWatch> for WatchManagerActor {
    type Reply = ();

    async fn handle(
        &mut self,
        msg: RemoteWatch,
        _ctx: &mut kameo::message::Context<Self, Self::Reply>,
    ) {
        if let Err(error) = self.manager.try_watch(msg.target, msg.watcher, None, None) {
            tracing::warn!(%error, "trusted native watch rejected");
        }
    }
}

/// Message: remove a remote watch.
pub struct RemoteUnwatch {
    pub target: ActorId,
    pub watcher: ActorId,
}

impl kameo::message::Message<RemoteUnwatch> for WatchManagerActor {
    type Reply = ();

    async fn handle(
        &mut self,
        msg: RemoteUnwatch,
        _ctx: &mut kameo::message::Context<Self, Self::Reply>,
    ) {
        self.manager.unwatch(&msg.target, &msg.watcher);
    }
}

/// Message: actor terminated — return notifications for remote watchers.
pub struct OnTerminated(pub ActorId);

impl kameo::message::Message<OnTerminated> for WatchManagerActor {
    type Reply = Vec<WatchNotification>;

    async fn handle(
        &mut self,
        msg: OnTerminated,
        _ctx: &mut kameo::message::Context<Self, Self::Reply>,
    ) -> Self::Reply {
        self.manager.on_terminated(&msg.0)
    }
}

/// Message: query watched count.
pub struct GetWatchedCount;

impl kameo::message::Message<GetWatchedCount> for WatchManagerActor {
    type Reply = usize;

    async fn handle(
        &mut self,
        _msg: GetWatchedCount,
        _ctx: &mut kameo::message::Context<Self, Self::Reply>,
    ) -> Self::Reply {
        self.manager.watched_count()
    }
}

// ---------------------------------------------------------------------------
// NA7: CancelManager actor
// ---------------------------------------------------------------------------

/// Native kameo actor wrapping [`CancelManager`].
pub struct CancelManagerActor {
    manager: CancelManager,
}

impl kameo::Actor for CancelManagerActor {
    type Args = ();
    type Error = kameo::error::Infallible;

    async fn on_start(
        _args: Self::Args,
        _actor_ref: kameo::actor::ActorRef<Self>,
    ) -> Result<Self, Self::Error> {
        Ok(Self {
            manager: CancelManager::new(),
        })
    }
}

/// Message: register a cancellation token for a request.
pub struct RegisterCancel {
    pub request_id: String,
    pub token: tokio_util::sync::CancellationToken,
}

impl kameo::message::Message<RegisterCancel> for CancelManagerActor {
    type Reply = ();

    async fn handle(
        &mut self,
        msg: RegisterCancel,
        _ctx: &mut kameo::message::Context<Self, Self::Reply>,
    ) {
        self.manager.register(msg.request_id, msg.token);
    }
}

/// Message: cancel a request by ID.
pub struct CancelById(pub String);

impl kameo::message::Message<CancelById> for CancelManagerActor {
    type Reply = CancelOutcome;

    async fn handle(
        &mut self,
        msg: CancelById,
        _ctx: &mut kameo::message::Context<Self, Self::Reply>,
    ) -> Self::Reply {
        CancelOutcome(self.manager.cancel(&msg.0))
    }
}

/// Message: clean up after a request completes normally.
pub struct CompleteRequest(pub String);

impl kameo::message::Message<CompleteRequest> for CancelManagerActor {
    type Reply = ();

    async fn handle(
        &mut self,
        msg: CompleteRequest,
        _ctx: &mut kameo::message::Context<Self, Self::Reply>,
    ) {
        self.manager.remove(&msg.0);
    }
}

/// Message: query active count.
pub struct GetActiveCount;

impl kameo::message::Message<GetActiveCount> for CancelManagerActor {
    type Reply = usize;

    async fn handle(
        &mut self,
        _msg: GetActiveCount,
        _ctx: &mut kameo::message::Context<Self, Self::Reply>,
    ) -> Self::Reply {
        self.manager.active_count()
    }
}

// ---------------------------------------------------------------------------
// NA8: NodeDirectory actor
// ---------------------------------------------------------------------------

/// Native kameo actor wrapping [`NodeDirectory`].
pub struct NodeDirectoryActor {
    directory: NodeDirectory,
    events: Option<crate::cluster::KameoClusterEvents>,
}

impl kameo::Actor for NodeDirectoryActor {
    type Args = ();
    type Error = kameo::error::Infallible;

    async fn on_start(
        _args: Self::Args,
        _actor_ref: kameo::actor::ActorRef<Self>,
    ) -> Result<Self, Self::Error> {
        Ok(Self {
            directory: NodeDirectory::new(),
            events: None,
        })
    }
}

/// Install the runtime-owned shared directory before handling requests.
pub struct ConfigureNodeDirectory(pub NodeDirectory);

/// Share the runtime's ordered membership event sink.
pub struct ConfigureNodeDirectoryEvents(pub crate::cluster::KameoClusterEvents);

impl kameo::message::Message<ConfigureNodeDirectoryEvents> for NodeDirectoryActor {
    type Reply = ();
    async fn handle(
        &mut self,
        msg: ConfigureNodeDirectoryEvents,
        _ctx: &mut kameo::message::Context<Self, Self::Reply>,
    ) {
        self.events = Some(msg.0);
    }
}

impl kameo::message::Message<ConfigureNodeDirectory> for NodeDirectoryActor {
    type Reply = ();
    async fn handle(
        &mut self,
        msg: ConfigureNodeDirectory,
        _ctx: &mut kameo::message::Context<Self, Self::Reply>,
    ) {
        self.directory = msg.0;
    }
}

/// Message: advertise a peer, not proof of connection establishment.
pub struct ConnectPeer {
    pub peer_id: NodeId,
    pub address: Option<String>,
}

/// Fallible local advertisement; applies receiver policy without marking connected.
pub struct TryConnectPeer(pub ConnectPeer);

impl kameo::message::Message<TryConnectPeer> for NodeDirectoryActor {
    type Reply = Result<(), dactor::SerializationError>;
    async fn handle(
        &mut self,
        msg: TryConnectPeer,
        _ctx: &mut kameo::message::Context<Self, Self::Reply>,
    ) -> Self::Reply {
        self.directory.advertise(msg.0.peer_id, msg.0.address, None)
    }
}

impl kameo::message::Message<ConnectPeer> for NodeDirectoryActor {
    type Reply = ();

    async fn handle(
        &mut self,
        msg: ConnectPeer,
        _ctx: &mut kameo::message::Context<Self, Self::Reply>,
    ) {
        if let Err(error) = self.directory.advertise(msg.peer_id, msg.address, None) {
            tracing::warn!(%error, "native peer advertisement rejected");
        }
    }
}

/// Request receiver-policy-controlled administrative invalidation.
pub struct DisconnectPeer(pub NodeId);

impl kameo::message::Message<DisconnectPeer> for NodeDirectoryActor {
    type Reply = ();

    async fn handle(
        &mut self,
        msg: DisconnectPeer,
        _ctx: &mut kameo::message::Context<Self, Self::Reply>,
    ) {
        let update = || {
            self.directory
                .request_disconnect(&msg.0, None)
                .map(|changed| changed.then(|| dactor::ClusterEvent::NodeLeft(msg.0.clone())))
        };
        let result = match &self.events {
            Some(events) => events.update_membership(update),
            None => update().map(|_| ()),
        };
        if let Err(error) = result {
            tracing::warn!(%error, "native peer disconnect rejected");
        }
    }
}

/// Message: check if a peer is connected.
pub struct IsConnected(pub NodeId);

impl kameo::message::Message<IsConnected> for NodeDirectoryActor {
    type Reply = bool;

    async fn handle(
        &mut self,
        msg: IsConnected,
        _ctx: &mut kameo::message::Context<Self, Self::Reply>,
    ) -> Self::Reply {
        self.directory.is_connected(&msg.0)
    }
}

/// Message: query peer count.
pub struct GetPeerCount;

impl kameo::message::Message<GetPeerCount> for NodeDirectoryActor {
    type Reply = usize;

    async fn handle(
        &mut self,
        _msg: GetPeerCount,
        _ctx: &mut kameo::message::Context<Self, Self::Reply>,
    ) -> Self::Reply {
        self.directory.peer_count()
    }
}

/// Message: query connected count.
pub struct GetConnectedCount;

impl kameo::message::Message<GetConnectedCount> for NodeDirectoryActor {
    type Reply = usize;

    async fn handle(
        &mut self,
        _msg: GetConnectedCount,
        _ctx: &mut kameo::message::Context<Self, Self::Reply>,
    ) -> Self::Reply {
        self.directory.connected_count()
    }
}

/// Message: query peer info.
pub struct GetPeerInfo(pub NodeId);

impl kameo::message::Message<GetPeerInfo> for NodeDirectoryActor {
    type Reply = Option<PeerInfo>;

    async fn handle(
        &mut self,
        msg: GetPeerInfo,
        _ctx: &mut kameo::message::Context<Self, Self::Reply>,
    ) -> Self::Reply {
        self.directory.get_peer(&msg.0)
    }
}
