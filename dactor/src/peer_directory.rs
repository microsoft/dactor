//! Receiver-owned endpoint authority and transport-confirmed peer state.

use std::collections::{HashMap, HashSet};
use std::net::{IpAddr, SocketAddr};
use std::sync::{Arc, Mutex, MutexGuard};

use crate::system_actors::{PeerInfo, PeerStatus};
use crate::{NodeId, RemoteAuthentication, RemoteSession, SerializationError, VerifiedPeer};

const MAX_NODE_BYTES: usize = 1024;
const MAX_ENDPOINT_BYTES: usize = 2048;
const MAX_PEERS: usize = 4096;

/// Validated TCP-style host/port endpoint; no scheme, path, userinfo or query.
#[derive(Clone, Debug)]
pub struct PeerEndpoint {
    address: String,
    host: String,
    port: u16,
}

impl PeerEndpoint {
    /// Validate bounded syntax without resolving DNS or making a connection.
    pub fn parse(address: &str) -> Result<Self, SerializationError> {
        let invalid = || SerializationError::new("invalid peer endpoint");
        if address.is_empty() || address.len() > MAX_ENDPOINT_BYTES || !address.is_ascii() {
            return Err(invalid());
        }
        let (host, port) = if let Ok(socket) = address.parse::<SocketAddr>() {
            (socket.ip().to_string(), socket.port())
        } else {
            let (host, port) = address.rsplit_once(':').ok_or_else(invalid)?;
            if host.is_empty()
                || host.len() > 253
                || !host.split('.').all(|label| {
                    !label.is_empty()
                        && label.len() <= 63
                        && !label.starts_with('-')
                        && !label.ends_with('-')
                        && label
                            .bytes()
                            .all(|c| c.is_ascii_alphanumeric() || c == b'-')
                })
                || port.is_empty()
                || !port.bytes().all(|c| c.is_ascii_digit())
            {
                return Err(invalid());
            }
            (host.to_string(), port.parse().map_err(|_| invalid())?)
        };
        if port == 0 {
            return Err(invalid());
        }
        Ok(Self {
            address: address.to_string(),
            host,
            port,
        })
    }

    /// Validated original spelling, used for exact local-authority comparisons.
    pub fn address(&self) -> &str {
        &self.address
    }
    /// IP literal or DNS hostname, without IPv6 brackets.
    pub fn host(&self) -> &str {
        &self.host
    }
    /// Nonzero port.
    pub fn port(&self) -> u16 {
        self.port
    }
}

/// Explicit receiver policy for optional remote topology changes and actual dial destinations.
///
/// Callbacks run outside the directory lock. They must be bounded and must not
/// treat a claimed node/address as an authenticated caller. Local endpoint pins
/// cannot be overwritten even when an advertisement callback permits it.
pub trait PeerDirectoryPolicy: Send + Sync + 'static {
    /// Permit an unpinned advertisement/new peer or unpinned endpoint change.
    fn allows_advertisement(
        &self,
        _caller: Option<&VerifiedPeer>,
        _node: &NodeId,
        _endpoint: Option<&PeerEndpoint>,
    ) -> bool {
        false
    }

    /// Permit a remote administrative disconnect request (not a socket close).
    fn allows_disconnect(&self, _caller: Option<&VerifiedPeer>, _node: &NodeId) -> bool {
        false
    }

    /// Permit the exact resolved socket address the transport will connect to.
    ///
    /// Check deployment ranges/ports here, including private cluster networks.
    fn allows_destination(
        &self,
        _node: &NodeId,
        _endpoint: &PeerEndpoint,
        _destination: SocketAddr,
    ) -> bool {
        false
    }
}

/// Default: local endpoint authority, no arbitrary remote changes or implicit dial permission.
pub struct LocalPeerAuthority;
impl PeerDirectoryPolicy for LocalPeerAuthority {}

struct Connection {
    session: RemoteSession,
    authenticated: bool,
}

struct State {
    peers: HashMap<NodeId, PeerInfo>,
    pinned: HashSet<NodeId>,
    connections: HashMap<NodeId, Connection>,
    policy: Arc<dyn PeerDirectoryPolicy>,
    revision: u64,
    generations: HashMap<NodeId, u64>,
}

/// Trusted local snapshot captured before connection establishment.
///
/// Private provenance prevents another directory or a changed endpoint/policy
/// from accepting a stale connection confirmation.
pub struct PeerConnectionTarget {
    directory: NodeDirectory,
    node: NodeId,
    endpoint: Option<PeerEndpoint>,
    generation: u64,
    policy: Arc<dyn PeerDirectoryPolicy>,
}

impl PeerConnectionTarget {
    /// Expected transport peer identity.
    pub fn node_id(&self) -> &NodeId {
        &self.node
    }
    /// Endpoint to resolve/dial, if this peer has an outbound endpoint.
    pub fn endpoint(&self) -> Option<&PeerEndpoint> {
        self.endpoint.as_ref()
    }
}

/// Shared peer directory; query methods return owned snapshots, not lock-borrowed entries.
///
/// `add_peer`, `set_status` and `remove_peer` remain trusted local primitives.
/// Network ingress must use the fallible guarded methods. Clones share state.
#[derive(Clone)]
pub struct NodeDirectory(Arc<Mutex<State>>);

impl Default for NodeDirectory {
    fn default() -> Self {
        Self::new()
    }
}

impl NodeDirectory {
    /// Create an independent directory with local-authority defaults.
    pub fn new() -> Self {
        Self(Arc::new(Mutex::new(State {
            peers: HashMap::new(),
            pinned: HashSet::new(),
            connections: HashMap::new(),
            policy: Arc::new(LocalPeerAuthority),
            revision: 0,
            generations: HashMap::new(),
        })))
    }

    fn lock(&self) -> Result<MutexGuard<'_, State>, SerializationError> {
        self.0
            .lock()
            .map_err(|_| SerializationError::new("peer directory unavailable after state panic"))
    }

    fn check_node(node: &NodeId) -> Result<(), SerializationError> {
        if node.0.is_empty()
            || node.0.len() > MAX_NODE_BYTES
            || node.0.chars().any(char::is_control)
        {
            Err(SerializationError::new("invalid peer node ID"))
        } else {
            Ok(())
        }
    }

    /// Install a receiver-owned policy. Existing pins and entries are retained.
    pub fn set_policy(
        &mut self,
        policy: Arc<dyn PeerDirectoryPolicy>,
    ) -> Result<(), SerializationError> {
        let mut state = self.lock()?;
        state.policy = policy;
        state.revision = state.revision.wrapping_add(1);
        Ok(())
    }

    /// Configure an authoritative endpoint from trusted local configuration/discovery.
    ///
    /// A changed endpoint invalidates prior connection confirmation.
    pub fn configure_peer(
        &self,
        node: NodeId,
        address: Option<String>,
    ) -> Result<(), SerializationError> {
        Self::check_node(&node)?;
        if let Some(address) = &address {
            PeerEndpoint::parse(address)?;
        }
        let mut state = self.lock()?;
        if !state.peers.contains_key(&node) && state.peers.len() >= MAX_PEERS {
            return Err(SerializationError::new("peer directory capacity exhausted"));
        }
        if state.peers.get(&node).is_some_and(|p| p.address == address) {
            state.pinned.insert(node.clone());
        } else {
            state.connections.remove(&node);
            state.peers.insert(
                node.clone(),
                PeerInfo {
                    node_id: node.clone(),
                    status: PeerStatus::Connecting,
                    address,
                },
            );
            state.pinned.insert(node.clone());
            let generation = state.revision.wrapping_add(1);
            state.generations.insert(node, generation);
        }
        state.revision = state.revision.wrapping_add(1);
        Ok(())
    }

    /// Trusted local compatibility registration. Invalid additions log rejection.
    pub fn add_peer(&mut self, node_id: NodeId, address: Option<String>) {
        if let Err(error) = self.configure_peer(node_id, address) {
            tracing::warn!(%error, "trusted local peer configuration rejected");
        }
    }

    /// Admit a remote advertisement without establishing connectivity.
    ///
    /// Known unchanged endpoints are idempotent. Local pins cannot be replaced;
    /// other new/changed endpoints require an explicit receiver policy.
    pub fn advertise(
        &self,
        node: NodeId,
        address: Option<String>,
        caller: Option<&VerifiedPeer>,
    ) -> Result<(), SerializationError> {
        Self::check_node(&node)?;
        let endpoint = address.as_deref().map(PeerEndpoint::parse).transpose()?;
        let (policy, revision) = {
            let state = self.lock()?;
            if let Some(existing) = state.peers.get(&node) {
                if address.is_none() || existing.address == address {
                    return Ok(());
                }
                if state.pinned.contains(&node) {
                    return Err(SerializationError::new(
                        "remote endpoint cannot replace local authority",
                    ));
                }
            }
            (state.policy.clone(), state.revision)
        };
        if !policy.allows_advertisement(caller, &node, endpoint.as_ref()) {
            return Err(SerializationError::new(
                "remote peer advertisement is not permitted",
            ));
        }
        let mut state = self.lock()?;
        if state.revision != revision {
            return Err(SerializationError::new(
                "peer directory changed; retry admission",
            ));
        }
        if !state.peers.contains_key(&node) && state.peers.len() >= MAX_PEERS {
            return Err(SerializationError::new("peer directory capacity exhausted"));
        }
        state.connections.remove(&node);
        state.peers.insert(
            node.clone(),
            PeerInfo {
                node_id: node.clone(),
                status: PeerStatus::Connecting,
                address,
            },
        );
        state.revision = state.revision.wrapping_add(1);
        let generation = state.revision;
        state.generations.insert(node, generation);
        Ok(())
    }

    /// Capture the current expected peer/endpoint before establishing a transport connection.
    pub fn connection_target(
        &self,
        node: &NodeId,
    ) -> Result<PeerConnectionTarget, SerializationError> {
        Self::check_node(node)?;
        let state = self.lock()?;
        let info = state
            .peers
            .get(node)
            .ok_or_else(|| SerializationError::new("peer endpoint is not registered"))?;
        Ok(PeerConnectionTarget {
            directory: self.clone(),
            node: node.clone(),
            endpoint: info
                .address
                .as_deref()
                .map(PeerEndpoint::parse)
                .transpose()?,
            generation: state.generations[node],
            policy: state.policy.clone(),
        })
    }

    fn check_target(
        &self,
        state: &State,
        target: &PeerConnectionTarget,
    ) -> Result<(), SerializationError> {
        if !Arc::ptr_eq(&self.0, &target.directory.0)
            || state.generations.get(&target.node) != Some(&target.generation)
            || !Arc::ptr_eq(&state.policy, &target.policy)
        {
            return Err(SerializationError::new(
                "peer endpoint or policy changed; restart connection setup",
            ));
        }
        Ok(())
    }

    /// Optional remote administrative state invalidation. Does not close a socket.
    pub fn request_disconnect(
        &self,
        node: &NodeId,
        caller: Option<&VerifiedPeer>,
    ) -> Result<bool, SerializationError> {
        Self::check_node(node)?;
        let (policy, revision) = {
            let state = self.lock()?;
            (state.policy.clone(), state.revision)
        };
        if !policy.allows_disconnect(caller, node) {
            return Err(SerializationError::new(
                "remote peer disconnect is not permitted",
            ));
        }
        let mut state = self.lock()?;
        if state.revision != revision {
            return Err(SerializationError::new(
                "peer directory changed; retry admission",
            ));
        }
        let was_connected = state
            .peers
            .get(node)
            .is_some_and(|p| p.status == PeerStatus::Connected);
        if let Some(peer) = state.peers.get_mut(node) {
            peer.status = PeerStatus::Disconnected;
        }
        state.connections.remove(node);
        state.revision = state.revision.wrapping_add(1);
        let generation = state.revision;
        if state.peers.contains_key(node) {
            state.generations.insert(node.clone(), generation);
        }
        Ok(was_connected)
    }

    /// Trusted transport hook after actual connection establishment and compatibility checks.
    ///
    /// Required authentication verifies this connection's expected peer identity
    /// regardless of authorization rollout mode. Wire advertisements cannot call it.
    pub fn confirm_connected(
        &self,
        target: &PeerConnectionTarget,
        authentication: &RemoteAuthentication,
        session: &RemoteSession,
    ) -> Result<bool, SerializationError> {
        let node = target.node_id();
        Self::check_node(node)?;
        self.check_target(&*self.lock()?, target)?;
        if session.is_closed() {
            return Err(SerializationError::new("peer connection session is closed"));
        }
        let peer = authentication
            .verify_connection(node, Some(session))
            .map_err(|e| SerializationError::new(e.to_string()))?;
        let mut state = self.lock()?;
        self.check_target(&state, target)?;
        if session.is_closed() {
            return Err(SerializationError::new("peer connection session is closed"));
        }
        let info = state
            .peers
            .get_mut(node)
            .ok_or_else(|| SerializationError::new("peer endpoint is not registered"))?;
        let changed = info.status != PeerStatus::Connected;
        info.status = PeerStatus::Connected;
        state.connections.insert(
            node.clone(),
            Connection {
                session: session.clone(),
                authenticated: peer.is_some(),
            },
        );
        state.revision = state.revision.wrapping_add(1);
        Ok(changed)
    }

    /// Trusted transport close hook. Old connection teardown cannot clear a newer session.
    pub fn confirm_disconnected(
        &self,
        node: &NodeId,
        session: &RemoteSession,
    ) -> Result<bool, SerializationError> {
        Self::check_node(node)?;
        let mut state = self.lock()?;
        session.close();
        let matches = state
            .connections
            .get(node)
            .is_some_and(|connection| connection.session.same_connection(session));
        if !matches {
            return Ok(false);
        }
        state.connections.remove(node);
        let changed = state
            .peers
            .get(node)
            .is_some_and(|p| p.status == PeerStatus::Connected);
        if let Some(peer) = state.peers.get_mut(node) {
            peer.status = PeerStatus::Disconnected;
        }
        state.revision = state.revision.wrapping_add(1);
        let generation = state.revision;
        state.generations.insert(node.clone(), generation);
        Ok(changed)
    }

    /// Validate the exact post-resolution destination before a transport dial attempt.
    ///
    /// Connect to the returned socket directly; do not resolve the hostname again.
    /// Repeat for every retry/redirect/candidate. No connection is made here.
    pub fn validate_destination(
        &self,
        target: &PeerConnectionTarget,
        destination: SocketAddr,
    ) -> Result<SocketAddr, SerializationError> {
        let node = target.node_id();
        let (endpoint, policy) = {
            let state = self.lock()?;
            self.check_target(&state, target)?;
            (
                target
                    .endpoint()
                    .ok_or_else(|| SerializationError::new("peer has no configured endpoint"))?,
                state.policy.clone(),
            )
        };
        if destination.port() != endpoint.port()
            || endpoint
                .host()
                .parse::<IpAddr>()
                .is_ok_and(|ip| ip != destination.ip())
            || !policy.allows_destination(node, endpoint, destination)
        {
            return Err(SerializationError::new(
                "peer dial destination is not permitted",
            ));
        }
        self.check_target(&*self.lock()?, target)?;
        Ok(destination)
    }

    /// Trusted local status override; not a remote-ingress or connection-verification API.
    pub fn set_status(&mut self, node: &NodeId, status: PeerStatus) {
        let mut state = self.0.lock().expect("peer directory state poisoned");
        if let Some(info) = state.peers.get_mut(node) {
            info.status = status;
        }
        state.connections.remove(node);
        state.revision = state.revision.wrapping_add(1);
        let generation = state.revision;
        if state.peers.contains_key(node) {
            state.generations.insert(node.clone(), generation);
        }
    }

    /// Trusted local removal.
    pub fn remove_peer(&mut self, node: &NodeId) {
        let mut state = self.0.lock().expect("peer directory state poisoned");
        state.peers.remove(node);
        state.generations.remove(node);
        state.pinned.remove(node);
        state.connections.remove(node);
        state.revision = state.revision.wrapping_add(1);
    }

    /// Owned peer snapshot, safe across concurrent directory updates.
    pub fn get_peer(&self, node: &NodeId) -> Option<PeerInfo> {
        self.0
            .lock()
            .expect("peer directory state poisoned")
            .peers
            .get(node)
            .cloned()
    }

    /// Snapshot of known peer IDs.
    pub fn peer_nodes(&self) -> Vec<NodeId> {
        self.0
            .lock()
            .expect("peer directory state poisoned")
            .peers
            .keys()
            .cloned()
            .collect()
    }

    /// Owned snapshots for peers with a given status.
    pub fn peers_with_status(&self, status: PeerStatus) -> Vec<PeerInfo> {
        self.0
            .lock()
            .expect("peer directory state poisoned")
            .peers
            .values()
            .filter(|p| p.status == status)
            .cloned()
            .collect()
    }

    /// Number of known peers.
    pub fn peer_count(&self) -> usize {
        self.0
            .lock()
            .expect("peer directory state poisoned")
            .peers
            .len()
    }
    /// Number of connected peers.
    pub fn connected_count(&self) -> usize {
        self.0
            .lock()
            .expect("peer directory state poisoned")
            .peers
            .values()
            .filter(|p| p.status == PeerStatus::Connected)
            .count()
    }
    /// Whether a peer is marked connected.
    pub fn is_connected(&self, node: &NodeId) -> bool {
        self.get_peer(node)
            .is_some_and(|p| p.status == PeerStatus::Connected)
    }
    /// Whether the current transport-confirmed connection had verified identity.
    pub fn is_authenticated(&self, node: &NodeId) -> bool {
        self.0
            .lock()
            .expect("peer directory state poisoned")
            .connections
            .get(node)
            .is_some_and(|c| c.authenticated)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        AllowAuthenticatedPeers, RemoteAuthenticationError, RemoteAuthorizationMode,
        RemotePeerVerifier,
    };

    fn node() -> NodeId {
        NodeId("peer".into())
    }
    fn session() -> RemoteSession {
        RemoteSession::new(Arc::new(node()))
    }
    fn directory() -> NodeDirectory {
        let directory = NodeDirectory::new();
        directory
            .configure_peer(node(), Some("peer.example:4697".into()))
            .unwrap();
        directory
    }

    struct ExplicitPolicy;
    impl PeerDirectoryPolicy for ExplicitPolicy {
        fn allows_advertisement(
            &self,
            _: Option<&VerifiedPeer>,
            _: &NodeId,
            _: Option<&PeerEndpoint>,
        ) -> bool {
            true
        }
        fn allows_disconnect(&self, _: Option<&VerifiedPeer>, _: &NodeId) -> bool {
            true
        }
        fn allows_destination(
            &self,
            _: &NodeId,
            _: &PeerEndpoint,
            destination: SocketAddr,
        ) -> bool {
            destination == "10.1.2.3:4697".parse::<SocketAddr>().unwrap()
        }
    }

    struct EvidenceVerifier;
    impl RemotePeerVerifier for EvidenceVerifier {
        fn verify(&self, session: &RemoteSession) -> Result<NodeId, RemoteAuthenticationError> {
            session
                .evidence::<NodeId>()
                .cloned()
                .ok_or_else(|| RemoteAuthenticationError::new("missing test evidence"))
        }
    }

    fn required(verifier: Arc<dyn RemotePeerVerifier>) -> RemoteAuthentication {
        RemoteAuthentication::new(
            true,
            Some(verifier),
            Some(Arc::new(AllowAuthenticatedPeers)),
        )
        .unwrap()
    }

    #[test]
    fn advertisements_cannot_create_connections_or_replace_local_pins() {
        let mut directory = NodeDirectory::new();
        assert!(directory
            .advertise(node(), Some("peer.example:4697".into()), None)
            .is_err());
        assert_eq!(directory.peer_count(), 0);
        directory
            .configure_peer(node(), Some("peer.example:4697".into()))
            .unwrap();
        let target = directory.connection_target(&node()).unwrap();
        let session = session();
        directory
            .confirm_connected(&target, &RemoteAuthentication::default(), &session)
            .unwrap();
        assert!(!directory.is_authenticated(&node()));
        for address in [None, Some("peer.example:4697".into())] {
            directory.advertise(node(), address, None).unwrap();
            assert!(directory.is_connected(&node()));
        }
        directory.set_policy(Arc::new(ExplicitPolicy)).unwrap();
        assert!(directory
            .advertise(node(), Some("127.0.0.1:1".into()), None)
            .is_err());
        assert_eq!(
            directory.get_peer(&node()).unwrap().address.as_deref(),
            Some("peer.example:4697")
        );
        assert!(directory.is_connected(&node()));
    }

    #[test]
    fn explicit_remote_changes_are_bounded_and_invalidate_old_confirmation() {
        let mut directory = NodeDirectory::new();
        directory.set_policy(Arc::new(ExplicitPolicy)).unwrap();
        directory
            .advertise(node(), Some("peer.example:4697".into()), None)
            .unwrap();
        assert!(!directory.is_connected(&node()));
        let old = directory.connection_target(&node()).unwrap();
        directory
            .confirm_connected(&old, &RemoteAuthentication::default(), &session())
            .unwrap();
        let snapshot = directory.get_peer(&node()).unwrap();
        assert!(directory
            .advertise(node(), Some("http://127.0.0.1:1".into()), None)
            .is_err());
        assert!(directory.is_connected(&node()));
        directory
            .advertise(node(), Some("new.example:4697".into()), None)
            .unwrap();
        assert!(!directory.is_connected(&node()));
        assert!(directory
            .confirm_connected(&old, &RemoteAuthentication::default(), &session())
            .is_err());
        assert_eq!(snapshot.address.as_deref(), Some("peer.example:4697"));
        let fresh = directory.connection_target(&node()).unwrap();
        directory
            .confirm_connected(&fresh, &RemoteAuthentication::default(), &session())
            .unwrap();
        assert!(directory.request_disconnect(&node(), None).unwrap());
        assert!(directory
            .confirm_connected(&fresh, &RemoteAuthentication::default(), &session())
            .is_err());
    }

    #[test]
    fn default_disconnect_cannot_clear_a_confirmed_connection() {
        let directory = directory();
        let target = directory.connection_target(&node()).unwrap();
        directory
            .confirm_connected(&target, &RemoteAuthentication::default(), &session())
            .unwrap();
        assert!(directory.request_disconnect(&node(), None).is_err());
        assert!(directory.is_connected(&node()));
    }

    #[test]
    fn required_connection_identity_is_enforced_in_every_authorization_mode() {
        let directory = directory();
        let authentication = required(Arc::new(EvidenceVerifier));
        let target = directory.connection_target(&node()).unwrap();
        let wrong = RemoteSession::new(Arc::new(NodeId("different".into())));
        let missing = RemoteSession::new(Arc::new(()));
        for mode in [
            RemoteAuthorizationMode::Disabled,
            RemoteAuthorizationMode::Audit,
            RemoteAuthorizationMode::Enforce,
        ] {
            authentication.set_authorization_mode(mode).unwrap();
            assert!(authentication.verify_connection(&node(), None).is_err());
            for invalid in [&wrong, &missing] {
                assert!(directory
                    .confirm_connected(&target, &authentication, invalid)
                    .is_err());
                assert!(!directory.is_connected(&node()));
            }
        }
        directory
            .confirm_connected(&target, &authentication, &session())
            .unwrap();
        assert!(directory.is_authenticated(&node()));
    }

    #[test]
    fn session_bound_teardown_cannot_clear_a_newer_connection() {
        for authentication in [
            RemoteAuthentication::default(),
            required(Arc::new(EvidenceVerifier)),
        ] {
            let directory = directory();
            let target = directory.connection_target(&node()).unwrap();
            let old = session();
            let fresh = session();
            directory
                .confirm_connected(&target, &authentication, &old)
                .unwrap();
            directory
                .confirm_connected(&target, &authentication, &fresh)
                .unwrap();
            assert!(!directory.confirm_disconnected(&node(), &old).unwrap());
            assert!(old.is_closed());
            assert!(directory.is_connected(&node()));
            assert!(directory
                .confirm_connected(&target, &authentication, &old)
                .is_err());
            assert!(directory.confirm_disconnected(&node(), &fresh).unwrap());
            assert!(!directory.is_connected(&node()));
            assert!(directory
                .confirm_connected(&target, &authentication, &session())
                .is_err());
        }
    }

    #[test]
    fn changed_endpoint_or_scope_rejects_stale_connection_targets() {
        let directory = directory();
        let target = directory.connection_target(&node()).unwrap();
        assert!(NodeDirectory::new()
            .confirm_connected(&target, &RemoteAuthentication::default(), &session())
            .is_err());
        directory
            .configure_peer(node(), Some("new.example:4697".into()))
            .unwrap();
        assert!(directory
            .confirm_connected(&target, &RemoteAuthentication::default(), &session())
            .is_err());
        assert!(!directory.is_connected(&node()));
        let mut clone = directory.clone();
        let target = clone.connection_target(&node()).unwrap();
        clone.remove_peer(&node());
        clone
            .configure_peer(node(), Some("new.example:4697".into()))
            .unwrap();
        assert!(directory
            .confirm_connected(&target, &RemoteAuthentication::default(), &session())
            .is_err());
    }

    #[test]
    fn only_the_exact_validated_destination_reaches_the_fake_dialer() {
        let mut directory = directory();
        let socket = "10.1.2.3:4697".parse().unwrap();
        let target = directory.connection_target(&node()).unwrap();
        assert!(directory.validate_destination(&target, socket).is_err());
        directory.set_policy(Arc::new(ExplicitPolicy)).unwrap();
        assert!(directory.validate_destination(&target, socket).is_err());
        let target = directory.connection_target(&node()).unwrap();
        let mut attempts = Vec::new();
        for candidate in [
            "127.0.0.1:4697",
            "169.254.169.254:4697",
            "[::1]:4697",
            "10.1.2.3:1",
            "10.1.2.3:4697",
        ] {
            if let Ok(exact) = directory.validate_destination(&target, candidate.parse().unwrap()) {
                attempts.push(exact);
            }
        }
        assert_eq!(attempts, vec![socket]);
        directory
            .configure_peer(node(), Some("10.1.2.4:4697".into()))
            .unwrap();
        let target = directory.connection_target(&node()).unwrap();
        assert!(
            directory.validate_destination(&target, socket).is_err(),
            "literal IP must match even when policy permits another IP"
        );
    }

    struct MutatingPolicy(NodeDirectory);
    impl PeerDirectoryPolicy for MutatingPolicy {
        fn allows_advertisement(
            &self,
            _: Option<&VerifiedPeer>,
            node: &NodeId,
            _: Option<&PeerEndpoint>,
        ) -> bool {
            self.0
                .configure_peer(node.clone(), Some("local.example:4697".into()))
                .unwrap();
            true
        }
        fn allows_destination(&self, _: &NodeId, _: &PeerEndpoint, _: SocketAddr) -> bool {
            self.0
                .clone()
                .set_policy(Arc::new(LocalPeerAuthority))
                .unwrap();
            true
        }
    }

    #[test]
    fn policy_callbacks_run_without_lock_and_cannot_commit_after_authority_changes() {
        let mut directory = NodeDirectory::new();
        directory
            .set_policy(Arc::new(MutatingPolicy(directory.clone())))
            .unwrap();
        assert!(directory
            .advertise(node(), Some("remote.example:4697".into()), None)
            .is_err());
        assert_eq!(
            directory.get_peer(&node()).unwrap().address.as_deref(),
            Some("local.example:4697")
        );
        let target = directory.connection_target(&node()).unwrap();
        assert!(directory
            .validate_destination(&target, "10.1.2.3:4697".parse().unwrap())
            .is_err());
    }

    struct MutatingVerifier {
        directory: NodeDirectory,
        close: bool,
    }
    impl RemotePeerVerifier for MutatingVerifier {
        fn verify(&self, session: &RemoteSession) -> Result<NodeId, RemoteAuthenticationError> {
            if self.close {
                self.directory
                    .confirm_disconnected(&node(), session)
                    .unwrap();
            } else {
                self.directory
                    .configure_peer(node(), Some("new.example:4697".into()))
                    .unwrap();
            }
            Ok(node())
        }
    }

    #[test]
    fn verifier_races_cannot_confirm_a_changed_endpoint_or_closed_session() {
        for close in [false, true] {
            let directory = directory();
            let target = directory.connection_target(&node()).unwrap();
            let authentication = required(Arc::new(MutatingVerifier {
                directory: directory.clone(),
                close,
            }));
            assert!(directory
                .confirm_connected(&target, &authentication, &session())
                .is_err());
            assert!(!directory.is_connected(&node()));
        }
    }

    #[test]
    fn malformed_and_oversized_input_never_mutates_directory() {
        let directory = directory();
        for address in [
            "",
            "http://host:80",
            "host:0",
            "host:65536",
            "host:80/path",
            "user@host:80",
            "host:80?x",
            "host:\n80",
            "-host:80",
            "[::1]",
            "host :80",
        ] {
            assert!(
                directory
                    .configure_peer(node(), Some(address.into()))
                    .is_err(),
                "{address:?}"
            );
        }
        assert!(PeerEndpoint::parse(&format!("{}:80", "a".repeat(MAX_ENDPOINT_BYTES))).is_err());
        for invalid in [
            String::new(),
            "a".repeat(MAX_NODE_BYTES + 1),
            "peer\n".into(),
        ] {
            assert!(directory.configure_peer(NodeId(invalid), None).is_err());
        }
        assert_eq!(directory.peer_count(), 1);
        assert_eq!(
            directory.get_peer(&node()).unwrap().address.as_deref(),
            Some("peer.example:4697")
        );
        for address in ["10.1.2.3:4697", "[2001:db8::1]:4697", "peer.example:4697"] {
            assert!(PeerEndpoint::parse(address).is_ok());
        }
    }

    #[test]
    fn finite_capacity_rejects_new_entries_but_allows_existing_endpoint_refresh() {
        let mut directory = NodeDirectory::new();
        directory.set_policy(Arc::new(ExplicitPolicy)).unwrap();
        for i in 0..MAX_PEERS {
            directory
                .advertise(NodeId(format!("peer-{i}")), None, None)
                .unwrap();
        }
        assert!(directory.advertise(node(), None, None).is_err());
        assert!(directory.configure_peer(node(), None).is_err());
        directory
            .advertise(
                NodeId("peer-0".into()),
                Some("peer.example:4697".into()),
                None,
            )
            .unwrap();
        assert_eq!(directory.peer_count(), MAX_PEERS);
    }

    #[test]
    fn poisoned_state_fails_guarded_admission_closed() {
        let directory = directory();
        let target = directory.connection_target(&node()).unwrap();
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = directory.0.lock().unwrap();
            panic!("test interrupted state update");
        }));
        assert!(directory.advertise(node(), None, None).is_err());
        assert!(directory.configure_peer(node(), None).is_err());
        assert!(directory
            .confirm_connected(&target, &RemoteAuthentication::default(), &session())
            .is_err());
    }
}
