//! Opt-in authentication and authorization at the remote ingress boundary.
//!
//! Transport implementations supply connection evidence out of band. A
//! configured verifier maps that evidence to an authenticated node identity;
//! dactor does not perform TLS, decrypt payloads, or trust identity headers.

use std::any::Any;
use std::sync::Arc;

use crate::node::{ActorId, NodeId};
use crate::remote::WireEnvelope;

/// Authentication, authorization, or configuration failure.
#[derive(Clone, Debug)]
pub struct RemoteAuthenticationError {
    /// Actionable failure description.
    pub message: String,
}

impl RemoteAuthenticationError {
    /// Create an authentication error.
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

impl std::fmt::Display for RemoteAuthenticationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "remote authentication: {}", self.message)
    }
}

impl std::error::Error for RemoteAuthenticationError {}

/// Opaque, transport-owned connection evidence; never serialized on the wire.
///
/// Construct this only in the trusted transport integration, from the actual
/// connection carrying the request/reply. Its contents alone are not proof:
/// the configured verifier must validate them. Do not construct it from headers,
/// handshake claims, or application-controlled payloads.
#[derive(Clone)]
pub struct RemoteSession {
    evidence: Arc<dyn Any + Send + Sync>,
}

impl RemoteSession {
    /// Wrap transport-owned connection evidence.
    pub fn new(evidence: Arc<dyn Any + Send + Sync>) -> Self {
        Self { evidence }
    }

    /// Inspect the connection evidence from a configured verifier.
    pub fn evidence<T: Any>(&self) -> Option<&T> {
        self.evidence.downcast_ref()
    }
}

/// Trusted integration that verifies the actual transport connection.
///
/// For mTLS, require a completed handshake with verified client certificates,
/// and map the validated certificate to the authorized node identity. The
/// existing dactor version handshake is not an authentication mechanism.
pub trait RemotePeerVerifier: Send + Sync + 'static {
    /// Return the identity established by the connection, or reject it.
    fn verify(&self, session: &RemoteSession) -> Result<NodeId, RemoteAuthenticationError>;
}

/// Identity produced by the configured verifier, not by a wire message.
#[derive(Clone, Debug)]
pub struct VerifiedPeer {
    node_id: NodeId,
}

impl VerifiedPeer {
    /// The authenticated node identity.
    pub fn node_id(&self) -> &NodeId {
        &self.node_id
    }
}

/// Permission checked before dispatch or protected application decoding.
///
/// `Receive` is checked before any body decoding. System operations then check
/// their specific permission after protobuf decoding, but before factory calls,
/// manager mutation, or mailbox admission. Policies must allow both stages.
#[derive(Debug)]
#[non_exhaustive]
pub enum RemotePermission<'a> {
    /// Coarse admission of an envelope, including its target and message type.
    Receive(&'a WireEnvelope),
    /// Construct a registered actor.
    Spawn(&'a crate::system_actors::SpawnRequest),
    /// Subscribe to a target's termination.
    Watch {
        target: &'a ActorId,
        watcher: &'a ActorId,
    },
    /// Remove a termination subscription.
    Unwatch {
        target: &'a ActorId,
        watcher: &'a ActorId,
    },
    /// Cancel a request.
    Cancel(&'a str),
    /// Change peer topology.
    ConnectPeer {
        node: &'a NodeId,
        address: Option<&'a str>,
    },
    /// Disconnect a peer.
    DisconnectPeer(&'a NodeId),
    /// Accept a reply from the expected remote node.
    Reply(&'a WireEnvelope),
}

/// Explicit deployment authorization policy for authenticated remote peers.
pub trait RemoteAuthorizer: Send + Sync + 'static {
    /// Return true only when the authenticated peer has this permission.
    fn allows(&self, peer: &VerifiedPeer, permission: &RemotePermission<'_>) -> bool;
}

/// Explicit policy for clusters that fully trust every authenticated peer.
///
/// This is never selected implicitly. Authentication is still required.
pub struct AllowAuthenticatedPeers;

impl RemoteAuthorizer for AllowAuthenticatedPeers {
    fn allows(&self, _: &VerifiedPeer, _: &RemotePermission<'_>) -> bool {
        true
    }
}

#[derive(Clone)]
struct RequiredAuthentication {
    verifier: Arc<dyn RemotePeerVerifier>,
    authorizer: Arc<dyn RemoteAuthorizer>,
}

/// Immutable runtime/listener authentication configuration, disabled by default.
///
/// Configure before starting listeners/system actors. Changing policy on live
/// connections requires draining and reconnecting; this API has no hot toggle.
#[derive(Clone, Default)]
pub struct RemoteAuthentication {
    required: Option<RequiredAuthentication>,
}

impl RemoteAuthentication {
    /// Validate configuration. Enabled mode requires both integrations.
    ///
    /// Missing configuration is an error, never a downgrade to disabled mode.
    pub fn new(
        enabled: bool,
        verifier: Option<Arc<dyn RemotePeerVerifier>>,
        authorizer: Option<Arc<dyn RemoteAuthorizer>>,
    ) -> Result<Self, RemoteAuthenticationError> {
        if !enabled {
            if authorizer.is_some() {
                return Err(RemoteAuthenticationError::new(
                    "identity-dependent authorization requires enabled authentication",
                ));
            }
            return Ok(Self::default());
        }
        Ok(Self {
            required: Some(RequiredAuthentication {
                verifier: verifier.ok_or_else(|| {
                    RemoteAuthenticationError::new("enabled mode requires a transport verifier")
                })?,
                authorizer: authorizer.ok_or_else(|| {
                    RemoteAuthenticationError::new("enabled mode requires an authorization policy")
                })?,
            }),
        })
    }

    /// Whether authenticated remote ingress is required.
    pub fn enabled(&self) -> bool {
        self.required.is_some()
    }

    /// Verify the connection and authorize an operation.
    ///
    /// Disabled mode returns no verified identity and does not run a policy.
    pub fn authorize(
        &self,
        session: Option<&RemoteSession>,
        permission: RemotePermission<'_>,
    ) -> Result<Option<VerifiedPeer>, RemoteAuthenticationError> {
        let Some(required) = &self.required else {
            return Ok(None);
        };
        let session = session.ok_or_else(|| {
            RemoteAuthenticationError::new("required mode needs transport session evidence")
        })?;
        let node_id = required.verifier.verify(session)?;
        if node_id.0.is_empty() {
            return Err(RemoteAuthenticationError::new(
                "verifier returned an empty identity",
            ));
        }
        let peer = VerifiedPeer { node_id };
        self.check_permission(&peer, permission)?;
        Ok(Some(peer))
    }

    pub(crate) fn check_permission(
        &self,
        peer: &VerifiedPeer,
        permission: RemotePermission<'_>,
    ) -> Result<(), RemoteAuthenticationError> {
        if let Some(required) = &self.required {
            if !required.authorizer.allows(peer, &permission) {
                return Err(RemoteAuthenticationError::new(
                    "operation is not authorized",
                ));
            }
        }
        Ok(())
    }

    /// Reject a legacy ingress API that cannot supply transport evidence.
    pub fn check_legacy_ingress(&self) -> Result<(), RemoteAuthenticationError> {
        if self.enabled() {
            Err(RemoteAuthenticationError::new(
                "legacy ingress cannot authenticate; use the session-aware entry point",
            ))
        } else {
            Ok(())
        }
    }
}
