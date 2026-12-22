#![doc = include_str!("../docs/remote-authentication.md")]

use std::any::Any;
use std::sync::atomic::{AtomicU8, Ordering};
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
    connection: Arc<std::sync::atomic::AtomicBool>,
}

impl RemoteSession {
    /// Wrap transport-owned connection evidence.
    pub fn new(evidence: Arc<dyn Any + Send + Sync>) -> Self {
        Self {
            evidence,
            connection: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        }
    }

    /// Inspect the connection evidence from a configured verifier.
    pub fn evidence<T: Any>(&self) -> Option<&T> {
        self.evidence.downcast_ref()
    }

    /// Whether trusted transport cleanup has closed this connection.
    pub fn is_closed(&self) -> bool {
        self.connection.load(std::sync::atomic::Ordering::Acquire)
    }

    pub(crate) fn close(&self) {
        self.connection
            .store(true, std::sync::atomic::Ordering::Release);
    }

    pub(crate) fn same_connection(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.connection, &other.connection)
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
/// manager mutation, or mailbox admission. Enforced policies must allow both stages.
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
    /// Change peer topology. The target node/address are not bound to the caller;
    /// policies must explicitly authorize the caller, target and destination.
    ConnectPeer {
        node: &'a NodeId,
        address: Option<&'a str>,
    },
    /// Disconnect a peer. The target node need not be the authenticated caller.
    DisconnectPeer(&'a NodeId),
    /// Accept a reply from the expected remote node.
    Reply(&'a WireEnvelope),
}

/// Explicit deployment authorization policy for authenticated remote peers.
///
/// Match unrecognized [`RemotePermission`] variants with `_ => false`, because
/// the enum is non-exhaustive. `_ => true` silently grants future permissions.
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

/// Staged operation authorization, independent of transport authentication.
///
/// Authentication and RPC peer/request-ID validation remain mandatory whenever
/// authentication is enabled, including in `Disabled` and `Audit` modes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum RemoteAuthorizationMode {
    /// Admit authenticated operations without evaluating permissions.
    Disabled,
    /// Evaluate permissions and log would-be denials, but admit the operation.
    Audit,
    /// Reject operations denied by policy or watcher ownership checks.
    Enforce,
}

#[derive(Clone)]
struct RequiredAuthentication {
    verifier: Arc<dyn RemotePeerVerifier>,
    authorizer: Option<Arc<dyn RemoteAuthorizer>>,
    authorization_mode: Arc<AtomicU8>,
}

/// Runtime/listener authentication configuration, disabled by default.
///
/// Configure authentication and the authorizer before starting listeners/system
/// actors. Only the authorization mode can change live, across all clones.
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
        Self::new_with_authorization_mode(
            enabled,
            if enabled {
                RemoteAuthorizationMode::Enforce
            } else {
                RemoteAuthorizationMode::Disabled
            },
            verifier,
            authorizer,
        )
    }

    /// Configure authentication separately from authorization rollout.
    ///
    /// Enabled authentication always requires a verifier. `Audit` and `Enforce`
    /// additionally require an authorizer. With authentication disabled, only
    /// `Disabled` authorization and no authorizer are accepted.
    pub fn new_with_authorization_mode(
        enabled: bool,
        mode: RemoteAuthorizationMode,
        verifier: Option<Arc<dyn RemotePeerVerifier>>,
        authorizer: Option<Arc<dyn RemoteAuthorizer>>,
    ) -> Result<Self, RemoteAuthenticationError> {
        if !enabled {
            if mode != RemoteAuthorizationMode::Disabled || authorizer.is_some() {
                return Err(RemoteAuthenticationError::new(
                    "identity-dependent authorization requires enabled authentication",
                ));
            }
            return Ok(Self::default());
        }
        if mode != RemoteAuthorizationMode::Disabled && authorizer.is_none() {
            return Err(RemoteAuthenticationError::new(
                "audit/enforce authorization requires an authorization policy",
            ));
        }
        Ok(Self {
            required: Some(RequiredAuthentication {
                verifier: verifier.ok_or_else(|| {
                    RemoteAuthenticationError::new("enabled mode requires a transport verifier")
                })?,
                authorizer,
                authorization_mode: Arc::new(AtomicU8::new(mode as u8)),
            }),
        })
    }

    /// Whether authenticated remote ingress is required.
    pub fn enabled(&self) -> bool {
        self.required.is_some()
    }

    /// Current authorization mode. Disabled authentication implies `Disabled`.
    pub fn authorization_mode(&self) -> RemoteAuthorizationMode {
        let Some(required) = &self.required else {
            return RemoteAuthorizationMode::Disabled;
        };
        match required.authorization_mode.load(Ordering::Acquire) {
            0 => RemoteAuthorizationMode::Disabled,
            1 => RemoteAuthorizationMode::Audit,
            _ => RemoteAuthorizationMode::Enforce,
        }
    }

    /// Change operation enforcement without reconnecting or restarting listeners.
    ///
    /// All clones (runtime, registries and transport wrappers) share this mode.
    /// Changes apply at permission-check boundaries, not retroactively to
    /// operations already admitted. This never changes authentication or policy.
    pub fn set_authorization_mode(
        &self,
        mode: RemoteAuthorizationMode,
    ) -> Result<(), RemoteAuthenticationError> {
        let Some(required) = &self.required else {
            return if mode == RemoteAuthorizationMode::Disabled {
                Ok(())
            } else {
                Err(RemoteAuthenticationError::new(
                    "identity-dependent authorization requires enabled authentication",
                ))
            };
        };
        if mode != RemoteAuthorizationMode::Disabled && required.authorizer.is_none() {
            return Err(RemoteAuthenticationError::new(
                "audit/enforce authorization requires an authorization policy",
            ));
        }
        required
            .authorization_mode
            .store(mode as u8, Ordering::Release);
        Ok(())
    }

    /// Verify the connection and authorize an operation.
    ///
    /// Disabled authentication returns no identity. Disabled/audit authorization
    /// still verifies the connection and rejects missing or invalid evidence.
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

    /// Verify the actual transport connection against an expected peer, without
    /// interpreting an advertisement or applying topology-operation authorization.
    /// Required identity matching is strict even during Disabled/Audit rollout.
    pub fn verify_connection(
        &self,
        expected: &NodeId,
        session: Option<&RemoteSession>,
    ) -> Result<Option<VerifiedPeer>, RemoteAuthenticationError> {
        let Some(required) = &self.required else {
            return Ok(None);
        };
        let session = session.ok_or_else(|| {
            RemoteAuthenticationError::new("required mode needs transport session evidence")
        })?;
        let node_id = required.verifier.verify(session)?;
        if node_id.0.is_empty() || node_id != *expected {
            return Err(RemoteAuthenticationError::new(
                "transport peer identity does not match expected node",
            ));
        }
        Ok(Some(VerifiedPeer { node_id }))
    }

    pub(crate) fn check_permission(
        &self,
        peer: &VerifiedPeer,
        permission: RemotePermission<'_>,
    ) -> Result<(), RemoteAuthenticationError> {
        let Some(required) = &self.required else {
            return Ok(());
        };
        let mode = self.authorization_mode();
        if mode == RemoteAuthorizationMode::Disabled {
            return Ok(());
        }
        let allowed = required
            .authorizer
            .as_ref()
            .is_some_and(|policy| policy.allows(peer, &permission));
        let owns_watcher = match &permission {
            RemotePermission::Watch { watcher, .. } | RemotePermission::Unwatch { watcher, .. } => {
                watcher.node == *peer.node_id()
            }
            _ => true,
        };
        let reason = if !owns_watcher {
            "watcher does not belong to authenticated peer"
        } else if !allowed {
            "operation is not authorized"
        } else {
            return Ok(());
        };
        if mode == RemoteAuthorizationMode::Enforce {
            return Err(RemoteAuthenticationError::new(reason));
        }
        let permission_kind = match permission {
            RemotePermission::Receive(_) => "receive",
            RemotePermission::Spawn(_) => "spawn",
            RemotePermission::Watch { .. } => "watch",
            RemotePermission::Unwatch { .. } => "unwatch",
            RemotePermission::Cancel(_) => "cancel",
            RemotePermission::ConnectPeer { .. } => "connect_peer",
            RemotePermission::DisconnectPeer(_) => "disconnect_peer",
            RemotePermission::Reply(_) => "reply",
        };
        tracing::warn!(
            target: "dactor::authorization",
            peer = %peer.node_id(),
            permission = permission_kind,
            reason,
            mode = "audit",
            "remote authorization would deny operation"
        );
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
