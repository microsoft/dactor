# Remote authentication and staged authorization

Remote authentication is **disabled by default**. Existing constructors, RPC
envelopes, protobuf identifiers, application codecs, and authentication-disabled
effects are unchanged. Four synchronous helper return types change as described
below.

## Authentication versus authorization

**Authentication establishes who is connected.** The transport performs TLS/mTLS
verification; `RemotePeerVerifier` maps verified connection evidence to a node,
producing a `VerifiedPeer`. Server-only TLS does not authenticate the connecting
client. dactor does not add TLS or decrypt payloads a second time.

**Authorization decides what that verified node may do.** A `RemoteAuthorizer`
evaluates each `RemotePermission`. Authorization can be staged without changing
TLS requirements or reconnecting authenticated sessions:

| `RemoteAuthorizationMode` | Authentication when enabled | Operation authorization |
| --- | --- | --- |
| `Disabled` | Required | Do not evaluate policy or enforce watcher ownership. |
| `Audit` | Required | Evaluate policy and watcher ownership; record would-be denials, but admit operations. |
| `Enforce` | Required | Reject denied permissions or watcher-ownership violations before protected effects. |

Audit/Disabled authorization **never** permits missing/invalid identity, failed
certificates, an unexpected RPC reply peer, or a mismatched reply request ID.
Ordinary errors such as malformed messages, unknown actors, and closed mailboxes
also remain errors. Neither mode is full authorization protection.

## Configuration and live rollout

dactor does not parse configuration files. Map application settings to the enum;
reject unknown mode strings rather than silently selecting a permissive mode:

```toml
[remote_authentication]
enabled = true
authorization_mode = "audit"
```

Construct authentication and the intended policy before starting listeners:

```rust,ignore
let authentication = dactor::RemoteAuthentication::new_with_authorization_mode(
    settings.remote_authentication.enabled,
    settings.remote_authentication.authorization_mode,
    transport_verifier,
    authorization_policy,
)?;
let mut runtime = RactorRuntime::new()
    .with_remote_authentication(authentication.clone())?;
let registry = runtime.remote_registry(application_registry);
let transport = dactor::AuthenticatedTransport::new(
    underlying_transport,
    authentication.clone(),
);
runtime.start_system_actors().await;

// From trusted configuration reload/admin code, after observing the audit:
authentication.set_authorization_mode(dactor::RemoteAuthorizationMode::Enforce)?;
```

Enabled authentication always requires a verifier. Audit/Enforce additionally
require an authorizer. Disabled authorization may omit the authorizer, but then
cannot switch to Audit/Enforce: preconfigure the intended policy for a live
rollout. With authentication disabled, only Disabled authorization and no
authorizer are accepted; no claimed node identity is trusted.

`RemoteAuthentication::new(true, verifier, policy)` preserves its original
behavior: authentication required and authorization **Enforce**.
`new(false, verifier, None)` and `Default` preserve the authentication-disabled
path. Existing callers are not silently put into audit mode.
`AllowAuthenticatedPeers` remains an explicit full-trust policy, never a default;
it deliberately permits all authenticated operations, including future ones.

Recommended rollout:

1. Establish verified peer identity and session-aware ingress/reply integration
   on all nodes first. This change does not migrate unauthenticated/legacy
   transports into mTLS; changing those requirements still needs a separate
   transport rollout and connection draining/reconnection.
2. Deploy the intended policy in Disabled or Audit authorization mode, then put
   every node into Audit. Valid authenticated traffic continues despite policy
   denials. Exercise normal traffic, management operations, background work,
   failures, restarts and reconnects.
3. Collect events from tracing target `dactor::authorization`. Each would-be
   denial is a WARN event with `mode="audit"`, `peer`, `permission`, and a fixed
   `reason`. No request bodies, headers, spawn arguments, addresses or request
   IDs are included. Install a subscriber/collector: without one, audit events
   are discarded. Aggregate by peer/permission and investigate expected denials.
4. Once the deployment is saturated and legitimate workload has no unexpected
   denials, switch to Enforce. Roll back to Audit if policy mistakes appear.

`set_authorization_mode` updates shared state across clones already installed in
the runtime, application/factory registries and authenticated transport wrappers.
It requires no listener restart, TLS handshake or connection drain. Applications
own distributing the setting to every process; dactor does not watch files or
broadcast cluster configuration. Independently constructed configurations do not
share a mode. The configuration handle is a trusted local capability; do not
expose its setter to untrusted remote requests.

Changes apply at permission-check boundaries, not retroactively to operations
already admitted. A request may span coarse and specific checks during a switch.
Enforce intentionally rejects unauthorized traffic; audit coverage reduces
accidental service disruption, but cannot guarantee that an incorrect policy
will never deny a legitimate request.

## What is verified

The trusted transport integration constructs `RemoteSession` from the actual
connection carrying a request or reply. A configured `RemotePeerVerifier`
examines that evidence and maps it to a node identity. `VerifiedPeer` is created
only after that verifier succeeds. It is not a serializable wire claim.

For mTLS, the transport must require a completed handshake, validate client
certificates against its trust roots, and map the validated certificate to an
authorized node. Server-only TLS is insufficient to authenticate the client.
Neither dactor's version handshake nor an identity/authentication header is proof.

The executable integration example is
[`mtls_remote_authentication.rs`](https://github.com/microsoft/dactor/blob/dc5e5c3218c930a59262e644670e576483525c1a/dactor/tests/mtls_remote_authentication.rs).
It exchanges real rustls records, verifies both certificates, rejects missing or
untrusted client certificates, and passes the actual server connection into
application ingress. Its certificate-to-node mapping is a pinned test mapping;
deployments own certificate provisioning, renewal, revocation, and identity
mapping. rustls and certificate generation are test-only dependencies, not a
production TLS implementation in dactor.

Do not expose session construction to remote application input, reuse evidence
from a different connection, or implement a verifier that trusts claimed node
IDs. The verifier/policy are trusted application code. dactor cannot prove that a
consumer-supplied verifier is correct. No shared secret, custom handshake,
additional encryption, per-payload signature, or decryption pass is introduced.

## Ingress and authorization

Use `route_system_envelope_authenticated(envelope, &session)` for system
requests. All three adapters authenticate and check `Receive` before protobuf
decoding, then check the specific `Spawn`, `Watch`, `Unwatch`, `Cancel`,
`ConnectPeer`, or `DisconnectPeer` permission before mailbox admission or effects.
`Spawn` exposes actor type/name and arguments for policy inspection; policies
should not deserialize application arguments. In Enforce mode, watch/unwatch
additionally require the watcher's node to match the authenticated caller; Audit
records violations without rejecting them.

Use `receive_envelope_body_authenticated` or
`receive_envelope_body_versioned_authenticated` with the runtime-configured
registry for application requests. Admission precedes application deserializers
and migration callbacks. Decode/import headers only after admission succeeds.
Policies inspect `Receive` for application target/message-type permissions.
Policies must allow both coarse and specific checks for system requests.
The same mode applies to every permission and both factory styles.

### Per-permission checks

| Permission | Checked before | Policy responsibility / built-in constraints |
| --- | --- | --- |
| `Receive(envelope)` | Any application/protobuf body decoding | Admit the caller, destination, actor/message type and operation category. System requests also need the specific permission below. |
| `Spawn(request)` | Factory invocation or spawn-manager effects | Allowlisted caller roles, actor types and names; do not deserialize arguments to decide access. |
| `Watch { target, watcher }` | Watch-manager/mailbox effects | Authorize the target. Enforce also binds `watcher.node` to the verified caller; Audit only reports a mismatch. |
| `Unwatch { target, watcher }` | Removing a subscription | Same ownership/target considerations as Watch. |
| `Cancel(request_id)` | Cancellation-manager effects | Look up request ownership using trusted local state, or deny it. Granting Cancel to every peer permits cross-node cancellation. |
| `ConnectPeer { node, address }` | Directory-manager/mailbox effects | Authorize **caller, target node and address**. Neither supplied target nor address is automatically bound to the caller. |
| `DisconnectPeer(node)` | Directory-manager/mailbox effects | Authorize **caller and target**. A caller can name a different node; authentication alone is not permission to remove it. |
| `Reply(envelope)` | Application reply decoding | Authorize the replying peer/operation. Expected-peer and request-ID correlation checks are mandatory in every authorization mode. |

Connect/Disconnect are topology-management capabilities, not proof that the
named node is the caller. For self-service membership, explicitly require
`node == peer.node_id()` and validate approved addresses. For administrator
management, explicitly allow the administrator and the managed targets.
Allowing every authenticated peer to edit arbitrary topology enables
cross-node changes. Address/destination and actual dialing restrictions remain
the transport/deployment's responsibility.

### Writing a `RemoteAuthorizer`

Start with deny-by-default rules and trusted, receiver-owned configuration.
Check the peer in **every** operation: direct management/factory helpers do not
necessarily run a preceding `Receive` check. Keep `allows` bounded and
side-effect-free; it runs in Audit too and a request can invoke it more than once.

This illustrative policy permits a configured member set to use one local
application message and local watches, restricts spawning/topology changes to
one administrator, and denies cancellation until ownership tracking exists:

```rust,no_run
use std::collections::HashSet;
use dactor::{NodeId, RemoteAuthorizer, RemotePermission, VerifiedPeer};

struct ClusterPolicy {
    local_node: NodeId,
    administrator: NodeId,
    members: HashSet<NodeId>,
    managed_peer: NodeId,
    managed_address: String,
}

impl RemoteAuthorizer for ClusterPolicy {
    fn allows(&self, peer: &VerifiedPeer, permission: &RemotePermission<'_>) -> bool {
        let administrator = peer.node_id() == &self.administrator;
        if !administrator && !self.members.contains(peer.node_id()) {
            return false;
        }
        match permission {
            RemotePermission::Receive(envelope) => {
                envelope.target.node == self.local_node
                    && (dactor::system_actors::is_system_message_type(&envelope.message_type)
                        || (envelope.target_name == "counter"
                            && envelope.message_type == "myapp::GetCount"))
            }
            RemotePermission::Spawn(request) => {
                administrator
                    && request.type_name == "myapp::Worker"
                    && request.name.starts_with("worker-")
            }
            RemotePermission::Watch { target, watcher }
            | RemotePermission::Unwatch { target, watcher } => {
                target.node == self.local_node && watcher.node == *peer.node_id()
            }
            RemotePermission::Cancel(_) => false,
            RemotePermission::ConnectPeer { node, address } => {
                administrator
                    && *node == &self.managed_peer
                    && *address == Some(self.managed_address.as_str())
            }
            RemotePermission::DisconnectPeer(node) => {
                administrator && *node == &self.managed_peer
            }
            RemotePermission::Reply(_) => self.members.contains(peer.node_id()),
            _ => false,
        }
    }
}
```

Construct the policy from trusted configuration and pass `Some(Arc::new(policy))`
to `RemoteAuthentication::new_with_authorization_mode`. Adapt message names,
actor targets, managed addresses and roles to the application. For cancellation,
replace the explicit denial only after implementing a trusted request-owner
lookup; never infer ownership from a sender-controlled request-ID prefix.

**Keep `_ => false`.** `RemotePermission` is `#[non_exhaustive]`, so downstream
implementations need a wildcard arm. `_ => true` silently authorizes permissions
introduced in future library releases. Only explicitly full-trust policies such
as `AllowAuthenticatedPeers` should intentionally grant that authority.

Session-aware synchronous management methods are available:

- `handle_spawn_request_with_session`
- `try_remote_watch` / `try_remote_unwatch`
- `cancel_request_with_session`
- `try_connect_peer` / `try_disconnect_peer`

Registry integrations can use `create_remote_actor` or
`create_remote_actor_with_deps` for admission before either factory style.
Synchronous management/registry methods check their operation-specific permission;
envelope routers additionally check coarse `Receive` permissions.

The legacy router and application helpers fail with existing error types when
authentication is enabled, in every authorization mode. Legacy synchronous
spawn returns `SpawnResponse::Failure`; legacy
cancel returns `NotFound` with the authentication error as its reason.

**Intentional source/API change:** `remote_watch`, `remote_unwatch`, `connect_peer`,
and `disconnect_peer` now return `Result<(), RemoteAuthenticationError>` instead
of `()`, in all three adapters. Handle their results (`?` or explicit error
handling), including in disabled-mode call sites. Code expecting a unit return or
denying unused results needs updating. Required mode returns an error before
mutation; use the session-aware `try_*` counterparts to supply evidence. No
authentication-related panic or silent no-op is introduced.

Mutable manager references, raw `TypeRegistry` methods, native actor references,
and their registration messages are trusted local capabilities, not network
admission APIs. Do not route untrusted traffic directly through them or use a
separate default-disabled registry on an authenticated listener. Local control
and discovery code may use those capabilities deliberately. A library cannot
isolate itself from trusted code in the same process.

## RPC replies

Wrap the sender's `Transport` with `AuthenticatedTransport` using the same
configuration before constructing remote actor references. In required mode the
underlying transport must implement the additive
`Transport::send_request_authenticated` method and return evidence from the
connection delivering the reply. Its default rejects without calling legacy
`send_request`; existing transport implementations still compile.

The wrapper authenticates the connection and applies the selected authorization
mode to `Reply`, requires the identity to match the
requested node, and checks request-ID correlation before the successful reply
reaches `RemoteActorRef`'s reply codec. The identity mapping must use the same
node-ID namespace as routing. No reply fields or application success codec change.

The network integration must propagate receiver routing/admission errors through
its existing transport error/status channel so `send_request` returns
`TransportError`. Never encode denial as arbitrary bytes in a successful
application reply. `tell()` remains fire-and-forget: synchronous success is not
confirmation of remote admission. The underlying transport must authenticate its
connection; the wrapper does not add TLS to `send`.

## Compatibility and security disposition

The feature is runtime-configured, not a Cargo feature. Apart from the four
explicit helper return-type changes, it adds APIs and a default trait method
without adding fields to public envelope/config struct literals.
Mixed-version peers can continue communicating with authentication disabled and identical
wire bytes. Enabled deployments need authenticated transports and updated ingress
integration on the protected listener; installing the library alone does not
secure an existing transport.

Authentication-disabled deployments retain the missing-authentication exposure.
Authorization Disabled/Audit deliberately admits authenticated operations that
Enforce could deny, including watcher-ownership violations. This change
does not add spawn/watch resource quotas, target liveness, directory destination
policy, or per-context-key trust rules; those are separate changes. Keep existing
resource and decode protections enabled independently of authentication.
