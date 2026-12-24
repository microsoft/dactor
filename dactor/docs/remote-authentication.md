# Remote authentication and staged authorization

Remote authentication is **disabled by default**. Existing constructors, RPC
envelopes, protobuf identifiers, and application codecs are unchanged. Peer
advertisement/disconnect behavior is intentionally hardened even with authentication
disabled; see **Peer endpoint authority and connection state** for migration.
Four synchronous helper return types change as described below.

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

## Threat model: compromised network or node

The protections below assume:

- Every remote request, reply and management path uses correctly configured
  modern mTLS, with certificate validation in both directions, expected
  server/peer identity checks, and no plaintext or anonymous fallback. The
  verifier maps the actual connection's validated certificate to the right
  node. Nodes have distinct credentials; private keys, CA signing keys and
  certificate issuance remain trusted unless noted below.
- Authentication is enabled and authorization is **Enforce on every healthy
  receiver**, with deny-by-default, per-node/per-operation rules and appropriate
  actor, request-ownership and topology restrictions. `AllowAuthenticatedPeers`
  is not least-privilege containment. Audit only reports permission violations;
  it does not provide the authorization protections described here.
- Healthy receivers, their policy/configuration, trust roots and identity
  mapping remain trusted. The transport supplies connection-bound session
  evidence, uses the guarded entry points and propagates denials as real errors.
  Installing this library alone does not establish these deployment properties.

### 1. The network is compromised, but node credentials are not

An attacker who can observe, redirect or inject network traffic cannot read or
successfully alter mTLS-protected application payloads, impersonate a verified
node without its credentials, or manufacture a successful RPC reply from a
different peer. Correct expected-identity checks make DNS/routing redirection
insufficient to substitute an attacker's endpoint. Sender-supplied node labels
and headers cannot create a `VerifiedPeer`. Enforced authorization additionally
limits operations for any identity that is legitimately admitted; TLS identity
by itself is not a grant of management rights.

This does **not** prevent the attacker from dropping/delaying packets, resetting
connections, partitioning the cluster or denying network availability. Traffic
endpoints, sizes and timing may remain visible. mTLS also does not protect
plaintext in application memory, logs or storage, or traffic outside its
protected hops. TLS-terminating proxies are trusted endpoints; per-hop mTLS is
not end-to-end protection beyond those termination points.

TLS record protection is not application-level exactly-once execution: retries
or resubmitted requests can still duplicate effects. Do not enable replayable
TLS 1.3 early data (0-RTT) for non-idempotent RPCs without appropriate replay
defenses. Application idempotency/deduplication is separate from authentication,
authorization and reply request-ID correlation.

### 2. One node is fully compromised

Assume the attacker controls node A's process/host and can use A's private key
and sessions, but not other nodes' keys, the CA or healthy receivers' policy.
mTLS still identifies the attacker as **A**; it cannot tell that A is now
malicious. Distinct, narrowly scoped identities and enforced authorization on
healthy nodes contain the attack to A's granted remote permissions.

For example, if A may invoke one application message on B but cannot spawn
actors, cancel other owners' requests, or change topology, B rejects those
management operations before protected effects even though A has a valid
certificate. In Enforce, A also cannot claim another node's watcher identity.
Without another identity's credentials or a broken mapping, A cannot
authenticate as that other node. Unrelated mTLS connections between healthy
nodes remain protected; A can still disrupt them if it also controls their
network path.

Containment has important limits:

- Nothing here protects A from code already running inside A. It can read local
  plaintext/secrets, modify local state, use trusted local manager APIs or change
  its own enforcement mode. Healthy receivers must enforce their own policy;
  they cannot rely on checks performed by the sender.
- A can abuse every permission it retains, read/exfiltrate data returned by
  allowed APIs, and send validly authenticated but false replies for actors it
  hosts. Expected-peer/request-ID checks establish origin/correlation, not
  truthful results or Byzantine fault tolerance.
- Permission checks do not replace application-level tenant/object/business
  authorization. Allowed messages still need safe codecs, input validation,
  decode limits, quotas and rate limits. Remote authorization does not itself
  impose resource quotas; an allowed operation or a compromised node's
  disappearance can still harm availability.
- Authentication identifies the immediate transport peer, not an original end
  user or the initiator behind another actor hop. Do not trust forwarded
  identity/context claims without separate validation and delegation rules, or
  let a more privileged intermediary become a confused deputy.
- Shared node credentials, an overbroad certificate-to-node mapping, compromise
  of the CA/admin configuration, or granting A administrator/all-peer rights
  can expand the blast radius beyond one node.

For incident response, deny A's identity/permissions on healthy receivers,
isolate it, revoke/rotate its credentials and other exposed secrets, and
terminate its existing sessions before restoring it from a trusted state.
Changing certificate files or revoking a certificate alone may not invalidate
already-established TLS sessions. Applications/transport integrations own
revocation distribution, policy updates and connection termination; dactor does
not perform them automatically. Mode/policy changes do not undo previously
admitted work or data already disclosed. Switching to Audit is a
rollout/diagnostic option, not containment of an actively compromised peer.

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
the transport/deployment's responsibility. The directory additionally enforces
receiver endpoint authority in every authorization mode; Audit does not bypass it.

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
Each adapter's `with_remote_authentication` also configures its embedded spawn
registry, preserving registered factories and sharing live authorization-mode
changes. Use that registry's `create_remote_actor_with_deps` for session-aware
deps-based admission, not the trusted local `create_actor_with_deps` primitive.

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

## Peer endpoint authority and connection state

`ConnectPeer`, `connect_peer`, `try_connect_peer` and native `ConnectPeer` messages
are **advertisements, not connection confirmation**. An accepted new/changed
advertisement has `Connecting` status. It never authenticates the named node or
emits `NodeJoined`. Routers acknowledge actual directory admission rather than
merely queueing a native message.

The shared `NodeDirectory` defaults to `LocalPeerAuthority`:

- Configure authoritative endpoints using trusted local configuration/discovery
  and `configure_peer(node, address)?`. Never feed it untrusted wire claims.
  Configured endpoints are pinned: remote requests cannot replace them, even
  with `AllowAuthenticatedPeers` or a permissive directory policy.
- Unknown remote peers and changed unpinned endpoints are rejected unless an
  explicit `PeerDirectoryPolicy::allows_advertisement` permits them. An unchanged
  advertisement, or `None` for an already-known peer, is idempotent and preserves
  its address and connection status. `None` does not erase a configured endpoint.
- Remote administrative disconnects require explicit `allows_disconnect`
  permission, independently of `RemoteAuthorizer`. They invalidate directory
  state, not the underlying socket. Default policy denies them. Neither a
  supplied target node nor an address is automatically the authenticated caller.
- Every actual dial destination requires explicit `allows_destination` approval
  at the integration boundary below. Local configuration is not implicit
  permission to dial every IP DNS happens to return.

**Dialing is denied by default, including trusted pinned IP addresses.** Install
a deployment-specific destination policy before attempting outbound connections;
configuring a peer or enabling authentication does not enable dialing.
For hostname endpoints, the built-in checks enforce syntax and port, not the
resolved IP's deployment suitability. A policy that checks only the hostname or
port can still allow loopback, metadata or unwanted private destinations. The
static allowlist below approves exact sockets; broader policies must explicitly
evaluate every resolved IPv4/IPv6 address and the deployment's intended ranges.
There is no automatic blanket private-range deny, since legitimate clusters
often use private networks.

Calling `configure_peer` for an unchanged address deliberately **promotes an
advertised entry to a local pin**, including an unchanged `None` address. It
preserves the current status and connection binding, but subsequent remote
endpoint replacements are denied even if the policy permits them. Unchanged/
`None` advertisements remain idempotent. Only trusted configuration can replace
that pin; use `advertise`, not `configure_peer`, to repeat untrusted membership
information without claiming local authority.

Endpoint syntax is bounded ASCII `host:port` or `[IPv6]:port`, with a nonzero
`u16` port. DNS labels must be nonempty alphanumeric/hyphen labels without
leading/trailing hyphens; schemes, userinfo, paths, queries, whitespace and
control characters are rejected. Numeric-looking DNS names are not treated as
trusted IP literals: validate the resulting socket. This is not a general URI
parser. Limits are 1024 UTF-8 bytes per node ID (no control characters), 2048
bytes per endpoint, and 4096 known peers. Invalid/denied requests leave state
unchanged. After directory mutex poisoning, guarded operations return errors,
infallible queries log an error and return `None`/empty/zero/false, and legacy
`set_status`/`remove_peer` log an error and perform no mutation. This applies
across clones: no directory method recovers or exposes the possibly inconsistent
state, clears poisoning, or panics solely because the lock is poisoned.
An empty infallible query is therefore not proof of an empty healthy cluster;
use fallible guarded operations for admission and monitor the error logs.
Rebuild directory/runtime state from trusted configuration rather than resuming
the poisoned state.

For example, this receiver-owned static IP allowlist permits only verified
self-advertisement at an approved endpoint, and only the corresponding resolved
destination. It deliberately does not enable remote disconnect:

```rust,no_run
use std::{collections::HashMap, net::SocketAddr, sync::Arc};
use dactor::{NodeDirectory, NodeId, PeerDirectoryPolicy, PeerEndpoint, VerifiedPeer};

struct ApprovedEndpoints(HashMap<NodeId, SocketAddr>);
impl PeerDirectoryPolicy for ApprovedEndpoints {
    fn allows_advertisement(
        &self, caller: Option<&VerifiedPeer>, node: &NodeId,
        endpoint: Option<&PeerEndpoint>,
    ) -> bool {
        caller.is_some_and(|peer| peer.node_id() == node)
            && self.0.get(node).is_some_and(|approved| {
                endpoint.is_some_and(|ep| ep.address() == approved.to_string())
            })
    }

    fn allows_destination(
        &self, node: &NodeId, _: &PeerEndpoint, destination: SocketAddr,
    ) -> bool {
        self.0.get(node) == Some(&destination)
    }
}

let node = NodeId("worker-1".into());
let socket: SocketAddr = "10.1.2.3:4697".parse()?;
let mut directory = NodeDirectory::new();
directory.set_policy(Arc::new(ApprovedEndpoints(
    HashMap::from([(node.clone(), socket)]),
)))?;
directory.configure_peer(node, Some(socket.to_string()))?;
# Ok::<(), Box<dyn std::error::Error>>(())
```

In an adapter, install the policy with `with_peer_directory_policy(Arc::new(..))?`
or `node_directory_mut().set_policy(..)?`. All directory clones/native system
actors share state and policy changes, including changes after startup.
Do not replace the entire value through `node_directory_mut()` or independently
reconfigure a native actor after startup: those trusted raw capabilities can
deliberately split the shared scope. Mutate the existing shared directory instead.
Callbacks run outside the directory mutex and must be bounded. Treat policy
configuration as immutable; install a replacement with `set_policy` when it
changes so in-progress connection setup is invalidated. Every `set_policy` call
invalidates earlier policy snapshots, even when reinstalling the same `Arc`.
Admission rechecks only the target peer's revision and the policy revision after
the callback: unrelated peer connections/updates do not force a retry. Same-peer
changes (including pin promotion/connection replacement) and policy changes
still reject a stale admission. Capacity limits are rechecked under the lock.

### Integrating a real transport

The adapters do not supply a production outbound dialer. The transport consumer
must integrate this sequence; the in-memory transport and tonic test-harness
control clients are not proof of end-to-end outbound request protection:

1. Establish trust in local configuration/discovery and configure the expected
   peer/endpoint. Capture `directory.connection_target(&node)?` **before** starting
   connection setup, not after the handshake. The opaque target binds the
   directory, peer, endpoint generation and installed policy.
2. Resolve `target.endpoint()` using bounded deployment-controlled resolution.
   For **each** candidate/retry/redirect, call
   `directory.validate_destination(&target, resolved_socket)?` and connect
   directly to that exact returned `SocketAddr`. Do not resolve the hostname
   again or let a proxy/redirect pick a different destination. Port and literal
   IP mismatches are rejected before the deployment policy. Explicitly decide
   which private cluster ranges, loopback, link-local/metadata addresses, IPv4,
   IPv6 and ports are allowed; rejecting all private networks is often wrong
   for clusters. Bound connection attempts, DNS, handshakes and timeouts externally.
3. Perform the real transport/TLS handshake and dactor version compatibility
   checks. Construct one `RemoteSession` per physical connection; clones must
   share it. Even with authentication off, use an opaque session such as
   `RemoteSession::new(Arc::new(()))` to distinguish connection lifetimes. This
   is bookkeeping, not a credential or proof of identity.
4. Call `runtime.confirm_peer_connected(&target, &session)?` only after success.
   Required authentication verifies this connection's identity equals the
   expected node in **all** authorization rollout modes. With authentication
   off, the status can become `Connected`, but `is_authenticated` remains false.
   Endpoint/policy changes or closed sessions reject confirmation; close the
   socket and restart setup with a fresh target. Unrelated peer updates do not
   invalidate this target. Confirmation does not itself dial or perform version
   negotiation.
5. On close/failure call `runtime.confirm_peer_disconnected(&node, &session)?`.
   This closes that opaque session and reclaims its watch subscriptions even
   when it never became the current binding. Late teardown cannot clear a newer
   connection. Never reuse a closed session; capture a fresh target for reconnect.

The directory tracks **one current session per node**, not every open socket or
a connection pool. A second successful confirmation replaces that binding; it
does **not** close the first socket or mark its session closed. Serialize
replacement and drain/close older sockets in the transport. Their eventual
teardown returns no current-binding transition (`false` from core
`confirm_disconnected`) and cannot disconnect the replacement. Do not treat
`Connected` as an inventory of all open connections.

Only confirmed status transitions emit adapter `NodeJoined`/`NodeLeft` events.
An explicitly permitted remote administrative disconnect can also emit
`NodeLeft`, including native `DisconnectPeer` messages on runtime-owned actors.
Runtime hooks, synchronous/routed disconnects and configured native actors share
one membership dispatcher: directory transitions and their events are published
in commit order, not concurrently. Subscriber callbacks run without holding the
directory or dispatcher mutex. Same-thread callback reentry may commit another
transition, but its event is deferred until every subscriber has received the
current event. Slow callbacks apply backpressure to other membership callers;
do not synchronously wait in a callback for another thread's membership update.
Trusted raw directory operations do not synthesize adapter events, and manually
emitted events do not participate in this ordering guarantee.
Pins, policy changes and local overrides do not close sockets or retroactively
revoke application traffic; the consumer owns draining/revalidation.
Validation cannot atomically lock configuration across an external socket dial:
confirmation rechecks the target, but use transport-level egress enforcement
where an already-authorized in-flight attempt must also be prevented.

### Peer-directory migration and source compatibility

Wire schemas/identifiers are unchanged, but old deployments that relied on
arbitrary remote membership updates must now configure receiver authority.
Replace trusted `connect_peer`-as-connected call sites with the transport
sequence above; do not make a blanket permissive policy just to restore
advertisement-based `Connected` status. Replace transport-close calls to
`disconnect_peer` with `confirm_peer_disconnected`.

`get_peer()` now returns `Option<PeerInfo>` and `peers_with_status()` returns
`Vec<PeerInfo>`, both **owned snapshots**; remove downstream `.cloned()` and
borrowed-type annotations. `NodeDirectory::clone()` shares state, not an
independent map. Native actors use the runtime's same directory.
Ractor adds `NodeDirectoryMsg::{Configure, ConfigureEvents, TryConnectPeer}`,
which requires updating downstream exhaustive matches. Its native directory
actor state is now `(NodeDirectory, Option<RactorClusterEvents>)`; custom state
integrations must adapt. Kameo adds `ConfigureNodeDirectory`,
`ConfigureNodeDirectoryEvents` and `TryConnectPeer`; Coerce adds
`NodeDirectoryActor::{with_directory, with_events}` and `TryConnectPeer`.
Runtime startup installs the shared event sink before exposing native references;
standalone native actors need the same sink configuration to publish events.
Legacy unit-returning native advertisements/disconnects log
denials; use fallible `TryConnectPeer` or guarded directory methods when the
caller needs admission results.

Kubernetes pod discovery and both Azure discovery paths format parsed IP
addresses with their selected ports, including brackets around IPv6 literals
(for example `[fd00::1]:9000`). Their results can be passed directly to
`configure_peer`; invalid IP data is reported as a discovery error.

Native configuration messages, `add_peer`, `set_status`, `remove_peer` and
`configure_peer` remain **trusted local capabilities**, not remote ingress.
`add_peer` now validates/bounds configuration and logs rejected additions;
prefer fallible `configure_peer`. No network-compromise claim can rely on raw
local overrides or on a consumer transport that skips the documented boundary.

## Spawn resource admission

Spawn resource controls are independent of authentication and authorization:
they apply even when authentication or authorization is Disabled, and are not
made advisory by Audit. `SpawnLimits` defaults are:

| Resource | Default |
| --- | --- |
| Type name / actor name / request ID | 1024 / 1024 / 256 UTF-8 bytes |
| Serialized constructor arguments | 1 MiB |
| Encoded spawn request body (`max_encoded_request_bytes`) | 4 MiB |
| Verified peer ID retained for accounting | 1024 bytes |
| Global / per-peer queued-plus-executing constructors | 64 / 16 |
| Global / per-peer starts per one-second fixed window | 1024 / 256 |
| Tracked verified peers / diagnostic history IDs | 1024 / 1024 |

Without authentication, all callers share one anonymous bucket with the
per-peer limits. Claimed node IDs, request IDs and headers cannot split it.
This trades caller isolation for bounded total work: one unauthenticated client
can exhaust the shared 16 in-flight slots or 256 starts in the rate window and deny
spawns to every other anonymous caller. Enable authentication for per-verified-peer
isolation; global budgets and underlying resources are still shared, so this is
not an availability guarantee.
With authentication, only `VerifiedPeer` selects a peer bucket. Inactive peer
counters are evictable only after their rate window expires; entries with
outstanding work cannot be evicted. If the bounded peer table is full, a new
identity is rejected rather than forgetting another peer's unexpired charges.

Configure each adapter's `with_spawn_limits(limits)?` before starting system
actors/listeners. Limits are finite: zero is invalid except `max_history = 0`,
which disables history. Tune limits against legitimate workloads before
deployment. The defaults intentionally reject oversized requests or bursts
that an older unbounded receiver accepted. The existing 4 MiB protobuf payload
ceiling still applies separately, before per-runtime field checks.

Built-in routers check `envelope.body.len()` against
`max_encoded_request_bytes` **before either authorization or routing decodes the
spawn request**, in both authentication modes. The default retains the existing
4 MiB ceiling; lower it explicitly to limit transient protobuf decode allocations,
allowing space for metadata and protobuf overhead as well as arguments.
`max_args_bytes` is a decoded-field limit, not a pre-decode allocation limit.
Authenticated routing still decodes once for operation authorization and again
for dispatch; both decodes are bounded by the encoded-body ceiling. Transport
buffers and concurrent decoding are not counted as constructor reservations.

Runtime routers reserve shared capacity after authentication/authorization and
protobuf decoding but **before queuing native spawn work**. Native pool workers,
synchronous runtime helpers, and registries produced by `remote_registry` share
the same scope; adding workers does not multiply quotas. Both remote factory
styles reserve before invoking argument codecs or constructors.
**Registry configuration order:** `runtime.remote_registry(registry)` replaces
any spawn scope already installed on that registry; it does not merge or narrow
its budgets. Set `with_spawn_limits` (or install a shared scope) first, then call
`remote_registry`. A later `with_spawn_limits` creates a new scope and does not
update registries already returned. Rebind them with `remote_registry` afterward,
before use, or they retain independent accounting under the old limits. The
builder does not track previously exported registries or report this as an error.
Standalone registries can share an explicit scope:

```rust
use dactor::{SpawnAdmission, SpawnLimits, TypeRegistry};

let mut limits = SpawnLimits::default();
limits.max_in_flight = 8;
limits.max_per_peer_in_flight = 2;
let admission = SpawnAdmission::new(limits)?;
let first = TypeRegistry::new().with_spawn_admission(admission.clone());
let second = TypeRegistry::new().with_spawn_admission(admission.clone());
assert_eq!(admission.stats().in_flight, 0);
# let _ = (first, second);
# Ok::<(), dactor::SerializationError>(())
```

Independent admission scopes have independent limits; they are not a
cluster-wide or process-global quota service. If multiple runtimes/listeners
must share a node budget, install the same scope through
`spawn_manager_mut().set_spawn_admission(admission.clone())` before startup.

A non-cloneable permit travels with queued work and releases concurrency on
construction completion, errors, dropped messages and unwinding. Cancelling a
caller does not refund work still queued or executing: its permit remains
charged until the native message is removed or processed. Waiting-to-enqueue
work releases its permit when its future is dropped. Failed constructors still
consume their start-rate charge until the window expires. Fixed windows permit
bursts at a window boundary; they are not a smooth pacing algorithm.

Cancellation is adapter-specific. Ractor skips a queued constructor if its
reply channel is already closed when the handler checks it, including the legacy
`SpawnManagerMsg::HandleRequest` path (an intentional local behavior change).
Closure after that check can still race with construction. Kameo and Coerce do
not perform this explicit closed-reply check: a queued constructor may still run
after its caller disappears, retaining its permit until processing or message
drop. Do not rely on cancelling an RPC to cancel construction portably.

Kameo's configured bounded spawn mailbox now uses its native bounded channel.
Block waits with the permit held; RejectWithError and DropNewest return explicit
RPC routing errors when full, never a success-shaped response or silent spawn
drop. Ractor/Coerce native mailbox capacity remains framework-owned; portable
guarded remote queue bounds come from the shared admission scope. Raw native
actor references/registration messages remain trusted local capabilities:
do not expose their unreserved message queues as network ingress.

`spawned_actors()` retains its slice signature but now returns bounded,
best-effort diagnostic history, **not all past IDs or active actor ownership**.
History slots are shared across native workers and the synchronous manager.
At capacity, a manager replaces its own oldest entry; a manager with no slot
skips recording while other managers hold every slot. Dropping/reconfiguring
a manager releases its slots. No live-actor quota is inferred from this history:
routers still discard the constructed box as before, and actual remote actor
activation is outside this change.

These are admission/count/input limits, not a sandbox for arbitrary application
callbacks, heap allocation, CPU time, or network buffers before decoding.
Synchronous constructors cannot be forcibly cancelled. Native/local primitives
such as `TypeRegistry::create_actor_with_deps` bypass remote admission deliberately.
Use the guarded `create_remote_actor*` methods for remote input.

Wire schemas, message-type constants and success codecs are unchanged. Quota
denials use existing routing/serialization/spawn failure channels. The additive
native ractor `SpawnManagerMsg::HandleAdmittedRequest` variant may require
updating downstream exhaustive matches on that in-process enum; it is not a new
wire message. Existing native request constructors and runtime method signatures
are retained.

## Remote watch admission and lifecycle

Watch admission is independent of authorization mode: Disabled and Audit do not
make resource or live-target checks advisory. Each adapter's `with_watch_limits`
must run before starting system actors or spawning any local actor. Defaults are
1024 UTF-8 bytes for target/watcher/verified-peer node IDs, 1024 global
subscriptions plus pending termination notifications, 64 subscriptions per
target, and 256 subscriptions plus pending notifications per verified peer or
the shared anonymous bucket.
Zero limits are invalid. For standalone trusted integrations:

```rust
use dactor::{WatchLimits, WatchManager};
let mut limits = WatchLimits::default();
limits.max_subscriptions = 128;
limits.max_per_target = 16;
let watches = WatchManager::with_limits(limits)?;
let shared = watches.clone();
assert_eq!(shared.subscription_count(), 0);
# Ok::<(), dactor::SerializationError>(())
```

Built-in remote routers and `try_remote_watch` require an actual local target
registered after successful native actor startup. A plausible node ID, fabricated
actor number, constructed-but-unactivated remote spawn result, or historical ID
is not live inventory. Local actors returned before asynchronous startup finishes
can temporarily reject watches; wait for application readiness before subscribing.
No nonexistent-target tombstones are retained.

For example, use a handler reply as a startup barrier, not a sleep or the spawn
return alone. Here `Ready` is an application query handled only after `on_start`
has completed (if background initialization continues, it must also await that):

```rust,ignore
use dactor::ActorRef;
let mut runtime = dactor_kameo::KameoRuntime::new();
let worker = runtime.spawn::<Worker>("worker", ()).await?;
worker.ask(Ready, None)?.await?; // Handler runs after native startup registration.
runtime.remote_watch(worker.id(), remote_watcher)?;
```

For an authenticated listener, use `try_remote_watch(..., Some(&session))` with
verified transport evidence instead. A readiness reply does not prevent a later
termination race; handle watch rejection normally.

Live registration, subscription admission, limits and target termination share
one lock. A racing watch either fails or is admitted before termination and
removed with a notification. Duplicate target/watcher subscriptions from the same
owner and connection are idempotent without consuming another slot. A duplicate
from a different connection is rejected rather than silently transferring cleanup
ownership. Per-peer accounting uses only verified identities; changing claimed
watcher IDs cannot split the shared anonymous budget. Authentication enables
peer isolation, but global budgets remain shared and an anonymous caller can
exhaust the anonymous bucket for all other anonymous callers.
Queued termination notifications retain the original owner's charge until
drained, explicitly delivered through `notify_terminated`, or removed by session/
watcher cleanup. A peer cannot repeatedly terminate targets to free its own
budget while filling global pending storage. Four peers can still collectively
exhaust the default 1024 global slots using their 256 each; per-peer limits are
caps, not guaranteed capacity reservations for other peers.

Admission uses cached total and per-owner counts, without scanning subscriptions
under the shared lock. Owner counters exist only while that owner retains active
subscriptions or pending notifications. Cleanup rebuilds counts from retained
state under the same lock; it is linear in retained state, so very large limits
can still increase cleanup latency.

Routers acknowledge only after shared admission/removal succeeds, using existing
routing errors for rejection. They mutate the shared receiver state directly;
there is no remote watch mailbox queue that can report success before admission
or silently lose cleanup under overflow. Native managers and synchronous helpers
share the same state and limits. Trusted raw native fire-and-forget watch messages
retain their signatures, enforce live-target/anonymous bounds and log rejection;
use ractor's new `TryWatch` or Kameo/Coerce `TryRemoteWatch` messages for an explicit
local result. Raw native handles and `WatchManager::watch`/`unwatch` are trusted
local capabilities, not authenticated remote ingress. The legacy void core
`watch` remains a bounded local compatibility primitive without live validation.
It now emits a fixed warning with the rejection reason rather than silently
discarding additions (observing this requires a tracing subscriber). Existing
void signatures remain unchanged. Prefer fallible `try_watch_local` to handle
local rejection directly; remote input must use live-validated `try_watch`.

Native actor state owns a non-cloneable live-target guard, not actor references.
Shutdown invalidates admission and removes subscriptions before user `on_stop`
and stop-waiter completion. State destruction/unwinding also drops the guard.
Termination also removes subscriptions where that local actor was the watcher.
The runtime's existing local `ChildTerminated` delivery is unchanged; remote
notifications are queued separately. **Transport integrations must drain
`take_watch_notifications()` and deliver them**, handling send failure/retry
outside the manager. Pending notifications occupy global and owner capacity until drained,
so a stalled consumer causes explicit new-watch rejection, not silent loss or
unbounded notification storage. Once drained, reliable delivery is the transport's
responsibility. The old `notify_terminated` remains an explicit trusted hook for
integrations that deliver its returned notifications; it also drains undelivered
native notifications for that target once, avoiding duplicate delivery.

At connection teardown, trusted transport code must call
`remove_watch_session(&session)`. Use the same `RemoteSession` (or its clones) for
all messages on a connection; creating one per message defeats connection cleanup
and causes duplicate-watch rejection. Removal clears that connection's active and
pending subscriptions and marks all session clones closed for further watch
admission, including a racing request. A new real connection needs a new session.
This is out-of-band connection identity, **not authentication** when verification
is disabled. Legacy calls without a session cannot get connection cleanup and
depend on unwatch/target termination. Session cleanup does not close the transport
or change authentication/authorization settings for unrelated operations.

Unwatch requires no live target or spare capacity and is idempotent; verified
subscriptions cannot be removed by a different verified/anonymous caller.
Without authentication, unwatch does not prove individual watcher ownership.
Configured authorization still applies before remote mutation.

If the watch-state mutex is poisoned, the next access emits an error and rebuilds
cached accounting from retained records, but **permanently disables new watch
admission and live-target registration across every clone**. Cleanup and draining
remain available. Replace/restart the affected runtime; clearing the poison marker
internally does not restore admission. This avoids trusting a partial update;
notifications already lost by a panic cannot be reconstructed or promised
delivered. No application constructors or handlers run under this lock.

Compatibility: wire schemas, watch/unwatch encoding, acknowledgement codecs and
existing runtime signatures are unchanged. Rejecting nonexistent targets, finite
caps, connection-bound duplicate ownership and native/synchronous shared state
are intentional behavior corrections, including with authentication disabled.
The additive ractor `WatchManagerMsg::Configure` and `WatchManagerMsg::TryWatch`
variants require exhaustive downstream matches to be updated; this remains a
Rust source break, not a wire change. `WatchManager` clones now share state, not copies.
The trusted live inventory scales with actual local actors, not remote claims;
these limits do not bound arbitrary application heap/CPU, transport buffers,
unbounded trusted local queues, or reliable delivery after notifications drain.

## RPC replies

Wrap the sender's `Transport` with `AuthenticatedTransport` using the same
configuration before constructing remote actor references. In required mode the
underlying transport must implement the additive
`Transport::send_request_authenticated` method and return evidence from the
connection delivering the reply. Its default rejects without calling legacy
`send_request`; existing transport implementations still compile.

When authentication is enabled, both wrapper request methods require
`request_id: Some(_)` before forwarding, including in Disabled/Audit
authorization modes. A reply with no ID cannot satisfy correlation. The
authentication-disabled behavior is unchanged.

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
