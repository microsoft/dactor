# Opt-in remote authentication

Remote authentication is **disabled by default**. Existing constructors, RPC
envelopes, protobuf identifiers, application codecs, and disabled-mode effects
are unchanged. Four synchronous helper return types change as described below.
Enabling authentication intentionally rejects requests and
replies that lack verified transport identity or configured permissions.

## Configuration

Use your application's configuration loader to map an `enabled` setting to
`RemoteAuthentication::new`. dactor does not parse a configuration file itself:

```toml
[remote_authentication]
enabled = false
```

Construct the configuration at startup:

```rust,ignore
let authentication = dactor::RemoteAuthentication::new(
    settings.remote_authentication.enabled,
    transport_verifier,
    authorization_policy,
)?;
let mut runtime = RactorRuntime::new()
    .with_remote_authentication(authentication.clone())?;
let registry = runtime.remote_registry(application_registry);
runtime.start_system_actors().await;
```

Enabled mode requires a `RemotePeerVerifier` and `RemoteAuthorizer`. Missing
either is a configuration error, not a fallback. `AllowAuthenticatedPeers` is an
explicit policy for fully trusted authenticated clusters; it is never a default.
Pass no authorizer when disabled; an identity-dependent policy configured while
authentication is disabled is rejected instead of trusting claimed node IDs.
Configure before starting system actors or listeners. There is no hot toggle:
drain connections and reconnect when changing authentication requirements.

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
[`mtls_remote_authentication.rs`](../dactor/tests/mtls_remote_authentication.rs).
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
should not deserialize application arguments. Watch/unwatch additionally require
the watcher's node to match the authenticated caller.

Use `receive_envelope_body_authenticated` or
`receive_envelope_body_versioned_authenticated` with the runtime-configured
registry for application requests. Admission precedes application deserializers
and migration callbacks. Decode/import headers only after admission succeeds.
Policies inspect `Receive` for application target/message-type permissions.
Policies must allow both coarse and specific checks for system requests.
Cancellation ownership is a deployment policy responsibility: granting `Cancel`
to every authenticated node permits cancelling another node's request.

Session-aware synchronous management methods are available:

- `handle_spawn_request_with_session`
- `try_remote_watch` / `try_remote_unwatch`
- `cancel_request_with_session`
- `try_connect_peer` / `try_disconnect_peer`

Registry integrations can use `create_remote_actor` or
`create_remote_actor_with_deps` for admission before either factory style.
Synchronous management/registry methods check their operation-specific permission;
envelope routers additionally check coarse `Receive` permissions.

The legacy router and application helpers fail with existing error types in
required mode. Legacy synchronous spawn returns `SpawnResponse::Failure`; legacy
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

The wrapper authenticates/authorizes `Reply`, requires the identity to match the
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
Mixed-version peers can continue communicating in disabled mode with identical
wire bytes. Enabled deployments need authenticated transports and updated ingress
integration on the protected listener; installing the library alone does not
secure an existing transport.

Disabled deployments retain the missing-authentication exposure. This change
does not add spawn/watch resource quotas, target liveness, directory destination
policy, or per-context-key trust rules; those are separate changes. Keep existing
resource and decode protections enabled independently of authentication.
