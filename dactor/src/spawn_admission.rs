//! Shared, finite admission budgets for remote actor construction.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::{NodeId, SerializationError, SpawnRequest, VerifiedPeer};

/// Finite spawn limits, independent of whether authentication is enabled.
///
/// Rate limits count admitted starts, including failed constructors, in fixed
/// windows. Zero is invalid except for `max_history`, where it disables history.
/// These limits bound construction and queued work, not live actor lifetimes.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct SpawnLimits {
    /// Maximum actor type-name length in UTF-8 bytes. Default: 1024.
    pub max_type_name_bytes: usize,
    /// Maximum actor name length in UTF-8 bytes. Default: 1024.
    pub max_name_bytes: usize,
    /// Maximum request-ID length in UTF-8 bytes. Default: 256.
    pub max_request_id_bytes: usize,
    /// Maximum serialized argument length. Default: 1 MiB.
    pub max_args_bytes: usize,
    /// Maximum encoded spawn body, checked by built-in routers before decoding.
    /// Default: the existing 4 MiB protobuf system-message ceiling.
    pub max_encoded_request_bytes: usize,
    /// Maximum verified peer-ID length in bytes for quota accounting. Default: 1024.
    pub max_peer_id_bytes: usize,
    /// Maximum admitted queued plus executing constructors. Default: 64.
    pub max_in_flight: usize,
    /// Maximum queued plus executing constructors per peer/anonymous bucket. Default: 16.
    pub max_per_peer_in_flight: usize,
    /// Maximum admitted starts per global window. Default: 1024.
    pub max_starts_per_window: usize,
    /// Maximum admitted starts per peer/anonymous window. Default: 256.
    pub max_per_peer_starts_per_window: usize,
    /// Fixed window duration. Default: one second.
    pub window: Duration,
    /// Maximum retained verified-peer accounting entries. Default: 1024.
    pub max_tracked_peers: usize,
    /// Shared maximum retained diagnostic spawn IDs. Default: 1024.
    pub max_history: usize,
}

impl Default for SpawnLimits {
    fn default() -> Self {
        Self {
            max_type_name_bytes: 1024,
            max_name_bytes: 1024,
            max_request_id_bytes: 256,
            max_args_bytes: 1024 * 1024,
            max_encoded_request_bytes: crate::proto::MAX_SYSTEM_MSG_SIZE,
            max_peer_id_bytes: 1024,
            max_in_flight: 64,
            max_per_peer_in_flight: 16,
            max_starts_per_window: 1024,
            max_per_peer_starts_per_window: 256,
            window: Duration::from_secs(1),
            max_tracked_peers: 1024,
            max_history: 1024,
        }
    }
}

impl SpawnLimits {
    fn validate(&self) -> Result<(), SerializationError> {
        if [
            self.max_type_name_bytes,
            self.max_name_bytes,
            self.max_request_id_bytes,
            self.max_args_bytes,
            self.max_encoded_request_bytes,
            self.max_peer_id_bytes,
            self.max_in_flight,
            self.max_per_peer_in_flight,
            self.max_starts_per_window,
            self.max_per_peer_starts_per_window,
            self.max_tracked_peers,
        ]
        .contains(&0)
            || self.window.is_zero()
        {
            return Err(SerializationError::new("spawn limits must be nonzero"));
        }
        Ok(())
    }

    fn check_request(&self, request: &SpawnRequest) -> Result<(), SerializationError> {
        if request.type_name.is_empty() || request.request_id.is_empty() {
            return Err(SerializationError::new(
                "spawn type name and request ID must not be empty",
            ));
        }
        if request.type_name.len() > self.max_type_name_bytes
            || request.name.len() > self.max_name_bytes
            || request.request_id.len() > self.max_request_id_bytes
            || request.args_bytes.len() > self.max_args_bytes
        {
            return Err(SerializationError::new(
                "spawn request exceeds field limits",
            ));
        }
        Ok(())
    }
}

#[derive(Debug)]
struct Bucket {
    window_start: Instant,
    starts: usize,
    in_flight: usize,
}

impl Bucket {
    fn new(now: Instant) -> Self {
        Self {
            window_start: now,
            starts: 0,
            in_flight: 0,
        }
    }

    fn refresh(&mut self, now: Instant, window: Duration) {
        if now.duration_since(self.window_start) >= window {
            self.window_start = now;
            self.starts = 0;
        }
    }
}

#[derive(Debug)]
struct State {
    global: Bucket,
    anonymous: Bucket,
    peers: HashMap<NodeId, Bucket>,
    history: usize,
}

#[derive(Debug)]
struct Shared {
    limits: SpawnLimits,
    state: Mutex<State>,
}

/// Cloneable admission scope shared by a runtime, its registries and pool workers.
#[derive(Debug, Clone)]
pub struct SpawnAdmission(Arc<Shared>);

/// Aggregate accounting without exposing peer-controlled labels.
#[derive(Debug, Clone, Copy)]
pub struct SpawnAdmissionStats {
    /// Reservations held by queued or executing work.
    pub in_flight: usize,
    /// Retained verified-peer accounting entries; excludes the anonymous bucket.
    pub tracked_peers: usize,
    /// Retained diagnostic history entries across managers.
    pub history: usize,
}

impl Default for SpawnAdmission {
    fn default() -> Self {
        Self::new(SpawnLimits::default()).expect("default spawn limits are valid")
    }
}

impl SpawnAdmission {
    /// Create an independent scope. Clone this scope rather than create one per worker.
    pub fn new(limits: SpawnLimits) -> Result<Self, SerializationError> {
        limits.validate()?;
        let now = Instant::now();
        Ok(Self(Arc::new(Shared {
            limits,
            state: Mutex::new(State {
                global: Bucket::new(now),
                anonymous: Bucket::new(now),
                peers: HashMap::new(),
                history: 0,
            }),
        })))
    }

    /// Immutable limits for this scope.
    pub fn limits(&self) -> &SpawnLimits {
        &self.0.limits
    }

    /// Inspect bounded aggregate accounting.
    pub fn stats(&self) -> SpawnAdmissionStats {
        let state = self.0.state.lock().unwrap_or_else(|e| e.into_inner());
        SpawnAdmissionStats {
            in_flight: state.global.in_flight,
            tracked_peers: state.peers.len(),
            history: state.history,
        }
    }

    /// Check a spawn envelope's body length before authorization or protobuf decoding.
    ///
    /// Other system message types are unaffected. This does not account for
    /// transport buffers or replace the decoded request's field limits.
    pub fn check_envelope(
        &self,
        envelope: &crate::remote::WireEnvelope,
    ) -> Result<(), SerializationError> {
        if envelope.message_type == crate::system_actors::SYSTEM_MSG_TYPE_SPAWN
            && envelope.body.len() > self.limits().max_encoded_request_bytes
        {
            return Err(SerializationError::new(
                "spawn envelope exceeds encoded request limit",
            ));
        }
        Ok(())
    }

    /// Reserve before mailbox admission or factory invocation.
    ///
    /// Only verified identities receive individual buckets. Without a verified
    /// peer, all callers share one anonymous bucket, regardless of wire labels.
    pub fn reserve(
        &self,
        request: &SpawnRequest,
        peer: Option<&VerifiedPeer>,
    ) -> Result<SpawnPermit, SerializationError> {
        self.reserve_at(request, peer.map(VerifiedPeer::node_id), Instant::now())
    }

    fn reserve_at(
        &self,
        request: &SpawnRequest,
        peer: Option<&NodeId>,
        now: Instant,
    ) -> Result<SpawnPermit, SerializationError> {
        let limits = self.limits();
        limits.check_request(request)?;
        if peer.is_some_and(|id| id.0.len() > limits.max_peer_id_bytes) {
            return Err(SerializationError::new(
                "spawn peer ID exceeds accounting limit",
            ));
        }
        let mut state = self.0.state.lock().unwrap_or_else(|e| e.into_inner());
        state.global.refresh(now, limits.window);
        if state.global.in_flight >= limits.max_in_flight
            || state.global.starts >= limits.max_starts_per_window
        {
            return Err(SerializationError::new("global spawn capacity exhausted"));
        }
        let bucket = if let Some(peer) = peer {
            if !state.peers.contains_key(peer) {
                if state.peers.len() >= limits.max_tracked_peers {
                    state.peers.retain(|_, bucket| {
                        bucket.in_flight != 0
                            || now.duration_since(bucket.window_start) < limits.window
                    });
                }
                if state.peers.len() >= limits.max_tracked_peers {
                    return Err(SerializationError::new(
                        "spawn peer accounting capacity exhausted",
                    ));
                }
            }
            state
                .peers
                .entry(peer.clone())
                .or_insert_with(|| Bucket::new(now))
        } else {
            &mut state.anonymous
        };
        bucket.refresh(now, limits.window);
        if bucket.in_flight >= limits.max_per_peer_in_flight
            || bucket.starts >= limits.max_per_peer_starts_per_window
        {
            return Err(SerializationError::new(
                "peer or anonymous spawn capacity exhausted",
            ));
        }
        bucket.in_flight += 1;
        bucket.starts += 1;
        state.global.in_flight += 1;
        state.global.starts += 1;
        Ok(SpawnPermit {
            admission: self.clone(),
            peer: peer.cloned(),
        })
    }

    pub(crate) fn check_permit(
        &self,
        request: &SpawnRequest,
        permit: &SpawnPermit,
    ) -> Result<(), SerializationError> {
        if !Arc::ptr_eq(&self.0, &permit.admission.0) {
            return Err(SerializationError::new(
                "spawn permit belongs to another admission scope",
            ));
        }
        self.limits().check_request(request)
    }

    pub(crate) fn reserve_history(&self) -> Option<SpawnHistoryPermit> {
        let mut state = self.0.state.lock().unwrap_or_else(|e| e.into_inner());
        if state.history >= self.limits().max_history {
            return None;
        }
        state.history += 1;
        Some(SpawnHistoryPermit(self.clone()))
    }
}

/// Non-cloneable reservation, owned by queued work until construction finishes.
///
/// Dropping it releases concurrency capacity, including on errors/unwinding or
/// dropped messages. Start-rate charges expire with their window, not on failure.
#[derive(Debug)]
pub struct SpawnPermit {
    admission: SpawnAdmission,
    peer: Option<NodeId>,
}

impl Drop for SpawnPermit {
    fn drop(&mut self) {
        let mut state = self
            .admission
            .0
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        state.global.in_flight -= 1;
        let bucket = match &self.peer {
            Some(peer) => state
                .peers
                .get_mut(peer)
                .expect("reserved peer remains tracked"),
            None => &mut state.anonymous,
        };
        bucket.in_flight -= 1;
    }
}

pub(crate) struct SpawnHistoryPermit(SpawnAdmission);

impl Drop for SpawnHistoryPermit {
    fn drop(&mut self) {
        let mut state = self.0 .0.state.lock().unwrap_or_else(|e| e.into_inner());
        state.history -= 1;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ActorId, SpawnManager, TypeRegistry};
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn request() -> SpawnRequest {
        SpawnRequest {
            type_name: "t".into(),
            name: "n".into(),
            request_id: "r".into(),
            args_bytes: vec![0],
        }
    }

    #[test]
    fn shared_global_peer_and_anonymous_reservations_release_on_drop() {
        let limits = SpawnLimits {
            max_in_flight: 2,
            max_per_peer_in_flight: 1,
            ..SpawnLimits::default()
        };
        let admission = SpawnAdmission::new(limits).unwrap();
        let clone = admission.clone();
        let now = Instant::now();
        let a = NodeId("a".into());
        let b = NodeId("b".into());
        let first = admission.reserve_at(&request(), Some(&a), now).unwrap();
        assert!(clone.reserve_at(&request(), Some(&a), now).is_err());
        let anonymous = clone.reserve_at(&request(), None, now).unwrap();
        assert!(admission.reserve_at(&request(), Some(&b), now).is_err());
        drop(first);
        assert!(admission.reserve_at(&request(), None, now).is_err());
        let second = admission.reserve_at(&request(), Some(&b), now).unwrap();
        drop((anonymous, second));
        assert_eq!(admission.stats().in_flight, 0);
    }

    #[test]
    fn peer_accounting_is_bounded_and_only_expired_idle_entries_are_evicted() {
        let limits = SpawnLimits {
            max_tracked_peers: 1,
            max_per_peer_starts_per_window: 1,
            window: Duration::from_secs(10),
            ..SpawnLimits::default()
        };
        let admission = SpawnAdmission::new(limits).unwrap();
        let now = Instant::now();
        let later = now + Duration::from_secs(10);
        let a = NodeId("a".into());
        let b = NodeId("b".into());
        let first = admission.reserve_at(&request(), Some(&a), now).unwrap();
        assert!(admission.reserve_at(&request(), Some(&a), now).is_err());
        assert!(admission.reserve_at(&request(), Some(&b), later).is_err());
        drop(first);
        let next = admission.reserve_at(&request(), Some(&b), later).unwrap();
        drop(next);
        assert!(admission.reserve_at(&request(), Some(&a), later).is_err());
        assert_eq!(admission.stats().tracked_peers, 1);
        assert!(admission
            .reserve_at(&request(), Some(&a), later + Duration::from_secs(10))
            .is_ok());
        assert_eq!(admission.stats().tracked_peers, 1);
    }

    #[test]
    fn field_limits_precede_accounting_and_global_rate_recovers_after_window() {
        let limits = SpawnLimits {
            max_type_name_bytes: 1,
            max_name_bytes: 1,
            max_request_id_bytes: 1,
            max_args_bytes: 1,
            max_peer_id_bytes: 1,
            max_starts_per_window: 1,
            ..SpawnLimits::default()
        };
        let admission = SpawnAdmission::new(limits).unwrap();
        let now = Instant::now();
        let mut invalid = vec![request(); 5];
        invalid[0].type_name.push('t');
        invalid[1].name = "\u{e9}".into();
        invalid[2].request_id.push('r');
        invalid[3].args_bytes.push(0);
        invalid[4].type_name.clear();
        for request in invalid {
            assert!(admission.reserve_at(&request, None, now).is_err());
        }
        assert!(admission
            .reserve_at(&request(), Some(&NodeId("long".into())), now)
            .is_err());
        assert_eq!(admission.stats().tracked_peers, 0);
        let first = admission.reserve_at(&request(), None, now).unwrap();
        drop(first);
        assert!(admission
            .reserve_at(&request(), Some(&NodeId("b".into())), now)
            .is_err());
        assert!(admission
            .reserve_at(&request(), None, now + admission.limits().window)
            .is_ok());
        let invalid_limits = SpawnLimits {
            max_in_flight: 0,
            ..SpawnLimits::default()
        };
        assert!(SpawnAdmission::new(invalid_limits).is_err());
        assert!(SpawnAdmission::new(SpawnLimits {
            max_encoded_request_bytes: 0,
            ..SpawnLimits::default()
        })
        .is_err());
    }

    #[test]
    fn history_slots_are_shared_bounded_and_reclaimed_with_managers() {
        let admission = SpawnAdmission::new(SpawnLimits {
            max_history: 2,
            ..SpawnLimits::default()
        })
        .unwrap();
        let manager =
            || SpawnManager::new(TypeRegistry::new().with_spawn_admission(admission.clone()));
        let mut a = manager();
        let mut b = manager();
        for local in 0..20 {
            let manager = if local % 2 == 0 { &mut a } else { &mut b };
            manager.record_spawn(ActorId {
                node: NodeId("local".into()),
                local,
            });
        }
        assert_eq!(a.spawned_actors().len() + b.spawned_actors().len(), 2);
        assert_eq!(a.spawned_actors()[0].local, 18);
        assert_eq!(b.spawned_actors()[0].local, 19);
        let mut c = manager();
        let id = ActorId {
            node: NodeId("local".into()),
            local: 20,
        };
        c.record_spawn(id.clone());
        assert!(c.spawned_actors().is_empty());
        drop(a);
        c.record_spawn(id.clone());
        assert_eq!(c.spawned_actors(), &[id]);
        assert_eq!(admission.stats().history, 2);
        drop((b, c));
        assert_eq!(admission.stats().history, 0);
    }

    #[test]
    fn failure_unwinding_and_wrong_scope_release_concurrency_not_rate_charges() {
        let admission = SpawnAdmission::new(SpawnLimits {
            max_in_flight: 1,
            max_starts_per_window: 3,
            window: Duration::from_secs(3600),
            ..SpawnLimits::default()
        })
        .unwrap();
        let calls = Arc::new(AtomicUsize::new(0));
        let counted = calls.clone();
        let mut registry = TypeRegistry::new().with_spawn_admission(admission.clone());
        registry.register_factory("t", move |bytes| {
            counted.fetch_add(1, Ordering::Relaxed);
            match bytes[0] {
                1 => Err(SerializationError::new("factory failure")),
                2 => panic!("factory panic"),
                _ => Ok(Box::new(42_u64)),
            }
        });
        let manager = SpawnManager::new(registry);
        let foreign = SpawnAdmission::default();
        let permit = foreign.reserve(&request(), None).unwrap();
        assert!(manager.create_admitted_actor(&request(), permit).is_err());
        assert_eq!(calls.load(Ordering::Relaxed), 0);
        assert_eq!(foreign.stats().in_flight, 0);
        let mut request = request();
        request.args_bytes[0] = 1;
        assert!(manager.create_actor(&request).is_err());
        request.args_bytes[0] = 2;
        assert!(std::panic::catch_unwind(std::panic::AssertUnwindSafe(
            || manager.create_actor(&request)
        ))
        .is_err());
        request.args_bytes[0] = 0;
        assert!(manager.create_actor(&request).is_ok());
        assert!(manager.create_actor(&request).is_err());
        assert_eq!(calls.load(Ordering::Relaxed), 3);
        assert_eq!(admission.stats().in_flight, 0);
    }

    #[test]
    fn both_remote_factory_styles_share_admission_before_callbacks() {
        struct Factory(Arc<AtomicUsize>);
        impl crate::ErasedActorFactory for Factory {
            fn actor_type_name(&self) -> &'static str {
                "t"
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
        let admission = SpawnAdmission::new(SpawnLimits {
            max_in_flight: 1,
            ..SpawnLimits::default()
        })
        .unwrap();
        let calls = Arc::new(AtomicUsize::new(0));
        let mut registry = TypeRegistry::new().with_spawn_admission(admission.clone());
        let counted = calls.clone();
        registry.register_factory("t", move |_| {
            counted.fetch_add(1, Ordering::Relaxed);
            Ok(Box::new(42_u64))
        });
        registry.register_actor_factory("t", Arc::new(Factory(calls.clone())));
        let queued = admission.reserve(&request(), None).unwrap();
        assert!(registry.create_remote_actor(&request(), None).is_err());
        assert!(registry
            .create_remote_actor_with_deps(&request(), Box::new(()), None)
            .is_err());
        assert_eq!(calls.load(Ordering::Relaxed), 0);
        drop(queued);
        assert!(registry.create_remote_actor(&request(), None).is_ok());
        assert!(registry
            .create_remote_actor_with_deps(&request(), Box::new(()), None)
            .is_ok());
        assert_eq!(calls.load(Ordering::Relaxed), 2);
        assert_eq!(admission.stats().in_flight, 0);
    }
}
