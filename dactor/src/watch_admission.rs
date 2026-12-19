//! Shared watch admission, live-target inventory and bounded termination delivery.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

use crate::system_actors::WatchNotification;
use crate::{ActorId, NodeId, RemoteSession, SerializationError, VerifiedPeer};

/// Finite subscription limits, independent of authentication.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct WatchLimits {
    /// Maximum UTF-8 bytes in target/watcher/verified-peer node IDs.
    pub max_node_id_bytes: usize,
    /// Maximum subscriptions plus undrained termination notifications.
    pub max_subscriptions: usize,
    /// Maximum subscriptions for one target.
    pub max_per_target: usize,
    /// Maximum subscriptions for one verified peer or the shared anonymous bucket.
    pub max_per_peer: usize,
}

impl Default for WatchLimits {
    fn default() -> Self {
        Self {
            max_node_id_bytes: 1024,
            max_subscriptions: 1024,
            max_per_target: 64,
            max_per_peer: 256,
        }
    }
}

struct Subscription {
    peer: Option<NodeId>,
    session: Option<RemoteSession>,
}

struct Pending {
    notification: WatchNotification,
    session: Option<RemoteSession>,
}

struct State {
    live: HashSet<ActorId>,
    watchers: HashMap<ActorId, HashMap<ActorId, Subscription>>,
    pending: Vec<Pending>,
}

/// Cloneable receiver-owned watch state shared by native and synchronous paths.
///
/// Raw local `watch`/`unwatch` methods preserve their signatures. Remote callers
/// must use the fallible admission methods; mutable local capabilities are trusted.
#[derive(Clone)]
pub struct WatchManager {
    limits: WatchLimits,
    state: Arc<Mutex<State>>,
}

impl Default for WatchManager {
    fn default() -> Self {
        Self::new()
    }
}

impl WatchManager {
    /// Create an independent scope with finite defaults.
    pub fn new() -> Self {
        Self::with_limits(WatchLimits::default()).expect("valid default watch limits")
    }

    /// Create an independent scope; clone it to share budgets and lifecycle.
    pub fn with_limits(limits: WatchLimits) -> Result<Self, SerializationError> {
        if [
            limits.max_node_id_bytes,
            limits.max_subscriptions,
            limits.max_per_target,
            limits.max_per_peer,
        ]
        .contains(&0)
        {
            return Err(SerializationError::new("watch limits must be nonzero"));
        }
        Ok(Self {
            limits,
            state: Arc::new(Mutex::new(State {
                live: HashSet::new(),
                watchers: HashMap::new(),
                pending: Vec::new(),
            })),
        })
    }

    /// Inspect the limits installed on this scope.
    pub fn limits(&self) -> &WatchLimits {
        &self.limits
    }

    fn check_ids(&self, target: &ActorId, watcher: &ActorId) -> Result<(), SerializationError> {
        if [target, watcher]
            .iter()
            .any(|id| id.node.0.is_empty() || id.node.0.len() > self.limits.max_node_id_bytes)
        {
            return Err(SerializationError::new(
                "watch node ID exceeds field limits",
            ));
        }
        Ok(())
    }

    /// Register an actual local actor, after successful startup.
    ///
    /// Trusted lifecycle integration only: retain the returned guard in actor
    /// state, not an actor reference. Dropping it atomically removes liveness and
    /// subscriptions, including on unwind or native state destruction.
    pub fn register_live_target(&self, target: ActorId) -> Result<WatchTarget, SerializationError> {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if !state.live.insert(target.clone()) {
            return Err(SerializationError::new("watch target already registered"));
        }
        Ok(WatchTarget {
            manager: self.clone(),
            target,
        })
    }

    /// Admit against live inventory and shared limits in one critical section.
    ///
    /// `None` is one anonymous bucket, never a claimed watcher-node identity.
    pub fn try_watch(
        &self,
        target: ActorId,
        watcher: ActorId,
        peer: Option<&VerifiedPeer>,
        session: Option<&RemoteSession>,
    ) -> Result<(), SerializationError> {
        self.check_ids(&target, &watcher)?;
        if peer.is_some_and(|p| p.node_id().0.len() > self.limits.max_node_id_bytes) {
            return Err(SerializationError::new(
                "watch peer ID exceeds field limits",
            ));
        }
        let owner = peer.map(|p| p.node_id().clone());
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if session.is_some_and(RemoteSession::is_closed) {
            return Err(SerializationError::new("watch session is closed"));
        }
        if !state.live.contains(&target) {
            return Err(SerializationError::new("watch target is not live locally"));
        }
        if let Some(existing) = state.watchers.get(&target).and_then(|s| s.get(&watcher)) {
            let same_session = match (&existing.session, session) {
                (None, None) => true,
                (Some(a), Some(b)) => a.same_connection(b),
                _ => false,
            };
            return if existing.peer == owner && same_session {
                Ok(())
            } else {
                Err(SerializationError::new(
                    "watch subscription belongs to another caller",
                ))
            };
        }
        let subscriptions: usize = state.watchers.values().map(HashMap::len).sum();
        let owned = state
            .watchers
            .values()
            .flat_map(HashMap::values)
            .filter(|s| s.peer == owner)
            .count();
        if subscriptions + state.pending.len() >= self.limits.max_subscriptions
            || state.watchers.get(&target).map_or(0, HashMap::len) >= self.limits.max_per_target
            || owned >= self.limits.max_per_peer
        {
            return Err(SerializationError::new(
                "watch subscription capacity exhausted",
            ));
        }
        state.watchers.entry(target).or_default().insert(
            watcher,
            Subscription {
                peer: owner,
                session: session.cloned(),
            },
        );
        Ok(())
    }

    /// Remove a subscription without requiring a still-live target or new capacity.
    pub fn try_unwatch(
        &self,
        target: &ActorId,
        watcher: &ActorId,
        peer: Option<&VerifiedPeer>,
    ) -> Result<(), SerializationError> {
        self.check_ids(target, watcher)?;
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(existing) = state.watchers.get(target).and_then(|s| s.get(watcher)) {
            if existing.peer.as_ref() != peer.map(VerifiedPeer::node_id) {
                return Err(SerializationError::new(
                    "watch subscription belongs to another caller",
                ));
            }
        }
        Self::remove(&mut state, target, watcher);
        Ok(())
    }

    /// Trusted local compatibility primitive; finite caps, without live validation.
    /// Rejected additions are not recorded. Remote code must use `try_watch`.
    pub fn watch(&mut self, target: ActorId, watcher: ActorId) {
        if self.check_ids(&target, &watcher).is_err() {
            return;
        }
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if state
            .watchers
            .get(&target)
            .is_some_and(|s| s.contains_key(&watcher))
        {
            return;
        }
        let count: usize = state.watchers.values().map(HashMap::len).sum();
        let anonymous = state
            .watchers
            .values()
            .flat_map(HashMap::values)
            .filter(|s| s.peer.is_none())
            .count();
        if count + state.pending.len() < self.limits.max_subscriptions
            && state.watchers.get(&target).map_or(0, HashMap::len) < self.limits.max_per_target
            && anonymous < self.limits.max_per_peer
        {
            state.watchers.entry(target).or_default().insert(
                watcher,
                Subscription {
                    peer: None,
                    session: None,
                },
            );
        }
    }

    fn remove(state: &mut State, target: &ActorId, watcher: &ActorId) {
        if let Some(set) = state.watchers.get_mut(target) {
            set.remove(watcher);
            if set.is_empty() {
                state.watchers.remove(target);
            }
        }
    }

    /// Trusted local compatibility removal.
    pub fn unwatch(&mut self, target: &ActorId, watcher: &ActorId) {
        Self::remove(
            &mut self.state.lock().unwrap_or_else(|e| e.into_inner()),
            target,
            watcher,
        );
    }

    fn terminate(state: &mut State, target: &ActorId) -> Vec<Pending> {
        state.live.remove(target);
        for watchers in state.watchers.values_mut() {
            watchers.remove(target);
        }
        state.watchers.retain(|_, s| !s.is_empty());
        state.pending.retain(|p| p.notification.watcher != *target);
        state
            .watchers
            .remove(target)
            .unwrap_or_default()
            .into_iter()
            .map(|(watcher, subscription)| Pending {
                notification: WatchNotification {
                    terminated: target.clone(),
                    watcher,
                },
                session: subscription.session,
            })
            .collect()
    }

    /// Explicit trusted lifecycle notification; also invalidates live admission.
    pub fn on_terminated(&mut self, target: &ActorId) -> Vec<WatchNotification> {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let mut notifications: Vec<_> = Self::terminate(&mut state, target)
            .into_iter()
            .map(|p| p.notification)
            .collect();
        let mut retained = Vec::new();
        for pending in std::mem::take(&mut state.pending) {
            if pending.notification.terminated == *target {
                notifications.push(pending.notification);
            } else {
                retained.push(pending);
            }
        }
        state.pending = retained;
        notifications
    }

    /// Drain automatically generated notifications for transport delivery.
    ///
    /// Pending notifications consume global capacity until drained, preventing
    /// silent loss or unbounded growth if the transport stops delivering them.
    pub fn take_notifications(&self) -> Vec<WatchNotification> {
        std::mem::take(&mut self.state.lock().unwrap_or_else(|e| e.into_inner()).pending)
            .into_iter()
            .map(|p| p.notification)
            .collect()
    }

    /// Trusted transport disconnect hook; clones share the closed marker.
    ///
    /// Removal and admission serialize on this scope's lock. Connection identity
    /// is opaque evidence, not authentication or a claimed watcher node ID.
    pub fn remove_session(&self, session: &RemoteSession) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        session.close();
        for watchers in state.watchers.values_mut() {
            watchers.retain(|_, s| {
                !s.session
                    .as_ref()
                    .is_some_and(|a| a.same_connection(session))
            });
        }
        state.watchers.retain(|_, s| !s.is_empty());
        state.pending.retain(|p| {
            !p.session
                .as_ref()
                .is_some_and(|a| a.same_connection(session))
        });
    }

    /// Return current watchers for a target.
    pub fn watchers_of(&self, target: &ActorId) -> Vec<ActorId> {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .watchers
            .get(target)
            .map(|s| s.keys().cloned().collect())
            .unwrap_or_default()
    }

    /// Number of targets with subscriptions.
    pub fn watched_count(&self) -> usize {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .watchers
            .len()
    }

    /// Current subscriptions, excluding queued termination notifications.
    pub fn subscription_count(&self) -> usize {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .watchers
            .values()
            .map(HashMap::len)
            .sum()
    }
}

/// Non-cloneable live-target registration owned by native actor state.
pub struct WatchTarget {
    manager: WatchManager,
    target: ActorId,
}

impl Drop for WatchTarget {
    fn drop(&mut self) {
        let mut state = self.manager.state.lock().unwrap_or_else(|e| e.into_inner());
        let notifications = WatchManager::terminate(&mut state, &self.target);
        state.pending.extend(notifications);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn id(node: &str, local: u64) -> ActorId {
        ActorId {
            node: NodeId(node.into()),
            local,
        }
    }

    #[test]
    fn shared_caps_live_validation_duplicates_and_pending_recovery() {
        let manager = WatchManager::with_limits(WatchLimits {
            max_subscriptions: 2,
            max_per_target: 1,
            max_per_peer: 1,
            ..WatchLimits::default()
        })
        .unwrap();
        let target = id("local", 1);
        let second = id("local", 2);
        let watcher = id("remote", 1);
        assert!(manager
            .try_watch(target.clone(), watcher.clone(), None, None)
            .is_err());
        let guard = manager.register_live_target(target.clone()).unwrap();
        let _other = manager.register_live_target(second.clone()).unwrap();
        manager
            .try_watch(target.clone(), watcher.clone(), None, None)
            .unwrap();
        manager
            .clone()
            .try_watch(target.clone(), watcher.clone(), None, None)
            .unwrap();
        assert!(manager
            .try_watch(target.clone(), id("other", 2), None, None)
            .is_err());
        assert!(manager
            .try_watch(second.clone(), id("changed-claim", 3), None, None)
            .is_err());
        manager.try_unwatch(&target, &watcher, None).unwrap();
        manager
            .try_watch(target.clone(), watcher.clone(), None, None)
            .unwrap();
        drop(guard);
        assert_eq!(manager.subscription_count(), 0);
        assert!(manager
            .try_watch(target.clone(), watcher.clone(), None, None)
            .is_err());
        let notifications = manager.take_notifications();
        assert_eq!(notifications.len(), 1);
        assert_eq!(notifications[0].terminated, target);
        manager.try_watch(second, watcher, None, None).unwrap();
    }

    #[test]
    fn verified_peer_buckets_and_disconnect_are_not_claimed_identity() {
        struct Verifier;
        impl crate::RemotePeerVerifier for Verifier {
            fn verify(
                &self,
                s: &RemoteSession,
            ) -> Result<NodeId, crate::RemoteAuthenticationError> {
                Ok(s.evidence::<NodeId>().unwrap().clone())
            }
        }
        let auth = crate::RemoteAuthentication::new(
            true,
            Some(Arc::new(Verifier)),
            Some(Arc::new(crate::AllowAuthenticatedPeers)),
        )
        .unwrap();
        let manager = WatchManager::with_limits(WatchLimits {
            max_subscriptions: 2,
            max_per_target: 2,
            max_per_peer: 1,
            ..WatchLimits::default()
        })
        .unwrap();
        let target = id("local", 1);
        let guard = manager.register_live_target(target.clone()).unwrap();
        let a = RemoteSession::new(Arc::new(NodeId("a".into())));
        let b = RemoteSession::new(Arc::new(NodeId("b".into())));
        let permission = || crate::RemotePermission::Cancel("test");
        let pa = auth.authorize(Some(&a), permission()).unwrap().unwrap();
        let pb = auth.authorize(Some(&b), permission()).unwrap().unwrap();
        manager
            .try_watch(target.clone(), id("a", 1), Some(&pa), Some(&a))
            .unwrap();
        assert!(manager
            .try_watch(target.clone(), id("a", 2), Some(&pa), Some(&a))
            .is_err());
        manager
            .try_watch(target.clone(), id("b", 1), Some(&pb), Some(&b))
            .unwrap();
        assert!(manager
            .try_unwatch(&target, &id("a", 1), Some(&pb))
            .is_err());
        manager.remove_session(&a.clone());
        assert!(a.is_closed());
        assert_eq!(manager.subscription_count(), 1);
        assert!(manager
            .try_watch(target.clone(), id("a", 1), Some(&pa), Some(&a))
            .is_err());
        drop(guard);
        manager.remove_session(&b);
        assert!(manager.take_notifications().is_empty());
    }

    #[test]
    fn undrained_notifications_consume_global_capacity_without_loss() {
        let manager = WatchManager::with_limits(WatchLimits {
            max_subscriptions: 1,
            ..WatchLimits::default()
        })
        .unwrap();
        let target = id("local", 1);
        let guard = manager.register_live_target(target.clone()).unwrap();
        manager
            .try_watch(target, id("remote", 1), None, None)
            .unwrap();
        drop(guard);
        let next = id("local", 2);
        let _guard = manager.register_live_target(next.clone()).unwrap();
        assert!(manager
            .try_watch(next.clone(), id("remote", 1), None, None)
            .is_err());
        assert_eq!(manager.take_notifications().len(), 1);
        manager
            .try_watch(next, id("remote", 1), None, None)
            .unwrap();
    }

    #[test]
    fn explicit_termination_drains_native_notifications_once() {
        let mut manager = WatchManager::new();
        let target = id("local", 1);
        let guard = manager.register_live_target(target.clone()).unwrap();
        manager
            .try_watch(target.clone(), id("remote", 1), None, None)
            .unwrap();
        drop(guard);
        assert_eq!(manager.on_terminated(&target).len(), 1);
        assert!(manager.on_terminated(&target).is_empty());
        assert!(manager.take_notifications().is_empty());
    }

    #[test]
    fn watch_termination_and_session_removal_races_leave_no_subscriptions() {
        for disconnect in [false, true] {
            for _ in 0..20 {
                let manager = WatchManager::new();
                let target = id("local", 1);
                let guard = manager.register_live_target(target.clone()).unwrap();
                let session = RemoteSession::new(Arc::new(()));
                let barrier = Arc::new(std::sync::Barrier::new(2));
                std::thread::scope(|threads| {
                    let scope = manager.clone();
                    let gate = barrier.clone();
                    let connection = session.clone();
                    let t = target.clone();
                    threads.spawn(move || {
                        gate.wait();
                        let _ = scope.try_watch(t, id("remote", 1), None, Some(&connection));
                    });
                    barrier.wait();
                    if disconnect {
                        manager.remove_session(&session);
                    } else {
                        drop(guard);
                    }
                });
                assert_eq!(manager.subscription_count(), 0);
            }
        }
    }

    #[test]
    fn oversized_ids_are_rejected_and_empty_unwatch_reclaims_no_capacity() {
        let manager = WatchManager::with_limits(WatchLimits {
            max_node_id_bytes: 1,
            ..WatchLimits::default()
        })
        .unwrap();
        let target = id("l", 1);
        let _guard = manager.register_live_target(target.clone()).unwrap();
        assert!(manager
            .try_watch(target.clone(), id("\u{e9}", 1), None, None)
            .is_err());
        assert_eq!(manager.watched_count(), 0);
        manager.try_unwatch(&target, &id("r", 1), None).unwrap();
        assert!(WatchManager::with_limits(WatchLimits {
            max_per_target: 0,
            ..WatchLimits::default()
        })
        .is_err());
    }
}
