//! Single-flight protection for Telegram control requests.
//!
//! The node answers a control DM on the same channel the request came from,
//! and `MessageKind.request_id` is the only correlation id the protocol
//! offers. Two identical requests — the same verified identity, the same
//! `op`, the same `request_id` — must therefore never run the operation
//! twice: the second waits for the first and receives its outcome.
//!
//! # Key
//!
//! `(identity, action, request_id)`. `identity` is the pubkey proven inside
//! the transport, never a value read from the message body; `action` is
//! `SendDm` for every control request; `request_id` is the client's
//! correlation id. A client that reuses a `request_id` for a different op
//! gets a different key and is unaffected.
//!
//! # Outcomes
//!
//! - [`AttemptOutcome::Done`] — a known success or protocol refusal. Kept in
//!   the map so a repeat returns the same answer without re-running.
//! - [`AttemptOutcome::FailedBeforeExecution`] — it is proven no side effect
//!   happened (the guard was dropped before `begin_effect()`). The key is
//!   released, so a retry is allowed.
//! - [`AttemptOutcome::OutcomeUnknown`] — the operation may have run but the
//!   result was not confirmed. The key stays taken for [`UNKNOWN_TTL`], so the
//!   same request is not repeated automatically; in particular a retried
//!   `connect` would mint a fresh pairing nonce and invalidate the deep link
//!   the user may already have opened.
//!
//! # Wakeups
//!
//! A waiter that arrives while a request is in flight subscribes to that
//! request's [`watch`] channel. Whoever finishes the request writes the map
//! *first* (under the map lock) and only then publishes the outcome with
//! `send_replace`, so a waiter that wakes up always finds the entry in its
//! final state. `send_replace` is used because `send` fails when no receiver
//! is left; a waiter dropping its receiver must not stop the notifier.
//!
//! # What the drop guard does and does not cover
//!
//! The guard's `Drop` releases the key on a *panic unwind* and on a Tokio
//! task abort, both of which drop the future. It is **not** a durability
//! guarantee: `panic = "abort"`, a killed process (SIGKILL/OOM) and a daemon
//! restart take the whole map with them. Nothing here is persisted, so
//! idempotency does not survive a restart.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use mostro_core::error::CantDoReason;
use tokio::sync::watch;

/// How many entries (in-flight plus finished) the map may hold.
pub const MAX_ENTRIES: usize = 1024;

/// How long an [`AttemptOutcome::OutcomeUnknown`] blocks a repeat of the same
/// request. Also the eviction protection window for such an entry.
pub const UNKNOWN_TTL: Duration = Duration::from_secs(10 * 60);

/// The verified key: identity, action wire name, client correlation id.
///
/// `Action` does not derive `Hash`, so its `Display` wire name is used.
pub type Key = (String, String, u64);

/// What one attempt produced. Shared by every waiter on the same key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AttemptOutcome {
    /// Known outcome: success text or the protocol's refusal reason.
    Done(Result<String, CantDoReason>),
    /// Proven that no side effect happened. The key is released.
    FailedBeforeExecution(String),
    /// The operation may have run; the result is not confirmed.
    OutcomeUnknown,
}

enum Entry {
    InFlight {
        tx: watch::Sender<Option<AttemptOutcome>>,
    },
    Finished {
        outcome: AttemptOutcome,
        /// When the entry stops protecting the key. `None` means "no expiry".
        expires_at: Option<Instant>,
    },
}

/// Shared registry, cloned into the `AppContext`.
#[derive(Clone, Default)]
pub struct AttemptGuardRegistry {
    inner: Arc<Mutex<HashMap<Key, Entry>>>,
    /// Test-only time shift (milliseconds) added to every `Instant::now()`
    /// reading, so the ten-minute `OutcomeUnknown` TTL can be crossed without
    /// sleeping. Shared so a test can advance it between `finish` and the
    /// next `claim`. Zero in production.
    clock_offset_ms: Arc<std::sync::atomic::AtomicU64>,
}

/// Why the guard could not be taken.
#[derive(Debug, PartialEq, Eq)]
pub enum GuardError {
    /// All [`MAX_ENTRIES`] slots are in flight or still protected; no safe
    /// entry to evict. The caller is refused with `TooManyRequests`.
    Full,
}

/// One attempt's ownership of a key.
pub struct AttemptGuard {
    registry: Arc<Mutex<HashMap<Key, Entry>>>,
    /// Clone of the registry's test-only clock shift, so `finish` stamps
    /// `expires_at` from the same clock `claim` reads.
    clock_offset_ms: Arc<std::sync::atomic::AtomicU64>,
    key: Key,
    tx: watch::Sender<Option<AttemptOutcome>>,
    finished: bool,
    /// Set by [`AttemptGuard::begin_effect`] immediately before the first
    /// database write. A drop before it is `FailedBeforeExecution`.
    effect_started: bool,
}

/// Either we own the attempt, or we are waiting on another's outcome.
#[derive(Debug)]
pub enum Claim {
    /// Caller is the executor. Must call [`AttemptGuard::finish`] (or drop it).
    Own(AttemptGuard),
    /// Another request is in flight; wait for its outcome.
    Wait {
        rx: watch::Receiver<Option<AttemptOutcome>>,
        /// A `Done` or `OutcomeUnknown` already in the map (repeat request).
        finished: Option<AttemptOutcome>,
    },
    /// A `Done` outcome already cached.
    Replay(AttemptOutcome),
}

impl AttemptGuardRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    /// Test seam: advance the registry's clock by [by]. Lets a test cross the
    /// `OutcomeUnknown` TTL without sleeping. Production never calls it.
    #[cfg(test)]
    fn advance_clock(&self, by: Duration) {
        self.clock_offset_ms
            .fetch_add(by.as_millis() as u64, std::sync::atomic::Ordering::SeqCst);
    }

    /// Registry-local "now", shifted only by the test seam.
    fn now(&self) -> Instant {
        let offset = Duration::from_millis(
            self.clock_offset_ms
                .load(std::sync::atomic::Ordering::SeqCst),
        );
        Instant::now() + offset
    }

    /// Claim the key or join the attempt already running on it.
    pub fn claim(&self, key: Key) -> Result<Claim, GuardError> {
        let mut map = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());

        // A finished entry whose protection window has elapsed no longer
        // answers for the key: the `OutcomeUnknown` TTL is a promise that the
        // request is protected *for ten minutes*, not forever. Treat an
        // expired entry as absent and drop it, so the claim below starts a
        // fresh attempt.
        let expired = matches!(
            map.get(&key),
            Some(Entry::Finished {
                expires_at: Some(at),
                ..
            }) if self.now() >= *at
        );
        if expired {
            map.remove(&key);
        }

        match map.get(&key) {
            Some(Entry::Finished { outcome, .. }) => {
                // OutcomeUnknown is treated like a finished answer: the same
                // request must not be repeated while it protects the key.
                Ok(Claim::Replay(outcome.clone()))
            }
            Some(Entry::InFlight { tx }) => Ok(Claim::Wait {
                rx: tx.subscribe(),
                finished: None,
            }),
            None => {
                // Full map: evict only an expired or safely finished entry.
                // An in-flight entry is never evicted, and an OutcomeUnknown
                // stays protected until its TTL elapses.
                if map.len() >= MAX_ENTRIES && !Self::evict_one(&mut map, self.now()) {
                    return Err(GuardError::Full);
                }
                let (tx, _rx) = watch::channel(None);
                let guard = AttemptGuard {
                    registry: self.inner.clone(),
                    clock_offset_ms: self.clock_offset_ms.clone(),
                    key: key.clone(),
                    tx: tx.clone(),
                    finished: false,
                    effect_started: false,
                };
                map.insert(key, Entry::InFlight { tx });
                Ok(Claim::Own(guard))
            }
        }
    }

    /// Remove one entry that it is safe to evict. Returns `false` when every
    /// resident entry is either in flight or a still-protected
    /// `OutcomeUnknown`.
    fn evict_one(map: &mut HashMap<Key, Entry>, now: Instant) -> bool {
        let mut expired_victim: Option<Key> = None;
        let mut oldest_finished: Option<(Instant, Key)> = None;

        for (key, entry) in map.iter() {
            match entry {
                Entry::InFlight { .. } => {}
                Entry::Finished {
                    outcome: AttemptOutcome::OutcomeUnknown,
                    expires_at,
                } => {
                    // Protected until the TTL elapses.
                    if let Some(at) = expires_at {
                        if now >= *at && expired_victim.is_none() {
                            expired_victim = Some(key.clone());
                        }
                    }
                }
                Entry::Finished { expires_at, .. } => {
                    let when = expires_at.unwrap_or(now);
                    if oldest_finished.as_ref().is_none_or(|(t, _)| when < *t) {
                        oldest_finished = Some((when, key.clone()));
                    }
                }
            }
        }

        // Prefer an expired OutcomeUnknown, else the oldest finished entry.
        if let Some(key) = expired_victim.or_else(|| oldest_finished.map(|(_, k)| k)) {
            map.remove(&key);
            return true;
        }
        false
    }
}

impl AttemptGuard {
    /// Guard-local "now", from the same test-only shifted clock `claim` reads.
    fn now(&self) -> Instant {
        let offset = Duration::from_millis(
            self.clock_offset_ms
                .load(std::sync::atomic::Ordering::SeqCst),
        );
        Instant::now() + offset
    }

    /// Mark that the first side effect is about to happen. From here on a
    /// drop (panic/abort) yields `OutcomeUnknown`, not `FailedBeforeExecution`.
    pub fn begin_effect(&mut self) {
        self.effect_started = true;
    }

    /// Finish the attempt. Writes the map first, then wakes every waiter with
    /// the same outcome.
    pub fn finish(&mut self, outcome: AttemptOutcome) {
        if self.finished {
            return;
        }
        self.finished = true;

        let mut map = self
            .registry
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());

        match &outcome {
            AttemptOutcome::Done(_) => {
                map.insert(
                    self.key.clone(),
                    Entry::Finished {
                        outcome: outcome.clone(),
                        expires_at: None,
                    },
                );
            }
            AttemptOutcome::OutcomeUnknown => {
                map.insert(
                    self.key.clone(),
                    Entry::Finished {
                        outcome: outcome.clone(),
                        expires_at: Some(self.now() + UNKNOWN_TTL),
                    },
                );
            }
            AttemptOutcome::FailedBeforeExecution(_) => {
                // No side effect happened: release the key for a retry.
                map.remove(&self.key);
            }
        }
        drop(map);

        // Always publish: `send_replace` works with no receivers; `send`
        // would error if every waiter had already given up.
        let _ = self.tx.send_replace(Some(outcome));
    }
}

impl std::fmt::Debug for AttemptGuard {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AttemptGuard")
            .field("key", &self.key)
            .field("finished", &self.finished)
            .field("effect_started", &self.effect_started)
            .finish()
    }
}

impl Drop for AttemptGuard {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        // Panic unwind or Tokio task abort: decide by whether a side effect
        // could already have happened.
        if self.effect_started {
            self.finish(AttemptOutcome::OutcomeUnknown);
        } else {
            self.finish(AttemptOutcome::FailedBeforeExecution(
                "interrupted before any side effect".to_string(),
            ));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mostro_core::message::Action;
    use tokio::time::timeout;

    fn key(request_id: u64) -> Key {
        ("alice".to_string(), Action::SendDm.to_string(), request_id)
    }

    #[tokio::test]
    async fn second_request_joins_and_receives_the_executor_outcome() {
        let registry = AttemptGuardRegistry::new();
        let mut guard = match registry.claim(key(7)).unwrap() {
            Claim::Own(g) => g,
            other => panic!("expected ownership, got {other:?}"),
        };

        let mut rx = match registry.claim(key(7)).unwrap() {
            Claim::Wait { rx, .. } => rx,
            other => panic!("expected wait, got {other:?}"),
        };

        guard.finish(AttemptOutcome::Done(Ok("hello".into())));

        let seen = loop {
            if let Some(outcome) = rx.borrow_and_update().clone() {
                break outcome;
            }
            rx.changed().await.unwrap();
        };
        assert_eq!(seen, AttemptOutcome::Done(Ok("hello".into())));
    }

    #[tokio::test]
    async fn a_done_outcome_is_replayed_without_rerunning() {
        let registry = AttemptGuardRegistry::new();
        let mut guard = match registry.claim(key(1)).unwrap() {
            Claim::Own(g) => g,
            _ => panic!(),
        };
        guard.finish(AttemptOutcome::Done(Ok("body".into())));

        match registry.claim(key(1)).unwrap() {
            Claim::Replay(AttemptOutcome::Done(Ok(body))) => assert_eq!(body, "body"),
            other => panic!("expected replay, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn failed_before_execution_releases_the_key_for_a_retry() {
        let registry = AttemptGuardRegistry::new();
        let guard = match registry.claim(key(2)).unwrap() {
            Claim::Own(g) => g,
            _ => panic!(),
        };
        drop(guard); // never called begin_effect

        assert!(matches!(registry.claim(key(2)).unwrap(), Claim::Own(_)));
    }

    #[tokio::test]
    async fn an_unknown_outcome_blocks_the_same_request() {
        let registry = AttemptGuardRegistry::new();
        let mut guard = match registry.claim(key(3)).unwrap() {
            Claim::Own(g) => g,
            _ => panic!(),
        };
        guard.begin_effect();
        guard.finish(AttemptOutcome::OutcomeUnknown);

        match registry.claim(key(3)).unwrap() {
            Claim::Replay(AttemptOutcome::OutcomeUnknown) => {}
            other => panic!("expected OutcomeUnknown protection, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn a_panic_after_begin_effect_yields_unknown_not_a_retry() {
        let registry = AttemptGuardRegistry::new();
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let mut guard = match registry.claim(key(4)).unwrap() {
                Claim::Own(g) => g,
                _ => panic!(),
            };
            guard.begin_effect();
            panic!("boom");
        }));
        assert!(result.is_err());

        match registry.claim(key(4)).unwrap() {
            Claim::Replay(AttemptOutcome::OutcomeUnknown) => {}
            other => panic!("expected unknown, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn a_waiter_gets_the_same_outcome_as_the_executor() {
        let registry = AttemptGuardRegistry::new();
        let mut guard = match registry.claim(key(5)).unwrap() {
            Claim::Own(g) => g,
            _ => panic!(),
        };
        let mut rx = match registry.claim(key(5)).unwrap() {
            Claim::Wait { rx, .. } => rx,
            _ => panic!(),
        };

        guard.finish(AttemptOutcome::Done(Err(CantDoReason::InvalidParameters)));

        let seen = timeout(Duration::from_secs(1), async {
            loop {
                if let Some(outcome) = rx.borrow_and_update().clone() {
                    return outcome;
                }
                rx.changed().await.unwrap();
            }
        })
        .await
        .unwrap();

        assert_eq!(
            seen,
            AttemptOutcome::Done(Err(CantDoReason::InvalidParameters))
        );
    }

    #[tokio::test]
    async fn a_dropped_waiter_does_not_affect_the_executor() {
        let registry = AttemptGuardRegistry::new();
        let mut guard = match registry.claim(key(6)).unwrap() {
            Claim::Own(g) => g,
            _ => panic!(),
        };
        let waiter = match registry.claim(key(6)).unwrap() {
            Claim::Wait { rx, .. } => rx,
            _ => panic!(),
        };
        drop(waiter); // client gave up

        guard.finish(AttemptOutcome::Done(Ok("still fine".into())));

        match registry.claim(key(6)).unwrap() {
            Claim::Replay(AttemptOutcome::Done(Ok(body))) => assert_eq!(body, "still fine"),
            other => panic!("expected replay after waiter dropout, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn never_evicts_an_in_flight_entry() {
        let registry = AttemptGuardRegistry::new();
        let _guard = match registry.claim(key(100)).unwrap() {
            Claim::Own(g) => g,
            _ => panic!(),
        };

        // Fill the map with in-flight entries up to the cap (minus the one we hold).
        let mut guards = Vec::new();
        for id in 200..(200 + MAX_ENTRIES - 1) {
            match registry.claim(key(id as u64)).unwrap() {
                Claim::Own(g) => guards.push(g),
                other => panic!("expected ownership for {id}, got {other:?}"),
            }
        }
        // Map is now full of in-flight entries: a new claim is refused.
        assert!(matches!(registry.claim(key(9999)), Err(GuardError::Full)));
        guard_count(&registry, MAX_ENTRIES);
        drop(guards);
    }

    fn guard_count(registry: &AttemptGuardRegistry, expected: usize) {
        let map = registry.inner.lock().unwrap();
        assert_eq!(map.len(), expected);
    }

    #[tokio::test]
    async fn an_unknown_outcome_is_not_evicted_before_its_ttl() {
        let registry = AttemptGuardRegistry::new();
        let mut guard = match registry.claim(key(300)).unwrap() {
            Claim::Own(g) => g,
            _ => panic!(),
        };
        guard.begin_effect();
        guard.finish(AttemptOutcome::OutcomeUnknown);

        // Fill the rest with finished entries to force eviction pressure.
        for id in 400..(400 + MAX_ENTRIES - 1) {
            let mut g = match registry.claim(key(id as u64)).unwrap() {
                Claim::Own(g) => g,
                _ => panic!(),
            };
            g.finish(AttemptOutcome::Done(Ok("x".into())));
        }

        // The OutcomeUnknown entry must still be protected.
        match registry.claim(key(300)).unwrap() {
            Claim::Replay(AttemptOutcome::OutcomeUnknown) => {}
            other => panic!("unknown should still be protected, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn an_expired_unknown_outcome_no_longer_replays() {
        // TTL is a promise for ten minutes, not forever: once it elapses the
        // same request must be allowed to run again instead of replaying a
        // stale `OutcomeUnknown` for the rest of the process lifetime.
        let registry = AttemptGuardRegistry::new();
        let mut guard = match registry.claim(key(500)).unwrap() {
            Claim::Own(g) => g,
            _ => panic!(),
        };
        guard.begin_effect();
        guard.finish(AttemptOutcome::OutcomeUnknown);

        // Cross the TTL.
        registry.advance_clock(UNKNOWN_TTL + Duration::from_secs(1));

        match registry.claim(key(500)).unwrap() {
            Claim::Own(_) => {}
            other => panic!("expected a fresh attempt after expiry, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn an_unexpired_unknown_outcome_still_replays() {
        // One second short of the TTL: the entry is still protected and must
        // replay, proving the check is on `expires_at` and not a blanket
        // "never replay OutcomeUnknown".
        let registry = AttemptGuardRegistry::new();
        let mut guard = match registry.claim(key(501)).unwrap() {
            Claim::Own(g) => g,
            _ => panic!(),
        };
        guard.begin_effect();
        guard.finish(AttemptOutcome::OutcomeUnknown);

        registry.advance_clock(UNKNOWN_TTL - Duration::from_secs(1));

        match registry.claim(key(501)).unwrap() {
            Claim::Replay(AttemptOutcome::OutcomeUnknown) => {}
            other => panic!("expected replay inside the TTL, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn a_done_outcome_has_no_expiry_and_always_replays() {
        // `Done` entries carry `expires_at: None`; the expiry check must not
        // release them, however far the clock has moved.
        let registry = AttemptGuardRegistry::new();
        let mut guard = match registry.claim(key(502)).unwrap() {
            Claim::Own(g) => g,
            _ => panic!(),
        };
        guard.finish(AttemptOutcome::Done(Ok("body".into())));
        registry.advance_clock(UNKNOWN_TTL * 10);

        match registry.claim(key(502)).unwrap() {
            Claim::Replay(AttemptOutcome::Done(Ok(body))) => assert_eq!(body, "body"),
            other => panic!("expected Done replay, got {other:?}"),
        }
    }
}
