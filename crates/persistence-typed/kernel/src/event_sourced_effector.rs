// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

//! The handle through which an event-sourced aggregate reads its state and persists events.
//!
//! `EventSourcedEffector` is an original design of this project, modeled after
//! `pekko-persistence-effector`. Apache Pekko has no effector. The cited Pekko lines name the behavior
//! that an aggregate observes and that the effector is compatible with.

use alloc::{
  boxed::Box,
  string::ToString,
  sync::{Arc, Weak},
  vec,
  vec::Vec,
};

use fraktor_actor_kernel::kernel::{
  actor::supervision::ActorError, drop_one_by_one::DropOneByOne, sync::Arc as KernelArc, UserValue,
};
use fraktor_actor_typed_kernel::{
  behavior::{Behavior, Behaviors},
  context::ActorContext,
};
use fraktor_persistence_kernel::journal::protocol::{AtomicWrite, PersistentEnvelope, WriteMessages};

use crate::{
  behavior::UserStash,
  internal::{
    apply_and_build_reprs, request_recovery_permit, BehaviorSetup, EffectorCell, EffectorHost, PersistContinuation,
    PredicateState, SharedStash,
  },
  EffectorError, EventSourcedEffectorConfig, JournalFailureError,
};

/// Persists events and exposes state for an aggregate backed by Apache Pekko v2.0.0's four-phase
/// state machine (`RequestingRecoveryPermit` -> `ReplayingSnapshot` -> `ReplayingEvents` ->
/// `Running`) on shared `/system` plugin actors and `/system/recoveryPermitter`.
///
/// `S` is the aggregate's state, `E` its events, and `M` its commands. Events and commands only need
/// to be `Send`. State `S` is also `Clone` and `Sync`: Pekko shares immutable states, so it can keep
/// the state before a write next to the one after it (`Running.scala:719-722`). A live write clones the
/// state once. Recovery moves it into each event handler. If that handler panics, failure and
/// lifecycle signals see a fresh initial state. If initialization also panics, only default
/// logging is available.
///
/// ```
/// use fraktor_actor_typed_kernel::{
///   behavior::{Behavior, Behaviors},
///   context::ActorContext,
/// };
/// use fraktor_persistence_typed_kernel::EventSourcedEffector;
///
/// struct Added(u32);
/// struct Add(u32);
///
/// fn counter(effector: EventSourcedEffector<u32, Added, Add>) -> Behavior<Add> {
///   Behaviors::try_receive(move |ctx: &mut dyn ActorContext<Add>, Add(amount)| {
///     effector.persist_event(ctx, Added(amount), |_, _| Ok(Behaviors::same()))
///   })
/// }
/// ```
pub struct EventSourcedEffector<S, E, M: 'static> {
  cell: Weak<EffectorCell<S, E, M>>,
}

impl<S, E, M> EventSourcedEffector<S, E, M>
where
  S: Clone + Send + Sync + 'static,
  E: Send + 'static,
  M: Send + 'static,
{
  /// Returns the behavior of an aggregate that runs Pekko's four-phase lifecycle
  /// (`RequestingRecoveryPermit` -> `ReplayingSnapshot` -> `ReplayingEvents` -> `Running`) and
  /// constructs its command-handling behavior via `on_recovered`.
  ///
  /// When [`EventSourcedEffectorConfig::with_on_persist_failure`] is configured, the inner
  /// lifecycle is supervised for [`JournalFailureError`] while the internal stash lives outside
  /// that supervisor so waiting commands survive backoff restarts
  /// (`EventSourcedBehaviorImpl.scala:145-146,253`).
  pub fn behavior<F>(config: EventSourcedEffectorConfig<S, E>, on_recovered: F) -> Behavior<M>
  where
    F: Fn(&mut dyn ActorContext<M>, &S, Self) -> Result<Behavior<M>, ActorError> + Send + Sync + 'static,
  {
    Self::behavior_with_shared_config(Arc::new(config), None, on_recovered)
  }

  /// Start an effector from immutable settings shared by deferred behavior instances.
  pub(crate) fn behavior_with_shared_config<F>(
    config: Arc<EventSourcedEffectorConfig<S, E>>,
    user_stash: Option<Arc<UserStash<M>>>,
    on_recovered: F,
  ) -> Behavior<M>
  where
    F: Fn(&mut dyn ActorContext<M>, &S, Self) -> Result<Behavior<M>, ActorError> + Send + Sync + 'static,
  {
    // It drops by itself, like each value of `config`.
    let on_recovered = UserValue::new(on_recovered);
    let on_recovered =
      Arc::new(move |ctx: &mut dyn ActorContext<M>, state: &S, effector: Self| on_recovered(ctx, state, effector));
    Behaviors::setup(move |_: &mut dyn ActorContext<M>| {
      let capacity = config.settings.stash_capacity.get();
      let stash = Arc::new(SharedStash::new(capacity).with_user_stash(user_stash.clone()));
      let inner_config = Arc::clone(&config);
      let inner_on_recovered = Arc::clone(&on_recovered);
      let inner_stash = Arc::clone(&stash);
      let inner = Behaviors::try_setup(move |ctx: &mut dyn ActorContext<M>| {
        // `resolve` starts the reply forwarder, which only a host can stop, so nothing after it may fail.
        let initial_state = UserValue::new((inner_config.initial_state)());
        let setup = BehaviorSetup::resolve(ctx, Arc::clone(&inner_config))?;
        let cell = Arc::new(EffectorCell::new(setup, Arc::clone(&inner_stash), initial_state));
        request_recovery_permit(&cell);
        let effector = Self { cell: Arc::downgrade(&cell) };
        let host = EffectorHost::new(cell, effector, inner_on_recovered.clone());
        Ok(Behavior::from_extensible(Arc::new(host)))
      });
      match &config.on_persist_failure {
        | Some(strategy) => Behaviors::supervise(inner).on_failure::<JournalFailureError>(strategy.clone()),
        | None => inner,
      }
    })
  }

  /// Borrows the aggregate's current state `&S` without holding any internal lock during `read`.
  ///
  /// The state holds every event that the journal has confirmed, and no other. A write shows up right
  /// before its post-persist callback runs, and stays when that callback fails under a resuming
  /// supervisor (`Running.scala:719-722,815,1009-1041`).
  ///
  /// # Errors
  ///
  /// Returns [`EffectorError::NotReady`] if the aggregate has stopped.
  pub fn with_state<R>(&self, read: impl FnOnce(&S) -> R) -> Result<R, EffectorError> {
    let cell = self.cell.upgrade().ok_or(EffectorError::NotReady)?;
    let state = cell.state().ok_or(EffectorError::NotReady)?;
    Ok(read(&state))
  }

  /// Returns the sequence number of the last event that an event handler of this incarnation got
  /// (`Running.WithSeqNrAccessible`).
  ///
  /// When an event handler fails under a resuming supervisor, the number stays at the refused event
  /// until the next command ends or runs its side effects (`Running.scala:256-262,541-589`).
  #[must_use]
  pub fn last_sequence_nr(&self) -> u64 {
    self.cell.upgrade().and_then(|cell| cell.current_seq_nr()).unwrap_or(0)
  }

  /// Persists `event`, updates the aggregate state via `apply_event`, and runs `on_persisted`
  /// once the journal (and any triggered snapshot) confirms the write.
  ///
  /// # Errors
  ///
  /// Returns [`EffectorError::NotReady`] when a write or snapshot is already in flight or the
  /// aggregate has stopped.
  ///
  /// If `apply_event`, the tagger, or the snapshot predicate panics, nothing is written, and a
  /// resuming supervisor goes on with the state before `event`.
  pub fn persist_event<F>(
    &self,
    ctx: &mut dyn ActorContext<M>,
    event: E,
    on_persisted: F,
  ) -> Result<Behavior<M>, ActorError>
  where
    F: FnOnce(&mut dyn ActorContext<M>, E) -> Result<Behavior<M>, ActorError> + Send + 'static,
  {
    let on_persisted = UserValue::new(on_persisted);
    let continuation: PersistContinuation<E, M> = Box::new(move |ctx, events| match events.into_iter().next() {
      | Some(event) => on_persisted.into_inner()(ctx, event),
      | None => Err(EffectorError::NotReady.into()),
    });
    self.write(ctx, vec![event], PredicateState::AfterEvent, continuation)
  }

  /// Persists `events` as one atomic batch, updates state via `apply_event` before writing, and
  /// runs `on_persisted` once the journal (and any triggered snapshot) confirms the write.
  ///
  /// Without any event nothing is written and `on_persisted` runs immediately.
  ///
  /// # Errors
  ///
  /// Returns [`EffectorError::NotReady`] when a write or snapshot is already in flight or the
  /// aggregate has stopped, or any error returned by `on_persisted` when `events` is empty.
  pub fn persist_events<F>(
    &self,
    ctx: &mut dyn ActorContext<M>,
    events: Vec<E>,
    on_persisted: F,
  ) -> Result<Behavior<M>, ActorError>
  where
    F: FnOnce(&mut dyn ActorContext<M>, Vec<E>) -> Result<Behavior<M>, ActorError> + Send + 'static,
  {
    self.write(ctx, events, PredicateState::BeforeEvent, Box::new(on_persisted))
  }

  /// Gives the side effects of a command the number of the state (`Running.scala:1009-1010`).
  pub(crate) fn settle_sequence_nr(&self) {
    if let Some(cell) = self.cell.upgrade() {
      cell.settle_seq_nr();
    }
  }

  fn write(
    &self,
    ctx: &mut dyn ActorContext<M>,
    events: Vec<E>,
    snapshot_sees: PredicateState,
    on_persisted: PersistContinuation<E, M>,
  ) -> Result<Behavior<M>, ActorError> {
    let (events, mut on_persisted) = (DropOneByOne(events), DropOneByOne(Some(on_persisted)));
    let cell = self.cell.upgrade().ok_or(EffectorError::NotReady)?;
    cell.ensure_ready()?;
    if events.is_empty() {
      cell.settle_seq_nr();
      let on_persisted = on_persisted.take().ok_or(EffectorError::NotReady)?;
      return on_persisted(ctx, events.into_inner());
    }
    let (state, new_seq_nr, should_snapshot, reprs) = apply_and_build_reprs(&cell, &events, snapshot_sees)?;
    let expected_events = reprs.len();
    let payload: Vec<_> = reprs.into_iter().map(KernelArc::new).collect();
    let atomic_write = AtomicWrite::new(payload).map_err(|err| EffectorError::EventConversion(err.to_string()))?;
    cell.begin_persist(new_seq_nr, expected_events, should_snapshot, events, on_persisted)?;
    cell.hold_updated_state(state);
    let self_classic = cell.setup.self_classic.clone();
    let request = WriteMessages::new(
      vec![PersistentEnvelope::Atomic(atomic_write)],
      self_classic.clone(),
      cell.setup.writer.instance_id,
    );
    cell.setup.journal.tell(request, self_classic);
    Ok(Behaviors::same())
  }
}

impl<S, E, M: 'static> Clone for EventSourcedEffector<S, E, M> {
  fn clone(&self) -> Self {
    Self { cell: self.cell.clone() }
  }
}
