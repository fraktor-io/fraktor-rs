// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

//! The handle through which a state-sourced aggregate reads and stores its state.
//!
//! `StateSourcedEffector` is an original design of this project. Apache Pekko has no effector. The
//! cited Pekko lines name the behavior that an aggregate observes and that the effector is compatible
//! with.

use alloc::{
  boxed::Box,
  sync::{Arc, Weak},
};
use core::num::NonZeroU64;

use fraktor_actor_kernel::kernel::{actor::supervision::ActorError, UserValue};
use fraktor_actor_typed_kernel::{
  behavior::{Behavior, Behaviors},
  context::ActorContext,
};
use fraktor_persistence_typed_domain::state_effector::StateEffectorEvent;

use super::{
  internal::{begin_write, request_recovery_permit, PendingWrite, StateCell, StateHost},
  DurableStateStoreError, StateSourcedEffectorConfig,
};
use crate::{behavior::UserStash, internal::SharedStash, EffectorError};

/// Stores the state of an aggregate that runs Apache Pekko v2.0.0's durable state behaviors
/// (`RequestingRecoveryPermit` -> `Recovering` -> `Running`).
///
/// `S` is the state and `M` the commands. Both only have to be `Send`: the aggregate keeps the
/// confirmed state and the one that is being written, and never copies either.
///
/// ```
/// use fraktor_actor_typed_kernel::{
///   behavior::{Behavior, Behaviors},
///   context::ActorContext,
/// };
/// use fraktor_persistence_typed_kernel::state::StateSourcedEffector;
///
/// struct Balance(u32);
/// struct Deposit(u32);
///
/// fn account(effector: StateSourcedEffector<Balance, Deposit>) -> Behavior<Deposit> {
///   Behaviors::try_receive(move |ctx: &mut dyn ActorContext<Deposit>, Deposit(amount)| {
///     let next = effector.with_state(ctx, |balance| Balance(balance.0 + amount))?;
///     effector.persist_state(ctx, next, |_, _| Ok(Behaviors::same()))
///   })
/// }
/// ```
pub struct StateSourcedEffector<S, M: 'static> {
  cell: Weak<StateCell<S, M>>,
}

impl<S, M> StateSourcedEffector<S, M>
where
  S: Send + 'static,
  M: Send + 'static,
{
  /// Returns the behavior of an aggregate that loads its state and then handles commands with the
  /// behavior that `on_recovered` returns.
  ///
  /// Commands that arrive before that wait in a stash. The stash lives outside the supervisor of
  /// [`StateSourcedEffectorConfig::with_on_persist_failure`], so they also survive its restarts
  /// (`DurableStateBehaviorImpl.scala:103,124-179`).
  pub fn behavior<F>(config: StateSourcedEffectorConfig<S>, on_recovered: F) -> Behavior<M>
  where
    F: Fn(&mut dyn ActorContext<M>, &S, Self) -> Result<Behavior<M>, ActorError> + Send + Sync + 'static,
  {
    Self::behavior_with_user_stash(Arc::new(config), None, on_recovered)
  }

  /// The same with a stash that the behavior fills and drains by itself. The effector waits with a
  /// stop until its drain has ended, and clears it when the actor stops.
  pub(crate) fn behavior_with_user_stash<F>(
    config: Arc<StateSourcedEffectorConfig<S>>,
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
      let capacity = config.persistence.stash_capacity.map_or(u64::MAX, NonZeroU64::get);
      let stash = Arc::new(SharedStash::new(capacity).with_user_stash(user_stash.clone()));
      let inner_config = Arc::clone(&config);
      let inner_on_recovered = Arc::clone(&on_recovered);
      let inner = Behaviors::try_setup(move |ctx: &mut dyn ActorContext<M>| {
        let cell = Arc::new(StateCell::resolve(ctx, Arc::clone(&inner_config), Arc::clone(&stash))?);
        request_recovery_permit(&cell);
        let effector = Self { cell: Arc::downgrade(&cell) };
        Ok(Behavior::from_extensible(Arc::new(StateHost::new(cell, effector, inner_on_recovered.clone()))))
      });
      match &config.on_persist_failure {
        | Some(strategy) => Behaviors::supervise(inner).on_failure::<DurableStateStoreError>(strategy.clone()),
        | None => inner,
      }
    })
  }

  /// Lends the state that the store has confirmed last to `read`.
  ///
  /// During a write that is the state before it (`Running.scala:288-294`). No lock is held while
  /// `read` runs. `ctx` shows that the aggregate itself asks, so no other thread can hold the state.
  ///
  /// # Errors
  ///
  /// Returns [`EffectorError::NotReady`] when the aggregate has stopped, `ctx` belongs to another
  /// actor, or the state is already lent to a callback that runs. A callback that gets the state as
  /// an argument reads that one.
  pub fn with_state<R>(&self, ctx: &dyn ActorContext<M>, read: impl FnOnce(&S) -> R) -> Result<R, EffectorError> {
    self.cell_of(ctx)?.lend(read).ok_or(EffectorError::NotReady)
  }

  /// Returns the revision of the open write, or else the one that the store has confirmed last
  /// (`DurableStateBehavior.lastSequenceNumber`). It is `0` when nothing was ever stored.
  #[must_use]
  pub fn last_revision(&self) -> u64 {
    self.cell.upgrade().map_or(0, |cell| cell.last_revision())
  }

  /// Stores `new_state` at the next revision, and runs `on_persisted` once the store has confirmed it.
  ///
  /// Until then everybody sees the state before, and commands wait in the stash.
  ///
  /// # Errors
  ///
  /// Returns [`EffectorError::NotReady`] when a write is open or the aggregate does not handle
  /// commands, and [`DurableStateStoreError`] when no revision is left. A failure of the store arrives
  /// later and fails the actor with [`DurableStateStoreError`].
  pub fn persist_state<F>(
    &self,
    ctx: &mut dyn ActorContext<M>,
    new_state: S,
    on_persisted: F,
  ) -> Result<Behavior<M>, ActorError>
  where
    F: FnOnce(&mut dyn ActorContext<M>, &S) -> Result<Behavior<M>, ActorError> + Send + 'static,
  {
    let weak = Weak::clone(&self.cell);
    let lend_state = move |ctx: &mut dyn ActorContext<M>| {
      let cell = weak.upgrade().ok_or(EffectorError::NotReady)?;
      cell.lend(|state| on_persisted(ctx, state)).ok_or(EffectorError::NotReady)?
    };
    // It holds both values from here on, whatever fails.
    let write = PendingWrite::new(UserValue::new(new_state), Box::new(lend_state));
    let cell = self.cell_of(ctx)?;
    cell.ensure_ready()?;
    let value = write.adapted_by(cell.config().snapshot_adapter.as_ref());
    begin_write(ctx, &cell, StateEffectorEvent::BeginPersist, Some(value), write)
  }

  /// Deletes the stored state at the next revision, and runs `on_deleted` once the store has confirmed
  /// it. The aggregate goes on with a new initial state (`DurableStateStoreInteractions.scala:69-85`).
  ///
  /// # Errors
  ///
  /// Fails as [`persist_state`](Self::persist_state) does.
  pub fn delete_state<F>(&self, ctx: &mut dyn ActorContext<M>, on_deleted: F) -> Result<Behavior<M>, ActorError>
  where
    F: FnOnce(&mut dyn ActorContext<M>) -> Result<Behavior<M>, ActorError> + Send + 'static,
  {
    let on_deleted = UserValue::new(on_deleted);
    let cell = self.cell_of(ctx)?;
    cell.ensure_ready()?;
    let initial_state = UserValue::new((cell.config().initial_state)());
    let write = PendingWrite::new(initial_state, Box::new(on_deleted.into_inner()));
    begin_write(ctx, &cell, StateEffectorEvent::BeginDelete, None, write)
  }

  fn cell_of(&self, ctx: &dyn ActorContext<M>) -> Result<Arc<StateCell<S, M>>, EffectorError> {
    self.cell.upgrade().filter(|cell| cell.belongs_to(ctx)).ok_or(EffectorError::NotReady)
  }
}

impl<S, M: 'static> Clone for StateSourcedEffector<S, M> {
  fn clone(&self) -> Self {
    Self { cell: self.cell.clone() }
  }
}
