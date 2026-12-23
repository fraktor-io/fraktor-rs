// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The handle through which an aggregate persists its events.

use alloc::{
  boxed::Box,
  sync::{Arc, Weak},
  vec,
  vec::Vec,
};
use core::marker::PhantomData;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_typed::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
  context::ActorContext,
};

use crate::{
  internal::{EffectorCell, EffectorHost, EventSourcedStoreActor, StoreMessage},
  EffectorError, EventSourcedEffectorConfig,
};

/// Persists the events of an aggregate that is otherwise an ordinary typed behavior.
///
/// `S` is the aggregate's state, `E` its events and `M` its messages. They only have to be `Send`:
/// the effector moves them and never copies them.
///
/// ```
/// use fraktor_actor_typed::{
///   behavior::{Behavior, Behaviors},
///   context::ActorContext,
/// };
/// use fraktor_persistence_typed::EventSourcedEffector;
///
/// struct Added(u32);
/// struct Add(u32);
///
/// fn counter(total: u32, effector: EventSourcedEffector<u32, Added, Add>) -> Behavior<Add> {
///   Behaviors::try_receive(move |ctx: &mut dyn ActorContext<Add>, Add(amount)| {
///     let next = effector.clone();
///     effector.persist_event(ctx, Added(amount), move |_, Added(amount)| Ok(counter(total + amount, next)))
///   })
/// }
/// ```
///
/// A hidden child actor reads and writes the journal. Commands that arrive during recovery or a
/// write wait in the order of arrival, and so do signals other than `PreRestart` and `PostStop`.
/// When too many commands wait, the newest one is published as
/// [`Dropped`](fraktor_actor_typed::eventstream::Dropped), as Pekko's default
/// `StashOverflowStrategy.Drop` does (`StashManagement.scala:59-70`).
///
/// Commands that still wait when the aggregate stops are discarded without a report, as in Pekko
/// (`EventSourcedBehaviorImpl.scala:237-242`). Only when a handler or a callback returns `stopped`
/// does the oldest of them go to dead letters. A restart discards them too, as in Pekko when a
/// supervisor around the whole behavior restarts it. Pekko keeps them when its own
/// `onPersistFailure` strategy restarts the actor, which has no counterpart here yet.
///
/// A failed recovery, a failed or rejected write, and a crash of the child fail the aggregate with
/// [`EffectorError`]. Supervise the aggregate with a restart to recover it; a resume cannot, and the
/// aggregate then discards every later command.
pub struct EventSourcedEffector<S, E, M: 'static> {
  cell: Weak<EffectorCell<E, M>>,
  store: ActorRef<StoreMessage<E>>,
  _state: PhantomData<fn(S)>,
}

impl<S, E, M> EventSourcedEffector<S, E, M>
where
  S: Send + 'static,
  E: Send + 'static,
  M: Send + 'static,
{
  /// Returns the behavior of an aggregate that recovers first and then runs what `on_recovered`
  /// returns for the recovered state.
  ///
  /// `on_recovered` runs once for each start of the aggregate.
  pub fn behavior<F>(config: EventSourcedEffectorConfig<S, E>, on_recovered: F) -> Behavior<M>
  where
    F: Fn(&mut dyn ActorContext<M>, S, Self) -> Result<Behavior<M>, ActorError> + Send + Sync + 'static,
  {
    let config = Arc::new(config);
    let on_recovered = Arc::new(on_recovered);
    Behaviors::setup(move |ctx: &mut dyn ActorContext<M>| {
      let reply_to = ctx.self_ref().unsafe_upcast();
      let store = ctx.spawn_anonymous(EventSourcedStoreActor::behavior(config.clone(), reply_to));
      ctx.watch(&store);
      let cell = Arc::new(EffectorCell::new(config.persistence.stash_capacity));
      let effector = Self { cell: Arc::downgrade(&cell), store, _state: PhantomData };
      Behavior::from_extensible(Arc::new(EffectorHost::new(cell, effector, on_recovered.clone())))
    })
  }

  /// Persists `event`, and then runs `on_persisted` with it.
  ///
  /// Return the result from the message handler. `on_persisted` runs exactly once, after the journal
  /// has stored the event and before the aggregate handles another command, and returns the next
  /// behavior; `same` keeps the behavior that handled the command. When the journal does not store
  /// the event, `on_persisted` never runs.
  ///
  /// # Errors
  ///
  /// Returns [`EffectorError::NotReady`] when a write is already in flight or the aggregate stopped.
  pub fn persist_event<F>(
    &self,
    ctx: &mut dyn ActorContext<M>,
    event: E,
    on_persisted: F,
  ) -> Result<Behavior<M>, ActorError>
  where
    F: FnOnce(&mut dyn ActorContext<M>, E) -> Result<Behavior<M>, ActorError> + Send + 'static,
  {
    self.persist_events(ctx, vec![event], move |ctx, events| match events.into_iter().next() {
      | Some(event) => on_persisted(ctx, event),
      | None => Err(EffectorError::NotReady.into()),
    })
  }

  /// Persists `events` as one atomic batch, and then runs `on_persisted` with them.
  ///
  /// Works as [`Self::persist_event`]. Without any event nothing is written and `on_persisted` runs
  /// at once.
  ///
  /// # Errors
  ///
  /// Returns [`EffectorError::NotReady`] as [`Self::persist_event`] does, and the error of
  /// `on_persisted` when `events` is empty.
  pub fn persist_events<F>(
    &self,
    ctx: &mut dyn ActorContext<M>,
    events: Vec<E>,
    on_persisted: F,
  ) -> Result<Behavior<M>, ActorError>
  where
    F: FnOnce(&mut dyn ActorContext<M>, Vec<E>) -> Result<Behavior<M>, ActorError> + Send + 'static,
  {
    let cell = self.cell.upgrade().ok_or(EffectorError::NotReady)?;
    if events.is_empty() {
      cell.ensure_ready()?;
      return on_persisted(ctx, events);
    }
    cell.begin_persist(Box::new(on_persisted))?;
    self.store.tell(StoreMessage::Persist(events));
    Ok(Behaviors::same())
  }

  pub(crate) const fn store(&self) -> &ActorRef<StoreMessage<E>> {
    &self.store
  }
}

impl<S, E, M: 'static> Clone for EventSourcedEffector<S, E, M> {
  fn clone(&self) -> Self {
    Self { cell: self.cell.clone(), store: self.store.clone(), _state: PhantomData }
  }
}
