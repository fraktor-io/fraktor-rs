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
use core::{marker::PhantomData, num::NonZeroU64};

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

/// Persists the events of an aggregate that is an ordinary typed behavior, except that its signal
/// handler cannot change the behavior.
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
/// write wait in the order of arrival. When too many commands wait, the newest one is published as
/// [`Dropped`](fraktor_actor_typed::eventstream::Dropped), as Pekko's default
/// `StashOverflowStrategy.Drop` does (`StashManagement.scala:59-70`).
///
/// # Signals
///
/// A signal reaches the behavior at once, also during a write. Only events change the state, so a
/// signal handler returns `same`, `unhandled`, or `stopped`, as Pekko's returns no behavior
/// (`EventSourcedBehavior.scala:149`). Any other behavior fails the aggregate with
/// [`EffectorError::ChangedBySignal`]. `stopped` stops the aggregate after the write and the
/// commands that wait then, as a `PoisonPill` does, and later commands are unhandled. During
/// recovery, signals other than `PreRestart` and `PostStop` wait, and reach the first behavior
/// before the commands do.
///
/// To change the state when another actor ends, send the aggregate a command, and persist an event
/// from its handler:
///
/// ```
/// use fraktor_actor_typed::{
///   actor_ref::ActorRef,
///   behavior::{Behavior, Behaviors, Signal},
///   context::ActorContext,
/// };
/// use fraktor_persistence_typed::EventSourcedEffector;
///
/// struct WorkerLost;
/// struct NoteLostWorker;
///
/// fn pool(
///   workers: u32,
///   worker: ActorRef<()>,
///   effector: EventSourcedEffector<u32, WorkerLost, NoteLostWorker>,
/// ) -> Behavior<NoteLostWorker> {
///   let watched = worker.clone();
///   Behaviors::try_receive_with_signal(
///     move |ctx: &mut dyn ActorContext<NoteLostWorker>, NoteLostWorker| {
///       let (worker, next) = (worker.clone(), effector.clone());
///       effector.persist_event(ctx, WorkerLost, move |_, WorkerLost| Ok(pool(workers - 1, worker, next)))
///     },
///     move |ctx: &mut dyn ActorContext<NoteLostWorker>, signal: &Signal| {
///       if signal.terminated().is_some_and(|terminated| terminated.actor_ref() == &watched) {
///         ctx.self_ref().tell(NoteLostWorker);
///         return Ok(Behaviors::same());
///       }
///       Ok(Behaviors::unhandled())
///     },
///   )
/// }
/// ```
///
/// # A stash of the aggregate
///
/// The aggregate can keep commands in a [`StashBuffer`](fraktor_actor_typed::stash::StashBuffer) of
/// its own. Inside the effector, an unstash returns before the behavior handles a message. The next
/// message leaves the stash when the one before has been handled or its events are stored, as in
/// Pekko's `Effect.unstashAll` (`StashManagement.scala:77-105`, `Running.scala:831-833`). It then
/// reaches the behavior that is in place, before the commands that arrived during a write. A message
/// that is stashed again waits for the next unstash. When a behavior unstashes while an earlier
/// unstash still has messages to take, the new one goes first, and the earlier one then takes at
/// most the messages that the stash held at that time. The messages count against the capacity of
/// the stash until they leave it, and pass through the `wrap` of `unstash` only then.
///
/// # Interceptors inside the aggregate
///
/// `on_recovered` can return a behavior inside interceptors, such as `Behaviors::supervise`. They
/// stay when a callback returns the next behavior, and a supervisor there also handles a failing
/// callback.
///
/// A supervisor there cannot restart the aggregate yet. The behavior would start again with the state
/// of the last recovery, without the events stored since. When a supervisor decides to restart, the
/// aggregate fails with [`EffectorError::RestartInside`] instead, before the restart does anything.
/// Put a supervisor that restarts around the whole effector. It recovers from the journal again, as
/// in Pekko, which has no supervisor inside a persistent actor (`EventSourcedBehaviorImpl.scala:190-253`).
///
/// A supervisor can resume after a handler failed, because a handler has not changed the state. It
/// cannot resume after a callback failed. The journal has stored the events then, but only the
/// callback returns a behavior that knows them. The aggregate fails, and a supervisor inside the
/// effector gets the failure first. Pekko applies the events to the state before it runs a side effect
/// (`Running.scala:797-833, 1009-1041`).
///
/// # Stops and failures
///
/// Commands that still wait when the aggregate stops are discarded without a report, as in Pekko
/// (`EventSourcedBehaviorImpl.scala:237-242`). Only when a handler or a callback returns `stopped`
/// does the oldest of them go to dead letters, or the next message of an unstash that has not ended.
/// The same goes for the messages in a stash of the aggregate. A restart discards them too, as in Pekko when a
/// supervisor around the whole behavior restarts it. Pekko keeps them when its own
/// `onPersistFailure` strategy restarts the actor, which has no counterpart here yet.
///
/// A failed recovery, a failed or rejected write, and a crash of the child fail the aggregate with
/// [`EffectorError`]. Supervise the aggregate with a restart to recover it; a resume cannot, and the
/// aggregate then discards every later command. That actor and its child stay alive until something
/// stops them.
///
/// The aggregate also fails when a message leaves a stash but cannot reach the behavior that asked
/// for it, for example because an interceptor does not pass the turn on. The message then stays in
/// the stash. That failure is a plain [`ActorError`] and not an [`EffectorError`].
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
      let cell = Arc::new(EffectorCell::new(config.persistence.stash_capacity.map_or(u64::MAX, NonZeroU64::get)));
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
