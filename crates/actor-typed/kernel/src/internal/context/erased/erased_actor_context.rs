// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A context whose messages are erased, for starting a child of an unknown
//! message type.

use alloc::{boxed::Box, sync::Arc, vec::Vec};
use core::{
  any::{Any, TypeId},
  convert::Infallible,
  fmt,
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef as ClassicActorRef;
use fraktor_actor_kernel::kernel::actor::error::ActorCreationError;
use fraktor_actor_kernel::kernel::actor::scheduler::{Cancellable, TaskExecutor};
use fraktor_actor_kernel::kernel::actor::ActorContext as ClassicActorContext;
use fraktor_actor_kernel::kernel::actor::Props as ClassicProps;
use fraktor_actor_kernel::kernel::message::Message;

use crate::{
  actor_ref::ActorRef,
  actor_system::ActorSystemView,
  context::{AskRequest, ChildBehavior, EffectorScope, ErasedMessageAdapter, PipeToSelfRequest, ScheduleOncePayload},
  internal::{supervision::SupervisorSignal, timer::TimerSchedulerImpl},
  logging::ActorLogger,
  props::Props,
};

/// The context of an actor whose message type the context does not know.
///
/// A context that spawns a child through
/// [`ActorContext::spawn_child`](crate::context::ActorContext::spawn_child)
/// gets the child's behavior with its message type erased. To start the child
/// at once, as Pekko's `StubbedActorContext.spawn` does
/// (`StubbedActorContext.scala:115-129`), the context gives the child this
/// context, and [`ChildBehavior::start`] shows it to the child's behavior as
/// its typed [`ActorContext`](crate::context::ActorContext).
///
/// The operations are those of
/// [`ActorContext`](crate::context::ActorContext) with the messages of the
/// actor boxed. The behavior's current behavior is not asked for: a child
/// that starts runs no behavior yet.
pub trait ErasedActorContext {
  /// Returns the reference of the actor, whose messages are boxed.
  fn self_ref(&self) -> ActorRef<Box<dyn Any + Send>>;

  /// Returns the [`TypeId`] of the root actor's message type when the context
  /// belongs to a kernel actor whose plain reference accepts messages of that
  /// type directly without boxing.
  fn self_message_type(&self) -> Option<TypeId> {
    None
  }

  /// Returns the actor system this actor belongs to.
  fn system(&self) -> &dyn ActorSystemView;

  /// Returns the dispatcher of this actor, as
  /// [`ActorContext::execution_context`](crate::context::ActorContext::execution_context)
  /// does.
  fn execution_context(&self) -> Arc<dyn TaskExecutor>;

  /// Records that the behavior left `message` unhandled.
  fn on_unhandled(&mut self, message: Box<dyn Any + Send>);

  /// Gives the envelope of a message that no function of the user has taken to
  /// the actor, as
  /// [`ActorContext::discard_message`](crate::context::ActorContext::discard_message)
  /// does. The default drops it at once.
  fn discard(&mut self, _message: Message) {}

  /// Records that a behavior left a message unhandled after consuming it by
  /// value, publishing an empty typed envelope as `ActorAdapter` does.
  fn on_unhandled_empty(&mut self);

  /// Sends `message` to the dead letters.
  fn send_to_dead_letters(&mut self, message: Box<dyn Any + Send>);

  /// Returns the children of the actor, ordered by name.
  fn children(&self) -> Vec<ActorRef<Infallible>>;

  /// Returns the child named `name`, if the actor has one.
  fn child(&self, name: &str) -> Option<ActorRef<Infallible>>;

  /// Spawns a child, as
  /// [`ActorContext::spawn_child`](crate::context::ActorContext::spawn_child)
  /// does.
  fn spawn_child(&mut self, behavior: ChildBehavior, name: Option<&str>, props: Props)
    -> ActorRef<Box<dyn Any + Send>>;

  /// Starts a classic child, as
  /// [`ActorContext::classic_actor_of`](crate::context::ActorContext::classic_actor_of)
  /// does, or answers `None` when no kernel actor runs the behavior.
  fn classic_actor_of(
    &mut self,
    _props: ClassicProps,
    _name: Option<&str>,
  ) -> Option<Result<ClassicActorRef, ActorCreationError>> {
    None
  }

  /// Lends the kernel's context, as
  /// [`ActorContext::lend_classic`](crate::context::ActorContext::lend_classic)
  /// does, and answers whether a kernel actor runs the behavior.
  fn lend_classic(&mut self, _use_classic: &mut dyn FnMut(&mut ClassicActorContext<'_>)) -> bool {
    false
  }

  /// Stops `child`, as
  /// [`ActorContext::stop_child`](crate::context::ActorContext::stop_child)
  /// does.
  fn stop_child(&mut self, child: &ActorRef<Infallible>);

  /// Watches `other`.
  fn watch_ref(&mut self, other: &ActorRef<Infallible>);

  /// Stops watching `other`.
  fn unwatch_ref(&mut self, other: &ActorRef<Infallible>);

  /// Watches `other`, to be sent the boxed `message` when it stops.
  fn watch_ref_with(&mut self, other: &ActorRef<Infallible>, message: Box<dyn Any + Send>);

  /// Watches `other` with a boxed `message` and a typed equality comparator.
  fn watch_ref_with_eq(
    &mut self,
    other: &ActorRef<Infallible>,
    message: Box<dyn Any + Send>,
    _eq: fn(&(dyn Any + Send), &(dyn Any + Send)) -> bool,
  ) {
    self.watch_ref_with(other, message);
  }

  /// Watches `other` as [`watch_ref_with_eq`](Self::watch_ref_with_eq)
  /// does, with `describe` rendering the message when a second registration
  /// fails. A context that renders no failure text watches as
  /// `watch_ref_with_eq` does.
  fn watch_ref_with_described(
    &mut self,
    other: &ActorRef<Infallible>,
    message: Box<dyn Any + Send>,
    eq: fn(&(dyn Any + Send), &(dyn Any + Send)) -> bool,
    _describe: fn(Option<&(dyn Any + Send)>, &mut fmt::Formatter<'_>) -> fmt::Result,
  ) {
    self.watch_ref_with_eq(other, message, eq);
  }

  /// Sets the receive timeout of the actor, as
  /// [`ActorContext::set_receive_timeout`](crate::context::ActorContext::set_receive_timeout)
  /// does, with `message` of the calling behavior's type. The actor makes an
  /// owned copy of the message with `clone_message` each time it delivers or
  /// records it.
  fn set_receive_timeout_erased(
    &mut self,
    timeout: Duration,
    message: Arc<dyn Any + Send + Sync>,
    clone_message: fn(&(dyn Any + Send + Sync)) -> Box<dyn Any + Send>,
  );

  /// Cancels the receive timeout of the actor, as
  /// [`ActorContext::cancel_receive_timeout`](crate::context::ActorContext::cancel_receive_timeout)
  /// does.
  fn cancel_receive_timeout(&mut self);

  /// Returns the logger of the actor, as
  /// [`ActorContext::log`](crate::context::ActorContext::log) does.
  fn log(&self) -> &dyn ActorLogger;

  /// Replaces the logger name of the actor, as
  /// [`ActorContext::set_logger_name`](crate::context::ActorContext::set_logger_name)
  /// does.
  fn set_logger_name(&mut self, name: &str);

  /// Returns the timer scheduler of the actor with its message type erased,
  /// as [`ActorContext::timer_scheduler`](crate::context::ActorContext::timer_scheduler)
  /// does. Every scheduler of the actor shares its active timers.
  ///
  /// The scheduled messages are of the actor's message type; the scheduler
  /// makes an owned copy of one with `clone_message` each time it delivers
  /// or records it.
  fn timer_scheduler_erased(
    &mut self,
    clone_message: fn(&(dyn Any + Send + Sync)) -> Box<dyn Any + Send>,
  ) -> Arc<dyn TimerSchedulerImpl<Arc<dyn Any + Send + Sync>>>;

  /// Schedules `message` to be sent to `target` after `delay`.
  fn schedule_once_erased(
    &mut self,
    delay: Duration,
    target: &ActorRef<Infallible>,
    payload: Box<dyn ScheduleOncePayload>,
  ) -> Arc<dyn Cancellable>;

  /// Spawns a message adapter child actor with its input and output types erased.
  fn spawn_message_adapter_erased(
    &mut self,
    adapt: ErasedMessageAdapter<Box<dyn Any + Send>>,
    name: Option<&str>,
  ) -> ActorRef<Box<dyn Any + Send>>;

  /// Registers a message adapter for `message_type` with its output type erased.
  fn message_adapter_erased(
    &mut self,
    message_type: TypeId,
    message_type_name: &'static str,
    adapt: ErasedMessageAdapter<Box<dyn Any + Send>>,
  ) -> ActorRef<Box<dyn Any + Send>>;

  /// Registers an extractor for typed `CarriedMessage<U>` or raw `U` payloads
  /// delivered through resolved or classic-converted `message_adapter` references.
  fn register_message_adapter_extractor(
    &mut self,
    _message_type: TypeId,
    _extract: fn(Message) -> Result<Box<dyn Any + Send>, Message>,
  ) {
  }

  /// Initiates an `ask` request with its target message type erased.
  fn ask_erased(&mut self, request: AskRequest<Box<dyn Any + Send>>);

  /// Pipes the future of `request` to this actor, with its message type
  /// erased.
  fn pipe_to_self_erased(&mut self, request: PipeToSelfRequest<Box<dyn Any + Send>>);

  /// Cancels every active timer on this actor.
  fn cancel_all_timers(&mut self);

  /// Returns the monotonic elapsed time for supervision windows.
  fn now_monotonic(&self) -> Duration;

  /// Schedules an internal [`SupervisorSignal`].
  fn schedule_supervisor_signal(&mut self, delay: Duration, signal: SupervisorSignal) -> Arc<dyn Cancellable>;

  /// Returns whether a heterogeneous (`O != I`) interceptor boundary has been
  /// crossed between the actor's root context and this view.
  fn has_heterogeneous_boundary(&self) -> bool {
    false
  }

  /// Returns the interceptor nesting depth of this context (0 at root).
  fn nesting_depth(&self) -> usize {
    0
  }

  /// Returns the current behavior erased as `Box<dyn Any>` when available.
  fn current_behavior_erased(&self) -> Option<Box<dyn Any>> {
    None
  }

  /// Keeps `behavior` (erased `Behavior<T>`) for failure recovery.
  fn keep_behavior_on_failure_erased(&mut self, _behavior: Box<dyn Any>) -> bool {
    false
  }

  /// Keeps nested `Behavior<I>` layers (tagged with their nesting depth)
  /// together with the re-wrapped outer `Behavior<O>` when interceptors are
  /// active.
  fn keep_nested_behavior_on_failure_erased(
    &mut self,
    _nested_layers: Vec<(usize, Box<dyn Any + Send>)>,
    outer: Box<dyn Any + Send>,
  ) -> bool {
    self.keep_behavior_on_failure_erased(outer)
  }

  /// Returns the nesting depth of the unstash that keeps its behavior for failure recovery, or `None`
  /// when none does.
  ///
  /// The behavior that the unstash ran is that many interceptors below the one of the actor.
  fn kept_behavior_depth(&self) -> Option<usize> {
    None
  }

  /// Forgets any behavior kept for failure recovery. One that is
  /// [tied to a failure](Self::tie_behavior_to_failure) stays.
  fn forget_behavior_on_failure(&mut self) {}

  /// Ties the behavior kept for failure recovery to `failure`, so that the
  /// context can keep another one for another failure.
  fn tie_behavior_to_failure(&mut self, _failure: &Arc<()>) {}

  /// Keeps the behavior that is tied to `failure` for failure recovery again,
  /// in place of any other, or none when `failure` has none.
  fn recall_behavior_of_failure(&mut self, _failure: &Arc<()>) {}

  /// Takes and clears the behavior kept for failure recovery when its runtime
  /// type matches `expected_type`.
  fn take_behavior_on_failure_erased(&mut self, _expected_type: TypeId) -> Option<Box<dyn Any>> {
    None
  }

  /// Takes and clears a nested `Behavior<I>` kept for failure recovery when its
  /// nesting depth and runtime type match `(expected_depth, expected_type)`,
  /// clearing the outer failure behavior slot at the same time.
  fn take_nested_behavior_on_failure_erased(
    &mut self,
    _expected_type: TypeId,
    _expected_depth: usize,
  ) -> Option<Box<dyn Any + Send>> {
    None
  }

  /// Publishes a `Dropped` event for a message discarded by a full supervision stash buffer.
  fn publish_dropped(&mut self, _message: Message, _reason: &str) {}

  /// Returns the default stash capacity used while a supervisor waits for restart.
  fn restart_stash_capacity(&self) -> usize {
    1000
  }

  /// Returns the scope that says whether this actor runs inside an effector.
  fn effector_scope(&mut self) -> Option<&mut EffectorScope> {
    None
  }
}
