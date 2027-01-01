// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The context of a typed actor.

use alloc::{boxed::Box, sync::Arc, vec::Vec};
use core::{
  any::{Any, TypeId},
  convert::Infallible,
  error::Error,
  fmt,
  future::Future,
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef as ClassicActorRef;
use fraktor_actor_kernel::kernel::actor::error::ActorCreationError;
use fraktor_actor_kernel::kernel::actor::scheduler::{Cancellable, TaskExecutor};
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::ActorContext as ClassicActorContext;
use fraktor_actor_kernel::kernel::actor::Props as ClassicProps;
use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::pattern::StatusReply;
use fraktor_actor_port::execution_host;

use crate::{
  actor_ref::ActorRef,
  actor_system::ActorSystemView,
  actor_system::RestartStashCapacity,
  behavior::{Behavior, PartialReceive, Signal},
  context::{AskRequest, ChildBehavior, EffectorScope, PipeToSelfRequest, PipedFailure, ScheduleOncePayload},
  internal::{
    adapter::carried::{CarriedMessage, ErasedCarriedMessage},
    context::{erased::ErasedActorContext, TypedScheduleOncePayload},
    supervision::SupervisorSignal,
  },
  logging::ActorLogger,
  props::Props,
  timer::TimerScheduler,
};
use core::any;

/// Erased message adapter function (`U -> T`).
pub type ErasedMessageAdapter<T> = Arc<dyn Fn(Box<dyn Any + Send>) -> T + Send + Sync>;

/// What a behavior can ask of the actor that runs it.
///
/// Mirrors `org.apache.pekko.actor.typed.scaladsl.ActorContext` (and
/// `TypedActorContext`). Pekko has a Scala and a Java view of the context;
/// fraktor has one. The actor that runs the behavior provides the context: the
/// kernel-backed actor in a running system, and the stubbed context of the
/// test kit in a synchronous test.
///
/// The operations whose Pekko signature is generic in the type of another
/// actor (`spawn`, `stop`, `watch`, …) take that actor with its type erased,
/// so that a behavior can hold the context as `&mut dyn ActorContext<T>`. A
/// behavior calls the typed operations of `dyn ActorContext<T>` instead,
/// which erase the type and call these.
pub trait ActorContext<T: 'static> {
  /// Returns the reference of the actor that runs the behavior.
  ///
  /// Mirrors `ActorContext.self`.
  fn self_ref(&self) -> ActorRef<T>;

  /// Returns the actor system this actor belongs to.
  ///
  /// Mirrors `ActorContext.system` (`scaladsl/ActorContext.scala:81`).
  ///
  /// # Panics
  ///
  /// Panics on context implementations that do not yet expose an actor
  /// system view, and when the typed adapter of a classic system could not be
  /// created, with the failure that
  /// [`to_typed`](crate::adapter::classic::ClassicActorSystemOps::to_typed)
  /// returns, as Pekko throws it from `context.system`.
  fn system(&self) -> &dyn ActorSystemView {
    panic!("ActorContext::system is not implemented for this context")
  }

  /// Returns the dispatcher of this actor, as an execution context.
  ///
  /// Mirrors `ActorContext.executionContext`
  /// (`scaladsl/ActorContext.scala:234-241`), which is the dispatcher of the
  /// classic context (`internal/adapter/ActorContextAdapter.scala:138`). It
  /// runs asynchronous tasks for the actor, and any thread may hand it one. A
  /// task runs beside the actor, not in one of its turns: it may run while the
  /// actor handles a message, and after the actor has stopped.
  fn execution_context(&self) -> Arc<dyn TaskExecutor>;

  /// Returns the behavior the actor runs now.
  ///
  /// Mirrors `ActorContextImpl.currentBehavior`; a stash that unstashes with
  /// `same` continues with it.
  fn current_behavior(&self) -> Behavior<T>;

  /// Records that the behavior left `message` unhandled.
  ///
  /// Mirrors `ActorContextImpl.onUnhandled`.
  fn on_unhandled(&mut self, message: T);

  /// Gives `message`, which no function of the user has taken, to the actor.
  ///
  /// Not for applications. A running actor drops it once the handling is over,
  /// so that a panic of the drop fails neither the behavior nor its supervisors:
  /// Pekko only forgets the message (`ActorCell.scala:578`). The default drops
  /// it at once.
  #[doc(hidden)]
  fn discard_message(&mut self, message: T) {
    drop(message);
  }

  /// Records that a behavior left a message unhandled after consuming it by
  /// value, so the context has no payload to record.
  ///
  /// Mirrors `ActorContextImpl.onUnhandled` as `delegate` calls it when the
  /// delegator returns `Behaviors.unhandled`
  /// (`ActorContextImpl.scala:217-228`). Pekko still holds the message there;
  /// a delegator in fraktor takes it by value, so the actor publishes an
  /// `UnhandledMessage` with an empty typed envelope, as `ActorAdapter`
  /// does (#548).
  ///
  /// To keep the payload, return the message unconsumed instead: a
  /// `receive_partial` handler that answers `PartialReceive::Unhandled(msg)`,
  /// or `Behaviors::empty()`, has it recorded through
  /// [`on_unhandled`](ActorContext::on_unhandled).
  fn on_unhandled_empty(&mut self);

  /// Sends `message`, which the actor will not handle, to the dead letters of
  /// its system.
  ///
  /// Mirrors sending a `DeadLetter` to `system.deadLetters`, as a stash does
  /// with the rest of its messages when the behavior stops while unstashing.
  fn send_to_dead_letters(&mut self, message: T);

  /// Returns the children of the actor, ordered by name.
  ///
  /// Mirrors `ActorContext.children`. A child that has been asked to stop
  /// stays among them until the actor has learned that it stopped.
  fn children(&self) -> Vec<ActorRef<Infallible>>;

  /// Returns the child named `name`, if the actor has one.
  ///
  /// Mirrors `ActorContext.child`.
  fn child(&self, name: &str) -> Option<ActorRef<Infallible>>;

  /// Spawns a child actor that runs `behavior` with `props`, named `name` or,
  /// without a name, under a name the context generates, and returns its
  /// reference.
  ///
  /// Behaviors call [`spawn`](#method.spawn),
  /// [`spawn_with_props`](#method.spawn_with_props),
  /// [`spawn_anonymous`](#method.spawn_anonymous), or
  /// [`spawn_anonymous_with_props`](#method.spawn_anonymous_with_props), which
  /// erase the child's message type and give its reference back typed.
  ///
  /// # Panics
  ///
  /// Panics when `name` is the name of another child, as Pekko throws
  /// `InvalidActorNameException`. The returned reference panics when it is
  /// told a message that is not of the child's message type.
  fn spawn_child(&mut self, behavior: ChildBehavior, name: Option<&str>, props: Props)
    -> ActorRef<Box<dyn Any + Send>>;

  /// Starts a classic child of this actor that `props` describe, under
  /// `name` or under a name the kernel generates, or answers `None` when no
  /// kernel actor runs the behavior, as in the test kit.
  ///
  /// Mirrors `ActorContextAdapter.toClassic(ctx).actorOf(props)` and
  /// `actorOf(props, name)`. The child is supervised by this actor's
  /// strategy, which decides a classic child's failure with the classic
  /// default decider. Behaviors call `TypedActorContextOps::actor_of` of the
  /// `adapter` module.
  fn classic_actor_of(
    &mut self,
    _props: ClassicProps,
    _name: Option<&str>,
  ) -> Option<Result<ClassicActorRef, ActorCreationError>> {
    None
  }

  /// Lends the kernel's context of this actor to `use_classic`, and answers
  /// whether a kernel actor runs the behavior, which the test kit's context
  /// does not.
  ///
  /// Mirrors `ActorContextAdapter.toClassic`. The kernel lends its context
  /// only for the delivery the actor is handling, so the context is lent to a
  /// function instead of being returned. Behaviors call
  /// `TypedActorContextOps::to_classic` of the `adapter` module.
  fn lend_classic(&mut self, _use_classic: &mut dyn FnMut(&mut ClassicActorContext<'_>)) -> bool {
    false
  }

  /// Stops `child`, a child of this actor.
  ///
  /// Behaviors call [`stop`](#method.stop).
  ///
  /// # Panics
  ///
  /// Panics when `child` is not a child of this actor, as Pekko throws
  /// `IllegalArgumentException`.
  fn stop_child(&mut self, child: &ActorRef<Infallible>);

  /// Watches `other`, to be signalled with `Terminated` when it stops.
  ///
  /// Behaviors call [`watch`](#method.watch).
  fn watch_ref(&mut self, other: &ActorRef<Infallible>);

  /// Stops watching `other`.
  ///
  /// Behaviors call [`unwatch`](#method.unwatch).
  fn unwatch_ref(&mut self, other: &ActorRef<Infallible>);

  /// Watches `other`, to be sent `message` when it stops.
  ///
  /// Behaviors call [`watch_with`](#method.watch_with).
  fn watch_ref_with(&mut self, other: &ActorRef<Infallible>, message: T)
  where
    T: PartialEq;

  /// Watches `other` as [`watch_ref_with`](Self::watch_ref_with) does,
  /// rendering `message` by its `Debug` value when a second registration
  /// fails.
  ///
  /// Behaviors call [`watch_with_debug`](#method.watch_with_debug). A context
  /// that renders no failure text watches as `watch_ref_with` does.
  fn watch_ref_with_debug(&mut self, other: &ActorRef<Infallible>, message: T)
  where
    T: PartialEq + fmt::Debug,
  {
    self.watch_ref_with(other, message);
  }

  /// Watches `other`, to be sent `message` of a type without an equality when
  /// it stops.
  ///
  /// Behaviors call [`watch_with_any`](#method.watch_with_any).
  fn watch_ref_with_any(&mut self, other: &ActorRef<Infallible>, message: T);

  /// Sends `message` to this actor once no other message has been received
  /// for `timeout`, and again after each such period, until the timeout is
  /// set anew or cancelled.
  ///
  /// Mirrors `ActorContext.setReceiveTimeout` (`scaladsl/ActorContext.scala:213`).
  /// The timeout starts anew with each received message. A second call
  /// replaces the timeout and the message. The message is read when the
  /// timeout is handled, so a timeout already due when a new message is set
  /// delivers the new one.
  fn set_receive_timeout(&mut self, timeout: Duration, message: T)
  where
    T: Clone + Send + Sync;

  /// Stops sending the receive timeout message.
  ///
  /// Mirrors `ActorContext.cancelReceiveTimeout`
  /// (`scaladsl/ActorContext.scala:221`). A timeout that was already due is
  /// discarded when the actor reaches it, as `ActorAdapter` discards it
  /// (`ActorAdapter.scala:102-107`).
  fn cancel_receive_timeout(&mut self);

  /// Returns the actor-specific logger.
  ///
  /// Mirrors `ActorContext.log`. Must only be called from the actor's current
  /// message or signal processing execution.
  fn log(&self) -> &dyn ActorLogger;

  /// Replaces the logger name for this actor.
  ///
  /// Mirrors `ActorContext.setLoggerName`.
  fn set_logger_name(&mut self, name: &str);

  /// Keeps `behavior` as the behavior of the actor should the message a
  /// stash hands it now fail, unless an unstash further out already keeps
  /// one, and answers whether it kept it.
  ///
  /// Mirrors the behavior Pekko's `UnstashException` carries out of
  /// `StashBufferImpl.unstash`, which `ActorAdapter` installs before it
  /// rethrows the cause, so that `PreRestart` and `PostStop` reach the
  /// behavior that failed, past every interceptor around it. The outermost
  /// unstash wraps the failure last, so its behavior is the one installed. A
  /// typed actor cannot catch the panic without `std`, so a stash keeps the
  /// behavior before the message and calls
  /// [`forget_behavior_on_failure`](Self::forget_behavior_on_failure) once the
  /// message is handled. A context with no actor behind it, such as the
  /// stubbed one of the test kit, keeps nothing.
  fn keep_behavior_on_failure(&mut self, _behavior: &Behavior<T>) -> bool {
    false
  }

  /// Forgets the behavior [`keep_behavior_on_failure`](Self::keep_behavior_on_failure)
  /// kept.
  fn forget_behavior_on_failure(&mut self) {}

  /// Takes and clears the behavior kept by
  /// [`keep_behavior_on_failure`](Self::keep_behavior_on_failure), if any.
  fn take_behavior_on_failure(&mut self) -> Option<Behavior<T>> {
    None
  }

  /// Cancels every active timer registered on this actor.
  fn cancel_all_timers(&mut self) {}

  /// Returns the monotonic elapsed time used for supervision windows and backoff.
  fn now_monotonic(&self) -> Duration {
    Duration::ZERO
  }

  /// Publishes a [`Dropped`](fraktor_actor_kernel::kernel::actor::Dropped) event
  /// carrying `message`, which `reason` says why the actor discarded.
  ///
  /// A supervisor publishes it for a message or signal a full restart stash
  /// discards, as Pekko's `AbstractSupervisor.dropped` does.
  fn publish_dropped(&mut self, _message: Message, _reason: &str) {}

  /// Schedules an internal [`SupervisorSignal`] to be delivered to this actor
  /// after `delay`.
  #[doc(hidden)]
  fn schedule_supervisor_signal(&mut self, delay: Duration, signal: SupervisorSignal) -> Arc<dyn Cancellable>;

  /// Returns the default stash capacity used while a supervisor waits for
  /// children to stop or backoff to elapse.
  fn restart_stash_capacity(&self) -> usize {
    RestartStashCapacity::default().get()
  }

  /// Returns the scope that says whether this actor runs inside an effector.
  ///
  /// Only for `EventSourcedEffector` of `fraktor-persistence-typed-kernel`. It lives on the context because a
  /// supervisor and a stash can be anywhere inside the behavior, also behind an interceptor that
  /// changes the message type. Only a supervisor that has decided to restart and a stash that unstashes
  /// ask for it, so a message costs an ordinary actor nothing.
  #[doc(hidden)]
  fn effector_scope(&mut self) -> Option<&mut EffectorScope> {
    None
  }

  /// Returns a [`TimerScheduler`] for this actor.
  ///
  /// Mirrors `ActorContextImpl.mkTimer`, called by
  /// [`Behaviors::with_timers`](crate::behavior::Behaviors::with_timers).
  fn timer_scheduler(&mut self) -> TimerScheduler<T>
  where
    T: Clone + Send + Sync;

  /// Schedules `message` to be sent to `target` after `delay`.
  ///
  /// Behaviors call [`schedule_once`](#method.schedule_once).
  fn schedule_once_erased(
    &mut self,
    delay: Duration,
    target: &ActorRef<Infallible>,
    payload: Box<dyn ScheduleOncePayload>,
  ) -> Arc<dyn Cancellable>;

  /// Spawns a message adapter child actor with its input type erased.
  ///
  /// Behaviors call [`spawn_message_adapter`](#method.spawn_message_adapter)
  /// or [`spawn_message_adapter_named`](#method.spawn_message_adapter_named).
  fn spawn_message_adapter_erased(
    &mut self,
    adapt: ErasedMessageAdapter<T>,
    name: Option<&str>,
  ) -> ActorRef<Box<dyn Any + Send>>;

  /// Registers a message adapter for `message_type` and returns the shared
  /// adapter reference.
  ///
  /// Behaviors call [`message_adapter`](#method.message_adapter).
  fn message_adapter_erased(
    &mut self,
    message_type: TypeId,
    message_type_name: &'static str,
    adapt: ErasedMessageAdapter<T>,
  ) -> ActorRef<Box<dyn Any + Send>>;

  /// Initiates an `ask` request with erased request and response types.
  ///
  /// Behaviors call [`ask`](#method.ask).
  fn ask_erased(&mut self, request: AskRequest<T>);

  /// Pipes the future of `request` to this actor.
  ///
  /// Behaviors call [`pipe_to_self`](#method.pipe_to_self).
  fn pipe_to_self_erased(&mut self, request: PipeToSelfRequest<T>);

  /// Returns this context as an [`ErasedActorContext`] so interceptors whose
  /// outer and inner message types differ can present a typed view to their
  /// nested behavior.
  #[doc(hidden)]
  fn as_erased_context(&mut self) -> Option<&mut dyn ErasedActorContext> {
    None
  }
}

impl<T: 'static> dyn ActorContext<T> + '_ {
  /// Spawns a child actor named `name` that runs `behavior`.
  ///
  /// Mirrors `ActorContext.spawn`.
  ///
  /// # Panics
  ///
  /// Panics when `name` is the name of another child.
  pub fn spawn<U: Send + 'static>(&mut self, behavior: Behavior<U>, name: &str) -> ActorRef<U> {
    self.spawn_with_props(behavior, name, Props::empty())
  }

  /// Spawns a child actor named `name` that runs `behavior` configured with
  /// `props`.
  ///
  /// Mirrors `ActorContext.spawn(behavior, name, props)`.
  ///
  /// # Panics
  ///
  /// Panics when `name` is the name of another child.
  pub fn spawn_with_props<U: Send + 'static>(
    &mut self,
    behavior: Behavior<U>,
    name: &str,
    props: impl Into<Props>,
  ) -> ActorRef<U> {
    self.spawn_child(ChildBehavior::new(behavior), Some(name), props.into()).typed_child()
  }

  /// Spawns a child actor that runs `behavior`, under a name the context
  /// generates.
  ///
  /// Mirrors `ActorContext.spawnAnonymous`.
  pub fn spawn_anonymous<U: Send + 'static>(&mut self, behavior: Behavior<U>) -> ActorRef<U> {
    self.spawn_anonymous_with_props(behavior, Props::empty())
  }

  /// Spawns a child actor that runs `behavior` configured with `props`, under
  /// a name the context generates.
  ///
  /// Mirrors `ActorContext.spawnAnonymous(behavior, props)`.
  pub fn spawn_anonymous_with_props<U: Send + 'static>(
    &mut self,
    behavior: Behavior<U>,
    props: impl Into<Props>,
  ) -> ActorRef<U> {
    self.spawn_child(ChildBehavior::new(behavior), None, props.into()).typed_child()
  }

  /// Delegates handling of `msg` to `delegator` and returns the resulting
  /// behavior.
  ///
  /// Mirrors `ActorContext.delegate` (`scaladsl/ActorContext.scala:152`,
  /// `ActorContextImpl.scala:217-228`), and handles `msg` as
  /// [`try_delegate`](#method.try_delegate) does.
  ///
  /// Pekko publishes the original message when the delegator returns
  /// `Behaviors.unhandled`. A delegator here takes `msg` by value, so when it
  /// consumes `msg` and then returns `Behaviors::unhandled()`, the
  /// `UnhandledMessage` carries no payload (#548). To keep the payload,
  /// return the message unconsumed: answer `PartialReceive::Unhandled(msg)`
  /// from a `receive_partial` handler, or use `Behaviors::empty()`.
  ///
  /// # Panics
  ///
  /// Raises the [`ActorError`] that starting `delegator` or interpreting
  /// `msg` returns, as the panic payload, through the execution host,
  /// matching Pekko's throwing `Behavior.start` and
  /// `Behavior.interpretMessage`. On a host that unwinds, the supervisor
  /// receives that same error, so `on_failure::<E>` matches the type `E` the
  /// delegator failed with. A host that cannot unwind raises a panic of its
  /// own instead; [`try_delegate`](#method.try_delegate) returns the error to
  /// the caller on every host.
  pub fn delegate(&mut self, delegator: Behavior<T>, msg: T) -> Behavior<T> {
    self.try_delegate(delegator, msg).unwrap_or_else(|error| execution_host().resume(Box::new(error)))
  }

  /// Delegates handling of `msg` to `delegator` and returns the resulting
  /// behavior, or the [`ActorError`] that starting `delegator` or
  /// interpreting `msg` returns.
  ///
  /// The fallible form of [`delegate`](#method.delegate), for a behavior
  /// built with `Behaviors::try_receive` and its kin. Starts `delegator`,
  /// interprets `msg` against it (using [`Behavior::interpret_signal`] when
  /// `msg` is a [`Signal`], or [`Behavior::interpret_message`] otherwise),
  /// and maps `Behaviors::same` to the started `delegator` and an unhandled
  /// `msg` to publishing an unhandled message event and returning the started
  /// `delegator`. When `msg` was returned unconsumed (for a [`Signal`],
  /// `Behaviors::empty`, or a declining partial handler), it is recorded with
  /// its payload via [`on_unhandled`](ActorContext::on_unhandled); when the
  /// delegator consumed `msg` by value before returning `Behaviors::unhandled`,
  /// it is recorded without its payload via
  /// [`on_unhandled_empty`](ActorContext::on_unhandled_empty). Any other
  /// resulting behavior is returned as-is.
  ///
  /// # Errors
  ///
  /// Returns the error that starting `delegator` or interpreting `msg`
  /// returns. It is a
  /// [`BehaviorProtocolError`](crate::behavior::error::BehaviorProtocolError)
  /// when `delegator` is `Behaviors::same` or `Behaviors::unhandled`, or starts
  /// as one of them, because neither can handle `msg`.
  ///
  /// # Panics
  ///
  /// Never panics in practice: the only check is that `msg`, which this
  /// function owns, is still there.
  pub fn try_delegate(&mut self, delegator: Behavior<T>, msg: T) -> Result<Behavior<T>, ActorError> {
    let started = delegator.start(self)?;
    let mut unconsumed = Some(msg);
    let interpreted = if let Some(signal) = unconsumed.as_ref().and_then(|m| (m as &dyn Any).downcast_ref::<Signal>()) {
      started.interpret_signal(self, signal).map(PartialReceive::Handled)
    } else {
      let msg = unconsumed.take().expect("unconsumed message present");
      started.interpret_message(self, msg)
    }?;
    Ok(match interpreted {
      | PartialReceive::Unhandled(message) => {
        self.on_unhandled(message);
        started
      },
      | PartialReceive::Handled(next) if next.is_same() => started,
      | PartialReceive::Handled(next) if next.is_unhandled() => {
        match unconsumed.take() {
          | Some(msg) => self.on_unhandled(msg),
          | None => self.on_unhandled_empty(),
        }
        started
      },
      | PartialReceive::Handled(next) => next,
    })
  }

  /// Stops `child`, a child of this actor.
  ///
  /// Mirrors `ActorContext.stop`.
  ///
  /// # Panics
  ///
  /// Panics when `child` is not a child of this actor.
  pub fn stop<U: 'static>(&mut self, child: &ActorRef<U>) {
    self.stop_child(&child.to_nothing());
  }

  /// Watches `other`, to be signalled with `Terminated` when it stops.
  ///
  /// Mirrors `ActorContext.watch`.
  pub fn watch<U: 'static>(&mut self, other: &ActorRef<U>) {
    self.watch_ref(&other.to_nothing());
  }

  /// Stops watching `other`.
  ///
  /// Mirrors `ActorContext.unwatch`.
  pub fn unwatch<U: 'static>(&mut self, other: &ActorRef<U>) {
    self.unwatch_ref(&other.to_nothing());
  }

  /// Watches `other`, to be sent `message` when it stops.
  ///
  /// Mirrors `ActorContext.watchWith`. Watching `other` again with a
  /// message that is not equal to the registered one fails the actor, as
  /// Pekko's `checkWatchingSame` compares the two with `!=`; an equal one
  /// changes nothing.
  pub fn watch_with<U: 'static>(&mut self, other: &ActorRef<U>, message: T)
  where
    T: PartialEq,
  {
    self.watch_ref_with(&other.to_nothing(), message);
  }

  /// Watches `other` as [`watch_with`](#method.watch_with) does, and renders
  /// `message` by its `Debug` value in the failure of a second registration.
  ///
  /// Pekko's `checkWatchingSame` puts the `toString` of the registered and
  /// the new message in the text of its `IllegalStateException`. A message
  /// of `watch_with` is rendered by the name of `T`, which asks nothing of
  /// `T`; this method asks `T: Debug` to render the value.
  ///
  /// # Panics
  ///
  /// Fails the actor as `watch_with` does.
  pub fn watch_with_debug<U: 'static>(&mut self, other: &ActorRef<U>, message: T)
  where
    T: PartialEq + fmt::Debug,
  {
    self.watch_ref_with_debug(&other.to_nothing(), message);
  }

  /// Watches `other` as [`watch_with`](#method.watch_with) does, with a
  /// `message` whose type has no `PartialEq`.
  ///
  /// Mirrors `ActorContext.watchWith` for a class that does not define
  /// `equals`: such an object is equal only to itself. Each value given to this
  /// method is an object of its own, so a second one for `other` fails the
  /// actor until [`unwatch`](#method.unwatch), whatever it holds. Clones of one
  /// kernel `Message` are one object: an actor whose `T` is `Message` repeats a
  /// registration with them. A type with `PartialEq` belongs to `watch_with`,
  /// also one that compares a handle inside it by identity.
  ///
  /// # Panics
  ///
  /// Fails the actor as `watch_with` does, and renders the message by the name
  /// of `T`, or a `Message` by the text of what it carries.
  pub fn watch_with_any<U: 'static>(&mut self, other: &ActorRef<U>, message: T) {
    self.watch_ref_with_any(&other.to_nothing(), message);
  }

  /// Schedules `message` to be sent to `target` after `delay` and returns a
  /// [`Cancellable`] handle.
  ///
  /// Mirrors `ActorContext.scheduleOnce`.
  pub fn schedule_once<U: Send + Sync + 'static>(
    &mut self,
    delay: Duration,
    target: &ActorRef<U>,
    message: U,
  ) -> Arc<dyn Cancellable> {
    self.schedule_once_erased(
      delay,
      &target.to_nothing(),
      Box::new(TypedScheduleOncePayload::new(target.clone(), message)),
    )
  }

  fn downcast_adapter_input<U: Send + 'static>(boxed: Box<dyn Any + Send>) -> U {
    if TypeId::of::<U>() == TypeId::of::<Box<dyn Any + Send>>() {
      let wrapped: Box<dyn Any + Send> = Box::new(boxed);
      *wrapped.downcast::<U>().expect("U is Box<dyn Any + Send>")
    } else {
      match boxed.downcast::<U>() {
        | Ok(msg) => *msg,
        | Err(boxed) => match boxed.downcast::<Message>() {
          | Ok(kernel_msg) => match kernel_msg.downcast_ref::<CarriedMessage<U>>().and_then(CarriedMessage::take) {
            | Some(value) => value,
            | None => StatusReply::retyped(TypeId::of::<U>(), *kernel_msg)
              .try_into_inner::<U>()
              .unwrap_or_else(|other| Self::refuse_adapter_input(other)),
          },
          | Err(other) => Self::refuse_adapter_input(other),
        },
      }
    }
  }

  /// Fails the actor. The drop of `input` runs as the panic unwinds, so a panic of it stays inside.
  fn refuse_adapter_input<V>(input: V) -> ! {
    let _input = DropOneByOne(Some(input));
    panic!("message adapter received unexpected type")
  }

  fn take_carried_adapter_input<U: Send + 'static>(message: Message) -> Result<Box<dyn Any + Send>, Message> {
    if TypeId::of::<U>() == TypeId::of::<Box<dyn Any + Send>>() {
      if let Some(carried) = message.downcast_ref::<ErasedCarriedMessage>() {
        return carried.take().ok_or(message);
      }
    }
    if let Some(carried) = message.downcast_ref::<CarriedMessage<U>>() {
      return carried.take().map(|value| Box::new(value) as Box<dyn Any + Send>).ok_or(message);
    }
    let message = StatusReply::retyped(TypeId::of::<U>(), message);
    message.try_into_inner::<U>().map(|value| Box::new(value) as Box<dyn Any + Send>)
  }

  /// Spawns an anonymous message adapter that transforms incoming `U` messages
  /// into `T` and delivers them to this actor.
  ///
  /// Mirrors `ActorContext.spawnMessageAdapter(f)`.
  pub fn spawn_message_adapter<U: Send + 'static>(
    &mut self,
    f: impl Fn(U) -> T + Send + Sync + 'static,
  ) -> ActorRef<U> {
    let adapt: ErasedMessageAdapter<T> = Arc::new(move |boxed: Box<dyn Any + Send>| {
      let msg = Self::downcast_adapter_input::<U>(boxed);
      f(msg)
    });
    self.spawn_message_adapter_erased(adapt, None).typed()
  }

  /// Spawns a named message adapter that transforms incoming `U` messages into
  /// `T` and delivers them to this actor.
  ///
  /// Mirrors `ActorContext.spawnMessageAdapter(f, name)`.
  pub fn spawn_message_adapter_named<U: Send + 'static>(
    &mut self,
    f: impl Fn(U) -> T + Send + Sync + 'static,
    name: &str,
  ) -> ActorRef<U> {
    let adapt: ErasedMessageAdapter<T> = Arc::new(move |boxed: Box<dyn Any + Send>| {
      let msg = Self::downcast_adapter_input::<U>(boxed);
      f(msg)
    });
    self.spawn_message_adapter_erased(adapt, Some(name)).typed()
  }

  /// Registers a message adapter for `U` and returns an `ActorRef<U>` that
  /// adapts messages in this actor's message processing context.
  ///
  /// Mirrors `ActorContext.messageAdapter`.
  pub fn message_adapter<U: Send + 'static>(&mut self, f: impl Fn(U) -> T + Send + Sync + 'static) -> ActorRef<U> {
    let adapt: ErasedMessageAdapter<T> = Arc::new(move |boxed: Box<dyn Any + Send>| {
      let msg = Self::downcast_adapter_input::<U>(boxed);
      f(msg)
    });
    if let Some(erased) = self.as_erased_context() {
      erased.register_message_adapter_extractor(TypeId::of::<U>(), Self::take_carried_adapter_input::<U>);
    }
    self.message_adapter_erased(TypeId::of::<U>(), any::type_name::<U>(), adapt).typed()
  }

  /// Sends a request created by `create_request` to `target` and adapts the
  /// response, or what failed the ask, into `T` using `map_response`.
  ///
  /// The failure is a [`TimeoutError`] when `target` had already ended or
  /// did not answer in time, a [`NonPositiveAskTimeoutError`] when
  /// `response_timeout` is zero, and the cause of a `Status::failure` that
  /// `target` sent.
  ///
  /// The request is made and sent also when the ask has already failed. A
  /// `create_request` that panics fails this actor, sends nothing, and leaves
  /// nothing for `map_response`.
  ///
  /// Mirrors `ActorContext.ask` (`ActorContextImpl.scala:230-234`,
  /// `AskPattern.scala:140-183`).
  ///
  /// [`TimeoutError`]: fraktor_actor_kernel::kernel::routing::TimeoutError
  /// [`NonPositiveAskTimeoutError`]: fraktor_actor_kernel::kernel::pattern::NonPositiveAskTimeoutError
  pub fn ask<Req: Clone + Send + Sync + 'static, Res: Send + 'static>(
    &mut self,
    target: &ActorRef<Req>,
    response_timeout: Duration,
    create_request: impl FnOnce(ActorRef<Res>) -> Req + Send + 'static,
    map_response: impl Fn(Result<Res, Arc<dyn Error + Send + Sync>>) -> T + Send + Sync + 'static,
  ) {
    self.ask_erased(AskRequest::new(target, response_timeout, create_request, map_response));
  }

  /// Sends a request created by `create_request` to `target` expecting a
  /// [`StatusReply<Res>`], unwrapping a successful reply into `Ok(Res)` and a
  /// failed one into its error. Any other failure of the ask reaches
  /// `map_response` as it is, as in [`ask`](#method.ask).
  ///
  /// Mirrors `ActorContext.askWithStatus` (`ActorContextImpl.scala:236-243`).
  pub fn ask_with_status<Req: Clone + Send + Sync + 'static, Res: Send + 'static>(
    &mut self,
    target: &ActorRef<Req>,
    response_timeout: Duration,
    create_request: impl FnOnce(ActorRef<StatusReply<Res>>) -> Req + Send + 'static,
    map_response: impl Fn(Result<Res, Arc<dyn Error + Send + Sync>>) -> T + Send + Sync + 'static,
  ) {
    self.ask_erased(AskRequest::with_status(target, response_timeout, create_request, map_response));
  }

  /// Sends the result of `future`, adapted by `map_result`, to this actor.
  ///
  /// Mirrors `ActorContext.pipeToSelf` (`scaladsl/ActorContext.scala:331-338`,
  /// `ActorContextImpl.scala:280-294`). Pekko's `Try[Value]` is the
  /// `Result<V, E>` of the future.
  ///
  /// Where it is called: the context is lent to the behavior only while the
  /// actor handles a message or a signal or runs a `setup`, so this method is
  /// called there, not from another thread as Pekko allows
  /// (`docs/pekko-differences/2468-pipe-to-self-call-site.yaml`). Where the
  /// future completes: on any thread. The future is polled once here, so a
  /// future that is already ready delivers its result ahead of a message the
  /// actor sends itself afterwards. Each later poll runs as an independent
  /// task on this actor's own dispatcher via [`DetachedFuture`], and the poll
  /// that finds the result sends the `AdaptMessage` directly. When the
  /// dispatcher runs tasks on the caller's stack, the poll and drop take the
  /// system's detour so a source waking or dropping its waker under a lock
  /// never waits for that lock on its own stack
  /// (`docs/pekko-differences/2684-poll-beside-the-wake.yaml`).
  ///
  /// `map_result` runs inside this actor when it receives the `AdaptMessage`,
  /// so a `map_result` that panics fails the actor with
  /// `MessageAdaptionFailure` under its supervision. A result that arrives
  /// after the actor stopped goes to dead letters, and `map_result` does not
  /// run.
  ///
  /// A `future` that panics, or whose dispatcher refuses a poll
  /// (`Dispatcher.scala:103-118`), does not fail this actor or panic the
  /// waking thread: `map_result` receives [`PipedFailure::Panicked`], and
  /// other piped futures go on.
  ///
  /// When a system with dispatcher threads terminates, a pending future goes
  /// on until it completes and its result goes to dead letters, as in Pekko
  /// (`AbstractDispatcher.scala:142,208-262`). On a system without threads,
  /// dropping the system releases waiting futures so nothing leaks or drops
  /// on a waker's stack later.
  ///
  /// Ordering note (`docs/pekko-differences/2684-pipe-to-self-completion-order.yaml`):
  /// because a Rust future signals readiness by `wake` rather than a
  /// completion callback, two pending futures completed in sequence by one
  /// thread, or a pending future completed just before telling the actor a
  /// message, may be handled by the actor in either order.
  ///
  /// [`DetachedFuture`]: fraktor_actor_kernel::kernel::pattern::detached::DetachedFuture
  pub fn pipe_to_self<V: Send + 'static, E: Send + 'static>(
    &mut self,
    future: impl Future<Output = Result<V, E>> + Send + 'static,
    map_result: impl FnOnce(Result<V, PipedFailure<E>>) -> T + Send + 'static,
  ) {
    self.pipe_to_self_erased(PipeToSelfRequest::new(future, map_result));
  }
}
