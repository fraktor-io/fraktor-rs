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

//! Behaviors, the signals they receive, and their interception.

mod any_behavior_interceptor;
mod backoff_supervisor_strategy;
mod behavior_interceptor;
mod behaviors;
mod child_failed;
mod death_pact_error;
pub mod error;
mod extensible_behavior;
mod into_message_transformer;
mod message_adaption_failure;
mod message_transformer;
mod partial_receive;
pub mod poison_pill;
mod pre_start_target;
mod receive_target;
mod reentrant_behavior_borrow_error;
mod restart_supervisor_strategy;
mod signal;
mod signal_target;
mod supervise;
mod supervisor_strategy;
mod terminated;

pub use any_behavior_interceptor::AnyBehaviorInterceptor;
pub use backoff_supervisor_strategy::BackoffSupervisorStrategy;
pub use behavior_interceptor::BehaviorInterceptor;
pub use behaviors::Behaviors;
pub use child_failed::ChildFailed;
pub use death_pact_error::DeathPactError;
pub use extensible_behavior::ExtensibleBehavior;
pub use into_message_transformer::IntoMessageTransformer;
pub use message_adaption_failure::MessageAdaptionFailure;
pub use message_transformer::MessageTransformer;
pub use partial_receive::PartialReceive;
pub use pre_start_target::PreStartTarget;
pub use receive_target::ReceiveTarget;
pub use reentrant_behavior_borrow_error::ReentrantBehaviorBorrowError;
pub use restart_supervisor_strategy::RestartSupervisorStrategy;
pub use signal::Signal;
pub use signal_target::SignalTarget;
pub use supervise::Supervise;
pub use supervisor_strategy::SupervisorStrategy;
pub use terminated::Terminated;

use alloc::{boxed::Box, format, string::String, sync::Arc};
use core::{any::Any, fmt, mem};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::drop_one_by_one::{DropOneByOne, FailureChain};
use fraktor_actor_kernel::kernel::UserValue;
use fraktor_actor_port::PanicPayload;
use fraktor_actor_typed_domain::behavior::{BehaviorTag, CanonicalStep};

use crate::{
  behavior::error::BehaviorProtocolError,
  context::ActorContext,
  internal::{
    adapter::carried::CarriedMessage,
    behavior::{
      ErasedInterceptorBehavior, ErasedReceiveBehavior, ErasedStatefulBehavior, PartialAnyReceive,
      TransformMessagesInterceptor,
    },
    supervision::SupervisorSignal,
    UserDrop,
  },
};

/// Builds the behavior a deferred behavior stands for.
type Factory<T> = Arc<dyn Fn(&mut dyn ActorContext<T>) -> Result<Behavior<T>, ActorError> + Send + Sync>;

/// Post-stop callback attached to `Behaviors::stopped_with_post_stop`.
type PostStopCallback = Arc<dyn Fn() + Send + Sync>;

/// How an actor reacts to its next message or signal.
///
/// Mirrors `org.apache.pekko.actor.typed.Behavior`, and the interpreter of its
/// companion object. A behavior is an immutable value. Handling a message or
/// a signal yields the behavior for the next one: `same` keeps the current
/// behavior, `unhandled` keeps it and reports the input as unhandled, and a
/// deferred behavior is replaced by the behavior its factory builds when it
/// is started.
pub struct Behavior<T: 'static> {
  kind: Kind<T>,
}

/// The variants Pekko tells apart by `BehaviorTags`.
///
/// `Receive` is Pekko's `ReceiveBehavior`, an extensible behavior whose
/// function may give an unhandled message back.
///
/// No drop of a behavior panics. A behavior can be the last owner of its values while the code of the
/// user panics or a spawn is refused, and a second panic during that unwind ends the process (#4214).
/// So a variant that holds a value of the user itself guards it. `Receive`, `Stateful` and
/// `Intercepted` guard each of their fields.
enum Kind<T: 'static> {
  Extensible(UserValue<Arc<dyn ExtensibleBehavior<T>>>),
  Receive(Arc<dyn ErasedReceiveBehavior<T>>),
  Stateful(Arc<dyn ErasedStatefulBehavior<T>>),
  Intercepted(Arc<dyn ErasedInterceptorBehavior<T>>),
  Deferred(UserValue<Factory<T>>),
  Empty,
  Ignore,
  Unhandled,
  Same,
  Stopped(DropOneByOne<Option<PostStopCallback>>),
  /// Nobody but the behavior may hold the failure in the end, so it lets go of each value by itself.
  Failed(DropOneByOne<FailureChain<ActorError>>),
}

/// What a behavior is asked to interpret.
enum Input<'a, T: 'static> {
  Message(T),
  Signal(&'a Signal),
}

impl<T: 'static> Behavior<T> {
  /// Wraps a behavior that handles messages and signals itself.
  ///
  /// If the behavior holds mutable state, construct it inside
  /// [`Behaviors::setup`] so each restart creates a fresh instance.
  ///
  /// Mirrors extending `ExtensibleBehavior`.
  pub fn from_extensible(behavior: Arc<dyn ExtensibleBehavior<T>>) -> Self {
    Self { kind: Kind::Extensible(UserValue::new(behavior)) }
  }

  pub(crate) fn stateful(behavior: Arc<dyn ErasedStatefulBehavior<T>>) -> Self {
    Self { kind: Kind::Stateful(behavior) }
  }

  pub(crate) const fn is_stateful(&self) -> bool {
    matches!(self.kind, Kind::Stateful(_))
  }

  pub(crate) fn receive(behavior: Arc<dyn ErasedReceiveBehavior<T>>) -> Self {
    Self { kind: Kind::Receive(behavior) }
  }

  pub(crate) fn intercepted(behavior: Arc<dyn ErasedInterceptorBehavior<T>>) -> Self {
    Self { kind: Kind::Intercepted(behavior) }
  }

  pub(crate) fn deferred(factory: Factory<T>) -> Self {
    Self { kind: Kind::Deferred(UserValue::new(factory)) }
  }

  pub(crate) const fn empty() -> Self {
    Self { kind: Kind::Empty }
  }

  pub(crate) const fn ignore() -> Self {
    Self { kind: Kind::Ignore }
  }

  pub(crate) const fn unhandled() -> Self {
    Self { kind: Kind::Unhandled }
  }

  pub(crate) const fn same() -> Self {
    Self { kind: Kind::Same }
  }

  pub(crate) const fn stopped() -> Self {
    Self { kind: Kind::Stopped(DropOneByOne(None)) }
  }

  pub(crate) fn stopped_with_post_stop(post_stop: PostStopCallback) -> Self {
    Self { kind: Kind::Stopped(DropOneByOne(Some(post_stop))) }
  }

  pub(crate) fn post_stop_callback(&self) -> Option<PostStopCallback> {
    match &self.kind {
      | Kind::Stopped(callback) => callback.0.clone(),
      | _ => None,
    }
  }

  pub(crate) const fn failed(cause: ActorError) -> Self {
    Self { kind: Kind::Failed(DropOneByOne(FailureChain::new(Some(cause)))) }
  }

  /// Returns the cause when a supervisor inside this behavior stopped it because of a failure.
  ///
  /// Not for applications. It is visible only because `fraktor-persistence-typed-kernel` keeps an
  /// aggregate's behavior inside its own. `stopped` lets a write in flight finish, a failure ends the
  /// aggregate at once, and [`is_alive`](Self::is_alive) answers `false` for both.
  #[doc(hidden)]
  pub fn failed_cause(&self) -> Option<&ActorError> {
    match &self.kind {
      | Kind::Failed(cause) => cause.outermost(),
      | _ => None,
    }
  }

  /// Returns whether an actor with this behavior keeps running.
  ///
  /// Mirrors `Behavior.isAlive`.
  pub fn is_alive(&self) -> bool {
    !matches!(self.kind, Kind::Stopped(_) | Kind::Failed(_))
  }

  /// Returns whether this is the `unhandled` behavior.
  ///
  /// Mirrors `Behavior.isUnhandled`.
  pub fn is_unhandled(&self) -> bool {
    matches!(self.kind, Kind::Unhandled)
  }

  /// Returns whether this is the `same` behavior.
  pub fn is_same(&self) -> bool {
    matches!(self.kind, Kind::Same)
  }

  /// Returns the kind of this behavior.
  ///
  /// Mirrors `Behavior._tag`.
  pub(crate) fn tag(&self) -> BehaviorTag {
    match &self.kind {
      | Kind::Extensible(_) | Kind::Receive(_) | Kind::Stateful(_) => BehaviorTag::Extensible,
      | Kind::Intercepted(_) => BehaviorTag::Intercepted,
      | Kind::Deferred(_) => BehaviorTag::Deferred,
      | Kind::Empty => BehaviorTag::Empty,
      | Kind::Ignore => BehaviorTag::Ignore,
      | Kind::Unhandled => BehaviorTag::Unhandled,
      | Kind::Same => BehaviorTag::Same,
      | Kind::Stopped(_) => BehaviorTag::Stopped,
      | Kind::Failed(_) => BehaviorTag::Failed,
    }
  }

  /// Returns whether this behavior is built by a factory when it starts.
  ///
  /// Mirrors `Behavior.isDeferred`.
  pub fn is_deferred(&self) -> bool {
    matches!(self.kind, Kind::Deferred(_))
  }

  /// Returns this behavior when an actor may start with it.
  ///
  /// Mirrors `Behavior.validateAsInitial`.
  ///
  /// # Panics
  ///
  /// Panics for `same` and `unhandled`, which only make sense relative to a
  /// current behavior.
  pub fn validate_as_initial(self) -> Self {
    assert!(!matches!(self.kind, Kind::Same | Kind::Unhandled), "cannot use {self:?} as initial behavior");
    self
  }

  /// Returns why no guardian can start with this behavior, or `None` when one can
  /// (`ActorSystem.scala:305-306`).
  pub(crate) fn initial_refusal(&self) -> Option<String> {
    if matches!(self.kind, Kind::Same | Kind::Unhandled) {
      return Some(format!("cannot use {self:?} as initial behavior"));
    }
    (!self.is_alive()).then(|| format!("the guardian behavior {self:?} has already stopped"))
  }

  /// Resolves this behavior, returned for an input, against `current`.
  ///
  /// Mirrors `Behavior.canonicalize`: `same` and `unhandled` become
  /// `current`, and a deferred behavior is built, with itself as the current
  /// behavior of what it builds.
  ///
  /// # Errors
  ///
  /// Returns [`ActorError`] when a deferred behavior factory fails.
  pub fn canonicalize(self, current: &Behavior<T>, ctx: &mut dyn ActorContext<T>) -> Result<Behavior<T>, ActorError> {
    let mut behavior = self;
    let mut current = current.clone();
    loop {
      match (CanonicalStep::of(behavior.tag()), &behavior.kind) {
        | (CanonicalStep::ReturnCurrent, _) => return Ok(current),
        | (CanonicalStep::Expand, Kind::Deferred(factory)) => {
          let next = factory(ctx);
          mem::replace(&mut current, behavior).release_for(ctx);
          match next {
            | Ok(next) => behavior = next,
            | Err(failure) => {
              current.release_for(ctx);
              return Err(failure);
            },
          }
        },
        | _ => {
          current.release_for(ctx);
          return Ok(behavior);
        },
      }
    }
  }

  /// Transforms incoming messages of type `O` into `T` using `matcher`,
  /// leaving non-matching messages unhandled.
  ///
  /// Mirrors `Behavior.transformMessages`. Signals are not transformed.
  /// Stacking the same [`MessageTransformer`] deduplicates to a single
  /// interceptor; an actor whose stack has a different matcher fails with
  /// [`BehaviorProtocolError::TransformMessagesConflict`].
  #[track_caller]
  pub fn transform_messages<O, F>(self, matcher: F) -> Behavior<O>
  where
    O: Send + 'static,
    T: Send + 'static,
    F: IntoMessageTransformer<O, T>,
  {
    let transformer = matcher.into_message_transformer();
    Behaviors::intercept(move || TransformMessagesInterceptor::new(transformer.clone()), self)
  }

  /// Wraps this behavior in one more supervisor that applies `strategy` to
  /// failures of concrete type `E`.
  ///
  /// Mirrors chaining `SuperviseBehavior.onFailure`:
  /// `supervise(b).on_failure::<A>(s1).on_failure::<B>(s2)` builds the same
  /// supervisors as `supervise(supervise(b).on_failure::<A>(s1)).on_failure::<B>(s2)`,
  /// the first one innermost.
  ///
  /// # Panics
  ///
  /// Panics for `same`, `unhandled`, or a mutable instance supplied directly.
  /// Create mutable state inside [`Behaviors::setup`] to give each restart a fresh instance.
  #[must_use]
  pub fn on_failure<E: Any + Send + Sync + 'static>(self, strategy: impl Into<SupervisorStrategy>) -> Behavior<T>
  where
    T: Send,
  {
    Behaviors::supervise(self).on_failure::<E>(strategy)
  }

  /// Wraps this behavior in one more supervisor that applies `strategy` to
  /// any failure, mirroring chaining `SuperviseBehavior.onFailure[Throwable]`.
  ///
  /// # Panics
  ///
  /// Panics for `same`, `unhandled`, or a mutable instance supplied directly.
  /// Create mutable state inside [`Behaviors::setup`] to give each restart a fresh instance.
  #[must_use]
  pub fn on_failure_any(self, strategy: impl Into<SupervisorStrategy>) -> Behavior<T>
  where
    T: Send,
  {
    Behaviors::supervise(self).on_failure_any(strategy)
  }

  /// Returns whether [`Self::start`] can transform this behavior.
  ///
  /// Only deferred and intercepted behaviors do work in [`Self::start`]; every
  /// other kind is already started and returns itself unchanged.
  pub(crate) const fn needs_start(&self) -> bool {
    matches!(self.kind, Kind::Deferred(_) | Kind::Intercepted(_))
  }

  /// Starts this behavior: builds a deferred behavior, including one nested
  /// in an interceptor.
  ///
  /// Mirrors `Behavior.start`.
  ///
  /// # Errors
  ///
  /// Returns [`ActorError`] when starting a deferred or intercepted behavior
  /// fails.
  pub fn start(self, ctx: &mut dyn ActorContext<T>) -> Result<Behavior<T>, ActorError> {
    match &self.kind {
      | Kind::Deferred(factory) => {
        let next = factory(ctx);
        self.release_for(ctx);
        next?.start(ctx)
      },
      | Kind::Intercepted(behavior) => match behavior.start_nested(ctx)? {
        | Some(replaced) => {
          self.release_for(ctx);
          Ok(replaced)
        },
        | None => Ok(self),
      },
      | _ => Ok(self),
    }
  }

  /// Drops this behavior, each value that the user gave it by itself. `lost` gets each panic. The
  /// values stay while another handle, such as the recipe of the actor, holds the same behavior.
  ///
  /// Pekko leaves them to the garbage collector, where they fail nobody.
  pub(crate) fn release(self, lost: &mut dyn FnMut(PanicPayload)) {
    match self.kind {
      | Kind::Extensible(behavior) => behavior.release(lost),
      | Kind::Receive(behavior) => behavior.release(lost),
      | Kind::Stateful(behavior) => behavior.release(lost),
      | Kind::Intercepted(behavior) => behavior.release(lost),
      | Kind::Deferred(factory) => factory.release(lost),
      | Kind::Stopped(callback) => UserDrop::release(callback.into_inner(), lost),
      | Kind::Failed(causes) => causes.into_iter().for_each(|cause| UserDrop::release(cause, lost)),
      | Kind::Empty | Kind::Ignore | Kind::Unhandled | Kind::Same => {},
    }
  }

  /// Drops this behavior as [`Self::release`] does, and publishes each panic as an `Error` of the
  /// actor of `ctx`.
  pub(crate) fn release_for(self, ctx: &dyn ActorContext<T>) {
    self.release(&mut |payload| UserDrop::publish(ctx.log(), payload));
  }

  /// Lets this behavior handle `message`, and returns the next behavior,
  /// or `message` itself when the behavior gives it back unhandled.
  ///
  /// Mirrors `Behavior.interpretMessage`. `empty` and a partial handler that
  /// is not defined at `message` give it back as
  /// [`PartialReceive::Unhandled`], so the caller can publish it. A behavior
  /// that took `message` answers [`PartialReceive::Handled`], with the
  /// `unhandled` behavior when it took `message` and left it unhandled.
  ///
  /// # Errors
  ///
  /// Returns [`ActorError`] when the behavior or its interceptor returns an
  /// error, and with a [`BehaviorProtocolError`] when this behavior is `same`,
  /// `unhandled` or deferred, which cannot handle an input before they are
  /// resolved or started.
  pub fn interpret_message(&self, ctx: &mut dyn ActorContext<T>, message: T) -> Result<PartialReceive<T>, ActorError> {
    let mut slot = Some(message);
    let next = self.interpret_message_in_place(ctx, &mut slot)?;
    Ok(PartialReceive::from_slot(next, slot, |untaken| ctx.discard_message(untaken)))
  }

  /// Lets this behavior handle the message in `slot`, and returns the next
  /// behavior. A message that the behavior gives back is in `slot` again, and
  /// the answer is `unhandled`. With any other answer, a message in `slot` is one
  /// that no function has taken, as `ignore` answers `same` to every message. The
  /// caller hands it on or to [`ActorContext::discard_message`], because its drop
  /// is code of the user that must fail nobody.
  ///
  /// Mirrors `Behavior.interpretMessage` (`Behavior.scala:274-275`), which hands
  /// on a reference to the message. A message by value is copied by every call it
  /// is passed through, so it stays in the slot until the handler takes it.
  ///
  /// Pekko starts every result (`Behavior.scala:317-322`), and `Behavior.start`
  /// hands back one that is neither deferred nor intercepted
  /// (`Behavior.scala:208-221`). Such a result is returned here without the call,
  /// which would copy it twice more.
  ///
  /// # Errors
  ///
  /// Returns [`ActorError`] as [`Self::interpret_message`] does.
  #[inline]
  pub(crate) fn interpret_message_in_place(
    &self,
    ctx: &mut dyn ActorContext<T>,
    slot: &mut Option<T>,
  ) -> Result<Behavior<T>, ActorError> {
    let next = match &self.kind {
      | Kind::Empty => return Ok(Behavior::unhandled()),
      | Kind::Stateful(behavior) => behavior.receive_in_place(ctx, slot)?,
      | Kind::Receive(behavior) => behavior.receive_in_place(ctx, slot)?,
      | Kind::Intercepted(behavior) => behavior.receive_in_place(ctx, slot)?,
      | Kind::Ignore => return Ok(Behavior::same()),
      | Kind::Stopped(_) | Kind::Failed(_) => return Ok(self.clone()),
      | _ => {
        let message = slot.take().expect("the interpreter is handed a message");
        return self.interpret(ctx, Input::Message(message));
      },
    };
    if next.needs_start() {
      next.start(ctx)
    } else {
      Ok(next)
    }
  }

  /// Lets this behavior handle `signal`, and returns the next behavior.
  ///
  /// Mirrors `Behavior.interpretSignal`.
  ///
  /// # Errors
  ///
  /// Returns [`ActorError`] when the signal handler or its interceptor returns
  /// an error, as [`Self::interpret_message`] does for a behavior that cannot
  /// handle an input, and with a [`DeathPactError`] when a `Terminated` (or
  /// `ChildFailed`) signal is left unhandled: that is the death pact.
  pub fn interpret_signal(&self, ctx: &mut dyn ActorContext<T>, signal: &Signal) -> Result<Behavior<T>, ActorError> {
    let result = self.interpret(ctx, Input::Signal(signal))?;
    if let Some(terminated) = signal.terminated() {
      if result.is_unhandled() {
        return Err(ActorError::from(DeathPactError::new(terminated.actor_ref().clone())));
      }
    }
    Ok(result)
  }

  /// Lets the behavior below `depth` interceptors handle its last `signal`, or the innermost one when
  /// there are fewer. None of these interceptors sees the signal or handles a failure at it.
  ///
  /// Mirrors `Behavior.interpretSignal(e.behavior, ctx, PreRestart)` (`Supervision.scala:320-333`): the
  /// behavior of an `UnstashException` has nothing of the stack around it.
  ///
  /// # Errors
  ///
  /// Returns [`ActorError`] as [`Self::interpret_signal`] does.
  pub(crate) fn interpret_last_signal_below(
    &self,
    depth: usize,
    ctx: &mut dyn ActorContext<T>,
    signal: &Signal,
  ) -> Result<(), ActorError> {
    match &self.kind {
      | Kind::Intercepted(intercepted) if depth > 0 => intercepted.receive_last_signal_below(depth - 1, ctx, signal),
      | _ => self.interpret_signal(ctx, signal).map(|answer| answer.release_for(ctx)),
    }
  }

  /// Delivers an internal [`SupervisorSignal`] through any active supervision
  /// interceptors in this behavior stack.
  ///
  /// A signal that no supervisor owns reaches the behavior as
  /// [`Signal::Supervisor`], as Pekko's supervisors pass an unowned
  /// `ScheduledRestart` or `ResetRestartCount` on to it.
  ///
  /// # Errors
  ///
  /// Returns [`ActorError`] when a supervised restart or stash replay fails.
  #[doc(hidden)]
  pub fn interpret_supervisor_signal(
    &self,
    ctx: &mut dyn ActorContext<T>,
    signal: SupervisorSignal,
  ) -> Result<Behavior<T>, ActorError> {
    match &self.kind {
      | Kind::Intercepted(behavior) => {
        let next = behavior.receive_supervisor_signal(ctx, signal)?;
        next.start(ctx)
      },
      | Kind::Extensible(_) | Kind::Receive(_) | Kind::Stateful(_) | Kind::Empty | Kind::Ignore => {
        self.interpret_signal(ctx, &Signal::Supervisor(signal))
      },
      | _ => Ok(Behavior::same()),
    }
  }

  fn interpret(&self, ctx: &mut dyn ActorContext<T>, input: Input<'_, T>) -> Result<Behavior<T>, ActorError> {
    match &self.kind {
      | Kind::Same | Kind::Unhandled => {
        Err(BehaviorProtocolError::NotExecutable { behavior: format!("{self:?}") }.into())
      },
      | Kind::Deferred(_) => Err(BehaviorProtocolError::DeferredNotStarted { behavior: format!("{self:?}") }.into()),
      | Kind::Ignore => Ok(Behavior::same()),
      | Kind::Stopped(callback) => {
        if let (Input::Signal(Signal::PostStop), Some(callback)) = (&input, &callback.0) {
          callback();
        }
        Ok(self.clone())
      },
      | Kind::Failed(_) => Ok(self.clone()),
      | Kind::Empty => Ok(Behavior::unhandled()),
      | Kind::Extensible(behavior) => {
        let next = match input {
          | Input::Message(message) => behavior.receive(ctx, message)?,
          | Input::Signal(signal) => behavior.receive_signal(ctx, signal)?,
        };
        next.start(ctx)
      },
      | Kind::Stateful(behavior) => {
        let next = match input {
          | Input::Message(message) => behavior.receive_in_place(ctx, &mut Some(message))?,
          | Input::Signal(signal) => behavior.receive_signal(ctx, signal)?,
        };
        next.start(ctx)
      },
      | Kind::Receive(behavior) => {
        let next = match input {
          | Input::Message(message) => behavior.receive(ctx, message)?,
          | Input::Signal(signal) => behavior.receive_signal(ctx, signal)?,
        };
        next.start(ctx)
      },
      | Kind::Intercepted(behavior) => {
        let next = match input {
          | Input::Message(message) => behavior.receive_in_place(ctx, &mut Some(message))?,
          | Input::Signal(signal) => behavior.receive_signal(ctx, signal)?,
        };
        next.start(ctx)
      },
    }
  }

  /// Lets this behavior handle a type-erased `message`, routing through
  /// interceptors whose outer type matches the message and bypassing others.
  ///
  /// Mirrors `InterceptorImpl.receive` (`InterceptorImpl.scala:90-99`).
  ///
  /// # Errors
  ///
  /// Returns [`ActorError`] when the behavior or its interceptor returns an
  /// error, and with a [`BehaviorProtocolError`] when this behavior is `same`,
  /// `unhandled` or deferred, or receives a message of an incompatible type.
  #[doc(hidden)]
  pub fn interpret_any_message(
    &self,
    ctx: &mut dyn ActorContext<T>,
    message: Box<dyn Any + Send>,
  ) -> Result<Behavior<T>, ActorError>
  where
    T: Send + 'static,
  {
    Ok(match self.interpret_any_message_partial(ctx, message)? {
      | PartialAnyReceive::Handled(next) => next,
      | PartialAnyReceive::Unhandled(declined) => {
        Self::discard_any(ctx, declined);
        Behavior::unhandled()
      },
    })
  }

  /// Lets this behavior handle a type-erased `message`, returning any declined
  /// payload intact so `ActorAdapter` can publish it in `UnhandledMessage`.
  pub(crate) fn interpret_any_message_partial(
    &self,
    ctx: &mut dyn ActorContext<T>,
    message: Box<dyn Any + Send>,
  ) -> Result<PartialAnyReceive<T>, ActorError>
  where
    T: Send + 'static,
  {
    let received = match &self.kind {
      | Kind::Same | Kind::Unhandled => {
        return Err(BehaviorProtocolError::NotExecutable { behavior: format!("{self:?}") }.into())
      },
      | Kind::Deferred(_) => {
        return Err(BehaviorProtocolError::DeferredNotStarted { behavior: format!("{self:?}") }.into())
      },
      | Kind::Ignore => {
        Self::discard_any(ctx, message);
        return Ok(PartialAnyReceive::Handled(Behavior::same()));
      },
      | Kind::Stopped(_) | Kind::Failed(_) => {
        Self::discard_any(ctx, message);
        return Ok(PartialAnyReceive::Handled(self.clone()));
      },
      | Kind::Empty => return Ok(PartialAnyReceive::Unhandled(message)),
      | Kind::Extensible(behavior) => PartialReceive::Handled(behavior.receive_any(ctx, message)?),
      | Kind::Stateful(behavior) => PartialReceive::Handled(behavior.receive_any(ctx, message)?),
      | Kind::Receive(behavior) => behavior.receive_any_partial(ctx, message)?,
      | Kind::Intercepted(behavior) => behavior.receive_any(ctx, message)?,
    };
    match received {
      | PartialReceive::Handled(next) => next.start(ctx).map(PartialAnyReceive::Handled),
      | PartialReceive::Unhandled(declined) => Ok(PartialAnyReceive::declined(declined)),
    }
  }

  /// Gives `message`, which no function of the user has taken, to the actor.
  fn discard_any(ctx: &mut dyn ActorContext<T>, message: Box<dyn Any + Send>) {
    if let Some(erased) = ctx.as_erased_context() {
      erased.discard(CarriedMessage::new(message).into_message());
    }
  }

  /// Returns this stack without the interceptors `predicate` holds for, or
  /// `None` when it has none of them.
  pub(crate) fn without_interceptors(
    &self,
    predicate: &dyn Fn(&AnyBehaviorInterceptor<'_>) -> bool,
  ) -> Option<Behavior<T>> {
    match &self.kind {
      | Kind::Intercepted(intercepted) => intercepted.without_interceptors(predicate),
      | _ => None,
    }
  }

  /// Returns whether `predicate` holds for any interceptor in this behavior
  /// stack, traversing across heterogeneous outer/inner message types.
  ///
  /// Mirrors `Behavior.existsInStack` for `InterceptorImpl` deduplication.
  ///
  /// # Errors
  ///
  /// Returns the failure of `predicate`, or
  /// [`BehaviorProtocolError::DeferredInStack`] when it reaches a deferred
  /// behavior, which must be started first.
  pub(crate) fn exists_interceptor_in_stack(
    &self,
    predicate: &dyn Fn(&AnyBehaviorInterceptor<'_>) -> Result<bool, BehaviorProtocolError>,
  ) -> Result<bool, BehaviorProtocolError> {
    match &self.kind {
      | Kind::Intercepted(intercepted) => intercepted.exists_interceptor_in_stack(predicate),
      | Kind::Deferred(_) => Err(BehaviorProtocolError::DeferredInStack { behavior: format!("{self:?}") }),
      | _ => Ok(false),
    }
  }

  /// Converts a special (`same`, `unhandled`) or terminal (`stopped`, `failed`)
  /// behavior to another message type `O` without unsafe casts.
  pub(crate) fn into_special_or_terminal<O: 'static>(self) -> Behavior<O> {
    match self.kind {
      | Kind::Same => Behavior::same(),
      | Kind::Unhandled => Behavior::unhandled(),
      | Kind::Stopped(callback) => Behavior { kind: Kind::Stopped(callback) },
      | Kind::Failed(cause) => Behavior { kind: Kind::Failed(cause) },
      | _ => panic!("expected special or terminal behavior, found {self:?}"),
    }
  }

  /// Returns this behavior with its innermost behavior replaced by what `map` returns for it. The
  /// interceptors around it stay.
  ///
  /// The innermost behavior is the first one below which no interceptor keeps the message type, so
  /// an interceptor that changes the type counts as innermost.
  ///
  /// Not for applications. It is visible only because `fraktor-persistence-typed-kernel` runs the callback
  /// of a write inside the interceptors of an aggregate, so that they stay and a supervisor among them
  /// handles its failure. It also watches what the aggregate's own signal handler returns.
  #[doc(hidden)]
  pub fn map_innermost(&self, map: &mut dyn FnMut(Behavior<T>) -> Behavior<T>) -> Behavior<T> {
    if let Kind::Intercepted(intercepted) = &self.kind {
      if let Some(mapped) = intercepted.map_innermost(map) {
        return mapped;
      }
    }
    map(self.clone())
  }

  /// Returns this behavior with the one below `depth` interceptors replaced by what `map` returns for
  /// it, or the innermost one when there are fewer. `map` gets and returns a boxed behavior of the
  /// message type at that depth.
  pub(crate) fn map_nested(&self, depth: usize, map: &mut dyn FnMut(Box<dyn Any>) -> Box<dyn Any>) -> Behavior<T> {
    match &self.kind {
      | Kind::Intercepted(intercepted) if depth > 0 => intercepted.map_nested(depth - 1, map),
      | _ => *map(Box::new(self.clone())).downcast().expect("a behavior of the same message type"),
    }
  }

  /// Returns whether `other` is this very behavior, as Pekko's `eq` does.
  pub(crate) fn is_instance(&self, other: &Behavior<T>) -> bool {
    match (&self.kind, &other.kind) {
      | (Kind::Extensible(left), Kind::Extensible(right)) => Arc::ptr_eq(left, right),
      | (Kind::Stateful(left), Kind::Stateful(right)) => Arc::ptr_eq(left, right),
      | (Kind::Receive(left), Kind::Receive(right)) => Arc::ptr_eq(left, right),
      | (Kind::Intercepted(left), Kind::Intercepted(right)) => Arc::ptr_eq(left, right),
      | (Kind::Deferred(left), Kind::Deferred(right)) => Arc::ptr_eq(left, right),
      | (Kind::Empty, Kind::Empty)
      | (Kind::Ignore, Kind::Ignore)
      | (Kind::Unhandled, Kind::Unhandled)
      | (Kind::Same, Kind::Same) => true,
      | (Kind::Stopped(left), Kind::Stopped(right)) => match (&left.0, &right.0) {
        | (None, None) => true,
        | (Some(left), Some(right)) => Arc::ptr_eq(left, right),
        | _ => false,
      },
      | _ => false,
    }
  }
}

impl<T: 'static> Clone for Behavior<T> {
  fn clone(&self) -> Self {
    let kind = match &self.kind {
      | Kind::Extensible(behavior) => Kind::Extensible(UserValue::new(Arc::clone(behavior))),
      | Kind::Stateful(behavior) => Kind::Stateful(behavior.clone()),
      | Kind::Receive(behavior) => Kind::Receive(behavior.clone()),
      | Kind::Intercepted(behavior) => Kind::Intercepted(behavior.clone()),
      | Kind::Deferred(factory) => Kind::Deferred(UserValue::new(Arc::clone(factory))),
      | Kind::Empty => Kind::Empty,
      | Kind::Ignore => Kind::Ignore,
      | Kind::Unhandled => Kind::Unhandled,
      | Kind::Same => Kind::Same,
      | Kind::Stopped(callback) => Kind::Stopped(callback.clone()),
      | Kind::Failed(cause) => Kind::Failed(cause.clone()),
    };
    Self { kind }
  }
}

impl<T: 'static> fmt::Debug for Behavior<T> {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    match &self.kind {
      | Kind::Extensible(_) | Kind::Receive(_) | Kind::Stateful(_) => formatter.write_str("Extensible"),
      | Kind::Intercepted(behavior) => behavior.fmt_debug(formatter),
      | Kind::Deferred(_) => formatter.write_str("Deferred"),
      | Kind::Empty => formatter.write_str("Empty"),
      | Kind::Ignore => formatter.write_str("Ignore"),
      | Kind::Unhandled => formatter.write_str("Unhandled"),
      | Kind::Same => formatter.write_str("Same"),
      | Kind::Stopped(_) => formatter.write_str("Stopped()"),
      | Kind::Failed(cause) => cause.outermost().map_or(Ok(()), |cause| write!(formatter, "Failed({cause})")),
    }
  }
}
