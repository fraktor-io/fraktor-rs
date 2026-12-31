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

//! The constructors of behaviors.

use alloc::{collections::BTreeMap, string::String, sync::Arc};
use core::fmt;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;

use crate::{
  actor_ref::ActorRef,
  behavior::{Behavior, BehaviorInterceptor, PartialReceive, Signal, Supervise},
  context::ActorContext,
  internal::{
    behavior::{
      InterceptorBehavior, LogMessagesInterceptor, MonitorInterceptor, ReceiveBehavior, StatefulBehavior,
      WithMdcBehaviorInterceptor,
    },
    UserValue,
  },
  logging::LogOptions,
  stash::StashBuffer,
  timer::TimerScheduler,
};

/// The constructors of behaviors.
///
/// Mirrors `org.apache.pekko.actor.typed.scaladsl.Behaviors`. Pekko has a Scala
/// and a Java DSL; fraktor has this one.
pub struct Behaviors;

impl Behaviors {
  /// Returns a behavior that `factory` builds when the actor starts it.
  ///
  /// Mirrors `Behaviors.setup`.
  ///
  /// The factory borrows the context for this call. To send the actor's
  /// address to another actor, send the owned `ActorRef` from `self_ref()`.
  /// Sending the context itself would require a longer borrow.
  ///
  /// ```compile_fail
  /// use fraktor_actor_typed_kernel::{
  ///   actor_ref::ActorRef,
  ///   behavior::{Behavior, Behaviors},
  ///   context::ActorContext,
  /// };
  ///
  /// fn send_context(recipient: ActorRef<&'static mut dyn ActorContext<()>>) -> Behavior<()> {
  ///   Behaviors::setup(move |context| {
  ///     recipient.tell(context);
  ///     Behaviors::same()
  ///   })
  /// }
  /// ```
  ///
  /// The factory takes a non-null context reference.
  ///
  /// ```compile_fail
  /// use fraktor_actor_typed_kernel::context::ActorContext;
  ///
  /// let _context: &mut dyn ActorContext<()> = None;
  /// ```
  ///
  /// The context borrow cannot escape `setup` into an outer binding.
  ///
  /// ```compile_fail
  /// use fraktor_actor_typed_kernel::{
  ///   behavior::{Behavior, Behaviors},
  ///   context::ActorContext,
  /// };
  ///
  /// fn escape_context_outside() -> Behavior<String> {
  ///   let mut escaped: Option<&mut dyn ActorContext<String>> = None;
  ///   let behavior = Behaviors::setup(|ctx: &mut dyn ActorContext<String>| {
  ///     let _children = ctx.children();
  ///     escaped = Some(ctx);
  ///     Behaviors::empty()
  ///   });
  ///   if let Some(ctx) = escaped {
  ///     let _children = ctx.children();
  ///   }
  ///   behavior
  /// }
  /// ```
  pub fn setup<T, F>(factory: F) -> Behavior<T>
  where
    T: 'static,
    F: Fn(&mut dyn ActorContext<T>) -> Behavior<T> + Send + Sync + 'static,
  {
    Self::try_setup(move |ctx: &mut dyn ActorContext<T>| Ok(factory(ctx)))
  }

  /// Returns a behavior that `factory` builds when the actor starts it,
  /// allowing initialization to fail with [`ActorError`].
  pub fn try_setup<T, F>(factory: F) -> Behavior<T>
  where
    T: 'static,
    F: Fn(&mut dyn ActorContext<T>) -> Result<Behavior<T>, ActorError> + Send + Sync + 'static,
  {
    Behavior::deferred(Arc::new(factory))
  }

  /// Returns a behavior that `factory` builds, when the actor starts it,
  /// with a new stash buffer of `capacity` messages.
  ///
  /// Mirrors `Behaviors.withStash`.
  pub fn with_stash<T, F>(capacity: usize, factory: F) -> Behavior<T>
  where
    T: 'static,
    F: Fn(StashBuffer<T>) -> Behavior<T> + Send + Sync + 'static,
  {
    Self::setup(move |_: &mut dyn ActorContext<T>| factory(StashBuffer::new(capacity)))
  }

  /// Returns a behavior that `factory` builds, when the actor starts it,
  /// with a new stash buffer of `capacity` messages, allowing initialization
  /// to fail with [`ActorError`].
  pub fn try_with_stash<T, F>(capacity: usize, factory: F) -> Behavior<T>
  where
    T: 'static,
    F: Fn(StashBuffer<T>) -> Result<Behavior<T>, ActorError> + Send + Sync + 'static,
  {
    Self::try_setup(move |_: &mut dyn ActorContext<T>| factory(StashBuffer::new(capacity)))
  }

  /// Returns a behavior that `factory` builds, when the actor starts it, with
  /// a [`TimerScheduler`] bound to the actor's context.
  ///
  /// Mirrors `Behaviors.withTimers`.
  pub fn with_timers<T, F>(factory: F) -> Behavior<T>
  where
    T: Clone + Send + Sync + 'static,
    F: Fn(TimerScheduler<T>) -> Behavior<T> + Send + Sync + 'static,
  {
    Self::setup(move |context: &mut dyn ActorContext<T>| factory(context.timer_scheduler()))
  }

  /// Returns a behavior that `factory` builds, when the actor starts it, with
  /// a [`TimerScheduler`] bound to the actor's context, allowing
  /// initialization to fail with [`ActorError`].
  pub fn try_with_timers<T, F>(factory: F) -> Behavior<T>
  where
    T: Clone + Send + Sync + 'static,
    F: Fn(TimerScheduler<T>) -> Result<Behavior<T>, ActorError> + Send + Sync + 'static,
  {
    Self::try_setup(move |context: &mut dyn ActorContext<T>| factory(context.timer_scheduler()))
  }

  /// Returns the behavior that keeps the current behavior.
  ///
  /// Mirrors `Behaviors.same`.
  pub fn same<T: 'static>() -> Behavior<T> {
    Behavior::same()
  }

  /// Returns the behavior that keeps the current behavior and reports the
  /// input as unhandled.
  ///
  /// Mirrors `Behaviors.unhandled`.
  pub fn unhandled<T: 'static>() -> Behavior<T> {
    Behavior::unhandled()
  }

  /// Returns the behavior that stops the actor.
  ///
  /// Mirrors `Behaviors.stopped`.
  pub fn stopped<T: 'static>() -> Behavior<T> {
    Behavior::stopped()
  }

  /// Returns the behavior that stops the actor and invokes `post_stop` after
  /// the previous behavior has handled [`Signal::PostStop`].
  ///
  /// Mirrors `Behaviors.stopped(postStop)`.
  #[must_use]
  pub fn stopped_with_post_stop<T, F>(post_stop: F) -> Behavior<T>
  where
    T: 'static,
    F: Fn() + Send + Sync + 'static,
  {
    Behavior::stopped_with_post_stop(Arc::new(post_stop))
  }

  /// Returns the behavior that leaves every message and signal unhandled.
  ///
  /// Mirrors `Behaviors.empty`.
  pub fn empty<T: 'static>() -> Behavior<T> {
    Behavior::empty()
  }

  /// Returns the behavior that takes every message and signal and keeps
  /// itself.
  ///
  /// Mirrors `Behaviors.ignore`.
  pub fn ignore<T: 'static>() -> Behavior<T> {
    Behavior::ignore()
  }

  /// Returns a behavior that hands each message, with the context, to
  /// `on_message`.
  ///
  /// Mirrors `Behaviors.receive`.
  ///
  /// The context borrow cannot escape into another thread spawned during
  /// message handling.
  ///
  /// ```compile_fail
  /// use fraktor_actor_typed_kernel::{
  ///   behavior::{Behavior, Behaviors},
  ///   context::ActorContext,
  /// };
  ///
  /// fn escape_context_to_thread() -> Behavior<String> {
  ///   Behaviors::receive(|ctx: &mut dyn ActorContext<String>, _msg: String| {
  ///     std::thread::spawn(move || {
  ///       let _children = ctx.children();
  ///     });
  ///     Behaviors::same()
  ///   })
  /// }
  /// ```
  ///
  /// A child behavior's `setup` closure cannot capture the parent actor's
  /// context borrow.
  ///
  /// ```compile_fail
  /// use fraktor_actor_typed_kernel::{
  ///   behavior::{Behavior, Behaviors},
  ///   context::ActorContext,
  /// };
  ///
  /// fn capture_parent_context_in_child_setup() -> Behavior<String> {
  ///   Behaviors::receive(|ctx: &mut dyn ActorContext<String>, _msg: String| {
  ///     let _child = ctx.spawn_anonymous(Behaviors::setup(move |_child_ctx: &mut dyn ActorContext<String>| {
  ///       let _children = ctx.children();
  ///       Behaviors::empty()
  ///     }));
  ///     Behaviors::same()
  ///   })
  /// }
  /// ```
  pub fn receive<T, F>(on_message: F) -> Behavior<T>
  where
    T: 'static,
    F: Fn(&mut dyn ActorContext<T>, T) -> Behavior<T> + Send + Sync + 'static,
  {
    Self::try_receive(move |ctx: &mut dyn ActorContext<T>, message: T| Ok(on_message(ctx, message)))
  }

  /// Returns a behavior that hands each message, with the context, to
  /// `on_message`, allowing message handling to fail with [`ActorError`].
  pub fn try_receive<T, F>(on_message: F) -> Behavior<T>
  where
    T: 'static,
    F: Fn(&mut dyn ActorContext<T>, T) -> Result<Behavior<T>, ActorError> + Send + Sync + 'static,
  {
    let signal = None::<fn(&mut dyn ActorContext<T>, &Signal) -> Result<Behavior<T>, ActorError>>;
    Behavior::receive(ReceiveBehavior::total(on_message, signal))
  }

  /// Returns a behavior that hands each message, with the context, to
  /// `on_message`, and each signal to `on_signal`.
  ///
  /// Mirrors `Behaviors.receive(onMessage).receiveSignal(onSignal)` and the
  /// Java DSL's `Behaviors.receive(onMessage, onSignal)`. A signal
  /// `on_signal` does not handle is left unhandled by returning
  /// [`Behaviors::unhandled`], as a partial function of the Scala DSL that is
  /// not defined at it. A [`Signal::MessageAdaptionFailure`] left unhandled
  /// fails the behavior with its cause, as Pekko's `unhandledSignal` throws
  /// it.
  pub fn receive_with_signal<T, F, G>(on_message: F, on_signal: G) -> Behavior<T>
  where
    T: 'static,
    F: Fn(&mut dyn ActorContext<T>, T) -> Behavior<T> + Send + Sync + 'static,
    G: Fn(&mut dyn ActorContext<T>, &Signal) -> Behavior<T> + Send + Sync + 'static,
  {
    Self::try_receive_with_signal(
      move |ctx: &mut dyn ActorContext<T>, message: T| Ok(on_message(ctx, message)),
      move |ctx: &mut dyn ActorContext<T>, signal: &Signal| Ok(on_signal(ctx, signal)),
    )
  }

  /// Returns a behavior that hands each message to `on_message` and each
  /// signal to `on_signal`, allowing either handler to fail with
  /// [`ActorError`].
  pub fn try_receive_with_signal<T, F, G>(on_message: F, on_signal: G) -> Behavior<T>
  where
    T: 'static,
    F: Fn(&mut dyn ActorContext<T>, T) -> Result<Behavior<T>, ActorError> + Send + Sync + 'static,
    G: Fn(&mut dyn ActorContext<T>, &Signal) -> Result<Behavior<T>, ActorError> + Send + Sync + 'static,
  {
    Behavior::receive(ReceiveBehavior::total(on_message, Some(on_signal)))
  }

  /// Returns a behavior that reacts to signals only: it keeps itself for
  /// every message and hands each signal to `on_signal`.
  ///
  /// Mirrors `Behaviors.receiveSignal`, which is
  /// `receive((_, _) => same).receiveSignal(handler)`.
  pub fn receive_signal<T, G>(on_signal: G) -> Behavior<T>
  where
    T: 'static,
    G: Fn(&mut dyn ActorContext<T>, &Signal) -> Behavior<T> + Send + Sync + 'static,
  {
    Self::try_receive_signal(move |ctx: &mut dyn ActorContext<T>, signal: &Signal| Ok(on_signal(ctx, signal)))
  }

  /// Returns a behavior that reacts to signals only, allowing `on_signal` to
  /// fail with [`ActorError`].
  pub fn try_receive_signal<T, G>(on_signal: G) -> Behavior<T>
  where
    T: 'static,
    G: Fn(&mut dyn ActorContext<T>, &Signal) -> Result<Behavior<T>, ActorError> + Send + Sync + 'static,
  {
    Behavior::receive(ReceiveBehavior::signals_only(on_signal))
  }

  /// Returns a behavior that hands each message to `on_message`.
  ///
  /// Mirrors `Behaviors.receiveMessage`.
  pub fn receive_message<T, F>(on_message: F) -> Behavior<T>
  where
    T: 'static,
    F: Fn(T) -> Behavior<T> + Send + Sync + 'static,
  {
    Self::receive(move |_: &mut dyn ActorContext<T>, message: T| on_message(message))
  }

  /// Returns a behavior that hands each message to `on_message`, allowing
  /// message handling to fail with [`ActorError`].
  pub fn try_receive_message<T, F>(on_message: F) -> Behavior<T>
  where
    T: 'static,
    F: Fn(T) -> Result<Behavior<T>, ActorError> + Send + Sync + 'static,
  {
    Self::try_receive(move |_: &mut dyn ActorContext<T>, message: T| on_message(message))
  }

  /// Returns a behavior that hands each message to `on_message`, and keeps
  /// itself.
  ///
  /// Mirrors `Behaviors.receiveMessageWithSame`.
  pub fn receive_message_with_same<T, F>(on_message: F) -> Behavior<T>
  where
    T: 'static,
    F: Fn(T) + Send + Sync + 'static,
  {
    Self::receive_message(move |message: T| {
      on_message(message);
      Behavior::same()
    })
  }

  /// Returns a behavior that hands each message to `on_message`, keeps itself
  /// on `Ok(())`, and propagates [`ActorError`] on failure.
  pub fn try_receive_message_with_same<T, F>(on_message: F) -> Behavior<T>
  where
    T: 'static,
    F: Fn(T) -> Result<(), ActorError> + Send + Sync + 'static,
  {
    Self::try_receive_message(move |message: T| {
      on_message(message)?;
      Ok(Behavior::same())
    })
  }

  /// Owns mutable state and lends it and the actor context to each message handler.
  ///
  /// Mirrors Pekko's `AbstractBehavior`. Clones share the same instance. Construct
  /// it inside [`Self::setup`] for each actor and each supervised restart.
  /// Returning [`Self::same`] keeps the state without allocating. A supervisor
  /// that resumes retains changes made before a failure, so validate inputs
  /// before mutating state when a failure should leave it unchanged.
  ///
  /// Synchronous re-entry fails with
  /// [`ReentrantBehaviorBorrowError`](super::ReentrantBehaviorBorrowError).
  /// To unstash onto the same instance, return [`Self::try_setup`] and call
  /// [`StashBuffer::try_unstash_all`] there, after this borrow ends.
  ///
  /// ```
  /// use fraktor_actor_typed_kernel::behavior::{Behavior, Behaviors, SupervisorStrategy};
  ///
  /// fn counter() -> Behavior<u32> {
  ///   let initial = Behaviors::setup(|_| {
  ///     Behaviors::receive_mut(0_u64, |total, _, amount: u32| {
  ///       *total += u64::from(amount);
  ///       Behaviors::same()
  ///     })
  ///   });
  ///   Behaviors::supervise(initial).on_failure_any(SupervisorStrategy::restart())
  /// }
  /// ```
  ///
  /// The first message or signal binds the instance to its actor. A different actor
  /// receives [`WrongActorContextError`](crate::context::WrongActorContextError) before either
  /// handler runs. In a pool, pass a setup factory so each routee owns its state.
  ///
  /// A reference borrowed from the context cannot escape into the state, even
  /// when the state itself is `Send`.
  ///
  /// ```compile_fail,E0521
  /// use fraktor_actor_typed_kernel::behavior::Behaviors;
  ///
  /// Behaviors::receive_mut(None::<&'static str>, |name, ctx, ()| {
  ///   *name = Some(ctx.system().name());
  ///   Behaviors::same()
  /// });
  /// ```
  pub fn receive_mut<T, S, F>(state: S, on_message: F) -> Behavior<T>
  where
    T: 'static,
    S: Send + 'static,
    F: Fn(&mut S, &mut dyn ActorContext<T>, T) -> Behavior<T> + Send + Sync + 'static,
  {
    Self::try_receive_mut(state, move |state, ctx, message| Ok(on_message(state, ctx, message)))
  }

  /// Like [`Self::receive_mut`], propagating [`ActorError`] to supervision.
  pub fn try_receive_mut<T, S, F>(state: S, on_message: F) -> Behavior<T>
  where
    T: 'static,
    S: Send + 'static,
    F: Fn(&mut S, &mut dyn ActorContext<T>, T) -> Result<Behavior<T>, ActorError> + Send + Sync + 'static,
  {
    let signal = None::<fn(&mut S, &mut dyn ActorContext<T>, &Signal) -> Result<Behavior<T>, ActorError>>;
    Behavior::stateful(Arc::new(StatefulBehavior::new(state, on_message, signal)))
  }

  /// Like [`Self::receive_mut`], lending the same state to the signal handler.
  /// An unhandled [`Signal::MessageAdaptionFailure`] fails with its original cause.
  pub fn receive_mut_with_signal<T, S, F, G>(state: S, on_message: F, on_signal: G) -> Behavior<T>
  where
    T: 'static,
    S: Send + 'static,
    F: Fn(&mut S, &mut dyn ActorContext<T>, T) -> Behavior<T> + Send + Sync + 'static,
    G: Fn(&mut S, &mut dyn ActorContext<T>, &Signal) -> Behavior<T> + Send + Sync + 'static,
  {
    Self::try_receive_mut_with_signal(
      state,
      move |s, ctx, msg| Ok(on_message(s, ctx, msg)),
      move |s, ctx, signal| Ok(on_signal(s, ctx, signal)),
    )
  }

  /// Like [`Self::receive_mut_with_signal`], propagating failures from either handler.
  pub fn try_receive_mut_with_signal<T, S, F, G>(state: S, on_message: F, on_signal: G) -> Behavior<T>
  where
    T: 'static,
    S: Send + 'static,
    F: Fn(&mut S, &mut dyn ActorContext<T>, T) -> Result<Behavior<T>, ActorError> + Send + Sync + 'static,
    G: Fn(&mut S, &mut dyn ActorContext<T>, &Signal) -> Result<Behavior<T>, ActorError> + Send + Sync + 'static,
  {
    Behavior::stateful(Arc::new(StatefulBehavior::new(state, on_message, Some(on_signal))))
  }

  /// Like [`Self::receive_mut`] for handlers that need only state and message.
  pub fn receive_mut_message<T, S, F>(state: S, on_message: F) -> Behavior<T>
  where
    T: 'static,
    S: Send + 'static,
    F: Fn(&mut S, T) -> Behavior<T> + Send + Sync + 'static,
  {
    Self::receive_mut(state, move |s, _, msg| on_message(s, msg))
  }

  /// Like [`Self::receive_mut_message`], propagating [`ActorError`] to supervision.
  pub fn try_receive_mut_message<T, S, F>(state: S, on_message: F) -> Behavior<T>
  where
    T: 'static,
    S: Send + 'static,
    F: Fn(&mut S, T) -> Result<Behavior<T>, ActorError> + Send + Sync + 'static,
  {
    Self::try_receive_mut(state, move |s, _, msg| on_message(s, msg))
  }

  /// Like [`Self::receive_mut_message`], always keeping the instance after delivery.
  pub fn receive_mut_message_with_same<T, S, F>(state: S, on_message: F) -> Behavior<T>
  where
    T: 'static,
    S: Send + 'static,
    F: Fn(&mut S, T) + Send + Sync + 'static,
  {
    Self::receive_mut_message(state, move |s, msg| {
      on_message(s, msg);
      Self::same()
    })
  }

  /// Like [`Self::receive_mut_message_with_same`], propagating failure and keeping
  /// the instance on success.
  pub fn try_receive_mut_message_with_same<T, S, F>(state: S, on_message: F) -> Behavior<T>
  where
    T: 'static,
    S: Send + 'static,
    F: Fn(&mut S, T) -> Result<(), ActorError> + Send + Sync + 'static,
  {
    Self::try_receive_mut_message(state, move |s, msg| {
      on_message(s, msg)?;
      Ok(Self::same())
    })
  }

  /// Returns a behavior that hands the context and each message to
  /// `on_message`, and leaves a message unhandled when `on_message` gives it
  /// back as [`PartialReceive::Unhandled`].
  ///
  /// Mirrors `Behaviors.receivePartial`: a message the partial function is
  /// not defined at is unhandled, and the actor publishes that very message in
  /// its `UnhandledMessage`.
  pub fn receive_partial<T, F>(on_message: F) -> Behavior<T>
  where
    T: 'static,
    F: Fn(&mut dyn ActorContext<T>, T) -> PartialReceive<T> + Send + Sync + 'static,
  {
    Self::try_receive_partial(move |ctx: &mut dyn ActorContext<T>, message: T| Ok(on_message(ctx, message)))
  }

  /// Returns a behavior that hands the context and each message to
  /// `on_message`, leaves a message unhandled when `on_message` gives it back
  /// as [`PartialReceive::Unhandled`], and propagates [`ActorError`] on
  /// failure.
  pub fn try_receive_partial<T, F>(on_message: F) -> Behavior<T>
  where
    T: 'static,
    F: Fn(&mut dyn ActorContext<T>, T) -> Result<PartialReceive<T>, ActorError> + Send + Sync + 'static,
  {
    Behavior::receive(ReceiveBehavior::partial(on_message))
  }

  /// Returns a behavior that hands each message to `on_message`, and leaves a
  /// message unhandled when `on_message` gives it back as
  /// [`PartialReceive::Unhandled`].
  ///
  /// Mirrors `Behaviors.receiveMessagePartial`: a message the partial function
  /// is not defined at is unhandled, and the actor publishes that very message
  /// in its `UnhandledMessage`.
  pub fn receive_message_partial<T, F>(on_message: F) -> Behavior<T>
  where
    T: 'static,
    F: Fn(T) -> PartialReceive<T> + Send + Sync + 'static,
  {
    Self::receive_partial(move |_: &mut dyn ActorContext<T>, message: T| on_message(message))
  }

  /// Returns a behavior that hands each message to `on_message`, leaves a
  /// message unhandled when `on_message` gives it back as
  /// [`PartialReceive::Unhandled`], and propagates [`ActorError`] on failure.
  pub fn try_receive_message_partial<T, F>(on_message: F) -> Behavior<T>
  where
    T: 'static,
    F: Fn(T) -> Result<PartialReceive<T>, ActorError> + Send + Sync + 'static,
  {
    Self::try_receive_partial(move |_: &mut dyn ActorContext<T>, message: T| on_message(message))
  }

  /// Returns `behavior` wrapped in an interceptor that `interceptor` makes
  /// when the actor starts the behavior.
  ///
  /// Mirrors `Behaviors.intercept[O, I]`. The outer message type `O` and inner
  /// message type `I` may differ.
  pub fn intercept<O, I, Int, F>(interceptor: F, behavior: Behavior<I>) -> Behavior<O>
  where
    O: Send + 'static,
    I: Send + 'static,
    Int: BehaviorInterceptor<O, I> + 'static,
    F: Fn() -> Int + Send + Sync + 'static,
  {
    let (interceptor, behavior) = (UserValue::new(interceptor), UserValue::new(behavior));
    Self::try_setup(move |ctx: &mut dyn ActorContext<O>| {
      InterceptorBehavior::new(Arc::new(interceptor()), Behavior::clone(&behavior)).pre_start(ctx)
    })
  }

  /// Wraps `wrapped` in a [`Supervise`] builder to attach a
  /// [`SupervisorStrategy`](crate::behavior::SupervisorStrategy).
  ///
  /// For a behavior with mutable state, build it inside [`Self::setup`] so
  /// that a restart creates fresh state.
  ///
  /// Mirrors `Behaviors.supervise`.
  #[must_use]
  pub const fn supervise<T: Send + 'static>(wrapped: Behavior<T>) -> Supervise<T> {
    Supervise::new(wrapped)
  }

  /// Wraps `behavior` so that a clone of every received message is forwarded
  /// to `monitor` before `behavior` handles it.
  ///
  /// Mirrors `Behaviors.monitor`.
  pub fn monitor<T: Clone + Send + 'static>(monitor: ActorRef<T>, behavior: Behavior<T>) -> Behavior<T> {
    Self::intercept(move || MonitorInterceptor::new(monitor.clone()), behavior)
  }

  /// Wraps `behavior` so that static and per-message MDC entries are applied
  /// to the actor logger while starting, handling messages, and handling
  /// signals.
  ///
  /// Mirrors `Behaviors.withMdc`.
  pub fn with_mdc<T, F>(static_mdc: BTreeMap<String, String>, mdc_for_message: F, behavior: Behavior<T>) -> Behavior<T>
  where
    T: Send + 'static,
    F: Fn(&T) -> BTreeMap<String, String> + Send + Sync + 'static,
  {
    let mdc_for_message = Arc::new(mdc_for_message);
    Self::intercept(move || WithMdcBehaviorInterceptor::new(static_mdc.clone(), mdc_for_message.clone()), behavior)
  }

  /// Wraps `behavior` so that every received message and signal is logged at
  /// [`LogLevel::Debug`](crate::logging::LogLevel::Debug) before invoking
  /// `behavior`.
  ///
  /// Mirrors `Behaviors.logMessages(behavior)`.
  pub fn log_messages<T: fmt::Display + Send + 'static>(behavior: Behavior<T>) -> Behavior<T> {
    Self::log_messages_with_options(LogOptions::new(), behavior)
  }

  /// Wraps `behavior` so that every received message and signal is logged
  /// according to `log_options` before invoking `behavior`.
  ///
  /// Mirrors `Behaviors.logMessages(logOptions, behavior)`.
  pub fn log_messages_with_options<T: fmt::Display + Send + 'static>(
    log_options: LogOptions,
    behavior: Behavior<T>,
  ) -> Behavior<T> {
    Self::intercept(move || LogMessagesInterceptor::new(log_options.clone()), behavior)
  }
}
