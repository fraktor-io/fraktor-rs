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

//! Runs a behavior one message at a time.

use super::BehaviorTestKit;
use std::{
  any::Any,
  fmt::Debug,
  panic::{self, AssertUnwindSafe},
  sync::Arc,
};

use fraktor_actor_kernel::kernel::{
  actor::{setup::ActorSystemSetup, supervision::ActorError},
  drop_one_by_one::DropOneByOne,
};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Signal},
  receptionist::ReceptionistCommand,
};

use crate::behavior_test_kit::{
  actor_system_stub::{ActorSystemStub, DEFAULT_STUB_SYSTEM_NAME},
  adapt_piped::AdaptPiped,
  adapt_registered::AdaptRegistered,
  captured_log_event::CapturedLogEvent,
  effect::Effect,
  kept_value::KeptValue,
  piped_run_envelope::PipedRunEnvelope,
  reply_inbox::ReplyInbox,
  stubbed::StubbedActorContext,
  test_inbox::{next_uid, TestInbox},
};

use std::iter;
type StepOutcome<T> = Result<Result<(Behavior<T>, Behavior<T>), ActorError>, Box<dyn Any + Send>>;

impl<T: Send + 'static> BehaviorTestKit<T> {
  /// Starts `initial_behavior` as the actor named `testkit`.
  pub fn new(initial_behavior: Behavior<T>) -> Self {
    Self::named(initial_behavior, "testkit")
  }

  /// Starts `initial_behavior` as the actor named `name`, under the user
  /// guardian of a stubbed system.
  ///
  /// # Panics
  ///
  /// Panics when the started behavior is `same` or `unhandled`.
  pub fn named(initial_behavior: Behavior<T>, name: &str) -> Self {
    Self::with_setup(initial_behavior, name, ActorSystemSetup::empty())
  }

  /// Starts `initial_behavior` as [`named`](Self::named) does, in a stubbed
  /// system whose settings hold `setup`. The actor and its children read it
  /// from [`ActorSystemView::settings`](fraktor_actor_typed_kernel::actor_system::ActorSystemView::settings)
  /// of `context.system()`.
  ///
  /// Mirrors `BehaviorTestKit(initialBehavior, name, config)`
  /// (`scaladsl/BehaviorTestKit.scala:35-39`). The port has no HOCON
  /// configuration: the typed setups of `setup` stand for the configuration, and
  /// [`ActorSystemSetup::empty`] for `BehaviorTestKit.ApplicationTestConfig`.
  ///
  /// # Panics
  ///
  /// Panics as [`named`](Self::named) does.
  pub fn with_setup(initial_behavior: Behavior<T>, name: &str, setup: ActorSystemSetup) -> Self {
    let system = ActorSystemStub::with_setup(DEFAULT_STUB_SYSTEM_NAME, setup);
    let self_inbox = TestInbox::at(system.path().with_child(name), next_uid());
    Self::started(initial_behavior, StubbedActorContext::with_inbox_and_system(self_inbox, Arc::new(system)))
  }

  /// Continues the test kit of a child that already started with `current`
  /// from `initial_behavior` in `context`.
  pub(crate) fn resumed(
    initial_behavior: KeptValue<Behavior<T>>,
    current: KeptValue<Behavior<T>>,
    mut context: StubbedActorContext<T>,
  ) -> Self {
    context.set_current_behavior(current.clone());
    Self { context, current, returned: initial_behavior }
  }

  fn started(initial_behavior: Behavior<T>, mut context: StubbedActorContext<T>) -> Self {
    let returned = KeptValue::new(initial_behavior);
    let current = {
      let _guard = context.enter_actor_thread();
      returned
        .clone()
        .start(&mut context)
        .unwrap_or_else(|err| panic!("behavior failed to start: {err}"))
        .validate_as_initial()
    };
    let current = KeptValue::new(current);
    context.set_current_behavior(current.clone());
    context.system().run_all_tasks();
    Self { context, current, returned }
  }

  /// Lets the behavior handle `message`, and then runs the tasks that it has
  /// handed to its execution context.
  ///
  /// # Panics
  ///
  /// Panics with the behavior's own panic or error message, after the
  /// behavior is sent `PostStop`, when it fails. The panic of a task counts as
  /// a failure of the behavior.
  pub fn run(&mut self, message: T) {
    if let Err(err) = self.try_run(message) {
      panic!("{err}");
    }
  }

  /// Lets the behavior handle `message`, returning `Err(ActorError)` after
  /// delivering `PostStop` when the behavior fails with an [`ActorError`].
  ///
  /// # Errors
  ///
  /// Returns [`ActorError`] when the behavior or canonicalization returns an
  /// error.
  ///
  /// # Panics
  ///
  /// Re-raises a panic after delivering `PostStop` when the behavior or a task
  /// panics.
  pub fn try_run(&mut self, message: T) -> Result<(), ActorError> {
    let outcome = panic::catch_unwind(AssertUnwindSafe(|| {
      let _guard = self.context.enter_actor_thread();
      let returned = self.current.interpret_message(&mut self.context, message)?.into_behavior();
      let current = returned.clone().canonicalize(&self.current, &mut self.context)?;
      Ok((returned, current))
    }));
    self.finish_run(outcome)
  }

  /// Lets the behavior handle `message` with its type erased, intercepting
  /// internal message-adapter envelopes (`AdaptRegistered`, `AdaptPiped`)
  /// before delivering through [`Behavior::interpret_message`] when it matches
  /// `T` or [`Behavior::interpret_any_message`] otherwise.
  ///
  /// Mirrors `BehaviorTestKitImpl.run` + `BehaviorTestKitImpl.Interceptor`
  /// (`BehaviorTestKitImpl.scala:171-189,211-246`).
  pub(crate) fn run_any(&mut self, message: Box<dyn Any + Send>) {
    if let Err(err) = self.try_run_any(message) {
      panic!("{err}");
    }
  }

  /// Unified erased-message delivery path that intercepts `AdaptRegistered`
  /// and `AdaptPiped` envelopes inside the actor-thread guard before
  /// interpreting and canonicalizing against `self.current`.
  fn try_run_any(&mut self, raw: Box<dyn Any + Send>) -> Result<(), ActorError> {
    let outcome = panic::catch_unwind(AssertUnwindSafe(|| {
      let _guard = self.context.enter_actor_thread();
      let message = self.intercept_adapted_message(raw);
      let returned = match message.downcast::<T>() {
        | Ok(typed) => self.current.interpret_message(&mut self.context, *typed)?.into_behavior(),
        | Err(erased) => self.current.interpret_any_message(&mut self.context, erased)?,
      };
      let current = returned.clone().canonicalize(&self.current, &mut self.context)?;
      Ok((returned, current))
    }));
    self.finish_run(outcome)
  }

  /// Unwraps internal adapter envelopes (`AdaptRegistered`, `AdaptPiped`),
  /// mirroring `BehaviorTestKitImpl.Interceptor.aroundReceive`
  /// (`BehaviorTestKitImpl.scala:215-239`).
  fn intercept_adapted_message(&self, raw: Box<dyn Any + Send>) -> Box<dyn Any + Send> {
    match raw.downcast::<AdaptRegistered>() {
      | Ok(envelope) => {
        let (message_type, payload) = envelope.into_parts();
        self.context.adapt_registered(message_type, payload)
      },
      | Err(raw) => match raw.downcast::<AdaptPiped>() {
        | Ok(piped) => piped.adapt(),
        | Err(raw) => raw,
      },
    }
  }

  /// Lets the behavior handle the oldest message of its own inbox. Where that
  /// is a wake of a piped future that stays pending, the tasks that its poll
  /// has handed to the execution context run too.
  ///
  /// # Panics
  ///
  /// Panics when the inbox is empty, and as [`Self::run`] does.
  pub fn run_one(&mut self) {
    let raw = self.context.self_inbox().receive_raw();
    match raw.downcast::<PipedRunEnvelope>() {
      | Ok(envelope) => {
        if let Some(adapt) = envelope.poll() {
          self.run_any(Box::new(AdaptPiped::new(adapt)));
        } else {
          self.run_tasks();
        }
      },
      | Err(raw) => self.run_any(raw),
    }
  }

  /// Lets the behavior handle `signal`.
  ///
  /// # Panics
  ///
  /// Panics as [`Self::run`] does.
  pub fn signal(&mut self, signal: &Signal) {
    if let Err(err) = self.try_signal(signal) {
      panic!("{err}");
    }
  }

  /// Lets the behavior handle `signal`, returning `Err(ActorError)` after
  /// delivering `PostStop` when the behavior fails with an [`ActorError`].
  ///
  /// # Errors
  ///
  /// Returns [`ActorError`] when the signal handler or canonicalization
  /// returns an error.
  ///
  /// # Panics
  ///
  /// Re-raises a panic after delivering `PostStop` when the behavior panics.
  pub fn try_signal(&mut self, signal: &Signal) -> Result<(), ActorError> {
    let outcome = panic::catch_unwind(AssertUnwindSafe(|| {
      let _guard = self.context.enter_actor_thread();
      let returned = self.current.interpret_signal(&mut self.context, signal)?;
      let current = returned.clone().canonicalize(&self.current, &mut self.context)?;
      Ok((returned, current))
    }));
    self.advance(outcome)
  }

  /// Returns the inbox of the actor's own reference.
  pub fn self_inbox(&self) -> &TestInbox<T> {
    self.context.self_inbox()
  }

  /// Returns the inbox collecting commands sent to the test system's
  /// receptionist.
  pub fn receptionist_inbox(&self) -> &TestInbox<ReceptionistCommand> {
    self.context.system().receptionist_inbox()
  }

  /// Returns a shared reference to the context the behavior runs with.
  ///
  /// Mirrors `BehaviorTestKitImpl.context` (`BehaviorTestKitSpec.scala:290`).
  pub fn context(&self) -> &StubbedActorContext<T> {
    &self.context
  }

  /// Returns the context the behavior runs with.
  ///
  /// Mirrors `BehaviorTestKitImpl.context`, which `BehaviorSpec` uses to let
  /// the current behavior interpret a message outside of [`Self::run`].
  ///
  /// Note that [`ActorContext::log`](fraktor_actor_typed_kernel::context::ActorContext::log)
  /// and [`ActorContext::set_logger_name`](fraktor_actor_typed_kernel::context::ActorContext::set_logger_name)
  /// enforce actor-thread validation (mirroring Pekko's
  /// `StubbedActorContext.checkCurrentActorThread`) and panic when called
  /// outside [`Self::new`]/[`Self::named`], [`Self::run`], or [`Self::signal`].
  pub fn context_mut(&mut self) -> &mut StubbedActorContext<T> {
    &mut self.context
  }

  /// Returns the behavior the last message or signal left the actor with.
  pub fn current_behavior(&self) -> &Behavior<T> {
    &self.current
  }

  /// Returns the behavior the last message or signal returned, before it was
  /// resolved against the current one.
  pub fn returned_behavior(&self) -> &Behavior<T> {
    &self.returned
  }

  /// Takes the oldest recorded effect and asserts that it is `expected`.
  ///
  /// Mirrors `BehaviorTestKit.expectEffect`: with no effect recorded, only
  /// [`Effect::NoEffects`] is expected. The effect is dropped before the call
  /// ends, and a panic of that drop stays inside.
  ///
  /// # Panics
  ///
  /// Panics when the effect is another one.
  pub fn expect_effect(&mut self, expected: &Effect<T>)
  where
    T: PartialEq + Debug,
  {
    let taken = DropOneByOne(self.context.poll_effect());
    match &*taken {
      | Some(effect) => assert!(expected == effect, "expected: {expected:?} but found {effect:?}"),
      | None => assert!(*expected == Effect::NoEffects, "expected: {expected:?} but no effects were recorded"),
    }
  }

  /// Takes the oldest recorded effect, or [`Effect::NoEffects`] when none was
  /// recorded, and returns what `matcher` makes of it.
  ///
  /// Mirrors `BehaviorTestKit.expectEffectPF` and, since an effect's variant
  /// is not a type of its own in Rust, `expectEffectType`: `matcher` returns
  /// `None` for an effect it does not match. The effect is dropped before the
  /// call ends, and a panic of that drop stays inside.
  ///
  /// # Panics
  ///
  /// Panics when `matcher` does not match the effect.
  pub fn expect_effect_matching<R>(&mut self, matcher: impl FnOnce(&Effect<T>) -> Option<R>) -> R
  where
    T: Debug,
  {
    let taken = DropOneByOne(self.context.poll_effect());
    let effect = taken.as_ref().unwrap_or(&Effect::NoEffects);
    match matcher(effect) {
      | Some(result) => result,
      | None => panic!("expected matching effect but got: {effect:?}"),
    }
  }

  /// Returns whether an effect is recorded and not taken yet.
  ///
  /// Mirrors `BehaviorTestKit.hasEffects`.
  pub fn has_effects(&self) -> bool {
    self.context.has_effects()
  }

  /// Takes the oldest recorded effect, or [`Effect::NoEffects`] when none was
  /// recorded.
  ///
  /// Mirrors `BehaviorTestKit.retrieveEffect`.
  pub fn retrieve_effect(&mut self) -> Effect<T> {
    self.context.poll_effect().unwrap_or(Effect::NoEffects)
  }

  /// Takes every recorded effect, oldest first.
  ///
  /// Mirrors `BehaviorTestKit.retrieveAllEffects`.
  pub fn retrieve_all_effects(&mut self) -> Vec<Effect<T>> {
    iter::from_fn(|| self.context.poll_effect()).collect()
  }

  /// Returns the inbox of `child`, a child the behavior spawned.
  ///
  /// Mirrors `BehaviorTestKit.childInbox(ref)`, which reads the child by the
  /// name in its path.
  ///
  /// # Panics
  ///
  /// Panics as [`Self::child_inbox_named`] does.
  pub fn child_inbox<U: Send + 'static>(&mut self, child: &ActorRef<U>) -> &TestInbox<U> {
    self.child_inbox_named(child.path().name())
  }

  /// Returns the inbox of the child named `name`.
  ///
  /// Mirrors `BehaviorTestKit.childInbox(name)`.
  ///
  /// # Panics
  ///
  /// Panics when the behavior spawned no child named `name`, as Pekko does,
  /// and as [`StubbedActorContext::child_inbox_named`] does.
  pub fn child_inbox_named<U: Send + 'static>(&mut self, name: &str) -> &TestInbox<U> {
    let children = self.context.children_names().join(",");
    match self.context.child_inbox_named(name) {
      | Some(inbox) => inbox,
      | None => panic!("Child not created: {name}. Children created: [{children}]"),
    }
  }

  /// Returns the test kit of `child`, a child the behavior spawned.
  ///
  /// Mirrors `BehaviorTestKit.childTestKit`.
  ///
  /// # Panics
  ///
  /// Panics as [`StubbedActorContext::child_test_kit`] does.
  pub fn child_test_kit<U: Send + 'static>(&mut self, child: &ActorRef<U>) -> &mut BehaviorTestKit<U> {
    self.context.child_test_kit(child)
  }

  /// Lets the behavior handle the message `message_factory` makes with a
  /// reference to reply to, and returns the inbox of the reply.
  ///
  /// Mirrors `BehaviorTestKit.runAsk`.
  ///
  /// # Panics
  ///
  /// Panics as [`Self::run`] does.
  pub fn run_ask<R: Send + 'static>(&mut self, message_factory: impl FnOnce(ActorRef<R>) -> T) -> ReplyInbox<R> {
    let reply_to = TestInbox::named("replyTo");
    self.run(message_factory(reply_to.actor_ref().clone()));
    ReplyInbox::new(reply_to)
  }

  /// Returns whether the actor is still alive.
  pub fn is_alive(&self) -> bool {
    self.current.is_alive()
  }

  /// Returns all log entries emitted by the behavior, oldest first, without
  /// clearing them.
  ///
  /// Mirrors `BehaviorTestKit.logEntries`.
  pub fn log_entries(&self) -> Vec<CapturedLogEvent> {
    self.context.log_entries()
  }

  /// Clears all captured log entries.
  ///
  /// Mirrors `BehaviorTestKit.clearLog`.
  pub fn clear_log(&self) {
    self.context.clear_log();
  }

  fn send_post_stop_on_failure(&mut self) {
    let current = self.current.clone();
    let stopped = panic::catch_unwind(AssertUnwindSafe(|| {
      let _guard = self.context.enter_actor_thread();
      if let Ok(next) = current.interpret_signal(&mut self.context, &Signal::PostStop) {
        drop(next.canonicalize(&current, &mut self.context));
      }
    }));
    drop(stopped);
  }

  /// Ends the handling of a message. A signal runs no tasks
  /// (`BehaviorTestKitImpl.scala:169-204`).
  fn finish_run(&mut self, outcome: StepOutcome<T>) -> Result<(), ActorError> {
    self.advance(outcome)?;
    self.run_tasks();
    Ok(())
  }

  /// Runs the tasks of the execution context. One that panics fails the
  /// behavior.
  fn run_tasks(&mut self) {
    if let Err(payload) = panic::catch_unwind(AssertUnwindSafe(|| self.context.system().run_all_tasks())) {
      self.send_post_stop_on_failure();
      panic::resume_unwind(payload);
    }
  }

  fn advance(&mut self, outcome: StepOutcome<T>) -> Result<(), ActorError> {
    match outcome {
      | Ok(Ok((returned, current))) => {
        self.returned = KeptValue::new(returned);
        self.context.set_current_behavior(current.clone());
        self.current = KeptValue::new(current);
        Ok(())
      },
      | Ok(Err(err)) => {
        self.send_post_stop_on_failure();
        Err(err)
      },
      | Err(payload) => {
        self.send_post_stop_on_failure();
        panic::resume_unwind(payload);
      },
    }
  }
}
