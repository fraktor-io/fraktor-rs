// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The actor context of a synchronous test.

use std::{
  any::{Any, TypeId},
  collections::BTreeMap,
  convert::Infallible,
  future::poll_fn,
  mem,
  panic::{self, AssertUnwindSafe},
  sync::{Arc, Mutex, PoisonError},
  thread::{self, ThreadId},
  time::Duration,
};

use fraktor_actor_domain::actor::Address;
use fraktor_actor_kernel::kernel::actor::{
  actor_path::{ActorPath, RootActorPath},
  scheduler::{Cancellable, InlineTaskExecutor, TaskExecutor},
};
use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_actor_kernel::kernel::pattern::detached::DetachedFuture;
use fraktor_actor_kernel::kernel::UserValue;
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  actor_system::ActorSystemView,
  behavior::{Behavior, Behaviors},
  context::{ActorContext, AskRequest, ChildBehavior, ErasedMessageAdapter, PipeToSelfRequest, ScheduleOncePayload},
  internal::{
    context::erased::{ErasedActorContext, FailedUnstash},
    timer::TimerSchedulerImpl,
  },
  logging::ActorLogger,
  props::Props,
  timer::TimerScheduler,
};

use crate::behavior_test_kit::{
  actor_system_stub::ActorSystemStub,
  actor_thread_guard::ActorThreadGuard,
  adapt_piped::AdaptPiped,
  any_inbox_ref::AnyInboxRef,
  captured_log_event::CapturedLogEvent,
  effect::spawned::Spawned,
  effect::spawned::SpawnedAdapter,
  effect::spawned::SpawnedAnonymous,
  effect::spawned::SpawnedAnonymousAdapter,
  effect::AskInitiated,
  effect::Effect,
  effect::MessageAdapter,
  effect::ReceiveTimeoutSet,
  effect::Scheduled,
  effect::WatchedWithErased,
  effect_queue::EffectQueue,
  function_ref::FunctionRef,
  ignore_ref::IgnoreRef,
  piped_futures::PipedFutures,
  piped_run_envelope::ReadySlot,
  registered_adapter_ref::RegisteredAdapterRef,
  stubbed::StubbedCancellable,
  stubbed::StubbedChild,
  stubbed::StubbedLogger,
  stubbed::StubbedPipe,
  stubbed::StubbedPipeDispatcher,
  stubbed::StubbedPipeHandle,
  stubbed::UnhandledMessages,
  stubbed::{ActiveTimers, StubbedTimerScheduler, TimerMap},
  test_inbox::{next_uid, TestInbox},
  BehaviorTestKit,
};
use fraktor_actor_typed_kernel::internal::supervision;
use fraktor_actor_typed_kernel::internal::supervision::SupervisorSignal;

/// The adapters of a stubbed actor, each with the type of the messages it takes.
type MessageAdapters = DropOneByOne<Vec<(TypeId, ErasedMessageAdapter<Box<dyn Any + Send>>)>>;

/// An actor context with no actor system behind it.
///
/// Mirrors `org.apache.pekko.actor.testkit.typed.internal.StubbedActorContext`
/// and the dead letters of its `ActorSystemStub`. Messages sent to the actor's
/// own reference land in its [`self_inbox`](Self::self_inbox), and messages
/// sent to the dead letters land in [`dead_letters`](Self::dead_letters).
pub struct StubbedActorContext<T: 'static> {
  // Dropped first: the futures are released before the queue drops the runs
  // of them it holds, which then find the futures released.
  piped_futures: PipedFutures,
  system: Arc<ActorSystemStub>,
  self_inbox: TestInbox<T>,
  dead_letters: TestInbox<T>,
  current: DropOneByOne<Option<Behavior<T>>>,
  unhandled: UnhandledMessages<T>,
  consumed_unhandled: usize,
  effects: EffectQueue<T>,
  /// The active timers every `TimerScheduler` of this actor shares.
  active_timers: ActiveTimers,
  children: DropOneByOne<BTreeMap<String, StubbedChild>>,
  anonymous_children: u64,
  logger: StubbedLogger,
  current_actor_thread: Arc<Mutex<Option<ThreadId>>>,
  message_adapters: MessageAdapters,
  message_adapter_ref: Option<ActorRef<Box<dyn Any + Send>>>,
  on_failure: DropOneByOne<Option<Behavior<T>>>,
  nested_on_failure: DropOneByOne<Vec<(usize, Box<dyn Any + Send>)>>,
  failed_unstashes: DropOneByOne<Vec<FailedUnstash<T>>>,
  monotonic_now: Duration,
}

impl<T: Send + 'static> StubbedActorContext<T> {
  /// Creates the context of an actor named `name`, under the user guardian
  /// of a stubbed system, that runs no behavior.
  ///
  /// Mirrors `new StubbedActorContext(name, currentBehaviorProvider)` with a
  /// provider that is never called: asking this context for its current
  /// behavior panics.
  pub fn new(name: &str) -> Self {
    Self::at(Self::user_guardian().with_child(name), next_uid())
  }

  /// Creates the context of the actor at `path` with `uid`.
  pub(crate) fn at(path: ActorPath, uid: i32) -> Self {
    Self::with_inbox(TestInbox::at(path, uid))
  }

  /// Creates the context of the actor whose own inbox is `self_inbox`.
  pub(crate) fn with_inbox(self_inbox: TestInbox<T>) -> Self {
    Self::with_inbox_and_system(self_inbox, Arc::new(ActorSystemStub::default()))
  }

  /// Creates the context of an actor sharing `system` with its parent context.
  pub(crate) fn with_inbox_and_system(self_inbox: TestInbox<T>, system: Arc<ActorSystemStub>) -> Self {
    let dead_letters = TestInbox::at(Self::dead_letters_path(), next_uid());
    Self {
      system,
      self_inbox,
      dead_letters,
      current: DropOneByOne(None),
      unhandled: UnhandledMessages::default(),
      consumed_unhandled: 0,
      effects: EffectQueue::new(),
      active_timers: ActiveTimers::default(),
      children: DropOneByOne::default(),
      anonymous_children: 0,
      logger: StubbedLogger::new(),
      current_actor_thread: Arc::new(Mutex::new(None)),
      message_adapters: MessageAdapters::default(),
      message_adapter_ref: None,
      on_failure: DropOneByOne(None),
      nested_on_failure: DropOneByOne::default(),
      failed_unstashes: DropOneByOne::default(),
      piped_futures: PipedFutures::default(),
      monotonic_now: Duration::ZERO,
    }
  }

  /// Returns the stubbed actor system backing this context.
  ///
  /// Mirrors `StubbedActorContext.system`.
  pub fn system(&self) -> &ActorSystemStub {
    self.system.as_ref()
  }

  /// Advances the stubbed monotonic clock used by supervision retry windows.
  pub fn advance_time(&mut self, delta: Duration) {
    self.monotonic_now = self.monotonic_now.saturating_add(delta);
  }

  /// Returns the path of the user guardian of the stubbed system.
  pub(crate) fn user_guardian() -> ActorPath {
    Self::system_root().with_child("user")
  }

  /// Returns the path of the dead letters of the stubbed system.
  pub(crate) fn dead_letters_path() -> ActorPath {
    Self::system_root().with_child("deadLetters")
  }

  fn system_root() -> RootActorPath {
    RootActorPath::new(Address::new("fraktor", "StubbedActorContext"))
  }

  /// Sets the behavior [`ActorContext::current_behavior`] answers with.
  pub(crate) fn set_current_behavior(&mut self, behavior: Behavior<T>) {
    self.current = DropOneByOne(Some(behavior));
  }

  /// Returns the inbox of the actor's own reference.
  pub fn self_inbox(&self) -> &TestInbox<T> {
    &self.self_inbox
  }

  /// Returns the inbox of the messages sent to the dead letters.
  pub fn dead_letters(&self) -> &TestInbox<T> {
    &self.dead_letters
  }

  /// Returns the messages of the type `T` that the behavior left unhandled,
  /// oldest first.
  ///
  /// [`unhandled_messages_any`](Self::unhandled_messages_any) also returns the
  /// messages of an inner behavior that takes another type.
  pub fn unhandled_messages(&self) -> &[T] {
    self.unhandled.typed()
  }

  /// Returns every message that the behavior left unhandled, oldest first.
  ///
  /// Mirrors `StubbedActorContext.unhandledMessages`, which keeps the messages
  /// of every type in one list. A behavior under `transform_messages` leaves
  /// messages of its inner type unhandled, so each message comes as `dyn Any`,
  /// and the test names the type that it expects with `downcast_ref`.
  pub fn unhandled_messages_any(&self) -> impl Iterator<Item = &(dyn Any + Send)> {
    self.unhandled.iter()
  }

  /// Returns how many messages a behavior left unhandled after consuming
  /// them by value, which [`unhandled_messages`](Self::unhandled_messages) and
  /// [`unhandled_messages_any`](Self::unhandled_messages_any) cannot hold.
  ///
  /// A delegator that takes its message by value and returns
  /// `Behaviors::unhandled()` from `ActorContext::delegate` leaves no payload
  /// behind; Pekko's `StubbedActorContext.unhandled` still holds the message
  /// there.
  pub fn consumed_unhandled_count(&self) -> usize {
    self.consumed_unhandled
  }

  /// Forgets the messages the behavior left unhandled, with or without a
  /// payload.
  pub fn clear_unhandled(&mut self) {
    self.unhandled.clear();
    self.consumed_unhandled = 0;
  }

  /// Returns the log entries emitted through `context.log()`, oldest first,
  /// without clearing them.
  ///
  /// Mirrors `StubbedActorContext.logEntries`.
  pub fn log_entries(&self) -> Vec<CapturedLogEvent> {
    self.logger.entries()
  }

  /// Clears all captured log entries.
  ///
  /// Mirrors `StubbedActorContext.clearLog`.
  pub fn clear_log(&self) {
    self.logger.clear();
  }

  /// Marks the calling thread as the active actor thread until the returned
  /// guard is dropped.
  pub(crate) fn enter_actor_thread(&self) -> ActorThreadGuard {
    self.set_current_actor_thread();
    ActorThreadGuard::new(Arc::clone(&self.current_actor_thread))
  }

  /// Runs `turn`, in which the behavior handles one input on its actor thread,
  /// and then drops every behavior that is still tied to a failed unstash, also
  /// after a panic.
  ///
  /// Within the turn each of them stays, because a supervisor may still go on
  /// with it. In Pekko an `UnstashException` carries its behavior
  /// (`StashBufferImpl.scala:270-295`), which is garbage with the exception.
  pub(crate) fn run_turn<R>(&mut self, turn: impl FnOnce(&mut Self) -> R) -> thread::Result<R> {
    let outcome = panic::catch_unwind(AssertUnwindSafe(|| {
      let _guard = self.enter_actor_thread();
      turn(self)
    }));
    drop(mem::take(&mut self.failed_unstashes));
    outcome
  }

  fn set_current_actor_thread(&self) {
    let caller = thread::current().id();
    let existing = {
      let mut guard = self.current_actor_thread.lock().unwrap_or_else(PoisonError::into_inner);
      if let Some(active) = *guard {
        Some(active)
      } else {
        *guard = Some(caller);
        None
      }
    };
    if let Some(active) = existing {
      let own = self.self_inbox.actor_ref();
      panic!(
        "Invalid access by thread from the outside of {own:?}. Current message is processed by {active:?}, but also \
         accessed from {caller:?}."
      );
    }
  }

  fn check_current_actor_thread(&self) {
    let caller = thread::current().id();
    let active = *self.current_actor_thread.lock().unwrap_or_else(PoisonError::into_inner);
    match active {
      | Some(active_thread) if active_thread == caller => {},
      | Some(active_thread) => {
        let own = self.self_inbox.actor_ref();
        panic!(
          "Unsupported access to ActorContext operation from the outside of {own:?}. Current message is processed by \
           {active_thread:?}, but ActorContext was called from {caller:?}."
        );
      },
      | None => {
        let own = self.self_inbox.actor_ref();
        panic!(
          "Unsupported access to ActorContext from the outside of {own:?}. No message is currently processed by the \
           actor, but ActorContext was called from {caller:?}."
        );
      },
    }
  }

  /// Takes the oldest recorded effect out of the record.
  pub(crate) fn poll_effect(&mut self) -> DropOneByOne<Option<Effect<T>>> {
    self.effects.poll()
  }

  /// Returns whether an effect is recorded and not taken yet.
  pub(crate) fn has_effects(&self) -> bool {
    !self.effects.is_empty()
  }

  fn push_effect(&self, effect: Effect<T>) {
    self.effects.push(effect);
  }

  /// Returns the inbox of `child`, a child this context spawned.
  ///
  /// Mirrors `StubbedActorContext.childInbox(ref)`. The child started when it
  /// was spawned.
  ///
  /// # Panics
  ///
  /// Panics when `child` is not a child of this context, or its messages are
  /// not of type `U`.
  pub fn child_inbox<U: Send + 'static>(&mut self, child: &ActorRef<U>) -> &TestInbox<U> {
    self.child_test_kit(child).self_inbox()
  }

  /// Returns the inbox of the child named `name`, when this context spawned
  /// one.
  ///
  /// Mirrors `StubbedActorContext.childInbox(name)`. The child started when it
  /// was spawned.
  ///
  /// # Panics
  ///
  /// Panics when the messages of the child are not of type `U`.
  pub fn child_inbox_named<U: Send + 'static>(&mut self, name: &str) -> Option<&TestInbox<U>> {
    self.children.get_mut(name).map(|child| child.test_kit::<U>().self_inbox())
  }

  /// Returns the test kit of `child`, a child this context spawned.
  ///
  /// Mirrors `StubbedActorContext.childTestKit`. The child started when it
  /// was spawned; its test kit takes over what it did while it started.
  ///
  /// # Panics
  ///
  /// Panics when `child` is not a child of this context, or its messages are
  /// not of type `U`.
  pub fn child_test_kit<U: Send + 'static>(&mut self, child: &ActorRef<U>) -> &mut BehaviorTestKit<U> {
    let own = self.self_inbox.actor_ref().clone();
    match self.children.get_mut(child.path().name()) {
      | Some(stubbed) if stubbed.actor_ref() == child => stubbed.test_kit(),
      | _ => panic!("{child:?} is not a child of {own:?}"),
    }
  }

  /// Returns the names of the children, in order.
  ///
  /// Mirrors `StubbedActorContext.childrenNames`.
  pub(crate) fn children_names(&self) -> Vec<&str> {
    self.children.keys().map(String::as_str).collect()
  }

  /// Records that the behavior watches `other`, to be sent `message`, without
  /// asking for the message type's equality.
  fn record_watched_with(&mut self, other: &ActorRef<Infallible>, message: T) {
    self.push_effect(Effect::WatchedWith(other.clone(), message));
  }

  /// Records that a behavior whose message type may not be `T` watches `other`, to be sent `message`, which
  /// `eq_fn` compares. A child that starts records every `watchWith` so.
  pub(crate) fn record_watched_with_erased(
    &mut self,
    other: &ActorRef<Infallible>,
    message: Box<dyn Any + Send>,
    eq_fn: fn(&(dyn Any + Send), &(dyn Any + Send)) -> bool,
  ) {
    self.push_effect(Effect::WatchedWithErased(WatchedWithErased::new(other.clone(), message, eq_fn)));
  }

  /// Records that the behavior set a receive timeout of `timeout` with
  /// `message`, as `EffectfulActorContext.setReceiveTimeout`
  /// (`EffectfulActorContext.scala:150-153`) records it and sends nothing.
  fn record_receive_timeout_set(&mut self, timeout: Duration, message: T) {
    self.push_effect(Effect::ReceiveTimeoutSet(ReceiveTimeoutSet::new(timeout, message)));
    self.check_current_actor_thread();
  }

  fn next_anonymous_name(&mut self) -> String {
    let name = base64(self.anonymous_children);
    self.anonymous_children += 1;
    name
  }

  /// Adapts a message delivered through the shared `message_adapter` reference
  /// using the most recently registered adapter for `message_type`.
  pub(crate) fn adapt_registered(&self, message_type: TypeId, payload: Box<dyn Any + Send>) -> Box<dyn Any + Send> {
    // The message belongs to the kit until an adapter of the user takes it.
    let payload = UserValue::new(payload);
    let found = self
      .message_adapters
      .iter()
      .find(|(ty, _)| *ty == message_type)
      .or_else(|| self.message_adapters.iter().find(|(ty, _)| *ty == TypeId::of::<Box<dyn Any + Send>>()));
    match found {
      | Some((_, adapt)) => adapt(payload.into_inner()),
      | None => panic!("can't find a message adaptor for {message_type:?}"),
    }
  }

  fn internal_spawn_message_adapter(
    &mut self,
    adapt: ErasedMessageAdapter<Box<dyn Any + Send>>,
    name: Option<&str>,
  ) -> ActorRef<Box<dyn Any + Send>> {
    let child_name = match name {
      | Some(n) if !n.is_empty() => format!("{}-{n}", self.next_anonymous_name()),
      | _ => self.next_anonymous_name(),
    };
    let path = self.self_inbox.actor_ref().path().with_child(&child_name);
    let uid = next_uid();
    self.children.insert(child_name, StubbedChild::ignoring(path.clone(), uid, Arc::clone(&self.system)));
    ActorRef::new(Arc::new(FunctionRef::new(path, uid, ErasedActorContext::self_ref(self), adapt)))
  }

  fn erase_typed_message(message: T) -> Box<dyn Any + Send> {
    let boxed: Box<dyn Any + Send> = Box::new(message);
    match boxed.downcast::<Box<dyn Any + Send>>() {
      | Ok(inner) => *inner,
      | Err(boxed) => boxed,
    }
  }
}

impl StubbedActorContext<Box<dyn Any + Send>> {
  /// Returns a timer scheduler of this context of a child that starts, whose
  /// messages are of the child's message type, which `clone_message` copies.
  ///
  /// It shares the active timers of the child, and records into the child's
  /// queue, so the child's test kit takes both over.
  pub(crate) fn erased_timer_scheduler(
    &self,
    clone_message: fn(&(dyn Any + Send + Sync)) -> Box<dyn Any + Send>,
  ) -> Arc<dyn TimerSchedulerImpl<Arc<dyn Any + Send + Sync>>> {
    let self_ref = self.self_inbox.actor_ref().clone();
    let deliver = Arc::new(move |message: &Arc<dyn Any + Send + Sync>| self_ref.tell(clone_message(&**message)));
    let record_message = Arc::new(move |message: &Arc<dyn Any + Send + Sync>| {
      (Some(clone_message(&**message)), Some(Arc::clone(message)))
    });
    Arc::new(StubbedTimerScheduler::delivering(
      deliver,
      record_message,
      self.effects.clone(),
      self.active_timers.clone(),
    ))
  }

  /// Returns this context of a child that started, typed with the child's
  /// message type `U`, whose own messages and dead letters are read through
  /// `self_inbox` and `dead_letters`.
  ///
  /// The messages that a behavior under `transform_messages` has recorded may be of another type. They stay
  /// erased, as in the context of an actor whose own behavior is transformed.
  pub(crate) fn into_typed<U: Send + 'static>(
    self,
    self_inbox: TestInbox<U>,
    dead_letters: TestInbox<U>,
  ) -> StubbedActorContext<U> {
    // A timer scheduler the child made while it started keeps recording into
    // the erased queue, which from now on forwards to the typed one.
    let effects = EffectQueue::new();
    self.effects.forward_into(effects.clone(), Effect::into_typed::<U>);
    StubbedActorContext {
      system: self.system,
      unhandled: self.unhandled.into_typed(),
      consumed_unhandled: self.consumed_unhandled,
      effects,
      active_timers: self.active_timers,
      self_inbox,
      dead_letters,
      current: DropOneByOne(None),
      children: self.children,
      anonymous_children: self.anonymous_children,
      logger: self.logger,
      current_actor_thread: self.current_actor_thread,
      message_adapters: self.message_adapters,
      message_adapter_ref: self.message_adapter_ref,
      on_failure: DropOneByOne(None),
      nested_on_failure: DropOneByOne::default(),
      failed_unstashes: DropOneByOne::default(),
      monotonic_now: self.monotonic_now,
      piped_futures: self.piped_futures,
    }
  }
}

/// Encodes `number` as Pekko's `Helpers.base64` does, after a `$`.
fn base64(mut number: u64) -> String {
  const CHARS: &[u8; 64] = b"abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789+~";
  let mut name = String::from("$");
  loop {
    name.push(char::from(CHARS[(number & 63) as usize]));
    number >>= 6;
    if number == 0 {
      return name;
    }
  }
}

impl<T: Send + 'static> ActorContext<T> for StubbedActorContext<T> {
  fn self_ref(&self) -> ActorRef<T> {
    self.self_inbox.actor_ref().clone()
  }

  fn system(&self) -> &dyn ActorSystemView {
    self.system.as_ref()
  }

  fn execution_context(&self) -> Arc<dyn TaskExecutor> {
    self.system.execution_context()
  }

  fn current_behavior(&self) -> Behavior<T> {
    match self.current.as_ref() {
      | Some(behavior) => behavior.clone(),
      | None => panic!("the stubbed actor context of {} runs no behavior", self.self_inbox.actor_ref().path()),
    }
  }

  fn on_unhandled(&mut self, message: T) {
    self.unhandled.push(message);
  }

  fn on_unhandled_empty(&mut self) {
    self.consumed_unhandled += 1;
  }

  fn send_to_dead_letters(&mut self, message: T) {
    self.dead_letters.actor_ref().tell(message);
  }

  fn children(&self) -> Vec<ActorRef<Infallible>> {
    self.children.values().map(|child| child.actor_ref().to_nothing()).collect()
  }

  fn child(&self, name: &str) -> Option<ActorRef<Infallible>> {
    self.children.get(name).map(|child| child.actor_ref().to_nothing())
  }

  fn spawn_child(
    &mut self,
    behavior: ChildBehavior,
    name: Option<&str>,
    props: Props,
  ) -> ActorRef<Box<dyn Any + Send>> {
    let behavior = UserValue::new(behavior);
    let child_name = match name {
      | Some(name) if self.children.contains_key(name) => panic!("actor name {name} is already taken"),
      | Some(name) => name.to_owned(),
      | None => self.next_anonymous_name(),
    };
    let path = self.self_inbox.actor_ref().path().with_child(&child_name);
    let child = StubbedChild::new(behavior.clone(), path, next_uid(), Arc::clone(&self.system));
    let actor_ref = child.actor_ref().clone();
    self.children.insert(child_name.clone(), child);
    let behavior = behavior.into_inner();
    let effect = match name {
      | Some(_) => Effect::Spawned(Spawned::of(behavior, &child_name, props, actor_ref.to_nothing())),
      | None => Effect::SpawnedAnonymous(SpawnedAnonymous::of(behavior, props, actor_ref.to_nothing())),
    };
    self.push_effect(effect);
    actor_ref
  }

  fn stop_child(&mut self, child: &ActorRef<Infallible>) {
    self.push_effect(Effect::Stopped(child.path().name().to_owned()));
    let own = self.self_inbox.actor_ref();
    assert!(
      child.path().parent() == *own.path(),
      "Only direct children of an actor can be stopped through the actor context, but [{child:?}] is not a child \
         of [{own:?}]. Stopping other actors has to be expressed as an explicit stop message that the actor accepts."
    );
    self.children.remove(child.path().name());
  }

  fn watch_ref(&mut self, other: &ActorRef<Infallible>) {
    self.push_effect(Effect::Watched(other.clone()));
  }

  fn unwatch_ref(&mut self, other: &ActorRef<Infallible>) {
    self.push_effect(Effect::Unwatched(other.clone()));
  }

  fn watch_ref_with(&mut self, other: &ActorRef<Infallible>, message: T)
  where
    T: PartialEq,
  {
    self.record_watched_with(other, message);
  }

  fn watch_ref_with_any(&mut self, other: &ActorRef<Infallible>, message: T) {
    self.record_watched_with(other, message);
  }

  fn set_receive_timeout(&mut self, timeout: Duration, message: T)
  where
    T: Clone + Send + Sync,
  {
    self.record_receive_timeout_set(timeout, message);
  }

  fn cancel_receive_timeout(&mut self) {
    ErasedActorContext::cancel_receive_timeout(self);
  }

  fn log(&self) -> &dyn ActorLogger {
    self.check_current_actor_thread();
    &self.logger
  }

  fn set_logger_name(&mut self, _name: &str) {
    self.check_current_actor_thread();
  }

  fn keep_behavior_on_failure(&mut self, behavior: &Behavior<T>) -> bool {
    if self.on_failure.is_some() {
      return false;
    }
    self.on_failure = DropOneByOne(Some(behavior.clone()));
    true
  }

  fn forget_behavior_on_failure(&mut self) {
    self.on_failure.clear();
    self.nested_on_failure.clear();
  }

  fn take_behavior_on_failure(&mut self) -> Option<Behavior<T>> {
    self.nested_on_failure.clear();
    self.on_failure.take()
  }

  fn cancel_all_timers(&mut self) {
    drop(self.active_timers.replace(TimerMap::default()));
  }

  fn now_monotonic(&self) -> Duration {
    self.monotonic_now
  }

  fn schedule_supervisor_signal(&mut self, _delay: Duration, _signal: SupervisorSignal) -> Arc<dyn Cancellable> {
    Arc::new(StubbedCancellable::new())
  }

  fn timer_scheduler(&mut self) -> TimerScheduler<T>
  where
    T: Clone + Send + Sync,
  {
    TimerScheduler::new(Arc::new(StubbedTimerScheduler::new(
      self.self_inbox.actor_ref().clone(),
      self.effects.clone(),
      self.active_timers.clone(),
    )))
  }

  fn schedule_once_erased(
    &mut self,
    delay: Duration,
    target: &ActorRef<Infallible>,
    payload: Box<dyn ScheduleOncePayload>,
  ) -> Arc<dyn Cancellable> {
    // Pekko's `EffectfulActorContext.scheduleOnce` records the message and
    // sends nothing (`StubbedActorContext.scheduleOnce` only makes a
    // `Cancellable`).
    self.push_effect(Effect::Scheduled(Scheduled::new(delay, target.clone(), payload.into_any())));
    Arc::new(StubbedCancellable::new())
  }

  fn spawn_message_adapter_erased(
    &mut self,
    adapt: ErasedMessageAdapter<T>,
    name: Option<&str>,
  ) -> ActorRef<Box<dyn Any + Send>> {
    let erased: ErasedMessageAdapter<Box<dyn Any + Send>> = Arc::new(move |msg| Self::erase_typed_message(adapt(msg)));
    ErasedActorContext::spawn_message_adapter_erased(self, erased, name)
  }

  fn message_adapter_erased(
    &mut self,
    message_type: TypeId,
    message_type_name: &'static str,
    adapt: ErasedMessageAdapter<T>,
  ) -> ActorRef<Box<dyn Any + Send>> {
    let erased: ErasedMessageAdapter<Box<dyn Any + Send>> = Arc::new(move |msg| Self::erase_typed_message(adapt(msg)));
    ErasedActorContext::message_adapter_erased(self, message_type, message_type_name, erased)
  }

  fn ask_erased(&mut self, request: AskRequest<T>) {
    assert!(
      !request.response_timeout().is_zero(),
      "Timeout length must be positive, question not sent to [{:?}]",
      request.target()
    );
    let ignore_ref = ActorRef::new(Arc::new(IgnoreRef::new(Self::system_root().with_child("ignore"), next_uid())));
    let effect = AskInitiated::emitted(request, ignore_ref);
    self.push_effect(Effect::AskInitiated(effect));
  }

  fn pipe_to_self_erased(&mut self, request: PipeToSelfRequest<T>) {
    ErasedActorContext::pipe_to_self_erased(self, request.map_target(Self::erase_typed_message));
  }

  fn as_erased_context(&mut self) -> Option<&mut dyn ErasedActorContext> {
    Some(self)
  }
}

impl<T: Send + 'static> ErasedActorContext for StubbedActorContext<T> {
  fn self_ref(&self) -> ActorRef<Box<dyn Any + Send>> {
    ActorRef::new(Arc::new(AnyInboxRef::new(
      self.self_inbox.actor_ref().path().clone(),
      self.self_inbox.actor_ref().uid(),
      self.self_inbox.queue(),
    )))
  }

  fn system(&self) -> &dyn ActorSystemView {
    self.system.as_ref()
  }

  fn execution_context(&self) -> Arc<dyn TaskExecutor> {
    self.system.execution_context()
  }

  fn on_unhandled(&mut self, message: Box<dyn Any + Send>) {
    self.unhandled.push_any(message);
  }

  fn on_unhandled_empty(&mut self) {
    ActorContext::on_unhandled_empty(self);
  }

  fn send_to_dead_letters(&mut self, message: Box<dyn Any + Send>) {
    match message.downcast::<T>() {
      | Ok(typed) => ActorContext::send_to_dead_letters(self, *typed),
      | Err(other) => self.dead_letters.queue().push(other),
    }
  }

  fn children(&self) -> Vec<ActorRef<Infallible>> {
    ActorContext::children(self)
  }

  fn child(&self, name: &str) -> Option<ActorRef<Infallible>> {
    ActorContext::child(self, name)
  }

  fn spawn_child(
    &mut self,
    behavior: ChildBehavior,
    name: Option<&str>,
    props: Props,
  ) -> ActorRef<Box<dyn Any + Send>> {
    ActorContext::spawn_child(self, behavior, name, props)
  }

  fn stop_child(&mut self, child: &ActorRef<Infallible>) {
    ActorContext::stop_child(self, child);
  }

  fn watch_ref(&mut self, other: &ActorRef<Infallible>) {
    ActorContext::watch_ref(self, other);
  }

  fn unwatch_ref(&mut self, other: &ActorRef<Infallible>) {
    ActorContext::unwatch_ref(self, other);
  }

  fn watch_ref_with(&mut self, other: &ActorRef<Infallible>, message: Box<dyn Any + Send>) {
    self.watch_ref_with_eq(other, message, WatchedWithErased::never_equal);
  }

  fn watch_ref_with_eq(
    &mut self,
    other: &ActorRef<Infallible>,
    message: Box<dyn Any + Send>,
    eq_fn: fn(&(dyn Any + Send), &(dyn Any + Send)) -> bool,
  ) {
    match message.downcast::<T>() {
      | Ok(typed) => self.record_watched_with(other, *typed),
      | Err(erased) => self.record_watched_with_erased(other, erased, eq_fn),
    }
  }

  fn set_receive_timeout_erased(
    &mut self,
    timeout: Duration,
    message: Arc<dyn Any + Send + Sync>,
    _clone_message: fn(&(dyn Any + Send + Sync)) -> Box<dyn Any + Send>,
  ) {
    self.push_effect(Effect::ReceiveTimeoutSet(ReceiveTimeoutSet::new_erased(timeout, message)));
    self.check_current_actor_thread();
  }

  /// Mirrors `EffectfulActorContext.cancelReceiveTimeout`
  /// (`EffectfulActorContext.scala:154-157`).
  fn cancel_receive_timeout(&mut self) {
    self.push_effect(Effect::ReceiveTimeoutCancelled);
    self.check_current_actor_thread();
  }

  fn log(&self) -> &dyn ActorLogger {
    ActorContext::log(self)
  }

  fn set_logger_name(&mut self, name: &str) {
    ActorContext::set_logger_name(self, name);
  }

  fn timer_scheduler_erased(
    &mut self,
    clone_message: fn(&(dyn Any + Send + Sync)) -> Box<dyn Any + Send>,
  ) -> Arc<dyn TimerSchedulerImpl<Arc<dyn Any + Send + Sync>>> {
    let self_ref = ErasedActorContext::self_ref(self);
    let deliver = Arc::new(move |message: &Arc<dyn Any + Send + Sync>| self_ref.tell(clone_message(&**message)));
    let record_message = Arc::new(move |message: &Arc<dyn Any + Send + Sync>| {
      if !(**message).is::<T>() {
        return (None, Some(Arc::clone(message)));
      }
      (clone_message(&**message).downcast::<T>().ok().map(|typed| *typed), None)
    });
    Arc::new(StubbedTimerScheduler::delivering(
      deliver,
      record_message,
      self.effects.clone(),
      self.active_timers.clone(),
    ))
  }

  fn schedule_once_erased(
    &mut self,
    delay: Duration,
    target: &ActorRef<Infallible>,
    payload: Box<dyn ScheduleOncePayload>,
  ) -> Arc<dyn Cancellable> {
    ActorContext::schedule_once_erased(self, delay, target, payload)
  }

  fn spawn_message_adapter_erased(
    &mut self,
    adapt: ErasedMessageAdapter<Box<dyn Any + Send>>,
    name: Option<&str>,
  ) -> ActorRef<Box<dyn Any + Send>> {
    let adapter_ref = self.internal_spawn_message_adapter(adapt, name);
    let effect = match name {
      | Some(n) => Effect::SpawnedAdapter(SpawnedAdapter::of(n, adapter_ref.to_nothing())),
      | None => Effect::SpawnedAnonymousAdapter(SpawnedAnonymousAdapter::of(adapter_ref.to_nothing())),
    };
    self.push_effect(effect);
    adapter_ref
  }

  fn message_adapter_erased(
    &mut self,
    message_type: TypeId,
    message_type_name: &'static str,
    adapt: ErasedMessageAdapter<Box<dyn Any + Send>>,
  ) -> ActorRef<Box<dyn Any + Send>> {
    // The function that is replaced goes first, and a panic of its drop would meet the one of `adapt`.
    let replaced: MessageAdapters =
      DropOneByOne(self.message_adapters.extract_if(.., |(ty, _)| *ty == message_type).collect());
    drop(replaced);
    self.message_adapters.insert(0, (message_type, Arc::clone(&adapt)));
    let adapter_ref = if let Some(existing) = &self.message_adapter_ref {
      existing.clone()
    } else {
      let child_name = format!("{}-adapter", self.next_anonymous_name());
      let path = self.self_inbox.actor_ref().path().with_child(&child_name);
      let uid = next_uid();
      let child = StubbedChild::new(
        ChildBehavior::new(Behaviors::ignore::<Box<dyn Any + Send>>()),
        path.clone(),
        uid,
        Arc::clone(&self.system),
      );
      self.children.insert(child_name, child);
      let created = ActorRef::new(Arc::new(RegisteredAdapterRef::new(path, uid, self.self_inbox.queue())));
      self.message_adapter_ref = Some(created.clone());
      created
    };
    self.push_effect(Effect::MessageAdapter(MessageAdapter::new_erased(message_type, message_type_name, adapt)));
    adapter_ref
  }

  fn ask_erased(&mut self, request: AskRequest<Box<dyn Any + Send>>) {
    assert!(
      !request.response_timeout().is_zero(),
      "Timeout length must be positive, question not sent to [{:?}]",
      request.target()
    );
    let ignore_ref = ActorRef::new(Arc::new(IgnoreRef::new(Self::system_root().with_child("ignore"), next_uid())));
    let effect = AskInitiated::emitted_erased(request, ignore_ref);
    self.push_effect(Effect::AskInitiated(effect));
  }

  fn pipe_to_self_erased(&mut self, request: PipeToSelfRequest<Box<dyn Any + Send>>) {
    let queue = self.self_inbox.queue();
    let ready: ReadySlot = Arc::new(Mutex::new(None));
    let pipe = Arc::new(StubbedPipe::new(request.into_future()));
    self.piped_futures.keep(StubbedPipeHandle::new(&pipe));
    let dispatcher = StubbedPipeDispatcher::new(Arc::clone(&pipe), Arc::clone(&ready), Box::new(queue.weak_pusher()));
    let delivered = Arc::clone(&ready);
    DetachedFuture::start(poll_fn(move |context| pipe.poll(context)), Arc::new(dispatcher)).on_complete(
      move |outcome| {
        let adapt = outcome.unwrap_or_else(|failure| panic!("the kit's own poll of a piped future failed: {failure}"));
        let previous = delivered.lock().unwrap_or_else(PoisonError::into_inner).replace(adapt);
        drop(previous);
      },
      Arc::new(InlineTaskExecutor::new()),
    );
    let piped = ready.lock().unwrap_or_else(PoisonError::into_inner).take();
    if let Some(adapt) = piped {
      queue.push(Box::new(AdaptPiped::new(adapt)));
    }
  }

  fn cancel_all_timers(&mut self) {
    ActorContext::cancel_all_timers(self);
  }

  fn now_monotonic(&self) -> Duration {
    ActorContext::now_monotonic(self)
  }

  fn schedule_supervisor_signal(
    &mut self,
    delay: Duration,
    signal: supervision::SupervisorSignal,
  ) -> Arc<dyn Cancellable> {
    ActorContext::schedule_supervisor_signal(self, delay, signal)
  }

  fn current_behavior_erased(&self) -> Option<Box<dyn Any>> {
    self.current.as_ref().map(|b| Box::new(b.clone()) as Box<dyn Any>)
  }

  fn keep_behavior_on_failure_erased(&mut self, behavior: Box<dyn Any>) -> bool {
    match behavior.downcast::<Behavior<T>>() {
      | Ok(b) => ActorContext::keep_behavior_on_failure(self, &b),
      | Err(_) => false,
    }
  }

  fn keep_nested_behavior_on_failure_erased(
    &mut self,
    nested_layers: Vec<(usize, Box<dyn Any + Send>)>,
    outer: Box<dyn Any + Send>,
  ) -> bool {
    let kept_outer = match outer.downcast::<Behavior<T>>() {
      | Ok(b) => ActorContext::keep_behavior_on_failure(self, &b),
      | Err(_) => false,
    };
    if kept_outer {
      self.nested_on_failure = DropOneByOne(nested_layers);
      true
    } else {
      false
    }
  }

  fn kept_behavior_depth(&self) -> Option<usize> {
    let around = self.nested_on_failure.iter().map(|(depth, _)| *depth).max();
    self.on_failure.is_some().then(|| around.unwrap_or(0))
  }

  fn forget_behavior_on_failure(&mut self) {
    ActorContext::forget_behavior_on_failure(self);
  }

  fn tie_behavior_to_failure(&mut self, failure: &Arc<()>) {
    FailedUnstash::tie(&mut self.failed_unstashes, failure, &mut self.on_failure, &mut self.nested_on_failure);
  }

  fn recall_behavior_of_failure(&mut self, failure: &Arc<()>) {
    FailedUnstash::recall(&mut self.failed_unstashes, failure, &mut self.on_failure, &mut self.nested_on_failure);
  }

  fn take_behavior_on_failure_erased(&mut self, expected_type: TypeId) -> Option<Box<dyn Any>> {
    if expected_type != TypeId::of::<Behavior<T>>() {
      return None;
    }
    ActorContext::take_behavior_on_failure(self).map(|b| Box::new(b) as Box<dyn Any>)
  }

  fn take_nested_behavior_on_failure_erased(
    &mut self,
    expected_type: TypeId,
    expected_depth: usize,
  ) -> Option<Box<dyn Any + Send>> {
    let index = self
      .nested_on_failure
      .iter()
      .position(|(depth, b)| *depth == expected_depth && (**b).type_id() == expected_type)?;
    let (_, matched) = self.nested_on_failure.swap_remove(index);
    self.nested_on_failure.clear();
    self.on_failure.clear();
    Some(matched)
  }
}
