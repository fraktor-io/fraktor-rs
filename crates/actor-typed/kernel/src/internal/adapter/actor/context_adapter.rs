// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The context of a typed actor that runs in a kernel system.

use alloc::string::ToString;
use alloc::{boxed::Box, format, sync::Arc, vec::Vec};
use core::{
  any::{Any, TypeId},
  cell::OnceCell,
  convert::Infallible,
  error::Error,
  fmt,
  future::Future,
  pin::Pin,
  task::{Context, Poll, Waker},
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef as ClassicActorRef;
use fraktor_actor_kernel::kernel::actor::dead_letter::DeadLetter;
use fraktor_actor_kernel::kernel::actor::error::ActorCreationError;
use fraktor_actor_kernel::kernel::actor::receive_timeout::ReceiveTimeoutSetting;
use fraktor_actor_kernel::kernel::actor::scheduler::Cancellable;
use fraktor_actor_kernel::kernel::actor::scheduler::FnSchedulerTask;
use fraktor_actor_kernel::kernel::actor::scheduler::ScheduleError;
use fraktor_actor_kernel::kernel::actor::scheduler::TaskExecutor;
use fraktor_actor_kernel::kernel::actor::ActorContext as ClassicActorContext;
use fraktor_actor_kernel::kernel::actor::Dropped;
use fraktor_actor_kernel::kernel::actor::Props as ClassicProps;
use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::pattern::AskError;
use fraktor_actor_kernel::kernel::pattern::{AskStart, NonPositiveAskTimeoutError};
use fraktor_actor_kernel::kernel::routing::TimeoutError;
use fraktor_actor_kernel::kernel::timing::timeout::Timeout;
use fraktor_actor_kernel::kernel::UserValue;
use spin::Mutex;

use crate::{
  actor_ref::ActorRef,
  actor_system::{ActorSystemView, RestartStashCapacity},
  behavior::Behavior,
  context::{
    ActorContext, AskRequest, ChildBehavior, EffectorScope, ErasedMessageAdapter, PipeToSelfRequest,
    ScheduleOncePayload,
  },
  internal::{
    actor_ref::ErasedMessage,
    adapter::{
      actor::ActorAdapterState,
      carried::{CarriedMessage, ErasedCarriedMessage},
      classic::ErasedClassicRef,
      logger::KernelActorLogger,
      AdaptMessage, AdaptWithRegisteredMessageAdapter, ErasedWatchMessage, KernelActorSystemView,
    },
    context::erased::{ErasedActorContext, ErasedTimerSchedulerView, FailedUnstash},
    supervision::SupervisorSignal,
    timer::{
      actor::{ActorTimers, ActorTimersHandle},
      ErasedTimerAdapter, ErasedTimerPayload, TimerSchedulerImpl,
    },
  },
  logging::ActorLogger,
  props::Props,
  timer::TimerScheduler,
};

use crate::internal::context::erased::ErasedContextView;

/// The typed context a behavior sees while its actor handles one input.
///
/// Mirrors `ActorContextAdapter`. It borrows the kernel's context for the
/// one delivery the actor is handling, and answers with the behavior the
/// actor runs at the start of that delivery. All that lasts longer than the
/// delivery is in the [`ActorAdapterState`] of the actor.
pub(crate) struct ActorContextAdapter<'a, 'k, T: 'static> {
  classic: &'a mut ClassicActorContext<'k>,
  current: &'a Behavior<T>,
  state: &'a mut ActorAdapterState<T>,
}

impl<'a, 'k, T: Send + 'static> ActorContextAdapter<'a, 'k, T> {
  /// Asks `request`'s target as `AskPattern.ask` does and has the context that
  /// completes the ask run `on_complete` with the outcome
  /// (`ActorContextImpl.scala:230-234, 281-283`).
  ///
  /// The callback comes after the request, so a request that cannot be made
  /// leaves nobody who waits for the outcome.
  fn ask_then(
    &mut self,
    request: AskRequest<Box<dyn Any + Send>>,
    timeout: Duration,
    on_complete: impl FnOnce(Result<Box<dyn Any + Send>, Arc<dyn Error + Send + Sync>>) + Send + 'static,
  ) {
    let take_reply = request.take_reply();
    let anchor = request.target().classic_ref().unwrap_or_else(|| self.classic.self_ref());
    let mut sent = false;
    let mut ask = anchor.ask_with_reply_to_via(
      Timeout::new(timeout),
      request.request_type_name(),
      |replier| request.create(ActorRef::new(Arc::new(ErasedClassicRef::new(replier, ErasedMessage::into_message)))),
      |send| {
        sent = true;
        drop(send());
      },
    );
    if !sent && ask.is_completed() {
      if let Poll::Ready(Err(AskError::Failed(cause))) =
        Pin::new(&mut ask).poll(&mut Context::from_waker(Waker::noop()))
      {
        assert!(!cause.is::<ScheduleError>(), "{cause}");
      }
    }
    ask.into_on_complete(move |outcome| {
      on_complete(match outcome {
        | Ok(reply) => Ok(match take_reply(reply) {
          | Ok(boxed) => boxed,
          | Err(reply) => Box::new(reply),
        }),
        // A failure that the recipient sent stays what it is. The typed ask
        // names its timeout a `TimeoutException` (`AskPattern.scala:142`).
        | Err(AskError::Failed(cause)) => Err(cause),
        | Err(timeout) => Err(Self::ask_failure(TimeoutError::new(timeout.to_string()))),
      });
    });
  }

  /// Joins `classic` to what the actor that runs `current` keeps in `state`.
  pub(crate) fn new(
    classic: &'a mut ClassicActorContext<'k>,
    current: &'a Behavior<T>,
    state: &'a mut ActorAdapterState<T>,
  ) -> Self {
    Self { classic, current, state }
  }

  /// `cause` as the failure that the function of an ask gets.
  fn ask_failure(cause: impl Error + Send + Sync + 'static) -> Arc<dyn Error + Send + Sync> {
    let cause: Box<dyn Error + Send + Sync> = Box::new(cause);
    Arc::from(cause)
  }

  /// Returns the actor's view of the system, which is made once.
  fn system_view(&self) -> &dyn ActorSystemView {
    self
      .state
      .ensure_cold()
      .system
      .get_or_init(|| {
        Box::new(KernelActorSystemView::new(self.classic.self_ref().path().root().clone(), self.classic.system()))
      })
      .as_ref()
  }

  /// Returns the typed reference to the actor the kernel names `target`.
  fn typed_ref<U: Send + 'static>(target: ClassicActorRef) -> ActorRef<U> {
    ActorRef::from_classic(target)
  }

  /// Returns the kernel's reference to `other`.
  ///
  /// # Panics
  ///
  /// Panics when no kernel actor is behind `other`, as Pekko's `toClassic`
  /// throws `UnsupportedOperationException`.
  fn to_classic(other: &ActorRef<Infallible>) -> ClassicActorRef {
    match other.classic_ref() {
      | Some(classic) => classic,
      | None => panic!("Only adapted classic ActorRefs permissible ({other:?})"),
    }
  }

  fn ensure_timers(&mut self) -> Arc<ActorTimers<ErasedTimerPayload>> {
    let cold = self.state.ensure_cold_mut();
    match &cold.timers {
      | Some(timers) => Arc::clone(timers),
      | None => {
        let timers = Arc::new(ActorTimers::new(self.classic.self_ref(), self.classic.scheduler()));
        cold.timers = Some(Arc::clone(&timers));
        timers
      },
    }
  }
}

impl<T: Send + 'static> ActorContext<T> for ActorContextAdapter<'_, '_, T> {
  fn self_ref(&self) -> ActorRef<T> {
    Self::typed_ref(self.classic.self_ref())
  }

  fn system(&self) -> &dyn ActorSystemView {
    self.system_view()
  }

  fn execution_context(&self) -> Arc<dyn TaskExecutor> {
    self.classic.dispatcher()
  }

  fn current_behavior(&self) -> Behavior<T> {
    self.current.clone()
  }

  fn on_unhandled(&mut self, message: T) {
    self.classic.unhandled(CarriedMessage::new(message).into_message());
  }

  fn on_unhandled_empty(&mut self) {
    ErasedActorContext::on_unhandled_empty(self);
  }

  fn send_to_dead_letters(&mut self, message: T) {
    let own = self.classic.self_ref();
    let dead_letters = self.classic.dead_letters();
    let message = CarriedMessage::new(message).into_message();
    let letter = DeadLetter::from_message(message.clone(), dead_letters.clone(), own);
    dead_letters.tell(letter, dead_letters.no_sender());
    self.classic.discard(message);
  }

  fn children(&self) -> Vec<ActorRef<Infallible>> {
    self.classic.children().into_iter().map(Self::typed_ref).collect()
  }

  fn child(&self, name: &str) -> Option<ActorRef<Infallible>> {
    self.classic.child(name).map(Self::typed_ref)
  }

  /// Spawns the child under `name`, or under the name the kernel generates
  /// for an anonymous child.
  ///
  /// Mirrors `ActorRefFactoryAdapter.spawn` and `spawnAnonymous`, which call
  /// the classic `actorOf(props, name)` and `actorOf(props)`. Both named and
  /// anonymous children inherit this actor's `Actor::supervisor_strategy`.
  fn spawn_child(
    &mut self,
    behavior: ChildBehavior,
    name: Option<&str>,
    props: Props,
  ) -> ActorRef<Box<dyn Any + Send>> {
    let classic_props = behavior.classic_props(&props);
    let child = match name {
      | Some(name) => self.classic.actor_of(classic_props, name).unwrap_or_else(|error| panic!("{error}")),
      | None => self.classic.actor_of_anonymous(classic_props),
    };
    ActorRef::new(Arc::new(ErasedClassicRef::spawned(child, behavior.carry())))
  }

  /// Starts a classic child under `name`, or under the name the kernel
  /// generates.
  ///
  /// Both a named and an anonymous child take this actor's strategy, through
  /// the kernel's `actor_of` and `actor_of_anonymous`.
  fn classic_actor_of(
    &mut self,
    props: ClassicProps,
    name: Option<&str>,
  ) -> Option<Result<ClassicActorRef, ActorCreationError>> {
    let child = match name {
      | Some(name) => self.classic.actor_of(props, name),
      | None => Ok(self.classic.actor_of_anonymous(props)),
    };
    Some(child)
  }

  /// Lends the kernel's context directly to `use_classic`.
  ///
  /// The kernel's `ActorCell` owns watch registrations directly
  /// (`ActorAdapter.scala:272-277`), so watches added or removed through the
  /// lent context are visible to supervision without synchronization.
  fn lend_classic(&mut self, use_classic: &mut dyn FnMut(&mut ClassicActorContext<'_>)) -> bool {
    use_classic(self.classic);
    true
  }

  fn stop_child(&mut self, child: &ActorRef<Infallible>) {
    let own = ActorContext::self_ref(self);
    if child.path().parent() == *own.path() {
      let classic = Self::to_classic(child);
      if self.classic.try_remove_function_ref(&classic) {
        return;
      }
      if self.classic.child(child.path().name()).as_ref() == Some(&classic) {
        self.classic.stop(&classic);
      }
    } else if *child == own {
      panic!(
        "Only direct children of an actor can be stopped through the actor context, but you tried to stop [{own:?}] \
         by passing its ActorRef to the `stop` method. Stopping self has to be expressed as explicitly returning a \
         Stop Behavior with `Behaviors.stopped`."
      );
    } else {
      panic!(
        "Only direct children of an actor can be stopped through the actor context, but [{child:?}] is not a child \
         of [{own:?}]. Stopping other actors has to be expressed as an explicit stop message that the actor accepts."
      );
    }
  }

  fn watch_ref(&mut self, other: &ActorRef<Infallible>) {
    let target = Self::to_classic(other);
    self.classic.watch(&target).unwrap_or_else(|error| panic!("{error}"));
  }

  fn unwatch_ref(&mut self, other: &ActorRef<Infallible>) {
    let target = Self::to_classic(other);
    self.classic.unwatch(&target);
  }

  fn watch_ref_with(&mut self, other: &ActorRef<Infallible>, message: T)
  where
    T: PartialEq,
  {
    ErasedActorContext::watch_ref_with_described(
      self,
      other,
      Box::new(message),
      eq_typed::<T>,
      ErasedWatchMessage::describe_type::<T>,
    );
  }

  fn watch_ref_with_debug(&mut self, other: &ActorRef<Infallible>, message: T)
  where
    T: PartialEq + fmt::Debug,
  {
    ErasedActorContext::watch_ref_with_described(
      self,
      other,
      Box::new(message),
      eq_typed::<T>,
      ErasedWatchMessage::describe_debug::<T>,
    );
  }

  fn watch_ref_with_any(&mut self, other: &ActorRef<Infallible>, message: T) {
    ErasedActorContext::watch_ref_with_described(
      self,
      other,
      Box::new(message),
      ErasedWatchMessage::same_object,
      ErasedWatchMessage::describe_any::<T>,
    );
  }

  /// Mirrors `ActorContextImpl.log`, whose `loggingContext` makes the logger
  /// the first time it is asked for.
  fn log(&self) -> &dyn ActorLogger {
    self.state.logger(self.classic)
  }

  /// Mirrors `ActorContextImpl.setLoggerName`, which makes the logger first
  /// when no one has asked for it yet.
  fn set_logger_name(&mut self, name: &str) {
    let cold = self.state.ensure_cold_mut();
    match cold.logger.get_mut() {
      | Some(logger) => logger.set_logger_name(name),
      | None => {
        let mut logger = Box::new(KernelActorLogger::from_classic(self.classic));
        logger.set_logger_name(name);
        cold.logger = OnceCell::from(logger);
      },
    }
  }

  fn set_receive_timeout(&mut self, timeout: Duration, message: T)
  where
    T: Clone + Send + Sync,
  {
    ErasedActorContext::set_receive_timeout_erased(
      self,
      timeout,
      Arc::new(message),
      ErasedTimerSchedulerView::<T>::clone_message,
    );
  }

  fn cancel_receive_timeout(&mut self) {
    ErasedActorContext::cancel_receive_timeout(self);
  }

  fn keep_behavior_on_failure(&mut self, behavior: &Behavior<T>) -> bool {
    let cold = self.state.ensure_cold_mut();
    if cold.on_failure.is_some() {
      return false;
    }
    cold.on_failure.0 = Some(behavior.clone());
    true
  }

  fn forget_behavior_on_failure(&mut self) {
    if let Some(cold) = self.state.cold_mut() {
      cold.on_failure.clear();
      cold.nested_on_failure.clear();
    }
  }

  fn take_behavior_on_failure(&mut self) -> Option<Behavior<T>> {
    let cold = self.state.cold_mut()?;
    cold.nested_on_failure.clear();
    cold.on_failure.take()
  }

  fn effector_scope(&mut self) -> Option<&mut EffectorScope> {
    Some(&mut self.state.ensure_cold_mut().effector_scope)
  }

  fn cancel_all_timers(&mut self) {
    if let Some(timers) = self.state.cold().and_then(|cold| cold.timers.as_ref()) {
      timers.cancel_every_timer();
    }
  }

  fn now_monotonic(&self) -> Duration {
    self.classic.monotonic_time().unwrap_or(Duration::ZERO)
  }

  fn publish_dropped(&mut self, message: Message, reason: &str) {
    let recipient = self.classic.self_ref();
    self.classic.publish_event(Dropped::new(message.clone(), reason, None, recipient));
    self.classic.discard(message);
  }

  fn discard_message(&mut self, message: T) {
    self.classic.discard(CarriedMessage::new(message).into_message());
  }

  fn restart_stash_capacity(&self) -> usize {
    self.classic.system().read_setup(RestartStashCapacity::of).unwrap_or_default().get()
  }

  fn schedule_supervisor_signal(&mut self, delay: Duration, signal: SupervisorSignal) -> Arc<dyn Cancellable> {
    self.classic.system().register_dead_letter_suppression::<SupervisorSignal>();
    let self_classic = self.classic.self_ref();
    let task = Arc::new(FnSchedulerTask::new(move || self_classic.tell(signal, self_classic.no_sender())));
    let scheduler = self.classic.scheduler();
    match scheduler.schedule_once(delay, task, self.classic.task_executor()) {
      | Ok(cancellable) => cancellable,
      | Err(error) => panic!("schedule_supervisor_signal could not be scheduled: {error}"),
    }
  }

  fn timer_scheduler(&mut self) -> TimerScheduler<T>
  where
    T: Clone + Send + Sync,
  {
    let erased = ErasedActorContext::timer_scheduler_erased(self, ErasedTimerSchedulerView::<T>::clone_message);
    TimerScheduler::new(Arc::new(ErasedTimerSchedulerView::<T>::new(erased)))
  }

  fn schedule_once_erased(
    &mut self,
    delay: Duration,
    _target: &ActorRef<Infallible>,
    payload: Box<dyn ScheduleOncePayload>,
  ) -> Arc<dyn Cancellable> {
    // Pekko's `ActorContextAdapter.scheduleOnce` reserves one send through the
    // system's scheduler; a cancelled reservation drops the message unsent.
    let payload = Mutex::new(Some(payload));
    let task = Arc::new(FnSchedulerTask::new(move || {
      if let Some(payload) = payload.lock().take() {
        payload.deliver();
      }
    }));
    let scheduler = self.classic.scheduler();
    match scheduler.schedule_once(delay, task, self.classic.task_executor()) {
      | Ok(cancellable) => cancellable,
      | Err(error) => panic!("schedule_once could not be scheduled: {error}"),
    }
  }

  fn spawn_message_adapter_erased(
    &mut self,
    adapt: ErasedMessageAdapter<T>,
    name: Option<&str>,
  ) -> ActorRef<Box<dyn Any + Send>> {
    let erased_adapt: ErasedMessageAdapter<Box<dyn Any + Send>> =
      Arc::new(move |msg| ErasedContextView::<T>::erase_message(adapt(msg)));
    ErasedActorContext::spawn_message_adapter_erased(self, erased_adapt, name)
  }

  fn message_adapter_erased(
    &mut self,
    message_type: TypeId,
    message_type_name: &'static str,
    adapt: ErasedMessageAdapter<T>,
  ) -> ActorRef<Box<dyn Any + Send>> {
    let erased_adapt: ErasedMessageAdapter<Box<dyn Any + Send>> =
      Arc::new(move |msg| ErasedContextView::<T>::erase_message(adapt(msg)));
    ErasedActorContext::message_adapter_erased(self, message_type, message_type_name, erased_adapt)
  }

  fn ask_erased(&mut self, request: AskRequest<T>) {
    ErasedActorContext::ask_erased(self, request.map_target(ErasedContextView::<T>::erase_message));
  }

  fn pipe_to_self_erased(&mut self, request: PipeToSelfRequest<T>) {
    ErasedActorContext::pipe_to_self_erased(self, request.map_target(ErasedContextView::<T>::erase_message));
  }

  fn as_erased_context(&mut self) -> Option<&mut dyn ErasedActorContext> {
    Some(self)
  }
}

impl<T: Send + 'static> ErasedActorContext for ActorContextAdapter<'_, '_, T> {
  fn self_ref(&self) -> ActorRef<Box<dyn Any + Send>> {
    let make =
      || ActorRef::new(Arc::new(ErasedClassicRef::spawned(self.classic.self_ref(), ErasedMessage::into_message)));
    self.state.ensure_cold().erased_self_ref.get_or_init(make).clone()
  }

  fn self_message_type(&self) -> Option<TypeId> {
    Some(TypeId::of::<T>())
  }

  fn system(&self) -> &dyn ActorSystemView {
    self.system_view()
  }

  fn execution_context(&self) -> Arc<dyn TaskExecutor> {
    self.classic.dispatcher()
  }

  fn on_unhandled(&mut self, message: Box<dyn Any + Send>) {
    self.classic.unhandled(CarriedMessage::new(message).into_message());
  }

  fn on_unhandled_empty(&mut self) {
    self.classic.unhandled(CarriedMessage::<T>::empty().into_message());
  }

  fn send_to_dead_letters(&mut self, message: Box<dyn Any + Send>) {
    let own = self.classic.self_ref();
    let dead_letters = self.classic.dead_letters();
    let message = CarriedMessage::new(message).into_message();
    let letter = DeadLetter::from_message(message.clone(), dead_letters.clone(), own);
    dead_letters.tell(letter, dead_letters.no_sender());
    self.classic.discard(message);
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

  fn classic_actor_of(
    &mut self,
    props: ClassicProps,
    name: Option<&str>,
  ) -> Option<Result<ClassicActorRef, ActorCreationError>> {
    ActorContext::classic_actor_of(self, props, name)
  }

  fn lend_classic(&mut self, use_classic: &mut dyn FnMut(&mut ClassicActorContext<'_>)) -> bool {
    ActorContext::lend_classic(self, use_classic)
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
    self.watch_ref_with_eq(other, message, ErasedWatchMessage::same_object);
  }

  fn watch_ref_with_eq(
    &mut self,
    other: &ActorRef<Infallible>,
    message: Box<dyn Any + Send>,
    eq_fn: fn(&(dyn Any + Send), &(dyn Any + Send)) -> bool,
  ) {
    self.watch_ref_with_described(other, message, eq_fn, ErasedWatchMessage::describe_type::<Box<dyn Any + Send>>);
  }

  fn watch_ref_with_described(
    &mut self,
    other: &ActorRef<Infallible>,
    message: Box<dyn Any + Send>,
    eq_fn: fn(&(dyn Any + Send), &(dyn Any + Send)) -> bool,
    describe: fn(Option<&(dyn Any + Send)>, &mut fmt::Formatter<'_>) -> fmt::Result,
  ) {
    let target = Self::to_classic(other);
    self
      .classic
      .watch_with_display(&target, ErasedWatchMessage::new(message, eq_fn, describe))
      .unwrap_or_else(|error| panic!("{error}"));
  }

  /// Mirrors `ActorContextAdapter.setReceiveTimeout`
  /// (`ActorContextAdapter.scala:127-131`): the message is kept for the
  /// classic `ReceiveTimeout` to be handed over as, and the kernel times the
  /// inactivity.
  fn set_receive_timeout_erased(
    &mut self,
    timeout: Duration,
    message: Arc<dyn Any + Send + Sync>,
    clone_message: fn(&(dyn Any + Send + Sync)) -> Box<dyn Any + Send>,
  ) {
    self.state.ensure_cold_mut().receive_timeout_message.0 = Some(ErasedTimerPayload::new(message, clone_message));
    self.classic.set_receive_timeout(ReceiveTimeoutSetting::Finite(timeout));
  }

  /// Mirrors `ActorContextAdapter.cancelReceiveTimeout`
  /// (`ActorContextAdapter.scala:132-137`).
  fn cancel_receive_timeout(&mut self) {
    if let Some(cold) = self.state.cold_mut() {
      cold.receive_timeout_message.clear();
    }
    self.classic.set_receive_timeout(ReceiveTimeoutSetting::Undefined);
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
    let timers = self.ensure_timers();
    Arc::new(ErasedTimerAdapter::new(timers, clone_message))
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
    let self_classic = self.classic.self_ref();
    let adapt = UserValue::new(adapt);
    let func_ref = self.classic.add_function_ref_with_name(name.unwrap_or(""), move |_sender, msg| {
      let payload: Option<Box<dyn Any + Send>> = match msg.downcast_ref::<ErasedCarriedMessage>() {
        | Some(carried) => carried.take(),
        | None => Some(Box::new(msg)),
      };
      if let Some(payload) = payload {
        // A message that nobody adapts drops the payload and the function together.
        let adapt = UserValue::new(Arc::clone(&adapt));
        self_classic.tell(AdaptMessage::new(move || adapt(payload)), self_classic.no_sender());
      }
    });
    ActorRef::new(Arc::new(ErasedClassicRef::new(func_ref.as_actor_ref(), ErasedMessage::into_message)))
  }

  fn message_adapter_erased(
    &mut self,
    message_type: TypeId,
    _message_type_name: &'static str,
    adapt: ErasedMessageAdapter<Box<dyn Any + Send>>,
  ) -> ActorRef<Box<dyn Any + Send>> {
    let cold = self.state.ensure_cold_mut();
    // The function that this one replaces fails nobody as it goes.
    let replaced = cold.message_adapters.iter().position(|(ty, _)| *ty == message_type);
    drop(replaced.map(|index| UserValue::new(cold.message_adapters.remove(index))));
    cold.message_adapters.insert(0, (message_type, adapt));
    if let Some(existing) = cold.message_adapter_ref.as_ref() {
      return existing.clone();
    }
    let self_classic = self.classic.self_ref();
    let func_ref = self.classic.add_function_ref_with_name("adapter", move |_sender, msg| {
      self_classic.tell(AdaptWithRegisteredMessageAdapter::new(msg), self_classic.no_sender());
    });
    let created = ActorRef::new(Arc::new(ErasedClassicRef::new(func_ref.as_actor_ref(), ErasedMessage::into_message)));
    self.state.ensure_cold_mut().message_adapter_ref = Some(created.clone());
    created
  }

  fn register_message_adapter_extractor(
    &mut self,
    message_type: TypeId,
    extract: fn(Message) -> Result<Box<dyn Any + Send>, Message>,
  ) {
    let cold = self.state.ensure_cold_mut();
    cold.message_adapter_extractors.retain(|(ty, _)| *ty != message_type);
    cold.message_adapter_extractors.push((message_type, extract));
  }

  fn ask_erased(&mut self, request: AskRequest<Box<dyn Any + Send>>) {
    let target = request.target().clone();
    let target_terminated = target.classic_ref().is_some_and(|c| c.is_terminated());
    let timeout = request.response_timeout();
    // The callback of `pipeToSelf` (`ActorContextImpl.scala:281-283`).
    let outcome_to_self = {
      // An answer that nobody adapts drops the reply and the function together, and a request that
      // cannot be made drops the function during its panic.
      let mapper = UserValue::new(Arc::clone(request.map_response()));
      let asker = self.classic.self_ref();
      move |outcome| asker.tell(AdaptMessage::new(move || mapper(outcome)), asker.no_sender())
    };
    let failure = match AskStart::decide(target_terminated, timeout.is_zero()) {
      | AskStart::RecipientTerminated => {
        Self::ask_failure(TimeoutError::new(format!("Recipient[{target:?}] had already been terminated.")))
      },
      | AskStart::NonPositiveTimeout => {
        Self::ask_failure(NonPositiveAskTimeoutError::typed(&format_args!("{target:?}")))
      },
      | AskStart::Send => {
        self.ask_then(request, timeout, outcome_to_self);
        return;
      },
    };
    // AskPattern.scala:144-183 builds and sends the request even when the
    // future has already failed, with the dead letters of the target in the
    // place of the asker. A function reference may lead to none.
    let dead = target
      .classic_ref()
      .and_then(|recipient| recipient.provider_dead_letters())
      .unwrap_or_else(|| self.classic.dead_letters());
    let reply_to = ActorRef::from_classic(dead);
    drop(request.create(reply_to)());
    outcome_to_self(Err(failure));
  }

  fn pipe_to_self_erased(&mut self, request: PipeToSelfRequest<Box<dyn Any + Send>>) {
    let self_classic = self.classic.self_ref();
    let dispatcher = self.classic.dispatcher();
    request.pipe_on(dispatcher, move |adapt| self_classic.tell(AdaptMessage::new(adapt), self_classic.no_sender()));
  }

  fn cancel_all_timers(&mut self) {
    ActorContext::cancel_all_timers(self);
  }

  fn now_monotonic(&self) -> Duration {
    ActorContext::now_monotonic(self)
  }

  fn schedule_supervisor_signal(&mut self, delay: Duration, signal: SupervisorSignal) -> Arc<dyn Cancellable> {
    ActorContext::schedule_supervisor_signal(self, delay, signal)
  }

  fn current_behavior_erased(&self) -> Option<Box<dyn Any>> {
    Some(Box::new(self.current.clone()))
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
      self.state.ensure_cold_mut().nested_on_failure = DropOneByOne(nested_layers);
      true
    } else {
      false
    }
  }

  fn kept_behavior_depth(&self) -> Option<usize> {
    self.state.cold().and_then(|cold| cold.kept_behavior_depth())
  }

  fn forget_behavior_on_failure(&mut self) {
    ActorContext::forget_behavior_on_failure(self);
  }

  fn tie_behavior_to_failure(&mut self, failure: &Arc<()>) {
    if let Some(cold) = self.state.cold_mut() {
      FailedUnstash::tie(&mut cold.failed_unstashes, failure, &mut cold.on_failure, &mut cold.nested_on_failure);
    }
  }

  fn recall_behavior_of_failure(&mut self, failure: &Arc<()>) {
    if let Some(cold) = self.state.cold_mut() {
      FailedUnstash::recall(&mut cold.failed_unstashes, failure, &mut cold.on_failure, &mut cold.nested_on_failure);
    }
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
    let cold = self.state.cold_mut()?;
    let index = cold
      .nested_on_failure
      .iter()
      .position(|(depth, b)| *depth == expected_depth && (**b).type_id() == expected_type)?;
    let (_, matched) = cold.nested_on_failure.swap_remove(index);
    cold.nested_on_failure.clear();
    cold.on_failure.clear();
    Some(matched)
  }

  fn discard(&mut self, message: Message) {
    self.classic.discard(message);
  }

  fn publish_dropped(&mut self, message: Message, reason: &str) {
    ActorContext::publish_dropped(self, message, reason);
  }

  fn restart_stash_capacity(&self) -> usize {
    ActorContext::restart_stash_capacity(self)
  }

  fn effector_scope(&mut self) -> Option<&mut EffectorScope> {
    ActorContext::effector_scope(self)
  }
}

/// Compares two boxed messages as values of `T`.
fn eq_typed<T: PartialEq + 'static>(left: &(dyn Any + Send), right: &(dyn Any + Send)) -> bool {
  match (left.downcast_ref::<T>(), right.downcast_ref::<T>()) {
    | (Some(l), Some(r)) => l == r,
    | _ => false,
  }
}
