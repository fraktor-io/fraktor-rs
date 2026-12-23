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

#[cfg(feature = "blocking-api")]
use alloc::string::ToString;
use alloc::{boxed::Box, format, sync::Arc, vec::Vec};
use core::{
  any::{Any, TypeId},
  cell::OnceCell,
  convert::Infallible,
  fmt, mem,
  sync::atomic::{AtomicBool, Ordering},
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef as ClassicActorRef;
use fraktor_actor_kernel::kernel::actor::dead_letter::DeadLetter;
use fraktor_actor_kernel::kernel::actor::error::ActorCreationError;
use fraktor_actor_kernel::kernel::actor::receive_timeout::ReceiveTimeoutSetting;
use fraktor_actor_kernel::kernel::actor::scheduler::Cancellable;
use fraktor_actor_kernel::kernel::actor::scheduler::FnSchedulerTask;
#[cfg(not(feature = "blocking-api"))]
use fraktor_actor_kernel::kernel::actor::scheduler::InlineTaskExecutor;
use fraktor_actor_kernel::kernel::actor::ActorContext as ClassicActorContext;
use fraktor_actor_kernel::kernel::actor::Dropped;
use fraktor_actor_kernel::kernel::actor::Props as ClassicProps;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::pattern::AskStart;
use fraktor_actor_kernel::kernel::routing::TimeoutException;
#[cfg(feature = "blocking-api")]
use fraktor_actor_kernel::kernel::timing::timeout::Timeout;
use fraktor_actor_port::execution_host;
use spin::Mutex;

use crate::{
  actor_ref::ActorRef,
  actor_system::{ActorSystemView, RestartStashCapacity},
  behavior::Behavior,
  context::{
    ActorContext, AskRequest, ChildBehavior, EffectorRestartGate, ErasedMessageAdapter, PipeHandle, PipeToSelfRequest,
    PipedRun, ScheduleOncePayload,
  },
  internal::{
    adapter::{
      actor::ActorAdapterState, carried::CarriedMessage, classic::ClassicRef, classic::ErasedClassicRef,
      logger::KernelActorLogger, pipe::ParkedRun, pipe::PipePollActor, pipe::PipeToSelfPoller, AdaptMessage,
      AdaptWithRegisteredMessageAdapter, ErasedWatchMessage, KernelActorSystemView,
    },
    context::erased::{ErasedActorContext, ErasedTimerSchedulerView},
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

#[cfg(feature = "blocking-api")]
use crate::context::PipedFailure;
#[cfg(not(feature = "blocking-api"))]
use crate::internal::adapter::ask::{AskSlot, AskTimeoutTask};
use crate::internal::context::erased::ErasedContextView;
fn tell_erased(target: &ClassicActorRef, message: Box<dyn Any + Send>, no_sender: ClassicActorRef) {
  target.tell(CarriedMessage::new(message).into_message(), no_sender);
}

/// The typed context a behavior sees while its actor handles one input.
///
/// Mirrors `ActorContextAdapter`. It borrows the kernel's context for the
/// one delivery the actor is handling, and answers with the behavior the
/// actor runs at the start of that delivery. It also borrows the actor's
/// slot for the behavior a failed unstash leaves behind.
pub(crate) struct ActorContextAdapter<'a, 'k, T: 'static> {
  classic: &'a mut ClassicActorContext<'k>,
  current: &'a Behavior<T>,
  on_failure: &'a mut Option<Behavior<T>>,
  state: &'a mut ActorAdapterState<T>,
  logger: &'a mut OnceCell<KernelActorLogger>,
  system: OnceCell<KernelActorSystemView>,
}

impl<'a, 'k, T: Send + 'static> ActorContextAdapter<'a, 'k, T> {
  /// Asks `request`'s target through a kernel promise reference, whose late
  /// replies publish dead letters naming it (`AskSupport.scala:615-630`), and
  /// pipes the result back to this actor, as `ActorContextImpl.ask` pipes
  /// `AskPattern.ask` to itself (`ActorContextImpl.scala:230-234`).
  #[cfg(feature = "blocking-api")]
  fn ask_and_pipe_reply(&mut self, request: AskRequest<Box<dyn Any + Send>>, timeout: Duration) {
    let self_classic = self.classic.self_ref();
    let no_sender = self.classic.dead_letters();
    let ask_anchor = request.target().classic_ref().unwrap_or_else(|| self_classic.clone());
    let (replier, ask_future) = ask_anchor.promise_ask(Timeout::new(timeout), request.request_type_name());
    let mapper = Arc::clone(request.map_response());
    let piped = PipeToSelfRequest::new(
      async move {
        match ask_future.await {
          | Ok(msg) => msg
            .downcast_ref::<CarriedMessage<Box<dyn Any + Send>>>()
            .and_then(CarriedMessage::take)
            .ok_or_else(|| TimeoutException::new("unexpected ask reply payload")),
          | Err(err) => Err(TimeoutException::new(err.to_string())),
        }
      },
      move |result| {
        mapper(result.map_err(|failure| match failure {
          | PipedFailure::Failed(timeout) => timeout,
          // The future above runs no code of the asker, so its panic is a
          // defect here, not an answer to the ask.
          | PipedFailure::Panicked(panic) => execution_host().resume(Box::new(panic)),
        }))
      },
    );
    ErasedActorContext::pipe_to_self_erased(self, piped);

    // Pekko's `PromiseActorRef` starts the timeout before `createRequest` runs,
    // so the time to make the request counts, and a request that panics still
    // completes by the timeout, which removes the reply reference.
    let reply_ref = ActorRef::new(Arc::new(ErasedClassicRef::new(replier, no_sender, tell_erased)));
    drop(request.send(reply_ref));
  }

  /// Asks `request`'s target through a function reference of this actor and a
  /// timeout task on its scheduler, which needs no blocking wait. A late reply
  /// goes to dead letters, which name themselves as its recipient rather than
  /// the reply reference.
  #[cfg(not(feature = "blocking-api"))]
  fn ask_and_pipe_reply(&mut self, request: AskRequest<Box<dyn Any + Send>>, timeout: Duration) {
    let self_classic = self.classic.self_ref();
    let no_sender = self.classic.dead_letters();
    let target = request.target().clone();
    let slot = Arc::new(Mutex::new(AskSlot::new()));
    let slot_for_reply = Arc::downgrade(&slot);
    let self_for_reply = self_classic.clone();
    let no_sender_reply = no_sender.clone();
    let mapper = Arc::clone(request.map_response());
    let mapper_for_reply = Arc::clone(&mapper);

    let reply_func = self.classic.add_function_ref(move |_sender, msg| {
      let Some(payload) = msg.downcast_ref::<CarriedMessage<Box<dyn Any + Send>>>().and_then(|carried| carried.take())
      else {
        return;
      };
      // The slot lives while the ask waits; a reply after it is gone, or one
      // that loses the completion, goes to dead letters as Pekko's completed
      // `PromiseActorRef` sends it.
      let completion = slot_for_reply.upgrade().map(|slot| slot.lock().complete());
      match completion {
        | Some(completion) if completion.won => {
          if let Some(c) = completion.cancellable {
            let _cancelled = c.cancel();
          }
          let mapper = Arc::clone(&mapper_for_reply);
          self_for_reply
            .tell(AdaptMessage::completing_ask(move || mapper(Ok(payload)), completion.reply), no_sender_reply.clone());
        },
        | _ => no_sender_reply.tell(CarriedMessage::new(payload).into_message(), no_sender_reply.clone()),
      }
    });
    slot.lock().set_reply(reply_func.clone());

    let reply_ref =
      ActorRef::new(Arc::new(ErasedClassicRef::new(reply_func.as_actor_ref(), no_sender.clone(), tell_erased)));

    let target_path = request.target().path().clone();
    let req_type = request.request_type_name();
    let timeout_ms = timeout.as_millis();
    let self_for_timeout = self_classic.clone();
    let no_sender_timeout = no_sender.clone();
    let mapper_for_timeout = Arc::clone(&mapper);
    let timeout_task = Arc::new(AskTimeoutTask::new(Arc::clone(&slot), move |reply| {
      let msg = format!(
        "Ask timed out on [{target_path}] after [{timeout_ms} ms]. Message of type [{req_type}]. \
         A typical reason for `AskTimeoutException` is that the recipient actor didn't send a reply."
      );
      self_for_timeout.tell(
        AdaptMessage::completing_ask(move || mapper_for_timeout(Err(TimeoutException::new(msg))), reply),
        no_sender_timeout,
      );
    }));

    let scheduler = self.classic.scheduler();
    // Pekko completes the promise on the scheduler's thread, through
    // `ExecutionContext.parasitic` (`AskSupport.scala:727-728`).
    match scheduler.schedule_once(timeout, timeout_task, Arc::new(InlineTaskExecutor::new())) {
      | Ok(cancellable) => {
        let cancel_now = slot.lock().set_cancellable(cancellable);
        if let Some(c) = cancel_now {
          let _cancelled = c.cancel();
        }
      },
      | Err(err) => {
        let completion = slot.lock().complete();
        drop(completion.cancellable);
        if completion.won {
          let msg = format!("Ask could not be scheduled on [{target:?}]: {err}");
          self_classic.tell(
            AdaptMessage::completing_ask(move || mapper(Err(TimeoutException::new(msg))), completion.reply),
            no_sender,
          );
        }
        return;
      },
    }
    // Pekko's `PromiseActorRef` starts the timeout before `createRequest` runs,
    // so the time to make the request counts, and a request that panics still
    // completes by the timeout, which removes the reply reference.
    drop(request.send(reply_ref));
  }

  /// Wraps `classic` for an actor that runs `current`, keeps the behavior of a
  /// failed unstash in `on_failure`, owns the registered message adapters, and
  /// borrows the slot of the actor's logger, which is made the first time
  /// the behavior asks for it.
  pub(crate) fn new(
    classic: &'a mut ClassicActorContext<'k>,
    current: &'a Behavior<T>,
    on_failure: &'a mut Option<Behavior<T>>,
    state: &'a mut ActorAdapterState<T>,
    logger: &'a mut OnceCell<KernelActorLogger>,
  ) -> Self {
    Self { classic, current, on_failure, state, logger, system: OnceCell::new() }
  }

  /// Lazily initializes and returns the actor system view for this delivery.
  fn system_view(&self) -> &dyn ActorSystemView {
    self
      .system
      .get_or_init(|| KernelActorSystemView::new(self.classic.self_ref().path().root().clone(), self.classic.system()))
  }

  /// Returns the children the kernel's context watches.
  fn watched_children(&self) -> Vec<ClassicActorRef> {
    self.classic.children().into_iter().filter(|child| self.classic.is_watching(child)).collect()
  }

  /// Records the watches the kernel's context gained and lost since
  /// `before`, the children it watched when it was lent, and forgets the
  /// recorded children that have stopped.
  ///
  /// Only the changes are recorded: the kernel does not tell a watch with a
  /// custom message from a plain one, and a child watched with `watch_with`
  /// before the lend must not become a plain watch. A stopped child leaves
  /// the records here even when its notice was a custom message, which
  /// `ActorAdapter::terminated` does not see.
  fn sync_watched_children(&mut self, before: &[ClassicActorRef]) {
    let after = self.watched_children();
    let gained: Vec<ClassicActorRef> = after.iter().filter(|child| !before.contains(child)).cloned().collect();
    let lost: Vec<ClassicActorRef> = before.iter().filter(|child| !after.contains(child)).cloned().collect();
    let removed = {
      let mut refs = self.state.watched_refs.lock();
      let mut removed = Vec::new();
      let mut index = 0;
      while index < refs.len() {
        if lost.contains(&refs[index]) || refs[index].is_terminated() {
          removed.push(refs.swap_remove(index));
        } else {
          index += 1;
        }
      }
      for child in gained {
        if !refs.contains(&child) {
          refs.push(child);
        }
      }
      removed
    };
    drop(removed);
    drop(lost);
    drop(after);
  }

  /// Returns the typed reference to the actor the kernel names `target`.
  fn typed_ref<U: Send + 'static>(&self, target: ClassicActorRef) -> ActorRef<U> {
    ActorRef::new(Arc::new(ClassicRef::new(target, self.classic.dead_letters())))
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
    match &self.state.timers {
      | Some(timers) => Arc::clone(timers),
      | None => {
        let timers =
          Arc::new(ActorTimers::new(self.classic.self_ref(), self.classic.dead_letters(), self.classic.scheduler()));
        self.state.timers = Some(Arc::clone(&timers));
        timers
      },
    }
  }

  /// Pipes `request` through the system's poller, polling it here first unless
  /// `deferred`, which hands a kept future's first poll to the poller.
  fn pipe_through(
    request: PipeToSelfRequest<Box<dyn Any + Send>>,
    self_classic: ClassicActorRef,
    no_sender: ClassicActorRef,
    pipe_poller: Option<Arc<PipeToSelfPoller>>,
    deferred: bool,
  ) {
    let poll_actor = pipe_poller
      .as_ref()
      .and_then(|pipe_poller| pipe_poller.actor().map(|actor| (actor, pipe_poller.handles(), pipe_poller.handing())));
    // The future is kept by the system's poller before its first poll, so
    // that the poller releases it as it stops whenever that comes. A future
    // the poller does not keep, as when the system has no poller or it has
    // stopped, is released here after its first poll: a run a wake hands
    // over meanwhile, from any thread, is parked rather than handed to the
    // poller or dropped, so that no wake releases the future on its own
    // stack; it is dropped here once the future is released.
    let kept = Arc::new(AtomicBool::new(false));
    let parked = Arc::new(ParkedRun::new());
    let (handing, parking) = (Arc::clone(&kept), Arc::clone(&parked));
    let schedule = move |run: PipedRun| match &poll_actor {
      | Some((poll_actor, handles, poller_handing)) if handing.load(Ordering::Acquire) => {
        PipePollActor::hand(poll_actor, handles, poller_handing, run);
      },
      | _ => {
        let refused = parking.park(run);
        drop(refused);
      },
    };
    let deliver = move |adapt| self_classic.tell(AdaptMessage::new(adapt), no_sender);
    let keep = |handle: &PipeHandle| {
      let keeps = pipe_poller.as_ref().is_some_and(|pipe_poller| pipe_poller.keep(handle));
      kept.store(keeps, Ordering::Release);
      keeps
    };
    let unkept = if deferred { request.defer(schedule, deliver, keep) } else { request.pipe(schedule, deliver, keep) };
    if let Some(handle) = unkept {
      let mut releasing = Some(handle);
      let caught = execution_host().catch(&mut || {
        if let Some(handle) = releasing.take() {
          handle.release();
        }
      });
      let run = parked.close();
      drop(run);
      if let Err(payload) = caught {
        execution_host().resume(payload);
      }
    }
  }
}

impl<T: Send + 'static> ActorContext<T> for ActorContextAdapter<'_, '_, T> {
  fn self_ref(&self) -> ActorRef<T> {
    self.typed_ref(self.classic.self_ref())
  }

  fn system(&self) -> &dyn ActorSystemView {
    self.system_view()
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
    let letter = DeadLetter::from_message(CarriedMessage::new(message).into_message(), own.clone(), own.clone());
    self.classic.dead_letters().tell(letter, own);
  }

  fn children(&self) -> Vec<ActorRef<Infallible>> {
    self.classic.children().into_iter().map(|child| self.typed_ref(child)).collect()
  }

  fn child(&self, name: &str) -> Option<ActorRef<Infallible>> {
    self.classic.child(name).map(|child| self.typed_ref(child))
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
    self.state.remember_typed_child(child.clone());
    ActorRef::new(Arc::new(ErasedClassicRef::spawned(child, self.classic.dead_letters(), behavior.tell_classic())))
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

  /// Lends the kernel's context, then records the watches it gained and
  /// lost, so that a child watched or unwatched through the kernel's
  /// context is signalled as one watched through this context is, with
  /// `ChildFailed` after a failure (`ActorAdapter.scala:272-277` asks the
  /// cell whether it watches the child).
  ///
  /// The records are made by a guard when it is dropped, so a callback that
  /// watches a child and then unwinds leaves them in step with the kernel.
  fn lend_classic(&mut self, use_classic: &mut dyn FnMut(&mut ClassicActorContext<'_>)) -> bool {
    let before = self.watched_children();
    let guard = WatchSync { adapter: self, before };
    use_classic(guard.adapter.classic);
    drop(guard);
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
    {
      let mut watched = self.state.watched_refs.lock();
      if !watched.iter().any(|existing| existing == &target) {
        watched.push(target.clone());
      }
    }
    self.classic.watch(&target);
  }

  fn unwatch_ref(&mut self, other: &ActorRef<Infallible>) {
    let target = Self::to_classic(other);
    let removed = {
      let mut watched = self.state.watched_refs.lock();
      watched.iter().position(|existing| existing == &target).map(|idx| watched.swap_remove(idx))
    };
    drop(removed);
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

  /// Mirrors `ActorContextImpl.log`, whose `loggingContext` makes the logger
  /// the first time it is asked for.
  fn log(&self) -> &dyn ActorLogger {
    self.logger.get_or_init(|| KernelActorLogger::from_classic(self.classic))
  }

  /// Mirrors `ActorContextImpl.setLoggerName`, which makes the logger first
  /// when no one has asked for it yet.
  fn set_logger_name(&mut self, name: &str) {
    match self.logger.get_mut() {
      | Some(logger) => logger.set_logger_name(name),
      | None => {
        let mut logger = KernelActorLogger::from_classic(self.classic);
        logger.set_logger_name(name);
        *self.logger = OnceCell::from(logger);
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
    if self.on_failure.is_some() {
      return false;
    }
    *self.on_failure = Some(behavior.clone());
    true
  }

  fn forget_behavior_on_failure(&mut self) {
    *self.on_failure = None;
    self.state.nested_on_failure.clear();
  }

  fn take_behavior_on_failure(&mut self) -> Option<Behavior<T>> {
    self.state.nested_on_failure.clear();
    self.on_failure.take()
  }

  fn effector_restart_gate(&mut self) -> Option<&mut EffectorRestartGate> {
    Some(&mut self.state.restart_gate)
  }

  fn cancel_all_timers(&mut self) {
    if let Some(timers) = &self.state.timers {
      timers.cancel_every_timer();
    }
  }

  fn now_monotonic(&self) -> Duration {
    self.classic.monotonic_time().unwrap_or(Duration::ZERO)
  }

  fn publish_dropped(&mut self, message: Message, reason: &str) {
    let recipient = self.classic.self_ref();
    self.classic.publish_event(Dropped::new(message, reason, None, recipient));
  }

  fn restart_stash_capacity(&self) -> usize {
    self.classic.system().read_setup(RestartStashCapacity::of).unwrap_or_default().get()
  }

  fn schedule_supervisor_signal(&mut self, delay: Duration, signal: SupervisorSignal) -> Arc<dyn Cancellable> {
    self.classic.system().register_dead_letter_suppression::<SupervisorSignal>();
    let self_classic = self.classic.self_ref();
    let no_sender = self.classic.dead_letters();
    let pending = Arc::clone(&self.state.pending_supervisor_signals);
    let task = Arc::new(FnSchedulerTask::new(move || {
      pending.push(signal);
      self_classic.tell(signal, no_sender.clone());
    }));
    let scheduler = self.classic.scheduler();
    match scheduler.schedule_once(delay, task, self.classic.default_task_executor()) {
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
    match scheduler.schedule_once(delay, task, self.classic.default_task_executor()) {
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
    ActorRef::new(Arc::new(ErasedClassicRef::new(self.classic.self_ref(), self.classic.dead_letters(), tell_erased)))
  }

  fn system(&self) -> &dyn ActorSystemView {
    self.system_view()
  }

  fn on_unhandled(&mut self, message: Box<dyn Any + Send>) {
    self.classic.unhandled(CarriedMessage::new(message).into_message());
  }

  fn on_unhandled_empty(&mut self) {
    self.classic.unhandled(CarriedMessage::<T>::empty().into_message());
  }

  fn send_to_dead_letters(&mut self, message: Box<dyn Any + Send>) {
    let own = self.classic.self_ref();
    let letter = DeadLetter::from_message(CarriedMessage::new(message).into_message(), own.clone(), own.clone());
    self.classic.dead_letters().tell(letter, own);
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
    fn never_eq(_: &(dyn Any + Send), _: &(dyn Any + Send)) -> bool {
      false
    }
    self.watch_ref_with_eq(other, message, never_eq);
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
    self.classic.watch_with_display(&target, ErasedWatchMessage::new(message, eq_fn, describe));
    let removed = {
      let mut watched = self.state.watched_refs.lock();
      watched.iter().position(|existing| existing == &target).map(|idx| watched.swap_remove(idx))
    };
    drop(removed);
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
    self.state.receive_timeout_message = Some(ErasedTimerPayload::new(message, clone_message));
    self.classic.set_receive_timeout(ReceiveTimeoutSetting::Finite(timeout));
  }

  /// Mirrors `ActorContextAdapter.cancelReceiveTimeout`
  /// (`ActorContextAdapter.scala:132-137`).
  fn cancel_receive_timeout(&mut self) {
    self.state.receive_timeout_message = None;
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
    let no_sender = self.classic.dead_letters();
    let no_sender_handler = no_sender.clone();
    let func_ref = self.classic.add_function_ref_with_name(name.unwrap_or(""), move |_sender, msg| {
      if let Some(carried) = msg.downcast_ref::<CarriedMessage<Box<dyn Any + Send>>>() {
        if let Some(payload) = carried.take() {
          let adapt = Arc::clone(&adapt);
          self_classic.tell(AdaptMessage::new(move || adapt(payload)), no_sender_handler.clone());
        }
      }
    });
    ActorRef::new(Arc::new(ErasedClassicRef::new(func_ref.as_actor_ref(), no_sender, tell_erased)))
  }

  fn message_adapter_erased(
    &mut self,
    message_type: TypeId,
    _message_type_name: &'static str,
    adapt: ErasedMessageAdapter<Box<dyn Any + Send>>,
  ) -> ActorRef<Box<dyn Any + Send>> {
    self.state.message_adapters.retain(|(ty, _)| *ty != message_type);
    self.state.message_adapters.insert(0, (message_type, adapt));
    if let Some(existing) = self.state.message_adapter_ref.as_ref() {
      return existing.clone();
    }
    let self_classic = self.classic.self_ref();
    let no_sender = self.classic.dead_letters();
    let no_sender_handler = no_sender.clone();
    let func_ref = self.classic.add_function_ref_with_name("adapter", move |_sender, msg| {
      if let Some(carried) = msg.downcast_ref::<CarriedMessage<Box<dyn Any + Send>>>() {
        if let Some(payload) = carried.take() {
          self_classic.tell(AdaptWithRegisteredMessageAdapter::new(payload), no_sender_handler.clone());
        }
      }
    });
    let created = ActorRef::new(Arc::new(ErasedClassicRef::new(func_ref.as_actor_ref(), no_sender, tell_erased)));
    self.state.message_adapter_ref = Some(created.clone());
    created
  }

  fn ask_erased(&mut self, request: AskRequest<Box<dyn Any + Send>>) {
    let target = request.target().clone();
    let target_terminated = target.classic_ref().is_some_and(|c| c.is_terminated());
    let timeout = request.response_timeout();
    let no_sender = self.classic.dead_letters();
    let msg = match AskStart::decide(target_terminated, timeout.is_zero()) {
      | AskStart::RecipientTerminated => format!("Recipient[{target:?}] had already been terminated."),
      | AskStart::NonPositiveTimeout => {
        format!("Timeout length must be positive, question not sent to [{target:?}]")
      },
      | AskStart::Send => {
        self.ask_and_pipe_reply(request, timeout);
        return;
      },
    };
    // AskPattern.scala:144-183 builds and sends the request even when the
    // future has already failed, with dead letters in the place of the asker.
    // Function references can supply a no-sender placeholder instead of dead letters.
    let dead = target
      .classic_ref()
      .map(|recipient| recipient.no_sender())
      .filter(ClassicActorRef::is_terminated)
      .unwrap_or_else(|| no_sender.clone());
    let reply_to = ActorRef::new(Arc::new(ClassicRef::new(dead.clone(), dead)));
    let mapper = Arc::clone(request.send(reply_to).map_response());
    self.classic.self_ref().tell(AdaptMessage::new(move || mapper(Err(TimeoutException::new(msg)))), no_sender);
  }

  fn pipe_to_self_erased(&mut self, request: PipeToSelfRequest<Box<dyn Any + Send>>) {
    let mut piped = (request, self.classic.self_ref(), self.classic.dead_letters());
    if self.state.pipe_poller.is_none() {
      let Some((immediate, poller)) =
        PipeToSelfPoller::of_or_then(self.classic, piped, |(request, self_classic, no_sender), poller| {
          Self::pipe_through(request, self_classic, no_sender, poller, true);
        })
      else {
        return;
      };
      (piped, self.state.pipe_poller) = (immediate, poller);
    }
    let (request, self_classic, no_sender) = piped;
    Self::pipe_through(request, self_classic, no_sender, self.state.pipe_poller.clone(), false);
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
      self.state.nested_on_failure = nested_layers;
      true
    } else {
      false
    }
  }

  fn forget_behavior_on_failure(&mut self) {
    ActorContext::forget_behavior_on_failure(self);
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
      .state
      .nested_on_failure
      .iter()
      .position(|(depth, b)| *depth == expected_depth && (**b).type_id() == expected_type)?;
    let (_, matched) = self.state.nested_on_failure.swap_remove(index);
    self.state.nested_on_failure.clear();
    *self.on_failure = None;
    Some(matched)
  }

  fn publish_dropped(&mut self, message: Message, reason: &str) {
    ActorContext::publish_dropped(self, message, reason);
  }

  fn restart_stash_capacity(&self) -> usize {
    ActorContext::restart_stash_capacity(self)
  }

  fn effector_restart_gate(&mut self) -> Option<&mut EffectorRestartGate> {
    ActorContext::effector_restart_gate(self)
  }
}

/// Makes the watched children of an adapter's state those its kernel's
/// context watches when it is dropped, also while unwinding.
struct WatchSync<'g, 'a, 'k, T: Send + 'static> {
  adapter: &'g mut ActorContextAdapter<'a, 'k, T>,
  before: Vec<ClassicActorRef>,
}

impl<T: Send + 'static> Drop for WatchSync<'_, '_, '_, T> {
  fn drop(&mut self) {
    let before = mem::take(&mut self.before);
    self.adapter.sync_watched_children(&before);
  }
}

/// Compares two boxed messages as values of `T`.
fn eq_typed<T: PartialEq + 'static>(left: &(dyn Any + Send), right: &(dyn Any + Send)) -> bool {
  match (left.downcast_ref::<T>(), right.downcast_ref::<T>()) {
    | (Some(l), Some(r)) => l == r,
    | _ => false,
  }
}
