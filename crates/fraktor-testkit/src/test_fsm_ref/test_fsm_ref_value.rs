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

//! The handle a test holds on a state machine it started.

use core::any::Any;
use core::marker::PhantomData;
use core::time::Duration;

use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Instant;

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::{ActorSystem, WeakActorSystem};
use fraktor_actor_kernel::kernel::actor::test_support::{ActorHandle, FsmControl, FsmHandle, FsmTimerKind};
use fraktor_actor_kernel::kernel::actor::{scheduler_check_max_delay, ActorCreationError, Fsm, FsmStopReason, Props};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_port::supervision::RunOutcome;

use crate::default_timeout::DefaultTimeout;
use crate::test_actor_ref::{StartWaitStep, CALLING_THREAD_DISPATCHER_ID};

#[cfg(test)]
#[path = "test_fsm_ref_value_test.rs"]
mod tests;

/// A handle on a running state machine that reads its state name and data,
/// sets its state, and starts and cancels its timers from outside the
/// machine. The executor fires the timers; the handle's records of them
/// are for reading.
///
/// Mirrors `org.apache.pekko.testkit.TestFSMRef`.
use std::panic;
use std::thread;
pub struct TestFsmRef<S, D> {
  actor_ref: ActorRef,
  handle: FsmHandle<S, D>,
  name: String,
  supervisor: ActorRef,
  stop_driver: Arc<AtomicBool>,
  system: WeakActorSystem,
  dead_letters: ActorRef,
  tick_duration: Duration,
  _machine: PhantomData<(S, D)>,
}

/// How long a call that first drives what was sent before it waits
/// for the machine to process that, the test kit's default timeout.
const PROBE_TIMEOUT: Duration = Duration::from_secs(5);

/// The sequence a timer control run on the calling thread carries. It
/// never raises `processed_sequence`, which only the machine's mailbox
/// raises in order (the sentinels of [`TestFsmRef::send_sentinel`] and of
/// the handle, and queued numbered controls): a control that runs outside
/// the mailbox, as one does while the parent's decision is held, must not
/// acknowledge a sentinel still queued there. On the path that waits, the
/// sentinel waited for has already raised the number past it.
const DIRECT_CONTROL_SEQUENCE: u64 = 0;

impl<S, D> Drop for TestFsmRef<S, D> {
  fn drop(&mut self) {
    self.stop_driver.store(true, Ordering::Relaxed);
  }
}

impl<S, D> TestFsmRef<S, D>
where
  S: Clone + PartialEq + Send + Sync + 'static,
  D: Clone + Send + Sync + 'static,
{
  /// Starts the machine `factory` builds below the guardian, under a
  /// generated name.
  ///
  /// Mirrors `TestFSMRef(factory)`.
  ///
  /// # Panics
  ///
  /// Panics when the machine fails to start, as Pekko's creation
  /// throws the initialization failure instead of handing out a
  /// reference.
  pub fn new<F>(system: &mut ActorSystem, factory: F) -> Self
  where
    F: Fn() -> Fsm<S, D> + Send + Sync + 'static,
  {
    match Self::start(system, factory, None, None, None) {
      | Ok(started) => started,
      | Err(error) => panic!("{error}"),
    }
  }

  /// Starts the machine `factory` builds below the guardian, under `name`.
  ///
  /// Mirrors `TestFSMRef(factory, name)`.
  ///
  /// # Errors
  ///
  /// Returns [`ActorCreationError`] when the name is invalid or in use.
  ///
  /// # Panics
  ///
  /// Panics when the machine fails to start, as Pekko's creation
  /// throws the initialization failure instead of handing out a
  /// reference; the combined creation error has no case for it.
  pub fn with_name<F>(system: &mut ActorSystem, factory: F, name: &str) -> Result<Self, ActorCreationError>
  where
    F: Fn() -> Fsm<S, D> + Send + Sync + 'static,
  {
    Self::start(system, factory, None, Some(name), None)
  }

  /// Starts the machine `factory` builds as a child of `supervisor`, under a
  /// generated name. The user guardian is a supervisor like any other:
  /// naming it creates the machine below it, as omitting it does.
  ///
  /// Mirrors `TestFSMRef(factory, supervisor)`.
  ///
  /// # Panics
  ///
  /// Panics when the machine fails to start, as Pekko's creation
  /// throws the initialization failure instead of handing out a
  /// reference.
  pub fn with_supervisor<F>(system: &mut ActorSystem, factory: F, supervisor: &ActorRef) -> Self
  where
    F: Fn() -> Fsm<S, D> + Send + Sync + 'static,
  {
    match Self::start(system, factory, Some(supervisor), None, None) {
      | Ok(started) => started,
      | Err(error) => panic!("{error}"),
    }
  }

  /// Starts the machine `factory` builds as a child of `supervisor`, under
  /// `name`.
  ///
  /// Mirrors `TestFSMRef(factory, supervisor, name)`.
  ///
  /// # Errors
  ///
  /// Returns [`ActorCreationError`] when the name is invalid or in use.
  ///
  /// # Panics
  ///
  /// Panics when the machine fails to start, as Pekko's creation
  /// throws the initialization failure instead of handing out a
  /// reference; the combined creation error has no case for it.
  pub fn with_supervisor_and_name<F>(
    system: &mut ActorSystem,
    factory: F,
    supervisor: &ActorRef,
    name: &str,
  ) -> Result<Self, ActorCreationError>
  where
    F: Fn() -> Fsm<S, D> + Send + Sync + 'static,
  {
    Self::start(system, factory, Some(supervisor), Some(name), None)
  }

  /// Starts the machine `factory` builds below the guardian, on the
  /// dispatcher `dispatcher` names instead of the calling-thread one.
  ///
  /// Mirrors `new TestFSMRef(system, Props(factory).withDispatcher(dispatcher),
  /// guardian, name)` (`TestFSMRef.scala:44`): Pekko's `TestActorRef` keeps the
  /// dispatcher a recipe names and puts only a recipe that names none on the
  /// calling-thread dispatcher (`TestActorRef.scala:58-78`). The port's
  /// `TestFsmRef` attaches its handle to each machine the factory builds, so it
  /// takes the factory and the dispatcher's name rather than a recipe.
  ///
  /// # Panics
  ///
  /// Panics when the dispatcher is not configured or the machine fails to
  /// start, as Pekko's creation throws then, and when the machine has not
  /// started within the default timeout, as Pekko's `underlyingActor` times
  /// out then. A caller inside an actor of the same system holds its permit,
  /// so a machine on a dispatcher's threads cannot start before then. The
  /// timeout is checked between steps of the system: a step that waits for
  /// the permit while a dispatcher's thread builds the machine waits as
  /// long as the factory runs.
  pub fn with_dispatcher<F>(system: &mut ActorSystem, factory: F, dispatcher: &str) -> Self
  where
    F: Fn() -> Fsm<S, D> + Send + Sync + 'static,
  {
    match Self::start(system, factory, None, None, Some(dispatcher)) {
      | Ok(started) => started,
      | Err(error) => panic!("{error}"),
    }
  }

  /// Starts the machine `factory` builds as a child of `supervisor`, on the
  /// dispatcher `dispatcher` names instead of the calling-thread one.
  ///
  /// Mirrors `new TestFSMRef(system, Props(factory).withDispatcher(dispatcher),
  /// supervisor, name)` (`TestFSMRef.scala:44`, `TestActorRef.scala:58-78`), as
  /// [`with_dispatcher`](Self::with_dispatcher) does.
  ///
  /// # Panics
  ///
  /// Panics when the dispatcher is not configured, the machine fails to
  /// start, or it has not started within the default timeout.
  pub fn with_supervisor_and_dispatcher<F>(
    system: &mut ActorSystem,
    factory: F,
    supervisor: &ActorRef,
    dispatcher: &str,
  ) -> Self
  where
    F: Fn() -> Fsm<S, D> + Send + Sync + 'static,
  {
    match Self::start(system, factory, Some(supervisor), None, Some(dispatcher)) {
      | Ok(started) => started,
      | Err(error) => panic!("{error}"),
    }
  }

  fn start<F>(
    system: &mut ActorSystem,
    factory: F,
    supervisor: Option<&ActorRef>,
    name: Option<&str>,
    dispatcher: Option<&str>,
  ) -> Result<Self, ActorCreationError>
  where
    F: Fn() -> Fsm<S, D> + Send + Sync + 'static,
  {
    let timeout = DefaultTimeout::timeout(system).duration();
    Self::start_with_timeout(system, factory, supervisor, name, dispatcher, timeout)
  }

  fn start_with_timeout<F>(
    system: &mut ActorSystem,
    factory: F,
    supervisor: Option<&ActorRef>,
    name: Option<&str>,
    dispatcher: Option<&str>,
    timeout: Duration,
  ) -> Result<Self, ActorCreationError>
  where
    F: Fn() -> Fsm<S, D> + Send + Sync + 'static,
  {
    let weak_system = system.downgrade();
    let tick_duration = weak_system.scheduler_tick_duration();
    let dead_letters = system.dead_letters();
    let handle = FsmHandle::new();
    let attached = handle.clone();
    let factory = Arc::new(factory);
    // The wrapped factory attaches the one handle to every instance it
    // builds, so a restarted machine writes into the same snapshot and
    // the same counters as the instance it replaces.
    let props = Props::new(move || {
      let mut machine = factory();
      machine.attach_handle(attached.clone());
      machine
    });
    let props = match dispatcher {
      | Some(dispatcher) => props.with_dispatcher(dispatcher),
      | None => props,
    };
    // Pekko's `TestFSMRef` builds on `TestActorRef`, which replaces a
    // recipe that names no dispatcher with the calling-thread one and
    // starts the actor through the test-actor entry, so the parent's
    // supervisor strategy governs the child and an unstarted parent is
    // refused.
    let props = match props.dispatcher() {
      | Some(_) => props,
      | None => props.with_dispatcher(CALLING_THREAD_DISPATCHER_ID),
    };
    // Resolve the supervisor before spawning so a pooled factory that blocks
    // while holding the system's permit cannot stall a post-spawn permit lend.
    let supervisor_ref = match supervisor {
      | Some(parent) => parent.clone(),
      | None => system.guardian(),
    };
    let actor_handle = ActorHandle::new();
    let actor_ref = weak_system.try_spawn_test_actor(supervisor, props, name, actor_handle)?;
    let supervisor = supervisor_ref;
    // The wait checks startup and termination without taking the system's
    // permit (mirroring Pekko's `isTerminated` = `mailbox.isClosed` and
    // `DefaultTimeout` ask in `TestActorRef.scala:124-133`) and drives the
    // system with `try_run_one`, so a pooled factory that blocks while
    // holding the permit never prevents the deadline check from firing.
    let deadline = Instant::now() + timeout;
    loop {
      // Read `actor_gone` before `has_started` so startup observed before
      // termination is never inverted by a worker completing both in between.
      let actor_gone = actor_ref.is_mailbox_closed();
      let has_started = handle.has_started();
      match StartWaitStep::decide(has_started, actor_gone, Instant::now() < deadline, true) {
        | StartWaitStep::Started => break,
        | StartWaitStep::FailedToStart => panic!("the machine at {} failed to start", actor_ref.path()),
        | StartWaitStep::TimedOut => panic!("the machine at {} did not start in time", actor_ref.path()),
        | StartWaitStep::DriveNonBlocking => {
          if StartWaitStep::should_sleep(system.try_run_one()) {
            let remaining = deadline.saturating_duration_since(Instant::now());
            thread::sleep(StartWaitStep::bounded_sleep(remaining, Duration::from_millis(1)));
          }
        },
      }
    }
    handle.set_actor_ref(actor_ref.clone());
    let name = actor_ref.path().name().to_string();
    let stop_driver = Arc::new(AtomicBool::new(false));
    // The flag also records the machine's end when the machine stops
    // for good, not only when this handle is dropped: the system runs
    // the registered callback at the final termination. A restart does
    // not run it, so a restarted machine's handle keeps reading as
    // alive. The callback runs while the executor is locked, so it
    // only compares the reference and sets the flag.
    let termination_flag = stop_driver.clone();
    let watched = actor_ref.clone();
    system.downgrade().on_termination(move |stopped| {
      if *stopped == watched {
        termination_flag.store(true, Ordering::Relaxed);
      }
    });
    Ok(Self {
      actor_ref,
      handle,
      name,
      supervisor,
      stop_driver,
      system: weak_system,
      dead_letters,
      tick_duration,
      _machine: PhantomData,
    })
  }

  /// Returns whether the machine has stopped for good, by the flag
  /// its termination callback sets and by the mailbox's closure, read
  /// without taking any lock, as Pekko's `isTerminated` reads
  /// `mailbox.isClosed`: the flag alone does not stand when the whole
  /// system ends, whose `stop_all` closes every mailbox but runs no
  /// termination callback. Reading the mailbox never borrows the
  /// system, so an accessor called from inside an actor, or from
  /// another thread while the system is lent out, still answers.
  fn actor_gone(&self) -> bool {
    self.stop_driver.load(Ordering::Relaxed) || self.actor_ref.is_mailbox_closed()
  }

  /// Panics as Pekko's `underlyingActor` does once the machine has
  /// stopped. Every accessor that goes through it calls this first.
  fn check_not_terminated(&self) {
    assert!(!self.actor_gone(), "underlying actor is terminated");
  }

  /// Processes everything sent to the machine before this call, then
  /// runs `control` on the machine on the calling thread. The wait
  /// stands in for the calling-thread dispatcher until that dispatcher
  /// and its execution base land. If the machine is suspended with a
  /// retained instance, the control runs on that instance without driving
  /// the supervisor or the child whose termination the machine awaits.
  ///
  /// `control` carries [`DIRECT_CONTROL_SEQUENCE`].
  ///
  /// # Panics
  ///
  /// Panics with `underlying actor is terminated` once the machine
  /// has stopped, with the failure's message when the machine's
  /// handlers fail while the control runs, and after the default
  /// timeout when what was sent before is not processed.
  fn run_on_caller(&self, control: FsmControl<S, D>) {
    let sentinel = self.handle.send_sentinel();
    let started = Instant::now();
    while self.handle.processed_sequence() < sentinel && !self.actor_gone() {
      assert!(
        started.elapsed() <= PROBE_TIMEOUT,
        "timeout while waiting for the machine at {} to process what was sent before",
        self.actor_ref.path()
      );
      if !self.system.run_one() {
        thread::sleep(Duration::from_millis(1));
      }
    }
    self.check_not_terminated();
    let outcome = self.system.receive_directly(&self.actor_ref, Message::new(control), self.dead_letters.clone());
    if let RunOutcome::Failed { message, payload, .. } = outcome {
      match (message, payload) {
        | (Some(message), _) => panic!("{message}"),
        | (None, Some(payload)) => panic::resume_unwind(payload),
        | (None, None) => panic!("the actor failed without a message"),
      }
    }
  }

  /// Returns the handle of the running machine.
  pub fn actor_ref(&self) -> ActorRef {
    self.actor_ref.clone()
  }

  /// Sends `message` to the machine, naming `sender` as the sender.
  ///
  /// Mirrors `TestFSMRef.!`.
  pub fn tell<M: Any + Send + Sync>(&self, message: M, sender: ActorRef) {
    self.actor_ref.tell(message, sender);
  }

  /// Returns the name the machine was started under.
  pub fn name(&self) -> &str {
    &self.name
  }

  /// Returns the parent the machine was started under.
  pub fn supervisor(&self) -> ActorRef {
    self.supervisor.clone()
  }

  /// Returns the current state name.
  ///
  /// Mirrors `TestFSMRef.stateName`.
  ///
  /// # Panics
  ///
  /// Panics with `underlying actor is terminated` once the machine
  /// has stopped, as Pekko's `underlyingActor` throws then.
  pub fn state_name(&self) -> S {
    self.check_not_terminated();
    let Some(state) = self.handle.state_name() else {
      panic!("underlying actor is terminated");
    };
    state
  }

  /// Returns a copy of the current state data.
  ///
  /// Mirrors `TestFSMRef.stateData`.
  ///
  /// # Panics
  ///
  /// Panics with `underlying actor is terminated` once the machine
  /// has stopped, as Pekko's `underlyingActor` throws then.
  pub fn state_data(&self) -> D {
    self.check_not_terminated();
    let Some(data) = self.handle.state_data() else {
      panic!("underlying actor is terminated");
    };
    data
  }

  /// Moves the machine to `state_name` with `state_data`, keeping the current
  /// value of each element that is `None`, and arms the state timer when
  /// `timeout` is given. The call first processes everything sent to
  /// the machine before it and then makes the move on the calling
  /// thread, so when it returns, `state_name`, `state_data`,
  /// `is_timer_active`, and `is_state_timer_active` read the new
  /// values. Calling it while another thread drives the system fails with
  /// `already borrowed` until stage 5 (#256); a call from inside a
  /// receive of another actor of the same system on the same thread
  /// runs. A call from the machine's own receive is #499. The timer
  /// starters and `cancel_timer` run on the calling thread in the same way.
  ///
  /// While the machine is suspended with a retained instance, the move
  /// takes effect on that instance immediately, as Pekko's `setState`
  /// applies it on `underlyingActor`. The call leaves any pending
  /// supervision decision or child termination notice to the mailbox.
  /// The timer starters and `cancel_timer` take effect in the same way.
  ///
  /// Mirrors `TestFSMRef.setState`.
  ///
  /// # Panics
  ///
  /// Panics with `underlying actor is terminated` once the machine
  /// has stopped, with the handler failure's message when the
  /// machine's handlers fail during the move, and after the default
  /// timeout when what was sent to the machine before the call has
  /// not been processed in time. Panics with Pekko's
  /// `checkMaxDelay` text when the selected timeout is over the
  /// scheduler's limit (`FSM_TIMER_MAX_DELAY` under the default tick),
  /// after the transition has been made, as
  /// Pekko's `setState` throws after `makeTransition` has made the
  /// move: an explicit `timeout` is selected as given, and an
  /// omitted `timeout` selects the timeout the entered state was
  /// registered with, if it has one. A move into a state with no
  /// state function, and an explicit timeout of `i64::MAX`
  /// nanoseconds, do not panic, as the original arms nothing and
  /// selects no default on those paths.
  pub fn set_state(&self, state_name: Option<S>, state_data: Option<D>, timeout: Option<Duration>) {
    self.set_state_with_stop_reason(state_name, state_data, timeout, None);
  }

  /// Moves the machine to `state_name` with `state_data`, like
  /// [`set_state`](Self::set_state), and stops it with `stop_reason` when
  /// one is given.
  ///
  /// Mirrors `TestFSMRef.setState(..., stopReason)`. A stop reason takes
  /// the machine through Pekko's `applyState` on a state that carries it:
  /// the move is not reported to the transition handlers or the
  /// listeners, the machine records the reason and ends its timers, and
  /// this call returns normally rather than failing on the stop it
  /// caused. Even a `timeout` over `FSM_TIMER_MAX_DELAY` and a
  /// `state_name` with no state function do not panic on that path,
  /// because `makeTransition` and the state timer are not reached. Later
  /// calls on the handle panic with `underlying actor is terminated`, as
  /// Pekko's `underlyingActor` does once the machine has stopped.
  ///
  /// # Panics
  ///
  /// Panics with `underlying actor is terminated` once the machine has
  /// stopped, with the handler failure's message when the machine's
  /// handlers fail during the move, and after the default timeout when
  /// what was sent to the machine before the call has not been processed
  /// in time. Without a `stop_reason`, it also panics as
  /// [`set_state`](Self::set_state) does when the selected timeout is
  /// over the limit.
  pub fn set_state_with_stop_reason(
    &self,
    state_name: Option<S>,
    state_data: Option<D>,
    timeout: Option<Duration>,
    stop_reason: Option<FsmStopReason>,
  ) {
    self.check_not_terminated();
    let system = self.system.clone();
    let result = self.handle.set_state_on_caller(&self.system, state_name, state_data, timeout, stop_reason, |probe| {
      let started = Instant::now();
      while !probe() && !self.actor_gone() {
        assert!(
          started.elapsed() <= PROBE_TIMEOUT,
          "timeout while waiting for the machine at {} to process what was sent before",
          self.actor_ref.path()
        );
        if !system.run_one() {
          thread::sleep(Duration::from_millis(1));
        }
      }
    });
    match result {
      | Err(message) => panic!("{message}"),
      | Ok(Some(delay)) => match scheduler_check_max_delay(self.tick_duration, delay) {
        | Ok(()) => {},
        | Err(message) => panic!("{message}"),
      },
      | Ok(None) => {},
    }
  }

  /// Starts a timer of this name on the machine, replacing any
  /// timer of the same name.
  ///
  /// The call first processes everything sent to the machine
  /// before it and then takes effect on the machine on the calling
  /// thread, so when it returns, `is_timer_active` reads the new
  /// value. Calling it while another thread drives the system fails with
  /// `already borrowed` until stage 5 (#256); a call from inside a
  /// receive of another actor of the same system on the same thread
  /// runs. A call from the machine's own receive is #499.
  ///
  /// Mirrors `TestFSMRef.startTimerWithFixedDelay`.
  ///
  /// # Panics
  ///
  /// Panics with `underlying actor is terminated` once the machine
  /// has stopped, with `already borrowed` under the conditions
  /// above, and after the default timeout when what was sent to the
  /// machine before the call has not been processed in time. Panics
  /// with Pekko's `checkMaxDelay` text when `delay` is over
  /// the scheduler's limit (`FSM_TIMER_MAX_DELAY` under the default
  /// tick), after the machine has taken the call, as
  /// Pekko's starters throw after the old timer of the same name has
  /// been cancelled.
  /// Panics when `delay` is zero, after the machine has taken the
  /// call and cancelled the old timer of the same name, as Pekko's
  /// scheduler rejects a repeating timer whose period is not positive.
  pub fn start_timer_with_fixed_delay(&self, name: &str, message: Message, delay: Duration) {
    self.start_timer(name, message, delay, FsmTimerKind::FixedDelay);
  }

  /// Starts a timer of this name on the machine, replacing any
  /// timer of the same name.
  ///
  /// The call first processes everything sent to the machine
  /// before it and then takes effect on the machine on the calling
  /// thread, so when it returns, `is_timer_active` reads the new
  /// value. Calling it while another thread drives the system fails with
  /// `already borrowed` until stage 5 (#256); a call from inside a
  /// receive of another actor of the same system on the same thread
  /// runs. A call from the machine's own receive is #499.
  ///
  /// Mirrors `TestFSMRef.startTimerAtFixedRate`.
  ///
  /// # Panics
  ///
  /// Panics with `underlying actor is terminated` once the machine
  /// has stopped, with `already borrowed` under the conditions
  /// above, and after the default timeout when what was sent to the
  /// machine before the call has not been processed in time. Panics
  /// with Pekko's `checkMaxDelay` text when `interval` is over
  /// the scheduler's limit (`FSM_TIMER_MAX_DELAY` under the default
  /// tick), after the machine has taken the call, as
  /// Pekko's starters throw after the old timer of the same name has
  /// been cancelled.
  /// Panics when `interval` is zero, after the machine has taken the
  /// call and cancelled the old timer of the same name, as Pekko's
  /// scheduler rejects a repeating timer whose period is not positive.
  pub fn start_timer_at_fixed_rate(&self, name: &str, message: Message, interval: Duration) {
    self.start_timer(name, message, interval, FsmTimerKind::FixedRate);
  }

  /// Starts a timer of this name on the machine, replacing any
  /// timer of the same name.
  ///
  /// The call first processes everything sent to the machine
  /// before it and then takes effect on the machine on the calling
  /// thread, so when it returns, `is_timer_active` reads the new
  /// value. Calling it while another thread drives the system fails with
  /// `already borrowed` until stage 5 (#256); a call from inside a
  /// receive of another actor of the same system on the same thread
  /// runs. A call from the machine's own receive is #499.
  ///
  /// Mirrors `TestFSMRef.startSingleTimer`.
  ///
  /// # Panics
  ///
  /// Panics with `underlying actor is terminated` once the machine
  /// has stopped, with `already borrowed` under the conditions
  /// above, and after the default timeout when what was sent to the
  /// machine before the call has not been processed in time. Panics
  /// with Pekko's `checkMaxDelay` text when `delay` is over
  /// the scheduler's limit (`FSM_TIMER_MAX_DELAY` under the default
  /// tick), after the machine has taken the call, as
  /// Pekko's starters throw after the old timer of the same name has
  /// been cancelled.
  pub fn start_single_timer(&self, name: &str, message: Message, delay: Duration) {
    self.start_timer(name, message, delay, FsmTimerKind::Single);
  }

  fn start_timer(&self, name: &str, message: Message, delay: Duration, kind: FsmTimerKind) {
    self.check_not_terminated();
    self.run_on_caller(FsmControl::StartTimer {
      sequence: DIRECT_CONTROL_SEQUENCE,
      name: name.to_string(),
      kind,
      message,
      delay,
    });
    // The machine took the call and, as Pekko's `startTimer`, cancelled the
    // old timer of the same name before its scheduler threw. A repeating
    // timer of zero period is rejected here, in the calling test, after that
    // cancellation; the machine's own handler starts nothing for it. A single
    // timer may still have a delay of zero, which fires at once.
    if matches!(kind, FsmTimerKind::FixedDelay | FsmTimerKind::FixedRate) {
      assert!(
        !delay.is_zero(),
        "FSM timer {name}: a repeating timer needs a delay greater than zero (Pekko rejects it as creating an infinite loop)"
      );
    }
    match scheduler_check_max_delay(self.tick_duration, delay) {
      | Ok(()) => {},
      | Err(message) => panic!("{message}"),
    }
  }

  /// Cancels the timer of this name on the machine; cancelling a
  /// name that is not started does nothing.
  ///
  /// The call first processes everything sent to the machine
  /// before it and then takes effect on the machine on the calling
  /// thread, so when it returns, `is_timer_active` reads the new
  /// value. Calling it while another thread drives the system fails with
  /// `already borrowed` until stage 5 (#256); a call from inside a
  /// receive of another actor of the same system on the same thread
  /// runs. A call from the machine's own receive is #499.
  ///
  /// Mirrors `TestFSMRef.cancelTimer`.
  ///
  /// # Panics
  ///
  /// Panics with `underlying actor is terminated` once the machine
  /// has stopped, as Pekko's `underlyingActor` throws then, with
  /// `already borrowed` under the conditions above, and after the
  /// default timeout when what was sent to the machine before the
  /// call has not been processed in time.
  pub fn cancel_timer(&self, name: &str) {
    self.check_not_terminated();
    self.run_on_caller(FsmControl::CancelTimer { sequence: DIRECT_CONTROL_SEQUENCE, name: name.to_string() });
  }

  /// Returns whether a timer of this name stands in the machine's
  /// table. The read drives nothing and takes no executor borrow, so
  /// it also answers from inside an actor's receive and from another
  /// thread while the system runs an actor. It reflects every
  /// `set_state` and timer call that has returned, because those
  /// calls run on the calling thread; a timer that could not be
  /// registered does not read as active.
  ///
  /// Mirrors `TestFSMRef.isTimerActive`.
  ///
  /// # Panics
  ///
  /// Panics with `underlying actor is terminated` once the machine
  /// has stopped, as Pekko's `underlyingActor` throws then.
  pub fn is_timer_active(&self, name: &str) -> bool {
    self.check_not_terminated();
    self.handle.is_timer_active(name)
  }

  /// Mirrors `TestFSMRef.isStateTimerActive`.
  ///
  /// # Panics
  ///
  /// Panics with `underlying actor is terminated` once the machine
  /// has stopped, as Pekko's `underlyingActor` throws then.
  pub fn is_state_timer_active(&self) -> bool {
    self.check_not_terminated();
    self.handle.is_state_timer_active()
  }

  /// Sends the numbered control message that does nothing and returns its
  /// number.
  pub fn send_sentinel(&self) -> u64 {
    // Sent even while a decision is held, unlike the handle's sentinel,
    // so a wait on it still lets the parent decide.
    let sequence = self.handle.allocate_sequence();
    if let Some(actor) = self.handle.actor_ref() {
      actor.tell(FsmControl::<S, D>::Sentinel { sequence }, self.dead_letters.clone());
    }
    sequence
  }

  /// Returns the highest number among the control messages the machine has
  /// processed.
  pub fn processed_sequence(&self) -> u64 {
    self.handle.processed_sequence()
  }
}
