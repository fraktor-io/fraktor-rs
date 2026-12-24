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

//! The receive timeout of an idle actor on a thread pool, in a system that
//! nobody drives (#36).
//!
//! Pekko v2.0.0 schedules the timeout on the system's scheduler, which runs on
//! its own thread (`actor/dungeon/ReceiveTimeout.scala`,
//! `rescheduleReceiveTimeout`), so it reaches an actor that gets no message at
//! all. The cases are outside ReceiveTimeoutSpec and are not counted in the
//! ledger.
//!
//! The tests wait on a channel of the standard library. A test probe or the
//! system's own waits would drive the system, and so fire the timeout
//! themselves.

use std::iter;
use std::num::NonZeroUsize;
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::Arc;
use std::time::{Duration, Instant};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_adaptor_std::thread_pool::ForkJoinExecutorFactory;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::dead_letter::DeadLetter;
use fraktor_actor_kernel::kernel::actor::logging::{InitializeLogger, LoggerInitialized, LoggerSpec, LoggersSetup};
use fraktor_actor_kernel::kernel::actor::receive_timeout::{ReceiveTimeout, ReceiveTimeoutSetting};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::dispatch::{
  DispatcherConfig, DispatcherKind, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID,
};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::test_actor_ref::CALLING_THREAD_DISPATCHER_ID;
use fraktor_testkit::test_kit_extension::TestTimeFactor;

const TIMEOUT: Duration = Duration::from_millis(100);
const LIMIT: Duration = Duration::from_secs(5);
const POOL: &str = "pool-dispatcher";

/// Creates a system in which the actors of `dispatcher` run on two threads.
fn system(name: &str, dispatcher: &str) -> ActorSystem {
  system_with(name, dispatcher, ActorSystemSetup::empty())
}

/// Creates that system with more settings.
fn system_with(name: &str, dispatcher: &str, setup: ActorSystemSetup) -> ActorSystem {
  let threads = NonZeroUsize::new(2).expect("two threads");
  let dispatchers = Dispatchers::with_defaults().with_executor(
    dispatcher,
    Arc::new(ForkJoinExecutorFactory::new(threads)),
    Throughput::new(5),
  );
  let setup = setup.with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers);
  ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup)
}

/// Sets its receive timeout as it starts, reports the first one it receives,
/// and turns it off.
struct Idle {
  timeouts: Sender<Duration>,
}

impl Actor for Idle {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    context.set_receive_timeout(ReceiveTimeoutSetting::Finite(TIMEOUT));
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(timeout) = message.downcast_ref::<ReceiveTimeout>() {
      context.set_receive_timeout(ReceiveTimeoutSetting::Undefined);
      self.timeouts.send(timeout.timeout()).expect("the test waits");
    }
    Ok(())
  }
}

fn idle() -> (Props, Receiver<Duration>) {
  let (timeouts, received) = channel();
  (Props::new(move || Idle { timeouts: timeouts.clone() }), received)
}

fn next(received: &Receiver<Duration>) -> Option<Duration> {
  received.recv_timeout(TestTimeFactor::from_env().dilated(LIMIT)).ok()
}

#[test]
fn an_idle_actor_of_the_default_dispatcher_gets_its_receive_timeout() {
  let mut system = system("ReceiveTimeoutPoolDefault", DEFAULT_DISPATCHER_ID);
  let (props, received) = idle();
  let _actor = system.actor_of(props);

  assert_eq!(next(&received), Some(TIMEOUT));
}

#[test]
fn an_idle_actor_of_a_pool_beside_a_hand_driven_default_dispatcher_gets_its_receive_timeout() {
  let mut system = system("ReceiveTimeoutPoolNamed", POOL);
  let (props, received) = idle();
  let _actor = system.actor_of(props.with_dispatcher(POOL));
  // The parent of the actor starts it on the default dispatcher, which is
  // driven here once. Nobody drives the system from then on.
  system.run_until_idle();

  assert_eq!(next(&received), Some(TIMEOUT));
}

/// A logger that is idle once it has answered the event stream.
struct IdleLogger(Idle);

impl Actor for IdleLogger {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.0.pre_start(context)
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<InitializeLogger>() {
      context.tell(&context.sender(), LoggerInitialized);
      return Ok(());
    }
    self.0.receive(context, message)
  }
}

#[test]
fn an_actor_that_is_idle_since_the_start_of_the_system_gets_its_receive_timeout() {
  let (timeouts, received) = channel();
  let props = Props::new(move || IdleLogger(Idle { timeouts: timeouts.clone() }));
  let loggers = LoggersSetup::defaults().with_loggers(vec![LoggerSpec::new("Idle", props)]);
  let setup = ActorSystemSetup::empty().with_setup(loggers);
  let _system = system_with("ReceiveTimeoutPoolLogger", DEFAULT_DISPATCHER_ID, setup);

  assert_eq!(next(&received), Some(TIMEOUT));
}

#[test]
fn a_supplied_user_guardian_that_is_idle_from_start_gets_its_receive_timeout() {
  let threads = NonZeroUsize::new(2).expect("two threads");
  let dispatchers = Dispatchers::with_defaults().with_executor(
    DEFAULT_DISPATCHER_ID,
    Arc::new(ForkJoinExecutorFactory::new(threads)),
    Throughput::new(5),
  );
  let setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers);
  let (props, received) = idle();
  let _system =
    ActorSystem::with_guardian("ReceiveTimeoutPoolGuardian", Arc::new(ChannelBoundary::new()), setup, props);

  assert_eq!(next(&received), Some(TIMEOUT));
}

/// A deadline that never comes during a test.
const FAR: Duration = Duration::from_secs(3_600);

/// Sets the receive timeout of the actor that handles it.
struct SetTimeout(ReceiveTimeoutSetting);

/// A message that only resets the receive timeout.
struct Touch;

/// Asks how long ago the actor set its timeout.
struct SinceSet(Sender<Duration>);

/// Stops the actor that handles it.
struct StopNow;

/// Changes its own receive timeout only when it is told to, and reports every
/// one it gets with the time since the message before the last one.
///
/// The threads of the pool can stand still at any point, and a deadline that
/// passes meanwhile is right to fire. So the tests judge by when the actor
/// handled its messages, not by when they were sent.
struct Told {
  timeouts: Sender<(Duration, Duration)>,
  stopped: Sender<Duration>,
  set_at: Instant,
  handled: [Instant; 2],
}

impl Actor for Told {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(timeout) = message.downcast_ref::<ReceiveTimeout>() {
      context.set_receive_timeout(ReceiveTimeoutSetting::Undefined);
      self.timeouts.send((timeout.timeout(), self.handled[0].elapsed())).unwrap_or(());
      return Ok(());
    }
    self.handled = [self.handled[1], Instant::now()];
    if let Some(SetTimeout(setting)) = message.downcast_ref::<SetTimeout>() {
      if matches!(setting, ReceiveTimeoutSetting::Finite(_)) {
        self.set_at = self.handled[1];
      }
      context.set_receive_timeout(*setting);
    } else if let Some(SinceSet(answer)) = message.downcast_ref::<SinceSet>() {
      answer.send(self.set_at.elapsed()).unwrap_or(());
    } else if message.is::<StopNow>() {
      let own = context.self_ref();
      context.stop(&own);
    }
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.stopped.send(self.set_at.elapsed()).unwrap_or(());
    Ok(())
  }
}

fn told_props() -> (Props, Receiver<(Duration, Duration)>, Receiver<Duration>) {
  let ((timeouts, received), (stopped, ended)) = (channel(), channel());
  let props = Props::new(move || Told {
    timeouts: timeouts.clone(),
    stopped: stopped.clone(),
    set_at: Instant::now(),
    handled: [Instant::now(); 2],
  });
  (props, received, ended)
}

fn told(system: &mut ActorSystem) -> (ActorRef, Receiver<(Duration, Duration)>) {
  let (props, received, _) = told_props();
  (system.actor_of(props), received)
}

fn set(system: &ActorSystem, actor: &ActorRef, timeout: Duration) {
  actor.tell(SetTimeout(ReceiveTimeoutSetting::Finite(timeout)), system.dead_letters());
}

fn turn_off(system: &ActorSystem, actor: &ActorRef) {
  actor.tell(SetTimeout(ReceiveTimeoutSetting::Undefined), system.dead_letters());
}

/// How long after it set its timeout `actor` had handled all it was sent.
fn since_set(system: &ActorSystem, actor: &ActorRef) -> Duration {
  let (answer, answered) = channel();
  actor.tell(SinceSet(answer), system.dead_letters());
  wait(&answered)
}

/// Returns the outcome of the first attempt that was made before its deadline.
/// An attempt that a busy machine held up beyond it says nothing.
fn in_time<T>(attempt: impl FnMut() -> Option<T>) -> T {
  iter::repeat_with(attempt).take(50).flatten().next().expect("an attempt ends before its deadline")
}

fn wait<T>(received: &Receiver<T>) -> T {
  received.recv_timeout(TestTimeFactor::from_env().dilated(LIMIT)).expect("the message arrives")
}

/// Whether nothing arrives for several times the timeout.
fn stays_quiet<T>(received: &Receiver<T>) -> bool {
  received.recv_timeout(TestTimeFactor::from_env().dilated(TIMEOUT * 5)).is_err()
}

#[test]
fn a_receive_timeout_arrives_once() {
  let mut system = system("ReceiveTimeoutPoolOnce", DEFAULT_DISPATCHER_ID);
  let (actor, received) = told(&mut system);
  set(&system, &actor, TIMEOUT);

  assert_eq!(wait(&received).0, TIMEOUT);
  assert!(stays_quiet(&received));
}

/// The last message can be handled while the timeout is on its way, so only
/// the one before it is sure to have put the timeout off.
#[test]
fn a_message_puts_the_receive_timeout_off() {
  let mut system = system("ReceiveTimeoutPoolReset", DEFAULT_DISPATCHER_ID);
  let (actor, received) = told(&mut system);
  set(&system, &actor, TIMEOUT);
  let early = (0..8).find_map(|_| {
    actor.tell(Touch, system.dead_letters());
    received.recv_timeout(TIMEOUT / 4).ok()
  });

  let (timeout, since_message) = early.unwrap_or_else(|| wait(&received));
  assert_eq!(timeout, TIMEOUT);
  assert!(since_message >= TIMEOUT, "the timeout came {since_message:?} after a message");
}

#[test]
fn an_earlier_deadline_is_not_held_back_by_a_later_one() {
  let mut system = system("ReceiveTimeoutPoolEarlier", DEFAULT_DISPATCHER_ID);
  let (patient, never) = told(&mut system);
  let (actor, received) = told(&mut system);
  set(&system, &patient, FAR);
  set(&system, &actor, FAR);
  set(&system, &actor, TIMEOUT);

  assert_eq!(wait(&received).0, TIMEOUT);
  assert!(never.try_recv().is_err());
}

#[test]
fn a_later_deadline_still_comes_after_an_earlier_one() {
  let mut system = system("ReceiveTimeoutPoolLater", DEFAULT_DISPATCHER_ID);
  let (first, first_received) = told(&mut system);
  let (second, second_received) = told(&mut system);
  set(&system, &second, TIMEOUT * 3);
  set(&system, &first, TIMEOUT);

  assert_eq!(wait(&first_received).0, TIMEOUT);
  assert_eq!(wait(&second_received).0, TIMEOUT * 3);
}

#[test]
fn a_receive_timeout_that_was_turned_off_does_not_arrive() {
  let mut system = system("ReceiveTimeoutPoolOff", DEFAULT_DISPATCHER_ID);
  let received = in_time(|| {
    let (actor, received) = told(&mut system);
    set(&system, &actor, TIMEOUT * 2);
    turn_off(&system, &actor);
    (since_set(&system, &actor) < TIMEOUT * 2).then_some(received)
  });

  assert!(stays_quiet(&received));
}

/// Reports the receive timeouts among the dead letters.
struct DeadTimeouts(Sender<Duration>);

impl Actor for DeadTimeouts {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let dead = message.downcast_ref::<DeadLetter>();
    if let Some(timeout) = dead.and_then(|dead| dead.message().downcast_ref::<ReceiveTimeout>()) {
      self.0.send(timeout.timeout()).unwrap_or(());
    }
    Ok(())
  }
}

#[test]
fn a_stopped_actor_gets_no_receive_timeout() {
  let (_system, received, dead_received) = in_time(|| {
    let mut system = system("ReceiveTimeoutPoolStopped", DEFAULT_DISPATCHER_ID);
    let (dead, dead_received) = channel();
    let listener = system.actor_of(Props::new(move || DeadTimeouts(dead.clone())));
    system.event_stream().subscribe(Some(listener), EventClass::of::<DeadLetter>());
    let (props, received, stopped) = told_props();
    let actor = system.actor_of(props);
    set(&system, &actor, TIMEOUT * 2);
    actor.tell(StopNow, system.dead_letters());
    (wait(&stopped) < TIMEOUT * 2).then_some((system, received, dead_received))
  });

  assert!(stays_quiet(&received));
  assert!(dead_received.try_recv().is_err());
}

/// The scheduler's thread looks at the deadlines, so it must not run an actor
/// that runs on whatever thread sends to it.
#[test]
fn an_actor_of_a_calling_thread_dispatcher_does_not_run_on_the_schedulers_thread() {
  let threads = NonZeroUsize::new(2).expect("two threads");
  let calling = DispatcherConfig { id: CALLING_THREAD_DISPATCHER_ID.to_string(), kind: DispatcherKind::CallingThread };
  let dispatchers = Dispatchers::with_defaults().with_config_if_absent(calling).with_executor(
    DEFAULT_DISPATCHER_ID,
    Arc::new(ForkJoinExecutorFactory::new(threads)),
    Throughput::new(5),
  );
  let setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers);
  let mut system = ActorSystem::with_setup("ReceiveTimeoutPoolCalling", Arc::new(ChannelBoundary::new()), setup);
  let (props, received, _) = told_props();
  let actor = system.actor_of(props.with_dispatcher(CALLING_THREAD_DISPATCHER_ID));
  system.run_until_idle();
  // Leaves a booked look that has nothing to send and comes after the deadline
  // of the calling-thread actor.
  in_time(|| {
    let (looked_at, _) = told(&mut system);
    set(&system, &looked_at, TIMEOUT * 3);
    turn_off(&system, &looked_at);
    (since_set(&system, &looked_at) < TIMEOUT).then_some(())
  });
  set(&system, &actor, TIMEOUT);

  assert!(stays_quiet(&received), "nobody drives the system");
  system.run_until_idle();
  assert_eq!(wait(&received).0, TIMEOUT);
}
