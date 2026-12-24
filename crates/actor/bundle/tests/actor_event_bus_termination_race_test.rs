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

//! `ActorEventBus` while its subscribers stop on the threads of a pool.
//!
//! Pekko's `ManagedActorClassification` swaps one immutable state of the
//! subscriptions and starts again when another thread was first (Pekko v2.0.0,
//! `event/EventBus.scala:309-330`), so a bus in use and an actor that stops
//! never hinder each other. Before the fix, whoever found the subscriptions in
//! use panicked with "already borrowed: re-entrant or concurrent use".

use std::{
  num::NonZeroUsize,
  panic::{self, AssertUnwindSafe},
  sync::{
    atomic::{AtomicUsize, Ordering},
    mpsc, Arc, Mutex,
  },
  thread,
  time::{Duration, Instant},
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::{condvar::CondvarSignalFactory, thread_pool::ThreadPoolExecutorFactory};
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::ActorSystem,
    logging::{Debug, Error, LogEvent},
    setup::ActorSystemSetup,
    supervision::ActorError,
    Actor, ActorContext, PoisonPill, Props,
  },
  dispatch::{DispatcherPrerequisites, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID},
  event::{ActorEventBus, EventClass},
  message::Message,
};
use fraktor_testkit::test_kit_extension::TestKitSettings;

const WAIT: Duration = Duration::from_secs(20);
/// Subscribers that never stop. They make a search of the subscriptions long
/// enough to meet one on the other thread.
const STEADY: usize = 400;
const STOPPING: usize = 60;

struct Quiet;

impl Actor for Quiet {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

fn quiet() -> Props {
  Props::new(|| Quiet)
}

fn pooled_system(name: &str) -> ActorSystem {
  let threads = Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::new(2).unwrap()));
  let dispatchers = Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, threads, Throughput::new(5));
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(dispatchers);
  ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup)
}

fn new_bus(system: &ActorSystem, name: &str, classifier: &ActorRef) -> ActorEventBus<u32> {
  let classifier = classifier.clone();
  ActorEventBus::new(system.downgrade(), system.event_stream(), name, true, move |_: &u32| classifier.clone())
}

fn log_of<E: LogEvent + Send + Sync + 'static>(system: &mut ActorSystem, name: &str) -> Arc<Mutex<Vec<String>>> {
  let log = Arc::new(Mutex::new(Vec::new()));
  let lines = Arc::clone(&log);
  let listener = system.function_ref(name, move |_: Option<&ActorRef>, message: Message| {
    if let Some(line) = message.downcast_ref::<E>().and_then(LogEvent::message) {
      lines.lock().unwrap().push(line.to_string());
    }
  });
  assert!(system.event_stream().subscribe(Some(listener), EventClass::of::<E>()));
  log
}

#[test]
fn a_bus_in_use_and_stopping_subscribers_do_not_hinder_each_other() {
  let mut system = pooled_system("BusInUse");
  let deadline = Instant::now() + TestKitSettings::from_system(&system).dilated(WAIT);
  // An exception of a termination callback is reported as an `Error`.
  let errors = log_of::<Error>(&mut system, "errors");
  let debug_lines = log_of::<Debug>(&mut system, "debugLines");
  let classifier = system.actor_of(quiet());
  let mut bus = new_bus(&system, "BusInUse.Bus", &classifier);
  let stopping: Vec<ActorRef> = (0..STOPPING).map(|_| system.actor_of(quiet())).collect();
  // Registered after the callback of the bus, so an end counts once the bus
  // has heard of it.
  let told = Arc::new(AtomicUsize::new(0));
  system.downgrade().on_termination({
    let (told, stopping) = (Arc::clone(&told), stopping.clone());
    move |stopped: &ActorRef| {
      if stopping.contains(stopped) {
        told.fetch_add(1, Ordering::SeqCst);
      }
    }
  });
  let steady: Vec<ActorRef> = (0..STEADY).map(|n| system.function_ref(&format!("steady-{n}"), |_, _| {})).collect();
  for subscriber in steady.iter().chain(&stopping) {
    assert!(bus.subscribe(subscriber.clone(), classifier.clone()));
  }
  let coming_and_going = system.function_ref("comingAndGoing", |_, _| {});

  let stopper = thread::spawn({
    let stopping = stopping.clone();
    move || stopping.iter().for_each(|subscriber| subscriber.tell(PoisonPill, subscriber.no_sender()))
  });
  let (mut refused, mut wrong) = (0, 0);
  while told.load(Ordering::SeqCst) < STOPPING {
    assert!(Instant::now() < deadline, "every subscriber stops");
    let answers = panic::catch_unwind(AssertUnwindSafe(|| {
      (bus.subscribe(coming_and_going.clone(), classifier.clone()), bus.unsubscribe(&coming_and_going, &classifier))
    }));
    match answers {
      | Ok((true, true)) => {},
      | Ok(_) => wrong += 1,
      | Err(_) => refused += 1,
    }
  }
  stopper.join().unwrap();

  let errors = errors.lock().unwrap().clone();
  assert_eq!((refused, wrong, errors), (0, 0, Vec::new()), "refused calls, wrong answers, failed callbacks");
  assert!(
    !stopping.iter().any(|subscriber| bus.unsubscribe(subscriber, &classifier)),
    "a subscriber that has stopped is gone"
  );
  assert!(steady.iter().all(|subscriber| bus.unsubscribe(subscriber, &classifier)), "the others stay");
  let lines = debug_lines.lock().unwrap();
  for subscriber in &stopping {
    let end = format!("actor {subscriber} has terminated, unsubscribing it from BusInUse.Bus");
    assert_eq!(lines.iter().filter(|line| **line == end).count(), 1, "{end:?} is reported once");
  }
}

// The callback of the bus has run and found nothing when the actor subscribes,
// so only `subscribe` itself can find that the actor has stopped, as watching
// a stopped actor answers `Terminated` in Pekko.
#[test]
fn an_actor_that_subscribes_after_its_end_was_told_does_not_stay() {
  let mut system = pooled_system("BusLateSubscribe");
  let wait = TestKitSettings::from_system(&system).dilated(WAIT);
  let classifier = system.actor_of(quiet());
  let mut bus = new_bus(&system, "BusLateSubscribe.Bus", &classifier);
  let target = system.actor_of(quiet());
  let (told, was_told) = mpsc::channel();
  let (go, may_go) = mpsc::channel::<()>();
  let (told, may_go) = (Mutex::new(told), Mutex::new(may_go));
  system.downgrade().on_termination({
    let target = target.clone();
    move |stopped: &ActorRef| {
      if stopped == &target {
        told.lock().unwrap().send(()).unwrap();
        may_go.lock().unwrap().recv_timeout(wait).unwrap();
      }
    }
  });
  target.tell(PoisonPill, target.no_sender());
  was_told.recv_timeout(wait).expect("the callbacks hear of the end");

  assert!(bus.subscribe(target.clone(), classifier.clone()), "the pair is new");

  assert!(!bus.unsubscribe(&target, &classifier), "the pair went before `subscribe` returned");
  go.send(()).unwrap();
}

// #2598, Pekko v2.0.0 ActorRef.scala:896,899-927: a function reference is
// already terminated by the time its end is told to termination callbacks and
// watchers, so another thread subscribing it to an ActorEventBus while its end
// is told does not retain it.
#[test]
fn a_function_ref_is_terminated_while_its_end_is_told_and_does_not_stay_in_bus() {
  let mut system = pooled_system("FuncRefLateSubscribe");
  let wait = TestKitSettings::from_system(&system).dilated(WAIT);
  let classifier = system.actor_of(quiet());
  let mut bus = new_bus(&system, "FuncRefLateSubscribe.Bus", &classifier);
  let target = system.function_ref("endingFuncRef", |_, _| {});
  let weak = system.downgrade();
  let (told, was_told) = mpsc::channel();
  let (go, may_go) = mpsc::channel::<()>();
  let (told, may_go) = (Mutex::new(told), Mutex::new(may_go));
  let observed_terminated_in_callback = Arc::new(Mutex::new(None));
  let observed_for_cb = Arc::clone(&observed_terminated_in_callback);
  weak.on_termination({
    let target = target.clone();
    let weak = weak.clone();
    move |stopped: &ActorRef| {
      if stopped == &target {
        *observed_for_cb.lock().unwrap() = Some(weak.is_actor_terminated(&target));
        told.lock().unwrap().send(()).unwrap();
        may_go.lock().unwrap().recv_timeout(wait).unwrap();
      }
    }
  });

  let stopper = thread::spawn({
    let target = target.clone();
    move || weak.stop(&target)
  });
  was_told.recv_timeout(wait).expect("the termination callback hears of the function ref end");

  assert_eq!(
    *observed_terminated_in_callback.lock().unwrap(),
    Some(true),
    "is_actor_terminated must already be true when on_termination runs"
  );
  assert!(system.is_actor_terminated(&target), "other threads must also observe is_actor_terminated == true");
  assert!(bus.subscribe(target.clone(), classifier.clone()), "the pair is new");
  assert!(!bus.unsubscribe(&target, &classifier), "the stopped function ref must not stay in the bus");
  go.send(()).unwrap();
  stopper.join().unwrap();
}
