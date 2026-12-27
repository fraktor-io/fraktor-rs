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

//! `ActorEventBus` of one system with subscribers of another one (#2830).
//!
//! Pekko's unsubscriber is an actor that calls `context.watch(actor)` for
//! every registered subscriber, whichever system it lives in, and dissociates
//! it on `Terminated` (Pekko v2.0.0,
//! `event/ActorClassificationUnsubscriber.scala:44-72`).

use std::{
  mem,
  num::NonZeroUsize,
  sync::{Arc, Mutex},
  thread,
  time::{Duration, Instant},
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::{condvar::CondvarSignalFactory, thread_pool::ThreadPoolExecutorFactory};
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::ActorSystem,
    logging::{Debug, LogEvent},
    setup::ActorSystemSetup,
    supervision::ActorError,
    Actor, ActorContext, PoisonPill, Props,
  },
  dispatch::{DispatcherPrerequisites, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID},
  event::{ActorEventBus, EventClass},
  message::Message,
};
use fraktor_testkit::test_kit_extension::TestKitSettings;

const BUS: &str = "ForeignSubscriber.Bus";
const WAIT: Duration = Duration::from_secs(20);
const RACES: usize = 200;

struct Quiet;

impl Actor for Quiet {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

fn quiet() -> Props {
  Props::new(|| Quiet)
}

fn system(name: &str) -> ActorSystem {
  ActorSystem::new(name, Arc::new(ChannelBoundary::new()))
}

fn new_bus(system: &ActorSystem) -> ActorEventBus<ActorRef> {
  ActorEventBus::new(system.downgrade(), system.event_stream(), BUS, true, ActorRef::clone)
}

/// The debug lines of the bus, from now on.
fn debug_lines(system: &mut ActorSystem) -> Arc<Mutex<Vec<String>>> {
  let log = Arc::new(Mutex::new(Vec::new()));
  let lines = Arc::clone(&log);
  let listener = system.function_ref("debugLines", move |_: Option<&ActorRef>, message: Message| {
    let line = message.downcast_ref::<Debug>().and_then(LogEvent::message);
    if let Some(line) = line.filter(|line| line.ends_with(BUS)) {
      lines.lock().unwrap().push(line.to_string());
    }
  });
  assert!(system.event_stream().subscribe(Some(listener), EventClass::of::<Debug>()));
  log
}

fn taken(log: &Mutex<Vec<String>>) -> Vec<String> {
  mem::take(&mut *log.lock().unwrap())
}

fn settle(systems: &mut [&mut ActorSystem]) {
  for _ in 0..2 {
    systems.iter_mut().for_each(|system| system.run_until_idle());
  }
}

#[test]
fn a_subscriber_that_stops_in_another_system_leaves_the_bus() {
  let (mut home, mut other) = (system("BusHome"), system("SubscriberHome"));
  let (first, second) = (home.actor_of(quiet()), home.actor_of(quiet()));
  let (stopping, steady) = (other.actor_of(quiet()), other.actor_of(quiet()));
  let mut bus = new_bus(&home);
  assert!(bus.subscribe(stopping.clone(), first.clone()));
  assert!(bus.subscribe(stopping.clone(), second.clone()));
  assert!(bus.subscribe(steady.clone(), first.clone()));
  settle(&mut [&mut home, &mut other]);
  let log = debug_lines(&mut home);

  other.stop(&stopping);
  settle(&mut [&mut other, &mut home]);

  let unregistered = format!("unregistered watch of {stopping} in {BUS}");
  let terminated = format!("actor {stopping} has terminated, unsubscribing it from {BUS}");
  assert_eq!(taken(&log), [terminated, unregistered.clone(), unregistered], "the end is told once");
  assert!(!bus.unsubscribe(&stopping, &first), "the stopped subscriber has left the first classifier");
  assert!(!bus.unsubscribe(&stopping, &second), "the stopped subscriber has left the second classifier");
  assert!(bus.unsubscribe(&steady, &first), "the other subscriber stays");
  home.terminate_and_run();
  other.terminate_and_run();
}

#[test]
fn subscribers_leave_the_bus_when_their_system_terminates() {
  let (mut home, mut other) = (system("BusStays"), system("SubscribersGo"));
  let classifier = home.actor_of(quiet());
  let subscribers = [other.actor_of(quiet()), other.function_ref("function", |_, _| {})];
  let mut bus = new_bus(&home);
  for subscriber in &subscribers {
    assert!(bus.subscribe(subscriber.clone(), classifier.clone()));
  }
  settle(&mut [&mut home, &mut other]);

  other.terminate_and_run();
  drop(other);
  home.run_until_idle();

  for subscriber in &subscribers {
    assert!(!bus.unsubscribe(subscriber, &classifier), "{subscriber} has left the bus");
  }
  home.terminate_and_run();
}

// `EventBus.scala:332-364`: `dissociate(actor)` removes the actor on both sides.
#[test]
fn a_subscriber_of_another_system_leaves_as_a_classifier_too() {
  let (mut home, mut other) = (system("BothSidesHome"), system("BothSidesOther"));
  let classifier = home.actor_of(quiet());
  let follower = home.actor_of(quiet());
  let stopping = other.actor_of(quiet());
  let mut bus = new_bus(&home);
  assert!(bus.subscribe(stopping.clone(), classifier.clone()));
  assert!(bus.subscribe(follower.clone(), stopping.clone()));
  settle(&mut [&mut home, &mut other]);

  other.stop(&stopping);
  settle(&mut [&mut other, &mut home]);

  assert!(!bus.unsubscribe(&follower, &stopping));
  assert!(!bus.unsubscribe(&stopping, &classifier));
  home.terminate_and_run();
  other.terminate_and_run();
}

// `EventBus.scala:366-383`: each removed pair ends the watch, whatever pairs
// are left, so the end of the subscriber is not told any more.
#[test]
fn a_partly_unsubscribed_subscriber_of_another_system_is_not_watched() {
  let (mut home, mut other) = (system("PartlyHome"), system("PartlyOther"));
  let (first, second) = (home.actor_of(quiet()), home.actor_of(quiet()));
  let subscriber = other.actor_of(quiet());
  let mut bus = new_bus(&home);
  assert!(bus.subscribe(subscriber.clone(), first.clone()));
  assert!(bus.subscribe(subscriber.clone(), second.clone()));
  assert!(bus.unsubscribe(&subscriber, &first));
  settle(&mut [&mut home, &mut other]);

  other.stop(&subscriber);
  settle(&mut [&mut other, &mut home]);

  assert!(bus.unsubscribe(&subscriber, &second), "Pekko keeps the pair, too");
  home.terminate_and_run();
  other.terminate_and_run();
}

#[test]
fn a_bus_outlives_its_own_system_next_to_a_subscriber_of_another_one() {
  let (mut home, mut other) = (system("HomeGoes"), system("SubscriberStays"));
  let classifier = other.actor_of(quiet());
  let (stopping, steady) = (other.actor_of(quiet()), other.actor_of(quiet()));
  let mut bus = new_bus(&home);
  assert!(bus.subscribe(stopping.clone(), classifier.clone()));
  assert!(bus.subscribe(steady.clone(), classifier.clone()));
  settle(&mut [&mut home, &mut other]);
  home.terminate_and_run();
  drop(home);

  other.stop(&stopping);
  other.run_until_idle();
  assert!(bus.unsubscribe(&steady, &classifier));
  drop(bus);
  other.stop(&steady);
  other.run_until_idle();
  assert!(other.is_actor_terminated(&steady));
  other.terminate_and_run();
}

// The end of a subscriber may meet its registration on another thread. Either
// `subscribe` finds it stopped, or the `Watch` is answered.
#[test]
fn a_subscriber_that_stops_on_another_thread_while_it_subscribes_leaves_the_bus() {
  let mut home = system("RaceHome");
  let threads = Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::new(2).unwrap()));
  let dispatchers = Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, threads, Throughput::new(5));
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(dispatchers);
  let mut other = ActorSystem::with_setup("RaceOther", Arc::new(ChannelBoundary::new()), setup);
  let deadline = Instant::now() + TestKitSettings::from_system(&home).dilated(WAIT);
  let classifier = home.actor_of(quiet());
  let mut bus = new_bus(&home);
  let log = debug_lines(&mut home);

  for _ in 0..RACES {
    let subscriber = other.actor_of(quiet());
    subscriber.tell(PoisonPill, subscriber.no_sender());
    assert!(bus.subscribe(subscriber.clone(), classifier.clone()));
    let unregistered = format!("unregistered watch of {subscriber} in {BUS}");
    while !log.lock().unwrap().contains(&unregistered) {
      assert!(Instant::now() < deadline, "the bus never heard of the end of {subscriber}");
      thread::yield_now();
    }
    assert!(!bus.unsubscribe(&subscriber, &classifier));
    let ends = taken(&log).iter().filter(|line| line.contains("has terminated")).count();
    assert_eq!(ends, 1, "the end of {subscriber} is told once");
  }
  home.terminate_and_run();
  other.terminate_and_run();
}
