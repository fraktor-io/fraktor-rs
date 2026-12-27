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

//! Port of Pekko's `DispatcherActorSpec`
//! (`actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/DispatcherActorSpec.scala`).
//!
//! `test-dispatcher` takes the default dispatcher's settings, a pool of
//! threads with throughput 5 (#256). The two throughput dispatchers have a
//! pool of one thread each, so that an actor that keeps the thread holds up
//! the other actor of its dispatcher.

use fraktor_testkit::test_kit_extension::TestTimeFactor;
use std::num::NonZeroUsize;
use std::sync::{
  atomic::{AtomicBool, Ordering},
  mpsc, Arc, Mutex,
};
use std::thread;
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::{condvar::CondvarSignalFactory, thread_pool::ThreadPoolExecutorFactory};
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::dispatch::{DispatcherPrerequisites, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_port::executor::ExecutorSettings;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
const TEST_DISPATCHER: &str = "test-dispatcher";
const THROUGHPUT_DISPATCHER: &str = "test-throughput-dispatcher";
const THROUGHPUT_DEADLINE_DISPATCHER: &str = "test-throughput-deadline-dispatcher";
/// The `throughput-deadline-time` of `test-throughput-deadline-dispatcher`.
const DEADLINE: Duration = Duration::from_millis(100);
/// The `DefaultTimeout` of the original's test kit.
const TIMEOUT: Duration = Duration::from_secs(5);

fn dilated(duration: Duration) -> Duration {
  TestTimeFactor::from_env().dilated(duration)
}

fn threads(count: usize) -> Arc<ThreadPoolExecutorFactory> {
  Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::new(count).expect("a pool has threads")))
}

fn spec_system() -> ActorSystem {
  let pool = threads(2);
  let deadline = ExecutorSettings::empty().with_throughput_deadline_time(dilated(DEADLINE));
  let setup =
    ActorSystemSetup::empty().with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory))).with_setup(
      Dispatchers::with_defaults()
        .with_executor(DEFAULT_DISPATCHER_ID, pool.clone(), Throughput::new(5))
        .with_executor(TEST_DISPATCHER, pool, Throughput::new(5))
        .with_executor(THROUGHPUT_DISPATCHER, threads(1), Throughput::new(101))
        .with_executor(THROUGHPUT_DEADLINE_DISPATCHER, threads(1), Throughput::new(2))
        .with_executor_settings(THROUGHPUT_DEADLINE_DISPATCHER, deadline),
    );
  ActorSystem::with_setup("DispatcherActorSpec", Arc::new(ChannelBoundary::new()), setup)
}

/// Mirrors `DispatcherActorSpec.TestActor`.
struct TestActor;

impl Actor for TestActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    match message.downcast_ref::<&str>().copied() {
      | Some("Hello") => context.sender().tell("World", context.self_ref()),
      | Some("Failure") => panic!("Expected exception; to test fault-tolerance"),
      | _ => {},
    };
    Ok(())
  }
}

/// Mirrors `OneWayTestActor`, counting down its latch on `"OneWay"`.
struct OneWayTestActor {
  one_way: Arc<Mutex<mpsc::Sender<()>>>,
}

impl Actor for OneWayTestActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<&str>() == Some(&"OneWay") {
      self.one_way.lock().unwrap().send(()).unwrap();
    };
    Ok(())
  }
}

#[test]
fn support_tell() {
  let mut system = spec_system();
  let (one_way, counted) = mpsc::channel();
  let one_way = Arc::new(Mutex::new(one_way));
  let actor = system
    .actor_of(Props::new(move || OneWayTestActor { one_way: Arc::clone(&one_way) }).with_dispatcher(TEST_DISPATCHER));
  actor.tell("OneWay", system.dead_letters());
  assert!(
    counted.recv_timeout(dilated(Duration::from_secs(1))).is_ok(),
    "the latch was not counted down within 1 second"
  );
  system.stop(&actor);
}

#[test]
fn support_ask_reply() {
  let mut system = spec_system();
  let actor = system.actor_of(Props::new(|| TestActor).with_dispatcher(TEST_DISPATCHER));
  let reply = actor.ask("Hello").await_result(dilated(TIMEOUT));
  assert_eq!(reply.downcast_ref::<&str>(), Some(&"World"));
  system.stop(&actor);
}

type Receive = Box<dyn FnMut(&mut ActorContext<'_>, &'static str) + Send>;

/// Mirrors the anonymous actors of the original, which take text messages.
struct Anonymous(Receive);

impl Actor for Anonymous {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(text) = message.downcast_ref::<&'static str>() {
      (self.0)(context, text);
    }
    Ok(())
  }
}

/// Creates the one actor that `receive` describes.
fn anonymous(
  system: &mut ActorSystem,
  dispatcher: &str,
  receive: impl FnMut(&mut ActorContext<'_>, &'static str) + Send + 'static,
) -> ActorRef {
  let receive = Mutex::new(Some(Box::new(receive) as Receive));
  let props = Props::new(move || Anonymous(receive.lock().unwrap().take().expect("the actor is created once")));
  system.actor_of(props.with_dispatcher(dispatcher))
}

#[test]
fn respect_the_throughput_setting() {
  let mut system = spec_system();
  let works = Arc::new(AtomicBool::new(true));
  let (latch, counted) = mpsc::channel();
  let (start, started) = mpsc::channel::<()>();

  let working = Arc::clone(&works);
  let fast_one = anonymous(&mut system, THROUGHPUT_DISPATCHER, move |_, text| {
    if text == "sabotage" {
      working.store(false, Ordering::SeqCst);
    }
  });
  let slow_one = anonymous(&mut system, THROUGHPUT_DISPATCHER, move |context, text| match text {
    | "hogexecutor" => {
      context.sender().tell("OK", context.self_ref());
      started.recv().expect("the test releases the thread");
    },
    | "ping" if works.load(Ordering::SeqCst) => latch.send(()).expect("the test counts"),
    | _ => {},
  });

  let slow_result = slow_one.ask("hogexecutor").await_result(dilated(TIMEOUT));
  assert_eq!(slow_result.downcast_ref::<&str>(), Some(&"OK"));
  for _ in 0..100 {
    slow_one.tell("ping", slow_one.no_sender());
  }
  fast_one.tell("sabotage", fast_one.no_sender());
  start.send(()).expect("the slow actor waits");
  let pings = (0..100).take_while(|_| counted.recv_timeout(dilated(Duration::from_secs(10))).is_ok()).count();
  system.stop(&fast_one);
  system.stop(&slow_one);
  assert_eq!(pings, 100, "the slow actor handles its whole batch before the fast one gets the thread");
}

#[test]
fn respect_throughput_deadline() {
  let mut system = spec_system();
  let works = Arc::new(AtomicBool::new(true));
  let (latch, counted) = mpsc::channel();
  let (start, started) = mpsc::channel::<()>();
  let (ready, is_ready) = mpsc::channel();

  let working = Arc::clone(&works);
  let fast_one = anonymous(&mut system, THROUGHPUT_DEADLINE_DISPATCHER, move |context, text| {
    if text == "ping" {
      if working.load(Ordering::SeqCst) {
        latch.send(()).expect("the test waits for the fast actor");
      }
      let this = context.self_ref();
      context.stop(&this);
    }
  });
  let slow_one = anonymous(&mut system, THROUGHPUT_DEADLINE_DISPATCHER, move |context, text| match text {
    | "hogexecutor" => {
      ready.send(()).expect("the test waits for the slow actor");
      started.recv().expect("the test releases the thread");
    },
    | "ping" => {
      works.store(false, Ordering::SeqCst);
      let this = context.self_ref();
      context.stop(&this);
    },
    | _ => {},
  });

  slow_one.tell("hogexecutor", slow_one.no_sender());
  let two_seconds = dilated(Duration::from_secs(2));
  assert!(is_ready.recv_timeout(two_seconds).is_ok(), "the slow actor did not get the thread");
  // The original sends both before it waits. The fast actor can then handle its message before the slow
  // one has started, and the case passes without a deadline too.
  slow_one.tell("ping", slow_one.no_sender());
  fast_one.tell("ping", fast_one.no_sender());
  // Just a bit more than the deadline.
  thread::sleep(dilated(DEADLINE + Duration::from_millis(10)));
  start.send(()).expect("the slow actor waits");
  assert!(
    counted.recv_timeout(two_seconds).is_ok(),
    "the slow actor kept the thread for its second message after the deadline had passed"
  );
}
