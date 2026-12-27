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

//! Port of Pekko's `DispatcherActorsSpec`
//! (`actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/DispatcherActorsSpec.scala`).
//!
//! The original runs both actors on the default dispatcher, a fork-join
//! pool with throughput 5, and so does the port. The throughput alone would
//! hand the fast actor its turn between the slow actor's runs, so
//! `fast_actor_finishes_inside_one_run_of_the_slow_actor` proves that the runs
//! overlap on distinct worker threads.

use fraktor_testkit::test_kit_extension::TestTimeFactor;
use std::num::NonZeroUsize;
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::{
  condvar::CondvarSignalFactory,
  thread_pool::{scaled_pool_size, ForkJoinExecutorFactory},
};
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::dispatch::{DispatcherPrerequisites, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID};
use fraktor_actor_kernel::kernel::message::Message;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use std::thread::{self, ThreadId};
const AWAIT_LIMIT: Duration = Duration::from_secs(30);

/// Mirrors `java.util.concurrent.CountDownLatch`.
#[derive(Clone)]
struct CountDownLatch(Arc<(Mutex<u64>, Condvar)>);

impl CountDownLatch {
  fn new(count: u64) -> Self {
    Self(Arc::new((Mutex::new(count), Condvar::new())))
  }

  fn count_down(&self) {
    let (count, zero) = &*self.0;
    let mut count = count.lock().unwrap();
    *count = count.saturating_sub(1);
    if *count == 0 {
      zero.notify_all();
    }
  }

  fn count(&self) -> u64 {
    *self.0 .0.lock().unwrap()
  }

  fn await_zero(&self) {
    let (count, zero) = &*self.0;
    let (count, timeout) = zero
      .wait_timeout_while(count.lock().unwrap(), TestTimeFactor::from_env().dilated(AWAIT_LIMIT), |count| *count > 0)
      .unwrap();
    assert!(!timeout.timed_out(), "the latch stayed at {}", *count);
  }
}

struct SlowActor(CountDownLatch);

impl Actor for SlowActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<i32>().is_some() {
      thread::sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(50)));
      self.0.count_down();
    };
    Ok(())
  }
}

struct FastActor(CountDownLatch);

impl Actor for FastActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<i32>().is_some() {
      self.0.count_down();
    };
    Ok(())
  }
}

fn spec_system() -> ActorSystem {
  let threads = scaled_pool_size(8, 1.0, 64);
  let pool = ForkJoinExecutorFactory::new(NonZeroUsize::new(threads).expect("at least one thread"));
  let dispatchers =
    Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, Arc::new(pool), Throughput::new(5));
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(dispatchers);
  ActorSystem::with_setup("DispatcherActorsSpec", Arc::new(ChannelBoundary::new()), setup)
}

#[test]
fn not_block_fast_actors_by_slow_actors() {
  let mut system = spec_system();
  let s_finished = CountDownLatch::new(50);
  let f_finished = CountDownLatch::new(10);
  let slow_latch = s_finished.clone();
  let fast_latch = f_finished.clone();
  let s = system.actor_of(Props::new(move || SlowActor(slow_latch.clone())));
  let f = system.actor_of(Props::new(move || FastActor(fast_latch.clone())));
  for i in 1..=50_i32 {
    s.tell(i, system.dead_letters());
  }
  for i in 1..=10_i32 {
    f.tell(i, system.dead_letters());
  }
  f_finished.await_zero();
  assert!(s_finished.count() > 0, "the slow actor was still busy when the fast one finished");
  s_finished.await_zero();
  assert_eq!(s_finished.count(), 0);
  system.stop(&f);
  system.stop(&s);
}

/// Holds its mailbox run until `release` opens.
struct HeldActor {
  started: CountDownLatch,
  release: CountDownLatch,
  finished: CountDownLatch,
  thread: Arc<Mutex<Option<ThreadId>>>,
}

impl Actor for HeldActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<i32>().is_some() {
      *self.thread.lock().unwrap() = Some(thread::current().id());
      self.started.count_down();
      self.release.await_zero();
      self.finished.count_down();
    };
    Ok(())
  }
}

/// A `FastActor` that records the thread it runs on.
struct RecordingFastActor {
  fast: FastActor,
  thread: Arc<Mutex<Option<ThreadId>>>,
}

impl Actor for RecordingFastActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    *self.thread.lock().unwrap() = Some(thread::current().id());
    self.fast.receive(context, message)
  }
}

/// Not an upstream case. The slow actor stays inside one `receive` until the
/// fast one has finished, which a dispatcher that runs one mailbox at a time
/// cannot reach.
#[test]
fn fast_actor_finishes_inside_one_run_of_the_slow_actor() {
  let mut system = spec_system();
  let started = CountDownLatch::new(1);
  let release = CountDownLatch::new(1);
  let s_finished = CountDownLatch::new(1);
  let f_finished = CountDownLatch::new(10);
  let slow_thread = Arc::new(Mutex::new(None));
  let fast_thread = Arc::new(Mutex::new(None));
  let s = system.actor_of(Props::new({
    let (started, release, finished) = (started.clone(), release.clone(), s_finished.clone());
    let thread = Arc::clone(&slow_thread);
    move || HeldActor {
      started: started.clone(),
      release: release.clone(),
      finished: finished.clone(),
      thread: Arc::clone(&thread),
    }
  }));
  let f = system.actor_of(Props::new({
    let (finished, thread) = (f_finished.clone(), Arc::clone(&fast_thread));
    move || RecordingFastActor { fast: FastActor(finished.clone()), thread: Arc::clone(&thread) }
  }));
  s.tell(1_i32, system.dead_letters());
  started.await_zero();
  for i in 1..=10_i32 {
    f.tell(i, system.dead_letters());
  }
  f_finished.await_zero();
  assert_eq!(s_finished.count(), 1, "the slow actor is still inside its run");
  release.count_down();
  s_finished.await_zero();
  let slow_thread = slow_thread.lock().unwrap().expect("the slow actor ran");
  let fast_thread = fast_thread.lock().unwrap().expect("the fast actor ran");
  assert_ne!(slow_thread, fast_thread, "the overlapping runs are on two worker threads");
  assert!(![slow_thread, fast_thread].contains(&thread::current().id()), "the sender ran no mailbox");
  system.stop(&f);
  system.stop(&s);
}
