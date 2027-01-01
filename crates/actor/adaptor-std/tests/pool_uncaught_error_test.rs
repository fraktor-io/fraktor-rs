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

//! #4056: what ends a thread of a pool goes to the handler of uncaught failures of the system,
//! once, and another thread has its place (`ThreadPoolBuilder.scala:235-261`).

use std::num::NonZeroUsize;
use std::panic::panic_any;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::Mutex;
use std::thread;
use std::time::Duration;

use fraktor_actor_adaptor_std::affinity_pool::{AffinityPoolConfig, AffinityPoolExecutorFactory};
use fraktor_actor_adaptor_std::thread_pool::{ForkJoinExecutorFactory, ThreadPoolExecutorFactory};
use fraktor_actor_port::{
  thread::ThreadNumbers, DispatcherExecutor, DispatcherExecutorFactory, PanicPayload, Runnable,
};

mod test_support;

use test_support::dilated;

const WAIT: Duration = Duration::from_secs(10);

/// The name of the thread that ended, how many threads the pool had made by then, and the text
/// of the panic.
type Uncaught = (String, usize, Option<&'static str>);

/// Counts the threads of a system, and notes what ends them. It leaves the panic to the thread.
struct Handler {
  made: AtomicUsize,
  uncaught: Mutex<Sender<Uncaught>>,
}

impl ThreadNumbers for Handler {
  fn next_number(&self) -> usize {
    self.made.fetch_add(1, Ordering::SeqCst) + 1
  }

  fn uncaught(&self, thread_name: &str, payload: PanicPayload) -> Option<PanicPayload> {
    let seen = (thread_name.to_owned(), self.made.load(Ordering::SeqCst), payload.downcast_ref().copied());
    self.uncaught.lock().unwrap().send(seen).unwrap();
    Some(payload)
  }
}

fn numbered(factory: &dyn DispatcherExecutorFactory) -> (Box<dyn DispatcherExecutorFactory>, Receiver<Uncaught>) {
  let (uncaught, seen) = mpsc::channel();
  let handler = Handler { made: AtomicUsize::new(0), uncaught: Mutex::new(uncaught) };
  (factory.numbered_by(Box::new(handler)).expect("the threads have numbers"), seen)
}

/// Panics again as it is dropped.
struct Loud;

impl Drop for Loud {
  fn drop(&mut self) {
    panic!("expected panic of the drop of a payload");
  }
}

/// A task that waits for the gate, and the sender that opens it.
fn gated(task: impl FnOnce() + Send + 'static) -> (Box<dyn FnOnce() + Send>, Sender<()>) {
  let (open, gate) = mpsc::channel::<()>();
  let waits = Box::new(move || {
    gate.recv_timeout(dilated(WAIT)).expect("the test opens the gate");
    task();
  });
  (waits, open)
}

/// Hands over two tasks that fail and one that says the name of its thread, all at once.
///
/// A thread that has its successor may come late to the handler. So the second task fails only after the
/// handler has heard of the first failure.
fn assert_is_told_once_for_each_thread(pool: &dyn DispatcherExecutor, seen: &Receiver<Uncaught>, made: [usize; 2]) {
  let (says, name) = mpsc::channel();
  let (fails, first) = gated(|| panic_any("the task failed"));
  let (fails_loudly, second) = gated(|| panic_any(Loud));
  let says_its_name = Box::new(move || says.send(thread::current().name().unwrap_or_default().to_owned()).unwrap());
  for task in [fails, fails_loudly, says_its_name] {
    pool.execute(Runnable::from_boxed(task)).unwrap_or_else(|_| panic!("the pool takes the task"));
  }

  let told = [first, second].map(|gate| {
    gate.send(()).unwrap();
    seen.recv_timeout(dilated(WAIT)).expect("the handler hears of the failure")
  });

  let expected = [("pool-1".to_owned(), made[0], Some("the task failed")), ("pool-2".to_owned(), made[1], None)];
  assert_eq!(told, expected);
  let after = name.recv_timeout(dilated(WAIT)).expect("the pool goes on");
  assert_eq!(after, "pool-3", "each failure ends its thread");
  pool.shutdown();
  assert!(seen.recv_timeout(dilated(Duration::from_millis(50))).is_err(), "the handler hears of each failure once");
}

/// The worker of a `java.util.concurrent` pool starts its successor before it dies.
#[test]
fn a_thread_pool_replaces_the_thread_and_then_tells_the_handler() {
  let (factory, seen) = numbered(&ThreadPoolExecutorFactory::new(NonZeroUsize::MIN));
  assert_is_told_once_for_each_thread(&*factory.create("pool"), &seen, [2, 3]);
}

#[test]
fn a_pinned_thread_is_replaced_and_then_the_handler_is_told() {
  let (factory, seen) = numbered(&ThreadPoolExecutorFactory::new(NonZeroUsize::MIN));
  assert_is_told_once_for_each_thread(&*factory.create_pinned("pool"), &seen, [2, 3]);
}

/// `ForkJoinExecutorConfigurator.scala:82-96`: the task itself calls the handler.
#[test]
fn a_fork_join_pool_tells_the_handler_and_then_replaces_the_thread() {
  let (factory, seen) = numbered(&ForkJoinExecutorFactory::new(NonZeroUsize::MIN));
  assert_is_told_once_for_each_thread(&*factory.create("pool"), &seen, [1, 2]);
}

/// `AffinityPool.scala:266-308`: the `finally` of the worker starts its successor.
#[test]
fn an_affinity_pool_replaces_the_thread_and_then_tells_the_handler() {
  let (factory, seen) = numbered(&AffinityPoolExecutorFactory::new(AffinityPoolConfig::new(NonZeroUsize::MIN)));
  assert_is_told_once_for_each_thread(&*factory.create("pool"), &seen, [2, 3]);
}
