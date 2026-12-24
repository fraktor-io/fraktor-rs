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

//! Unit tests for the factory of the threads of a system.

use alloc::boxed::Box;
use alloc::string::{String, ToString};
use alloc::vec;
use alloc::vec::Vec;
use core::any::Any;
use core::error::Error;

use fraktor_actor_port::thread::{NoThread, ThreadFactory, ThreadSpawner};

use super::MonitorableThreadFactory;
use crate::kernel::actor::error::{IllegalStateException, UnsupportedOperationException};
use crate::kernel::sync::Arc;

/// Records the name of each thread that it is asked for, refuses the names in
/// `refused`, and runs the tasks of the others on the caller.
#[derive(Default)]
struct Threads {
  asked: spin::Mutex<Vec<String>>,
  refused: Vec<&'static str>,
}

impl ThreadSpawner for Threads {
  fn spawn(&self, name: &str, task: Box<dyn FnOnce() + Send>) -> Result<(), NoThread> {
    self.asked.lock().push(String::from(name));
    if self.refused.contains(&name) {
      return Err(NoThread::new(Box::new(IllegalStateException::new(String::from("too many threads")))));
    }
    task();
    Ok(())
  }
}

fn factory_on(threads: &Arc<Threads>) -> MonitorableThreadFactory {
  MonitorableThreadFactory::new("sys", Some(threads.clone()))
}

fn nothing() -> Box<dyn FnOnce() + Send> {
  Box::new(|| {})
}

#[test]
fn copies_with_other_names_share_the_counter() {
  let threads = Arc::new(Threads::default());
  let factory = factory_on(&threads);
  let pool = factory.with_name("sys-pool");

  for factory in [&factory, &pool, &factory, &pool.with_name("other"), &pool.clone()] {
    factory.new_thread(nothing()).start().expect("a thread starts");
  }

  assert_eq!(*threads.asked.lock(), ["sys-1", "sys-pool-2", "sys-3", "other-4", "sys-pool-5"]);
  assert_eq!((factory.name(), pool.name()), ("sys", "sys-pool"));
}

#[test]
fn a_refused_thread_keeps_its_number_and_its_task_does_not_run() {
  let threads = Arc::new(Threads { refused: vec!["sys-1"], ..Threads::default() });
  let factory = factory_on(&threads);

  let refused = factory.new_thread(Box::new(|| panic!("the refused task runs"))).start().unwrap_err();
  factory.new_thread(nothing()).start().expect("a thread starts");

  assert_eq!(refused.source().map(ToString::to_string).as_deref(), Some("too many threads"));
  assert_eq!(*threads.asked.lock(), ["sys-1", "sys-2"]);
}

/// `ThreadPoolBuilder.scala:251`: a thread takes its number when it is made.
#[test]
fn threads_are_numbered_as_they_are_made_whether_or_not_they_start() {
  let threads = Arc::new(Threads::default());
  let factory = factory_on(&threads);

  let first = factory.new_thread(nothing());
  drop(factory.new_thread(Box::new(|| panic!("the task of a dropped thread runs"))));
  let third = factory.new_thread(nothing());
  assert_eq!((first.name(), third.name()), ("sys-1", "sys-3"));
  assert!(threads.asked.lock().is_empty(), "a thread has started by itself");

  third.start().expect("a thread starts");
  first.start().expect("a thread starts");

  assert_eq!(*threads.asked.lock(), ["sys-3", "sys-1"]);
}

#[test]
fn without_threads_every_start_is_refused() {
  let factory = MonitorableThreadFactory::new("sys", None);

  let refused = factory.new_thread(nothing()).start().unwrap_err();

  assert!(refused.source().is_some_and(|cause| cause.is::<UnsupportedOperationException>()), "{refused:?}");
}

/// `AbstractDispatcher.scala:517-520`: a receiver that knows the type gives its
/// threads a name of their own.
#[test]
fn a_receiver_can_rename_the_factory_that_it_got() {
  let threads = Arc::new(Threads::default());
  let received: Arc<dyn ThreadFactory> = Arc::from(Box::new(factory_on(&threads)) as Box<dyn ThreadFactory>);

  let known: &dyn Any = &*received;
  let monitorable = known.downcast_ref::<MonitorableThreadFactory>().expect("the factory of a system");
  monitorable.with_name("sys-mine").new_thread(nothing()).start().expect("a thread starts");
  received.new_thread(nothing()).start().expect("a thread starts");

  assert_eq!(*threads.asked.lock(), ["sys-mine-1", "sys-2"]);
}
