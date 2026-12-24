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

//! Unit tests for the threads of the standard library.

use crate::tests::{dilated, in_a_process_without_threads};
use std::error::Error;
use std::io;
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use fraktor_actor_port::thread::ThreadSpawner;

use super::StdThreadSpawner;

/// Starts a thread called `name` and returns the name and the id that it has.
fn started_as(name: &str) -> (Option<String>, thread::ThreadId) {
  let (sender, receiver) = mpsc::channel();
  let task = move || {
    let current = thread::current();
    sender.send((current.name().map(String::from), current.id())).expect("the test waits for the thread");
  };
  StdThreadSpawner.spawn(name, Box::new(task)).expect("the system starts a thread");
  receiver.recv_timeout(dilated(Duration::from_secs(3))).expect("the thread runs the task")
}

#[test]
fn the_task_runs_on_a_new_thread_with_the_given_name() {
  let (name, id) = started_as("sys-scheduler-1");

  assert_eq!(name.as_deref(), Some("sys-scheduler-1"));
  assert_ne!(id, thread::current().id());
}

#[test]
fn a_nul_byte_is_left_out_of_the_name() {
  assert_eq!(started_as("sys\0-1").0.as_deref(), Some("sys-1"));
}

#[test]
#[cfg_attr(not(unix), ignore = "the test harness has no thread for the test in the second process")]
fn a_refused_thread_is_reported_and_its_task_does_not_run() {
  if !in_a_process_without_threads("std_thread_spawner::tests::a_refused_thread_is_reported_and_its_task_does_not_run")
  {
    return;
  }
  let (sender, receiver) = mpsc::channel();

  let refused = StdThreadSpawner.spawn("sys-1", Box::new(move || sender.send(()).unwrap())).unwrap_err();

  assert!(refused.source().is_some_and(|cause| cause.is::<io::Error>()), "{refused:?}");
  assert!(receiver.recv_timeout(dilated(Duration::from_millis(50))).is_err(), "the refused task ran");
}
