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

//! Unit tests for the thread factory of the standard library.

use crate::tests::dilated;
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

use fraktor_actor_port::ThreadFactory;

use super::StdThreadFactory;

fn started_thread_name(factory: &StdThreadFactory) -> String {
  let (sender, receiver) = mpsc::channel();
  factory.spawn(Box::new(move || {
    let name = thread::current().name().map(String::from).unwrap_or_default();
    sender.send(name).expect("the test waits for the name");
  }));
  receiver.recv_timeout(dilated(Duration::from_secs(3))).expect("the thread runs the task")
}

#[test]
fn names_its_threads_after_the_system_counting_from_one() {
  let factory = StdThreadFactory::new("factory-system");
  assert_eq!(started_thread_name(&factory), "factory-system-1");
  assert_eq!(started_thread_name(&factory), "factory-system-2");
}

#[test]
fn runs_the_task_on_another_thread() {
  let factory = StdThreadFactory::new("factory-system");
  let caller = thread::current().id();
  let (sender, receiver) = mpsc::channel();
  factory.spawn(Box::new(move || {
    sender.send(thread::current().id()).expect("the test waits for the id");
  }));
  let runner = receiver.recv_timeout(dilated(Duration::from_secs(3))).expect("the thread runs the task");
  assert_ne!(runner, caller);
}
