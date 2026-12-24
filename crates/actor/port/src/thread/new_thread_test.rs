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

//! Unit tests for a thread that has not started.

extern crate std;

use alloc::string::{String, ToString};
use alloc::sync::Arc;
use alloc::vec::Vec;
use std::sync::Mutex;

use super::NewThread;
use crate::thread::NoThread;

type Started = Arc<Mutex<Vec<String>>>;

fn thread_that_notes_its_start(started: &Started) -> NewThread {
  let started = Arc::clone(started);
  NewThread::new(String::from("sys-1"), move |name| {
    started.lock().unwrap().push(String::from(name));
    Ok(())
  })
}

#[test]
fn a_thread_starts_under_its_name_and_not_before() {
  let started = Started::default();
  let thread = thread_that_notes_its_start(&started);
  assert_eq!(thread.name(), "sys-1");
  assert!(started.lock().unwrap().is_empty());

  thread.start().expect("the thread starts");

  assert_eq!(*started.lock().unwrap(), ["sys-1"]);
}

#[test]
fn a_thread_that_is_dropped_never_starts() {
  let started = Started::default();

  drop(thread_that_notes_its_start(&started));

  assert!(started.lock().unwrap().is_empty());
}

#[test]
fn the_one_who_starts_a_thread_hears_that_it_is_refused() {
  let thread = NewThread::new(String::from("sys-1"), |_| Err(NoThread::new("too many threads".into())));

  let refused = thread.start().unwrap_err();

  assert_eq!(refused.cause().to_string(), "too many threads");
}
