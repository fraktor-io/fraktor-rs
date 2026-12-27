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

//! Unit tests for a refused task.

use alloc::boxed::Box;
use alloc::string::ToString;
use alloc::sync::Arc;
use core::error::Error;
use core::fmt;
use core::sync::atomic::{AtomicUsize, Ordering};

use super::RejectedExecution;
use crate::runnable::Runnable;

#[derive(Debug)]
struct NoThread;

impl fmt::Display for NoThread {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("no thread starts")
  }
}

impl Error for NoThread {}

#[test]
fn the_refused_task_comes_back_with_or_without_a_cause() {
  for named in [false, true] {
    let runs = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&runs);
    let mut refused = RejectedExecution::new(Runnable::new(move || {
      count.fetch_add(1, Ordering::Relaxed);
    }));
    if named {
      refused = refused.with_cause(Box::new(NoThread));
    }

    refused.into_task().run();

    assert_eq!(runs.load(Ordering::Relaxed), 1, "with a cause: {named}");
  }
}

#[test]
fn a_refusal_without_a_cause_names_none() {
  let refused = RejectedExecution::new(Runnable::new(|| {}));

  assert!(refused.cause().is_none());
  assert!(refused.source().is_none());
  assert_eq!(refused.to_string(), "the executor refused the task");
}

#[test]
fn a_refusal_keeps_its_cause() {
  let refused = RejectedExecution::new(Runnable::new(|| {})).with_cause(Box::new(NoThread));

  assert!(refused.cause().is_some_and(|cause| cause.is::<NoThread>()));
  assert!(refused.source().is_some_and(|cause| cause.is::<NoThread>()));
  assert_eq!(refused.to_string(), "the executor refused the task", "a report prints the source by itself");
}

/// The kernel tries the task again and reports the first refusal
/// (`Dispatcher.scala:103-118`).
#[test]
fn a_refusal_splits_from_its_task_and_takes_another_one() {
  let runs = Arc::new(AtomicUsize::new(0));
  let counted = || {
    let count = Arc::clone(&runs);
    Runnable::new(move || {
      count.fetch_add(1, Ordering::Relaxed);
    })
  };
  let refused = RejectedExecution::new(counted()).with_cause(Box::new(NoThread));

  let (task, refusal) = refused.split_task();

  assert!(refusal.cause().is_some_and(|cause| cause.is::<NoThread>()));
  refusal.into_task().run();
  assert_eq!(runs.load(Ordering::Relaxed), 0, "the refusal has no task left");
  task.run();
  let again = RejectedExecution::new(Runnable::new(|| {})).with_cause(Box::new(NoThread)).with_task(counted());
  assert!(again.cause().is_some());
  again.into_task().run();
  assert_eq!(runs.load(Ordering::Relaxed), 2);
}
