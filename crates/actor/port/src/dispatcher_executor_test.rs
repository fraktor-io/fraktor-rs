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

//! Tests for the `offer` of an executor that does not override it.

extern crate std;

use alloc::string::ToString;
use alloc::sync::Arc;
use alloc::vec::Vec;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;

use super::DispatcherExecutor;
use crate::execution_failure::ExecutionFailure;
use crate::rejected_execution::RejectedExecution;
use crate::runnable::Runnable;

/// Keeps the tasks it takes. It holds no list once it was shut down.
struct Keeping(Mutex<Option<Vec<Runnable>>>);

impl Keeping {
  fn new() -> Self {
    Self(Mutex::new(Some(Vec::new())))
  }

  fn take(&self) -> Vec<Runnable> {
    self.0.lock().expect("no task panics here").take().unwrap_or_default()
  }
}

impl DispatcherExecutor for Keeping {
  fn execute(&self, task: Runnable) -> Result<(), ExecutionFailure> {
    match self.0.lock().expect("no task panics here").as_mut() {
      | Some(tasks) => {
        tasks.push(task);
        Ok(())
      },
      | None => Err(RejectedExecution::new(task).with_cause("shut down".into()).into()),
    }
  }

  fn shutdown(&self) {
    drop(self.take());
  }
}

fn counted() -> (Arc<AtomicUsize>, Runnable) {
  let runs = Arc::new(AtomicUsize::new(0));
  let count = Arc::clone(&runs);
  let task = Runnable::new(move || {
    count.fetch_add(1, Ordering::Relaxed);
  });
  (runs, task)
}

#[test]
fn an_offered_task_goes_to_execute() {
  let (runs, task) = counted();
  let executor = Keeping::new();

  assert!(executor.offer(task).expect("an open executor takes the task").is_none());

  assert_eq!(runs.load(Ordering::Relaxed), 0, "the executor decides when the task runs");
  executor.take().into_iter().for_each(Runnable::run);
  assert_eq!(runs.load(Ordering::Relaxed), 1);
}

#[test]
fn a_refused_offer_is_the_refusal_of_execute() {
  let (runs, task) = counted();
  let executor = Keeping::new();
  executor.shutdown();

  let refused = executor.offer(task).expect_err("a closed executor refuses");

  let ExecutionFailure::Rejected(refused) = refused else { panic!("the task comes back") };
  assert_eq!(refused.cause().map(ToString::to_string).as_deref(), Some("shut down"));
  refused.into_task().run();
  assert_eq!(runs.load(Ordering::Relaxed), 1, "the task that came back is the one that was offered");
}
