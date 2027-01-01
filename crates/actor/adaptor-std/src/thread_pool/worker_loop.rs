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

//! What every worker thread of a pool does with the tasks it is handed.

use std::panic::{self, AssertUnwindSafe};
use std::thread;

use fraktor_actor_port::{thread::ThreadNumbers, PanicPayload, Runnable};

/// A task a dispatcher hands an executor.
pub(super) type Task = Runnable;

/// What a worker does after a task that panicked.
pub(super) struct Failed {
  /// Whether the worker ends, because another thread has its place.
  pub(super) ends: bool,
  /// What is left of the panic.
  pub(super) left: Option<PanicPayload>,
}

/// Runs `first` and then the tasks `take` returns until there is none, or until
/// a task panics and `fail`, which logs the panic and leaves this thread's place
/// to a new one, says that this thread ends.
///
/// When it does not end, it goes on, so that the tasks the pool took still run.
/// The drop of what is left of a panic may wait for a task still queued, so this
/// thread keeps it until it has handed over or no task is left.
pub(super) fn run_tasks(first: Option<Task>, take: impl Fn() -> Option<Task>, fail: impl Fn(PanicPayload) -> Failed) {
  let mut payloads = Vec::new();
  let mut next = first;
  while let Some(task) = next {
    if let Err(payload) = panic::catch_unwind(AssertUnwindSafe(|| task.run())) {
      let Failed { ends, left } = fail(payload);
      payloads.extend(left);
      if ends {
        break;
      }
    }
    next = take();
  }
  payloads.into_iter().for_each(discard);
}

/// Has the system of `numbers` log a panic that has left a task of the current
/// thread, as the uncaught exception handler of a `MonitorableThread` does
/// (`ThreadPoolBuilder.scala:255-261`). Returns what is left of the panic.
pub(crate) fn report_uncaught(numbers: &dyn ThreadNumbers, payload: PanicPayload) -> Option<PanicPayload> {
  numbers.uncaught(thread::current().name().unwrap_or_default(), payload)
}

/// Drops what is left of a panic. A panic in its drop stops here, so that what
/// comes after it is still dropped.
pub(crate) fn discard(payload: PanicPayload) {
  drop(panic::catch_unwind(AssertUnwindSafe(|| drop(payload))));
}
