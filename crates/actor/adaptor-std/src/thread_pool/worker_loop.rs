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

use std::any::Any;
use std::panic::{self, AssertUnwindSafe};

use fraktor_actor_port::Runnable;

/// A task a dispatcher hands an executor.
pub(super) type Task = Runnable;

/// Runs `first` and then the tasks `take` returns until there is none, or until
/// a task panics and `replace`, which leaves this thread's place to a new one,
/// returns `true`.
///
/// When `replace` returns `false`, this thread goes on, so that the tasks the
/// pool took still run. The panic hook has already reported each panic. A
/// payload's drop may wait for a task still queued, so this thread keeps the
/// payloads until it has handed over or no task is left.
pub(super) fn run_tasks(first: Option<Task>, take: impl Fn() -> Option<Task>, replace: impl Fn() -> bool) {
  let mut payloads = Vec::new();
  let mut next = first;
  while let Some(task) = next {
    if let Err(payload) = panic::catch_unwind(AssertUnwindSafe(|| task.run())) {
      payloads.push(payload);
      if replace() {
        break;
      }
    }
    next = take();
  }
  payloads.into_iter().for_each(discard);
}

/// Drops a panic's payload. A panic in its drop stops here, so that the
/// payloads after it are still dropped.
fn discard(payload: Box<dyn Any + Send>) {
  drop(panic::catch_unwind(AssertUnwindSafe(|| drop(payload))));
}
