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

//! Threads outside the runtime that work on the queue of an executor.

use core::{
  num::NonZeroU32,
  sync::atomic::{AtomicUsize, Ordering},
};
use std::{io, sync::Arc, thread::Builder};

use fraktor_actor_port::thread::ThreadNumbers;
use tokio::runtime::Handle;

use super::{run_queue::RunQueue, worker::Worker};
use crate::wait::block_until;

/// Starts the threads of one executor.
///
/// Each thread enters the runtime, so its tasks can spawn Tokio tasks, but it does
/// not depend on the runtime: it goes on when that ends. Its name has a number, as
/// Pekko's `MonitorableThreadFactory` gives it (`ThreadPoolBuilder.scala:244-250`).
/// Clones share the numbers.
#[derive(Clone)]
pub(super) struct ThreadStarter {
  pub(super) handle: Handle,
  name: String,
  numbers: Arc<dyn ThreadNumbers>,
  runs_per_yield: NonZeroU32,
}

impl ThreadStarter {
  /// Threads named after `name`, which take their numbers from `numbers`, or from
  /// 1 on without them.
  pub(super) fn new(
    handle: &Handle,
    name: &str,
    numbers: Option<&Arc<dyn ThreadNumbers>>,
    runs_per_yield: NonZeroU32,
  ) -> Self {
    let numbers =
      numbers.map_or_else(|| Arc::new(OwnNumbers(AtomicUsize::new(1))) as Arc<dyn ThreadNumbers>, Arc::clone);
    // Rust has no name with a NUL byte for a thread.
    Self { handle: handle.clone(), name: name.replace('\0', ""), numbers, runs_per_yield }
  }

  /// One of the workers that `queue` counts, whose panics the system of this starter logs.
  pub(super) fn worker(&self, queue: &Arc<RunQueue>) -> Worker {
    Worker::new(Arc::clone(queue), self.runs_per_yield).reporting_to(Arc::clone(&self.numbers))
  }

  /// Starts a thread for one of the workers that `queue` counts. When there is no
  /// thread for it, that worker [leaves](RunQueue::leave) right here.
  pub(super) fn start(&self, queue: &Arc<RunQueue>) -> io::Result<()> {
    let worker = self.worker(queue);
    let handle = self.handle.clone();
    let name = format!("{}-{}", self.name, self.numbers.next_number());
    let started = Builder::new().name(name).spawn(move || {
      let _context = handle.enter();
      block_until(worker.work(), None);
    });
    started.map(drop)
  }
}

/// The counter of an executor that no system numbers.
struct OwnNumbers(AtomicUsize);

impl ThreadNumbers for OwnNumbers {
  fn next_number(&self) -> usize {
    self.0.fetch_add(1, Ordering::Relaxed)
  }
}
