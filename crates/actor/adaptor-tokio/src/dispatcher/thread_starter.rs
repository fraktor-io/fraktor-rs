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
use std::{
  io,
  sync::{Arc, Mutex},
  thread::Builder,
};

use fraktor_actor_port::thread::ThreadNumbers;
use tokio::runtime::Handle;

use super::{
  run_queue::RunQueue,
  worker::{report, Worker},
};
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
    self.spawn(move || {
      block_until(worker.work(), None);
    })
  }

  /// Starts the only thread of a pinned executor for the worker that `queue` counts, as
  /// [`start`](Self::start) does.
  ///
  /// Such an executor is a pool of one thread in Pekko (`PinnedDispatcher.scala:39-41`). A panic
  /// ends its thread, and the next one runs before the handler of the system hears of that. So a
  /// log that waits for a task of the executor does not wait for itself.
  pub(super) fn start_pinned(&self, queue: &Arc<RunQueue>) -> io::Result<()> {
    self.hand_over(self.worker(queue)).map_err(|(error, _unstarted)| error)
  }

  /// Runs the tasks of `worker` on the current thread until one panics, and then leaves the
  /// worker to a new thread. Without a thread for it, this one goes on.
  pub(super) fn run_pinned(&self, mut worker: Worker) {
    while let Some((next, payload)) = block_until(worker.work_until_panic(), None).flatten() {
      let kept = self.hand_over(next).err().and_then(|(_, kept)| kept);
      report(&*self.numbers, payload);
      let Some(kept) = kept else {
        return;
      };
      worker = kept;
    }
  }

  /// Gives `worker` a new thread, or back when there is none for it.
  fn hand_over(&self, worker: Worker) -> Result<(), (io::Error, Option<Worker>)> {
    let place = Arc::new(Mutex::new(Some(worker)));
    let (starter, taken) = (self.clone(), Arc::clone(&place));
    let started = self.spawn(move || {
      if let Some(worker) = take(&taken) {
        starter.run_pinned(worker);
      }
    });
    started.map_err(|error| (error, take(&place)))
  }

  /// Starts a thread with the next number that has entered the runtime.
  fn spawn(&self, work: impl FnOnce() + Send + 'static) -> io::Result<()> {
    let handle = self.handle.clone();
    let name = format!("{}-{}", self.name, self.numbers.next_number());
    let started = Builder::new().name(name).spawn(move || {
      let _context = handle.enter();
      work();
    });
    started.map(drop)
  }
}

/// Takes the worker out of its place. Nothing foreign runs inside the lock.
fn take(place: &Mutex<Option<Worker>>) -> Option<Worker> {
  place.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).take()
}

/// The counter of an executor that no system numbers.
struct OwnNumbers(AtomicUsize);

impl ThreadNumbers for OwnNumbers {
  fn next_number(&self) -> usize {
    self.0.fetch_add(1, Ordering::Relaxed)
  }
}
