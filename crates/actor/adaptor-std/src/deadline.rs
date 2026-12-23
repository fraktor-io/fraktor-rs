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

//! The standard library's deadline timer: the real-time timer every `ask`
//! with a timeout reserves its deadline with, and the threads that deliver
//! what a deadline ends (#948 plan C', moved here for #931 S10, A2, #2408).
//!
//! Pekko keeps an ask's deadline on a scheduler that runs on its own thread in
//! real time (`AskSupport.scala:725-742`), so an ask ends at its deadline
//! whether or not anyone looks at it or drives the system. This timer does the
//! same without the kernel's scheduler: it reads `Instant`, never a boundary's
//! clock, and runs each decision on its own thread; the deliveries a decision
//! hands back, which may call user code, go to the delivery threads, so a
//! watcher that blocks does not delay another ask's deadline.
//!
//! Most asks get their reply, so most reservations are cancelled long before
//! their time. A cancel removes the reservation at once, and a reservation
//! wakes the timer thread only when it comes before what the thread sleeps
//! for ([`DeadlineQueue`]), so a replied ask costs no switch of threads.

use alloc::{boxed::Box, collections::VecDeque, string::String, sync::Arc};
use core::{mem::ManuallyDrop, time::Duration};
use std::{
  sync::{Condvar, Mutex, MutexGuard, OnceLock},
  time::Instant,
};

use fraktor_actor_port::{DeadlineDecision, DeadlineJob, DeadlineTimer};

use crate::deadline_queue::{DeadlineKey, DeadlineQueue, Turn};
use crate::delivery_pool_decision::DeliveryPoolDecision;
use crate::StdExecutionHost;

#[cfg(test)]
#[path = "deadline_test.rs"]
mod tests;

use std::io;
use std::panic;
use std::thread;

/// How many warm delivery threads the pool keeps alive once spawned.
const MIN_DELIVERY_THREADS: usize = 2;
/// How long an excess delivery thread waits for another job before exiting.
const DELIVERY_IDLE_KEEP_ALIVE: Duration = Duration::from_secs(30);

impl DeadlineTimer for StdExecutionHost {
  fn schedule_after(&self, delay: Duration, decide: DeadlineDecision) -> DeadlineJob {
    let key = schedule(delay, decide);
    Box::new(move || {
      cancel(key);
    })
  }
}

/// Runs `decide` once, `delay` from now, and returns the key that cancels it.
/// A delay too long for `Instant` never comes: it drops `decide`, and there is
/// nothing to cancel.
fn schedule(delay: Duration, decide: DeadlineDecision) -> Option<DeadlineKey> {
  let at = Instant::now().checked_add(delay)?;
  Some(timer().push(at, decide))
}

/// Cancels the decision of `key` unless it has run, and returns whether this
/// call did. The cancelled decision is dropped here, outside the queue's lock,
/// since its drop may release an ask.
fn cancel(key: Option<DeadlineKey>) -> bool {
  let cancelled = key.and_then(|key| lock(&timer().queue).cancel(key));
  cancelled.is_some()
}

/// Runs `job` soon on a delivery thread, where it may call user code.
///
/// Under degraded OS thread exhaustion where no live delivery worker exists
/// and spawning a worker fails, `DeliveryPool::submit` falls back to draining
/// queued jobs inline on the caller thread so deliveries are not permanently
/// stranded.
fn deliver(job: DeadlineJob) {
  static DELIVERY: OnceLock<Arc<DeliveryPool>> = OnceLock::new();
  let pool = DELIVERY.get_or_init(|| DeliveryPool::new(MIN_DELIVERY_THREADS, DELIVERY_IDLE_KEEP_ALIVE));
  pool.submit(job);
}

/// On-demand delivery pool for ask deadline notices (#1501).
///
/// Reuses idle worker threads when available and spawns an additional worker
/// whenever every live worker is busy, so blocked `function_ref` callbacks
/// never starve another ask's deadline delivery. Excess idle workers exit
/// after `idle_keep_alive`, leaving up to `min_idle_workers` warm threads.
struct DeliveryPool {
  state: Mutex<DeliveryPoolState>,
  available: Condvar,
  min_idle_workers: usize,
  idle_keep_alive: Duration,
}

struct DeliveryPoolState {
  queue: VecDeque<DeadlineJob>,
  idle_workers: usize,
  total_workers: usize,
}

impl DeliveryPool {
  fn new(min_idle_workers: usize, idle_keep_alive: Duration) -> Arc<Self> {
    Arc::new(Self {
      state: Mutex::new(DeliveryPoolState { queue: VecDeque::new(), idle_workers: 0, total_workers: 0 }),
      available: Condvar::new(),
      min_idle_workers,
      idle_keep_alive,
    })
  }

  fn submit(self: &Arc<Self>, job: DeadlineJob) {
    let need_spawn = {
      let mut state = lock(&self.state);
      state.queue.push_back(job);
      match DeliveryPoolDecision::on_submit(state.queue.len(), state.idle_workers) {
        | DeliveryPoolDecision::NotifyIdle => {
          self.available.notify_one();
          false
        },
        | DeliveryPoolDecision::SpawnWorker => {
          state.total_workers += 1;
          true
        },
        | DeliveryPoolDecision::RunInline | DeliveryPoolDecision::NotifyExisting | DeliveryPoolDecision::Done => false,
      }
    };
    if need_spawn && self.spawn_worker().is_err() {
      self.recover_after_spawn_failure();
    }
  }

  fn recover_after_spawn_failure(&self) {
    let mut rolled_back = false;
    loop {
      let inline_job = {
        let mut state = lock(&self.state);
        if !rolled_back {
          state.total_workers = state.total_workers.saturating_sub(1);
          rolled_back = true;
        }
        match DeliveryPoolDecision::on_spawn_failure(state.queue.len(), state.total_workers) {
          | DeliveryPoolDecision::RunInline => state.queue.pop_front(),
          | DeliveryPoolDecision::NotifyExisting => {
            self.available.notify_one();
            None
          },
          | DeliveryPoolDecision::Done | DeliveryPoolDecision::NotifyIdle | DeliveryPoolDecision::SpawnWorker => None,
        }
      };
      let Some(job) = inline_job else {
        return;
      };
      run_isolated(job);
    }
  }

  fn spawn_worker(self: &Arc<Self>) -> io::Result<()> {
    let pool = Arc::clone(self);
    thread::Builder::new().name(String::from("fraktor-ask-death-watch")).spawn(move || pool.worker_loop()).map(|_| ())
  }

  fn worker_loop(&self) {
    loop {
      let Some(job) = self.next_job() else {
        break;
      };
      run_isolated(job);
    }
  }

  fn next_job(&self) -> Option<DeadlineJob> {
    let mut state = lock(&self.state);
    loop {
      if let Some(job) = state.queue.pop_front() {
        return Some(job);
      }
      state.idle_workers += 1;
      let (next_state, timed_out) = if state.total_workers <= self.min_idle_workers {
        (self.available.wait(state).unwrap_or_else(|poisoned| poisoned.into_inner()), false)
      } else {
        let (guard, result) =
          self.available.wait_timeout(state, self.idle_keep_alive).unwrap_or_else(|poisoned| poisoned.into_inner());
        (guard, result.timed_out())
      };
      state = next_state;
      state.idle_workers -= 1;
      if let Some(job) = state.queue.pop_front() {
        return Some(job);
      }
      if DeliveryPoolDecision::should_retire(state.queue.len(), state.total_workers, self.min_idle_workers, timed_out) {
        state.total_workers -= 1;
        return None;
      }
    }
  }
}

fn timer() -> &'static Timer {
  static TIMER: OnceLock<Arc<Timer>> = OnceLock::new();
  TIMER.get_or_init(|| {
    let timer = Arc::new(Timer { queue: Mutex::new(DeadlineQueue::new()), arrival: Condvar::new() });
    let running = Arc::clone(&timer);
    thread::Builder::new()
      .name(String::from("fraktor-ask-timer"))
      .spawn(move || running.run())
      .expect("failed to start the ask timer");
    timer
  })
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
  mutex.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Runs `f` inside `catch_unwind` and isolates dropping any panic payload so a
/// payload whose `Drop` panics cannot unwind out of the timer or worker thread.
fn run_isolated<T, F: FnOnce() -> T>(f: F) -> Option<T> {
  match panic::catch_unwind(panic::AssertUnwindSafe(f)) {
    | Ok(value) => Some(value),
    | Err(payload) => {
      let mut payload = Some(payload);
      if let Err(double_payload) = panic::catch_unwind(panic::AssertUnwindSafe(|| {
        drop(payload.take());
      })) {
        let _leaked = ManuallyDrop::new(double_payload);
      }
      None
    },
  }
}

/// The decisions waiting for their time, and the signal for a decision that
/// comes before what the timer thread sleeps for.
struct Timer {
  queue: Mutex<DeadlineQueue<DeadlineDecision>>,
  arrival: Condvar,
}

impl Timer {
  fn push(&self, at: Instant, decide: DeadlineDecision) -> DeadlineKey {
    let (key, wakes) = lock(&self.queue).push(at, decide);
    if wakes {
      self.arrival.notify_one();
    }
    key
  }

  /// Sleeps until the earliest decision is due and runs it, without holding
  /// the queue, so a decision may schedule the next one. What it hands back
  /// goes to the delivery threads.
  ///
  /// Taking a decision out of the queue and cancelling it exclude each other:
  /// a cancel that finds the decision stops it and its delivery, and one that
  /// comes later finds nothing.
  fn run(&self) -> ! {
    let mut queue = lock(&self.queue);
    loop {
      queue = match queue.turn(Instant::now()) {
        | Turn::Run(decide) => {
          drop(queue);
          if let Some(delivery) = run_isolated(decide).flatten() {
            deliver(delivery);
          }
          lock(&self.queue)
        },
        | Turn::Sleep(Some(left)) => {
          self.arrival.wait_timeout(queue, left).unwrap_or_else(|poisoned| poisoned.into_inner()).0
        },
        | Turn::Sleep(None) => self.arrival.wait(queue).unwrap_or_else(|poisoned| poisoned.into_inner()),
      };
    }
  }
}
