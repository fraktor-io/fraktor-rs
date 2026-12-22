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

//! The standard library's deadline timer: the real-time timer an `ask` keeps
//! its watchers' deadline with, and the threads that deliver what a deadline
//! ends (#948 plan C', moved here for #931 S10, A2).
//!
//! Pekko keeps an ask's deadline on a scheduler that runs on its own thread in
//! real time (`AskSupport.scala:725-742`), so a watcher of the ask's temporary
//! reply handle gets its notice at the deadline whether or not anyone drives
//! the system. This timer does the same without the kernel's scheduler: it
//! reads `Instant`, never a boundary's clock, and runs each decision on its
//! own thread; the deliveries a decision hands back, which may call user
//! code, go to the delivery threads, so a watcher that blocks does not delay
//! another ask's deadline.

use alloc::{
  boxed::Box,
  collections::{BinaryHeap, VecDeque},
  string::String,
  sync::Arc,
};
use core::{
  cmp::{Ordering, Reverse},
  mem::ManuallyDrop,
  sync::atomic::{AtomicU64, AtomicU8},
  time::Duration,
};
use std::{
  sync::{Condvar, Mutex, MutexGuard, OnceLock},
  time::Instant,
};

use fraktor_actor_port::{DeadlineDecision, DeadlineJob, DeadlineTimer};

use crate::delivery_pool_decision::DeliveryPoolDecision;
use crate::StdExecutionHost;

#[cfg(test)]
#[path = "deadline_test.rs"]
mod tests;

/// A decision that neither ran nor was cancelled yet.
use core::sync::atomic;
use std::io;
use std::panic;
use std::thread;
const PENDING: u8 = 0;
/// A decision that a stop cancelled before it ran.
const CANCELLED: u8 = 1;
/// A decision the timer claimed and ran.
const RAN: u8 = 2;

/// How many warm delivery threads the pool keeps alive once spawned.
const MIN_DELIVERY_THREADS: usize = 2;
/// How long an excess delivery thread waits for another job before exiting.
const DELIVERY_IDLE_KEEP_ALIVE: Duration = Duration::from_secs(30);

impl DeadlineTimer for StdExecutionHost {
  fn schedule_after(&self, delay: Duration, decide: DeadlineDecision) -> DeadlineJob {
    let handle = schedule_cancellable(delay, decide);
    Box::new(move || {
      handle.cancel();
    })
  }
}

/// Runs `decide` once, `delay` from now, and returns the handle that stops
/// it. A delay too long for `Instant` never comes.
fn schedule_cancellable(delay: Duration, decide: DeadlineDecision) -> TimerCancel {
  let state = Arc::new(AtomicU8::new(PENDING));
  if let Some(at) = Instant::now().checked_add(delay) {
    timer().push(at, Arc::clone(&state), decide);
  }
  TimerCancel { state }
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
    let timer =
      Arc::new(Timer { queue: Mutex::new(BinaryHeap::new()), next: AtomicU64::new(0), arrival: Condvar::new() });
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

/// The decisions waiting for their time, earliest first.
struct Timer {
  queue: Mutex<BinaryHeap<Reverse<Entry>>>,
  next: AtomicU64,
  arrival: Condvar,
}

impl Timer {
  fn push(&self, at: Instant, state: Arc<AtomicU8>, decide: DeadlineDecision) {
    let order = self.next.fetch_add(1, atomic::Ordering::Relaxed);
    lock(&self.queue).push(Reverse(Entry { at, order, state, decide }));
    self.arrival.notify_one();
  }

  /// Sleeps until the earliest decision is due and runs it, without holding
  /// the queue, so a decision may schedule the next one. What it hands back
  /// goes to the delivery threads.
  fn run(&self) -> ! {
    let mut queue = lock(&self.queue);
    loop {
      let Some(Reverse(earliest)) = queue.peek() else {
        queue = self.arrival.wait(queue).unwrap_or_else(|poisoned| poisoned.into_inner());
        continue;
      };
      let now = Instant::now();
      if earliest.at > now {
        let left = earliest.at - now;
        queue = self.arrival.wait_timeout(queue, left).unwrap_or_else(|poisoned| poisoned.into_inner()).0;
        continue;
      }
      let Some(Reverse(due)) = queue.pop() else {
        continue;
      };
      drop(queue);
      // Claiming the decision and `cancel` race on one transition from
      // pending, so exactly one of them wins: a cancel that returns `true`
      // stops the decision and its delivery, and a decision that runs makes a
      // later cancel return `false`.
      if claim(&due.state, RAN) {
        if let Some(delivery) = run_isolated(due.decide).flatten() {
          deliver(delivery);
        }
      }
      queue = lock(&self.queue);
    }
  }
}

/// Moves a pending decision to `to`, and returns whether this call did.
fn claim(state: &AtomicU8, to: u8) -> bool {
  state.compare_exchange(PENDING, to, atomic::Ordering::SeqCst, atomic::Ordering::SeqCst).is_ok()
}

/// A decision and its time; decisions for the same instant keep their order.
struct Entry {
  at: Instant,
  order: u64,
  state: Arc<AtomicU8>,
  decide: DeadlineDecision,
}

impl PartialEq for Entry {
  fn eq(&self, other: &Self) -> bool {
    self.cmp(other) == Ordering::Equal
  }
}

impl Eq for Entry {}

impl PartialOrd for Entry {
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}

impl Ord for Entry {
  fn cmp(&self, other: &Self) -> Ordering {
    (self.at, self.order).cmp(&(other.at, other.order))
  }
}

/// Stops a decision that has not run yet. Cancelling and running exclude
/// each other: once the timer claimed the decision, a cancel returns `false`.
struct TimerCancel {
  state: Arc<AtomicU8>,
}

impl TimerCancel {
  /// Stops the decision if it has not run, and returns whether this call did.
  fn cancel(&self) -> bool {
    claim(&self.state, CANCELLED)
  }
}
