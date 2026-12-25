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

//! Lazy blocking-I/O future isolating file storage work onto serial or parallel background workers.

use std::{
  any::Any,
  collections::VecDeque,
  future::Future,
  io,
  panic::{self, AssertUnwindSafe},
  pin::Pin,
  sync::{
    mpsc::{self, Sender},
    Arc, Condvar, Mutex,
  },
  task::{Context, Poll, Waker},
  thread,
  time::Duration,
};

#[cfg(test)]
#[path = "blocking_port_future_test.rs"]
mod tests;

type Job = Box<dyn FnOnce() + Send + 'static>;
type PanicHandler<T> = Box<dyn FnOnce(String) -> T + Send + 'static>;

const PARALLEL_IDLE_TIMEOUT: Duration = Duration::from_secs(1);

struct ParallelState {
  queue: VecDeque<Job>,
  idle_workers: usize,
  live_workers: usize,
  closed: bool,
}

struct ParallelPool {
  name: String,
  idle_timeout: Duration,
  state: Mutex<ParallelState>,
  cv: Condvar,
}

impl ParallelPool {
  fn try_new(name: String, idle_timeout: Duration) -> io::Result<Arc<Self>> {
    let pool = Arc::new(Self {
      name,
      idle_timeout,
      state: Mutex::new(ParallelState { queue: VecDeque::new(), idle_workers: 0, live_workers: 0, closed: false }),
      cv: Condvar::new(),
    });
    pool.spawn_worker()?;
    Ok(pool)
  }

  fn spawn_worker(self: &Arc<Self>) -> io::Result<()> {
    {
      let mut state = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
      state.live_workers += 1;
    }
    let pool = Arc::clone(self);
    if let Err(err) = thread::Builder::new().name(self.name.clone()).spawn(move || pool.worker_loop()) {
      let mut state = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
      state.live_workers -= 1;
      return Err(err);
    }
    Ok(())
  }

  fn worker_loop(&self) {
    loop {
      let job = {
        let mut state = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        loop {
          if let Some(job) = state.queue.pop_front() {
            break Some(job);
          }
          if state.closed {
            state.live_workers -= 1;
            break None;
          }
          state.idle_workers += 1;
          let (guard, timeout) =
            self.cv.wait_timeout(state, self.idle_timeout).unwrap_or_else(|poisoned| poisoned.into_inner());
          state = guard;
          state.idle_workers -= 1;
          // Always retain at least one core worker until the pool is closed so a subsequent
          // spawn failure on a burst submission can never strand queued jobs (#2479).
          if timeout.timed_out() && state.queue.is_empty() && state.live_workers > 1 {
            state.live_workers -= 1;
            break None;
          }
        }
      };
      let Some(task) = job else {
        return;
      };
      let _outcome = panic::catch_unwind(AssertUnwindSafe(task));
    }
  }

  fn submit(self: &Arc<Self>, job: Job) {
    self.submit_with(job, Self::spawn_worker);
  }

  fn submit_with(self: &Arc<Self>, job: Job, spawner: impl FnOnce(&Arc<Self>) -> io::Result<()>) {
    let need_worker = {
      let mut state = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
      if state.closed {
        return;
      }
      state.queue.push_back(job);
      state.queue.len() > state.idle_workers
    };
    if need_worker {
      if spawner(self).is_err() {
        self.cv.notify_one();
      }
    } else {
      self.cv.notify_one();
    }
  }

  fn close(&self) {
    {
      let mut state = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
      state.closed = true;
    }
    self.cv.notify_all();
  }
}

enum ExecutorMode {
  Serial { sender: Option<Sender<Job>> },
  Parallel(Arc<ParallelPool>),
}

pub(crate) struct IoExecutor {
  mode: ExecutorMode,
}

impl IoExecutor {
  /// Creates a single-worker FIFO executor that runs submitted jobs strictly one at a time.
  pub(crate) fn try_new(name: impl Into<String>) -> io::Result<Self> {
    let (tx, rx) = mpsc::channel::<Job>();
    thread::Builder::new().name(name.into()).spawn(move || {
      while let Ok(task) = rx.recv() {
        let _outcome = panic::catch_unwind(AssertUnwindSafe(task));
      }
    })?;
    Ok(Self { mode: ExecutorMode::Serial { sender: Some(tx) } })
  }

  /// Creates a dynamic parallel worker pool that reuses idle threads and spawns additional workers
  /// on demand so blocked calls never starve concurrent calls (#2479).
  pub(crate) fn try_parallel(name: impl Into<String>) -> io::Result<Self> {
    let pool = ParallelPool::try_new(name.into(), PARALLEL_IDLE_TIMEOUT)?;
    Ok(Self { mode: ExecutorMode::Parallel(pool) })
  }

  pub(crate) fn submit(&self, job: Job) {
    match &self.mode {
      | ExecutorMode::Serial { sender } => {
        if let Some(sender) = sender {
          sender.send(job).ok();
        }
      },
      | ExecutorMode::Parallel(pool) => pool.submit(job),
    }
  }
}

impl Drop for IoExecutor {
  fn drop(&mut self) {
    match &mut self.mode {
      | ExecutorMode::Serial { sender } => {
        sender.take();
      },
      | ExecutorMode::Parallel(pool) => pool.close(),
    }
  }
}

struct SlotState<T> {
  result: Option<T>,
  waker: Option<Waker>,
}

struct Slot<T> {
  state: Mutex<SlotState<T>>,
}

impl<T> Slot<T> {
  fn new(waker: Waker) -> Self {
    Self { state: Mutex::new(SlotState { result: None, waker: Some(waker) }) }
  }

  fn complete(&self, value: T) {
    let (waker, replaced) = {
      let mut state = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
      let replaced = state.result.replace(value);
      let waker = state.waker.take();
      (waker, replaced)
    };
    drop(replaced);
    if let Some(waker) = waker {
      waker.wake();
    }
  }

  fn poll_result(&self, waker: &Waker) -> Option<T> {
    let cloned = waker.clone();
    let (result, stale, unused) = {
      let mut state = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
      if let Some(value) = state.result.take() {
        (Some(value), state.waker.take(), Some(cloned))
      } else {
        let stale = state.waker.replace(cloned);
        (None, stale, None)
      }
    };
    drop(stale);
    drop(unused);
    result
  }
}

enum FuturePhase<T> {
  Idle {
    executor: Arc<IoExecutor>,
    action: Option<Box<dyn FnOnce() -> T + Send + 'static>>,
    on_panic: Option<PanicHandler<T>>,
  },
  InFlight {
    _executor: Arc<IoExecutor>,
    slot: Arc<Slot<T>>,
  },
  Completed,
}

/// Lazy [`Future`] returned by built-in file-based persistence plugins.
///
/// Constructing the future performs no disk I/O. On its first poll, work is dispatched to the
/// plugin's isolated background I/O worker so actor threads and polling waiters never execute
/// blocking filesystem syscalls directly. Polling after completion panics.
pub struct BlockingPortFuture<T> {
  phase: FuturePhase<T>,
}

impl<T: Send + 'static> BlockingPortFuture<T> {
  pub(crate) fn new(
    executor: Arc<IoExecutor>,
    action: impl FnOnce() -> T + Send + 'static,
    on_panic: impl FnOnce(String) -> T + Send + 'static,
  ) -> Self {
    Self { phase: FuturePhase::Idle { executor, action: Some(Box::new(action)), on_panic: Some(Box::new(on_panic)) } }
  }
}

fn panic_message(payload: Box<dyn Any + Send>) -> String {
  if let Some(msg) = payload.downcast_ref::<&str>() {
    (*msg).to_owned()
  } else if let Some(msg) = payload.downcast_ref::<String>() {
    msg.clone()
  } else {
    "blocking I/O worker panicked".to_owned()
  }
}

impl<T: Send + 'static> Future for BlockingPortFuture<T> {
  type Output = T;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let this = self.get_mut();
    match &mut this.phase {
      | FuturePhase::Idle { executor, action, on_panic } => {
        let job_action = action.take().expect("idle BlockingPortFuture missing action");
        let panic_handler = on_panic.take().expect("idle BlockingPortFuture missing panic handler");
        let exec = Arc::clone(executor);
        let slot = Arc::new(Slot::new(cx.waker().clone()));
        let worker_slot = Arc::clone(&slot);
        exec.submit(Box::new(move || {
          let output = match panic::catch_unwind(AssertUnwindSafe(job_action)) {
            | Ok(value) => value,
            | Err(payload) => panic_handler(panic_message(payload)),
          };
          worker_slot.complete(output);
        }));
        this.phase = FuturePhase::InFlight { _executor: exec, slot };
        Poll::Pending
      },
      | FuturePhase::InFlight { slot, .. } => {
        if let Some(output) = slot.poll_result(cx.waker()) {
          this.phase = FuturePhase::Completed;
          Poll::Ready(output)
        } else {
          Poll::Pending
        }
      },
      | FuturePhase::Completed => panic!("BlockingPortFuture polled after completion"),
    }
  }
}
