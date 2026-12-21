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

//! Lazy blocking-I/O future isolating file storage work onto a dedicated background worker.

use std::{
  future::Future,
  pin::Pin,
  sync::{
    mpsc::{self, Sender},
    Arc, Mutex,
  },
  task::{Context, Poll, Waker},
  thread::{self, JoinHandle},
};

type Job = Box<dyn FnOnce() + Send + 'static>;

#[derive(Default)]
struct ExecutorState {
  sender: Option<Sender<Job>>,
  worker: Option<JoinHandle<()>>,
}

pub(crate) struct IoExecutor {
  name: String,
  state: Mutex<ExecutorState>,
}

fn spawn_worker(name: String) -> (Sender<Job>, JoinHandle<()>) {
  let (tx, rx) = mpsc::channel::<Job>();
  let handle = thread::Builder::new()
    .name(name)
    .spawn(move || {
      while let Ok(task) = rx.recv() {
        task();
      }
    })
    .expect("spawn persistence file I/O worker");
  (tx, handle)
}

impl IoExecutor {
  pub(crate) fn new(name: impl Into<String>) -> Self {
    Self { name: name.into(), state: Mutex::new(ExecutorState::default()) }
  }

  pub(crate) fn submit(&self, job: Job) {
    let existing = {
      let guard = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
      guard.sender.clone()
    };
    let sender = if let Some(tx) = existing {
      tx
    } else {
      let (tx, handle) = spawn_worker(self.name.clone());
      let (chosen, unused_tx, unused_handle) = {
        let mut guard = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(live) = guard.sender.as_ref() {
          (live.clone(), Some(tx), Some(handle))
        } else {
          let old_tx = guard.sender.replace(tx.clone());
          let old_handle = guard.worker.replace(handle);
          (tx, old_tx, old_handle)
        }
      };
      drop(unused_tx);
      if let Some(extra) = unused_handle {
        extra.join().ok();
      }
      chosen
    };
    sender.send(job).expect("persistence file I/O worker unexpectedly stopped");
  }
}

impl Drop for IoExecutor {
  fn drop(&mut self) {
    let (sender, worker) = {
      let mut guard = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
      (guard.sender.take(), guard.worker.take())
    };
    drop(sender);
    if let Some(handle) = worker {
      handle.join().ok();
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
  Idle { executor: Arc<IoExecutor>, action: Option<Box<dyn FnOnce() -> T + Send + 'static>> },
  InFlight { _executor: Arc<IoExecutor>, slot: Arc<Slot<T>> },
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
  pub(crate) fn new(executor: Arc<IoExecutor>, action: impl FnOnce() -> T + Send + 'static) -> Self {
    Self { phase: FuturePhase::Idle { executor, action: Some(Box::new(action)) } }
  }
}

impl<T: Send + 'static> Future for BlockingPortFuture<T> {
  type Output = T;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let this = self.get_mut();
    match &mut this.phase {
      | FuturePhase::Idle { executor, action } => {
        let job_action = action.take().expect("idle BlockingPortFuture missing action");
        let exec = Arc::clone(executor);
        let slot = Arc::new(Slot::new(cx.waker().clone()));
        let worker_slot = Arc::clone(&slot);
        exec.submit(Box::new(move || {
          let output = job_action();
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
