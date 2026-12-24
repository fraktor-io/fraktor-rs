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
  any::Any,
  future::Future,
  io,
  panic::{self, AssertUnwindSafe},
  pin::Pin,
  sync::{
    mpsc::{self, Sender},
    Arc, Mutex,
  },
  task::{Context, Poll, Waker},
  thread,
};

#[cfg(test)]
#[path = "blocking_port_future_test.rs"]
mod tests;

type Job = Box<dyn FnOnce() + Send + 'static>;
type PanicHandler<T> = Box<dyn FnOnce(String) -> T + Send + 'static>;

pub(crate) struct IoExecutor {
  sender: Option<Sender<Job>>,
}

impl IoExecutor {
  pub(crate) fn try_new(name: impl Into<String>) -> io::Result<Self> {
    let (tx, rx) = mpsc::channel::<Job>();
    thread::Builder::new().name(name.into()).spawn(move || {
      while let Ok(task) = rx.recv() {
        let _outcome = panic::catch_unwind(AssertUnwindSafe(task));
      }
    })?;
    Ok(Self { sender: Some(tx) })
  }

  pub(crate) fn submit(&self, job: Job) {
    if let Some(sender) = &self.sender {
      sender.send(job).ok();
    }
  }
}

impl Drop for IoExecutor {
  fn drop(&mut self) {
    self.sender.take();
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
