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

//! The boundary's work signal, also awaited by [`WasmPump`](crate::WasmPump).

use core::mem;
use core::sync::atomic::{AtomicU32, Ordering};
use std::{
  collections::HashMap,
  future::Future,
  pin::Pin,
  sync::{Arc, Mutex},
  task::{Context, Poll, Waker},
  time::Duration,
};

use fraktor_actor_port::{AsyncWakeSignal, WakeSignal};

use crate::{lock::lock, Host};

#[derive(Default)]
struct State {
  raised: bool,
  waker: Option<Waker>,
  /// The host timers of pending waits, with whether each has fired.
  timers: HashMap<u32, bool>,
}

/// A work signal whose asynchronous wait sleeps on a host timer.
///
/// A wait holds only the token of its timer; the host keeps the JavaScript
/// handle. The future is therefore `Send` without any JavaScript value in it.
pub struct HostWakeSignal {
  host: Arc<dyn Host>,
  next_token: Arc<AtomicU32>,
  state: Mutex<State>,
}

impl HostWakeSignal {
  /// Creates a work signal whose asynchronous waits schedule timers on `host`.
  pub fn new(host: Arc<dyn Host>) -> Self {
    Self::with_token_counter(host, Arc::new(AtomicU32::new(0)))
  }

  /// Creates a work signal sharing a monotonic timer-token counter with sibling
  /// signals attached to the same `host`.
  pub(crate) fn with_token_counter(host: Arc<dyn Host>, next_token: Arc<AtomicU32>) -> Self {
    Self { host, next_token, state: Mutex::default() }
  }

  /// The host's callback for the timer of `token`. Returns whether a pending
  /// wait still owned the timer; a late or unknown token changes nothing.
  pub fn on_timer(&self, token: u32) -> bool {
    let waker = {
      let mut state = lock(&self.state);
      match state.timers.get_mut(&token) {
        | Some(fired) if !*fired => *fired = true,
        | _ => return false,
      }
      state.waker.take()
    };
    if let Some(waker) = waker {
      waker.wake();
    }
    true
  }
}

impl WakeSignal for HostWakeSignal {
  fn notify(&self) {
    let waker = {
      let mut state = lock(&self.state);
      state.raised = true;
      state.waker.take()
    };
    if let Some(waker) = waker {
      waker.wake();
    }
  }

  /// Lowers the signal and returns at once: the host thread must not block.
  fn wait(&self, _max: Duration) -> bool {
    mem::take(&mut lock(&self.state).raised)
  }
}

impl AsyncWakeSignal for HostWakeSignal {
  fn wait_async(&self, limit: Option<Duration>) -> impl Future<Output = ()> + Send {
    Wait { signal: self, limit, token: None }
  }
}

struct Wait<'a> {
  signal: &'a HostWakeSignal,
  limit: Option<Duration>,
  token: Option<u32>,
}

impl Future for Wait<'_> {
  type Output = ();

  fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<()> {
    let arm = {
      let mut state = lock(&self.signal.state);
      if mem::take(&mut state.raised) {
        return Poll::Ready(());
      }
      if self.token.is_some_and(|token| state.timers.get(&token) == Some(&true)) {
        return Poll::Ready(());
      }
      state.waker = Some(context.waker().clone());
      match (self.token, self.limit) {
        | (None, Some(limit)) => {
          let token = loop {
            let candidate = self.signal.next_token.fetch_add(1, Ordering::Relaxed);
            if !state.timers.contains_key(&candidate) {
              break candidate;
            }
          };
          state.timers.insert(token, false);
          Some((token, limit))
        },
        | _ => None,
      }
    };
    if let Some((token, limit)) = arm {
      self.token = Some(token);
      self.signal.host.set_timer(token, limit);
    }
    Poll::Pending
  }
}

impl Drop for Wait<'_> {
  /// Forgets the wait's waker, so a later raise wakes nobody, and clears its
  /// host timer unless it has fired. The waker is dropped after the lock.
  fn drop(&mut self) {
    let (waker, fired) = {
      let mut state = lock(&self.signal.state);
      let fired = self.token.and_then(|token| state.timers.remove(&token));
      (state.waker.take(), fired)
    };
    drop(waker);
    if let (Some(token), Some(false)) = (self.token, fired) {
      self.signal.host.clear_timer(token);
    }
  }
}
