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

//! Deterministic manual wake gate for holding and explicitly releasing pending port futures.

use std::{
  sync::{Arc, Mutex},
  task::Waker,
};

#[derive(Default)]
struct GateState {
  released: bool,
  waker: Option<Waker>,
  polls: usize,
  wakes: usize,
}

/// Deterministic gate that parks a polled persistence future until [`Self::release`] wakes it.
///
/// The gate never invokes a stored [`Waker`] while holding its internal lock.
#[derive(Clone, Default)]
pub struct WakeGate {
  state: Arc<Mutex<GateState>>,
}

impl WakeGate {
  /// Creates a new closed gate; polled futures remain pending until [`Self::release`].
  #[must_use]
  pub fn new() -> Self {
    Self::default()
  }

  /// Returns `true` if a future has polled this gate and is currently parked with a waker.
  #[must_use]
  pub fn is_parked(&self) -> bool {
    let guard = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    !guard.released && guard.waker.is_some()
  }

  /// Returns the number of times a future observed this gate while closed.
  #[must_use]
  pub fn pending_polls(&self) -> usize {
    self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).polls
  }

  /// Returns the number of explicit wake notifications delivered by [`Self::release`].
  #[must_use]
  pub fn wakes_sent(&self) -> usize {
    self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).wakes
  }

  /// Releases the gate and wakes any parked future outside the internal lock.
  pub fn release(&self) {
    let waker = {
      let mut guard = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
      guard.released = true;
      let stored = guard.waker.take();
      if stored.is_some() {
        guard.wakes = guard.wakes.saturating_add(1);
      }
      stored
    };
    if let Some(waker) = waker {
      waker.wake();
    }
  }

  pub(crate) fn poll_ready(&self, waker: &Waker) -> bool {
    let mut guard = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    if guard.released {
      return true;
    }
    guard.polls = guard.polls.saturating_add(1);
    guard.waker = Some(waker.clone());
    false
  }
}
