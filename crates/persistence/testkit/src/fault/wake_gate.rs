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
  collections::BTreeMap,
  mem,
  sync::{Arc, Mutex},
  task::Waker,
};

#[derive(Default)]
struct GateState {
  released: bool,
  next_waiter_id: u64,
  wakers: BTreeMap<u64, Waker>,
  polls: usize,
  wakes: usize,
}

/// Deterministic gate that parks polled persistence futures until [`Self::release`] wakes them.
///
/// Each active future receives its own waiter registration so overlapping futures sharing clones
/// of the same gate are all woken on release, re-polling the same future replaces only its own
/// [`Waker`], and dropping a parked future removes only its own registration. The gate never
/// clones, wakes, or drops a [`Waker`] while holding its internal lock.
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

  /// Returns `true` if at least one active future has polled this gate and is currently parked.
  #[must_use]
  pub fn is_parked(&self) -> bool {
    let guard = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    !guard.released && !guard.wakers.is_empty()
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

  /// Releases the gate and wakes all parked futures outside the internal lock.
  pub fn release(&self) {
    let wakers = {
      let mut guard = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
      guard.released = true;
      let stored = mem::take(&mut guard.wakers);
      guard.wakes = guard.wakes.saturating_add(stored.len());
      stored
    };
    for waker in wakers.into_values() {
      waker.wake();
    }
  }

  pub(crate) fn register(&self) -> GateRegistration {
    GateRegistration { gate: self.clone(), waiter_id: None }
  }
}

pub(crate) struct GateRegistration {
  gate: WakeGate,
  waiter_id: Option<u64>,
}

impl GateRegistration {
  pub(crate) fn poll_ready(&mut self, waker: &Waker) -> bool {
    let cloned = waker.clone();
    let (ready, stale, unused) = {
      let mut guard = self.gate.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
      if guard.released {
        let stale = self.waiter_id.take().and_then(|id| guard.wakers.remove(&id));
        (true, stale, Some(cloned))
      } else {
        guard.polls = guard.polls.saturating_add(1);
        let id = match self.waiter_id {
          | Some(existing) => existing,
          | None => {
            guard.next_waiter_id = guard.next_waiter_id.wrapping_add(1);
            let assigned = guard.next_waiter_id;
            self.waiter_id = Some(assigned);
            assigned
          },
        };
        (false, guard.wakers.insert(id, cloned), None)
      }
    };
    drop(stale);
    drop(unused);
    ready
  }
}

impl Drop for GateRegistration {
  fn drop(&mut self) {
    let Some(id) = self.waiter_id.take() else {
      return;
    };
    let removed = {
      let mut guard = self.gate.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
      guard.wakers.remove(&id)
    };
    drop(removed);
  }
}
