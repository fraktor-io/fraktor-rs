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

//! The locked state of a [`TerminationSignal`](super::TerminationSignal).

use alloc::vec::Vec;
use core::mem;

use fraktor_stream_kernel_domain::termination_signal::{ListenerRegistration, SignalKind, TerminationState};

use super::KillSwitchOutcome;
use crate::kernel::stage::callback::AsyncCallback;

/// The first-wins result and the listeners still waiting for it.
pub(crate) struct SignalCore {
  state: TerminationState,
  result: Option<KillSwitchOutcome>,
  listeners: Vec<(u64, AsyncCallback<KillSwitchOutcome>)>,
  next_id: u64,
}

impl SignalCore {
  pub(crate) const fn new() -> Self {
    Self { state: TerminationState::new(), result: None, listeners: Vec::new(), next_id: 0 }
  }

  pub(crate) const fn state(&self) -> TerminationState {
    self.state
  }

  pub(crate) fn listener_count(&self) -> usize {
    self.listeners.len()
  }

  /// Sets `outcome` as the result unless one is set. On success returns the listeners taken
  /// out, to notify outside the lock; otherwise hands `outcome` back, to drop outside the lock.
  pub(crate) fn try_complete(
    &mut self,
    outcome: KillSwitchOutcome,
  ) -> Result<Vec<(u64, AsyncCallback<KillSwitchOutcome>)>, KillSwitchOutcome> {
    let kind = if outcome.is_ok() { SignalKind::Shutdown } else { SignalKind::Abort };
    let (next, applied) = self.state.try_complete(kind);
    if !applied {
      return Err(outcome);
    }
    self.state = next;
    self.result = Some(outcome);
    Ok(mem::take(&mut self.listeners))
  }

  /// Keeps `callback` while no result is set and returns its id, or hands it back with the
  /// result already set (`createListener`).
  pub(crate) fn register(
    &mut self,
    callback: AsyncCallback<KillSwitchOutcome>,
  ) -> Result<u64, AsyncCallback<KillSwitchOutcome>> {
    match self.state.register() {
      | ListenerRegistration::Registered => {
        let id = self.next_id;
        self.next_id += 1;
        self.listeners.push((id, callback));
        Ok(id)
      },
      | ListenerRegistration::Immediate(_) => Err(callback),
    }
  }

  /// Removes the listener `id` and returns it, to drop outside the lock.
  pub(crate) fn unregister(&mut self, id: u64) -> Option<AsyncCallback<KillSwitchOutcome>> {
    let index = self.listeners.iter().position(|(listener, _)| *listener == id)?;
    Some(self.listeners.swap_remove(index).1)
  }

  /// Returns the result, if set.
  pub(crate) fn outcome(&self) -> Option<KillSwitchOutcome> {
    self.result.clone()
  }
}
