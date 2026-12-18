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

//! The supervisor signals a typed actor has been sent and not yet handled.

use alloc::vec::Vec;
use core::{
  mem,
  sync::atomic::{AtomicBool, Ordering},
};

use spin::Mutex;

use crate::internal::supervision::SupervisorSignal;

#[cfg(test)]
#[path = "pending_supervisor_signals_test.rs"]
mod tests;

/// The supervisor signals a timer of the actor has sent, in the order they
/// were sent, which the actor handles before its next input.
///
/// A flag tells whether any signal waits, so the actor does not take the lock
/// for an input when none does. A signal is added and the flag raised under
/// the lock, before the signal's notice is sent to the actor; the actor reads
/// the flag first and, when it is raised, takes every signal and lowers the
/// flag under the lock. A signal the actor misses because the flag was still
/// lowered when it looked is handled at the latest with its own notice, as
/// when it had been added after the actor took the signals.
pub(crate) struct PendingSupervisorSignals {
  pending: AtomicBool,
  signals: Mutex<Vec<SupervisorSignal>>,
}

impl PendingSupervisorSignals {
  /// Returns an empty list.
  pub(crate) const fn new() -> Self {
    Self { pending: AtomicBool::new(false), signals: Mutex::new(Vec::new()) }
  }

  /// Adds `signal` after the signals that wait.
  pub(crate) fn push(&self, signal: SupervisorSignal) {
    let mut signals = self.signals.lock();
    signals.push(signal);
    self.pending.store(true, Ordering::Release);
  }

  /// Takes every signal that waits, in the order they were added.
  pub(crate) fn take(&self) -> Vec<SupervisorSignal> {
    if !self.pending.load(Ordering::Acquire) {
      return Vec::new();
    }
    let mut signals = self.signals.lock();
    self.pending.store(false, Ordering::Relaxed);
    mem::take(&mut *signals)
  }
}
