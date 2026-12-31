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

//! The shared result of a kill switch and its listeners (`TerminationSignal`,
//! `KillSwitch.scala:167-198`).

use fraktor_stream_domain::termination_signal::TerminationState;

use super::{signal_core::SignalCore, termination_listener::TerminationListener, KillSwitchOutcome};
use crate::kernel::{
  buffer::release,
  stage::callback::AsyncCallback,
  sync::{Arc, LockCell},
};

/// The first-wins result of a kill switch and the stages waiting for it.
///
/// Pekko sets the result with a compare-and-set and completes each listener's promise, whose
/// `onComplete` invokes the stage's async callback. Here the result is set and the listeners
/// are taken out under one lock, and each listener's [`AsyncCallback`] is invoked after the
/// lock is released, so no stage code ever runs under it.
pub struct TerminationSignal {
  core: LockCell<SignalCore>,
}

impl TerminationSignal {
  /// Creates a signal with no result.
  #[must_use]
  pub fn new() -> Self {
    Self { core: LockCell::new(SignalCore::new()) }
  }

  /// Sets `outcome` as the result and notifies every registered listener, unless a result is
  /// already set; returns whether this call set it (`tryComplete`, `KillSwitch.scala:177-181`).
  pub fn try_complete(&self, outcome: KillSwitchOutcome) -> bool {
    let notified = outcome.clone();
    match self.core.with(|core| core.try_complete(outcome)) {
      | Ok(listeners) => {
        for (_, listener) in listeners {
          listener.invoke(notified.clone());
        }
        true
      },
      | Err(ignored) => {
        drop(ignored);
        release(notified);
        false
      },
    }
  }

  /// Returns the result, if set.
  #[must_use]
  pub fn outcome(&self) -> Option<KillSwitchOutcome> {
    self.core.with(|core| core.outcome())
  }

  /// Returns whether and how the signal was triggered.
  #[must_use]
  pub fn state(&self) -> TerminationState {
    self.core.with(|core| core.state())
  }

  /// Returns the number of listeners waiting for the result.
  #[must_use]
  pub fn listener_count(&self) -> usize {
    self.core.with(|core| core.listener_count())
  }

  /// Registers `callback` to receive the result (`createListener`, `KillSwitch.scala:183-193`).
  ///
  /// Returns `None` when the result is already set: the callback is not kept, and the stage
  /// reads the result from [`outcome`](Self::outcome) when it starts.
  pub(crate) fn create_listener(
    self: &Arc<Self>,
    callback: AsyncCallback<KillSwitchOutcome>,
  ) -> Option<TerminationListener> {
    match self.core.with(|core| core.register(callback)) {
      | Ok(id) => Some(TerminationListener::new(self.clone(), id)),
      | Err(callback) => {
        drop(callback);
        None
      },
    }
  }

  pub(crate) fn unregister(&self, id: u64) {
    let removed = self.core.with(|core| core.unregister(id));
    drop(removed);
  }
}

impl Default for TerminationSignal {
  fn default() -> Self {
    Self::new()
  }
}
