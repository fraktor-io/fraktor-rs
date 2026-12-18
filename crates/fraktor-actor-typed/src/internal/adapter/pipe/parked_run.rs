// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The run a wake hands over for a piped future no poller keeps.

use spin::Mutex;

use crate::context::PipedRun;

#[cfg(test)]
#[path = "parked_run_test.rs"]
mod tests;

/// Parks the run a wake hands over for a piped future no poller keeps,
/// until the piping actor releases the future and closes it; a run handed
/// over after that is refused, for the caller to drop outside the lock, so
/// that no run is left holding the poller that holds this.
pub(crate) struct ParkedRun {
  slot: Mutex<Slot>,
}

struct Slot {
  run: Option<PipedRun>,
  closed: bool,
}

impl ParkedRun {
  /// Open and empty.
  pub(crate) const fn new() -> Self {
    Self { slot: Mutex::new(Slot { run: None, closed: false }) }
  }

  /// Parks `run`, and returns what the caller drops outside the lock: `run`
  /// itself once closed, or the run parked before.
  pub(crate) fn park(&self, run: PipedRun) -> Option<PipedRun> {
    let mut slot = self.slot.lock();
    if slot.closed {
      Some(run)
    } else {
      slot.run.replace(run)
    }
  }

  /// Closes, and returns the run parked, for the caller to drop outside the
  /// lock.
  pub(crate) fn close(&self) -> Option<PipedRun> {
    let mut slot = self.slot.lock();
    slot.closed = true;
    slot.run.take()
  }
}
