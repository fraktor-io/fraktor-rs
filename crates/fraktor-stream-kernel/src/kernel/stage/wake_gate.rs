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

//! The one pending wake of a future (`future.onComplete` runs its callback once).

use portable_atomic::{AtomicBool, Ordering};

use crate::kernel::sync::Arc;

/// Lets a future's waker queue at most one async input until the stage polls the future again.
#[derive(Clone)]
pub(crate) struct WakeGate {
  scheduled: Arc<AtomicBool>,
}

impl WakeGate {
  pub(crate) fn new() -> Self {
    Self { scheduled: Arc::new(AtomicBool::new(false)) }
  }

  /// Returns whether this wake is the first since the last poll.
  pub(crate) fn schedule(&self) -> bool {
    !self.scheduled.swap(true, Ordering::AcqRel)
  }

  /// Opens the gate before the stage polls the future, so that a wake during the poll is kept.
  pub(crate) fn reopen(&self) {
    self.scheduled.store(false, Ordering::Release);
  }
}
