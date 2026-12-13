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

//! What one async callback held when its stage stopped (`GraphStageLogic.afterPostStop`).

use super::{CallbackShared, FeedbackPromise, PendingWakers};
use alloc::{boxed::Box, vec::Vec};

/// The feedbacks still waiting, and everything else the callback held (its handler, the events
/// that never ran, its binding).
///
/// The stage closes the intake of all its callbacks first, then fails every waiting feedback,
/// then drops what the callbacks held, and notifies the waiters last. A `Drop` or a waker that
/// panics or invokes a callback again therefore finds every callback closed and every outcome
/// stored.
pub(crate) struct StopLeftovers {
  waiting: Vec<FeedbackPromise>,
  held: Box<dyn Send>,
}

impl StopLeftovers {
  pub(crate) fn new(waiting: Vec<FeedbackPromise>, held: Box<dyn Send>) -> Self {
    Self { waiting, held }
  }

  /// Fails the waiting feedbacks, releases the stage's remaining async resources and callback
  /// state, then notifies the waiters
  /// (`afterPostStop`, `GraphStage.scala:1654-1667`).
  pub(crate) fn release(all: Vec<Self>, release_stage: impl FnOnce()) {
    // Declare the guard before the held state so unwinding drops the state before waking.
    let mut notify = PendingWakers::new();
    let mut held = Vec::with_capacity(all.len());
    for leftovers in all {
      for promise in &leftovers.waiting {
        notify.push(promise.settle(Err(CallbackShared::<()>::detached())));
      }
      held.push(leftovers.held);
    }
    release_stage();
    drop(held);
    drop(notify);
  }
}
