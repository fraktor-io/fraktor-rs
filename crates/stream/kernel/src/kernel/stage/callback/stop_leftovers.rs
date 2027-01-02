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

use super::{FeedbackPromise, PendingWakers};
use crate::kernel::error::StreamError;
use alloc::{boxed::Box, vec::Vec};

/// Drops what a callback held, each value in a step of its own.
pub(crate) type ReleaseHeld = Box<dyn FnOnce(&mut Result<(), StreamError>) + Send>;

/// The feedbacks still waiting, and everything else the callback held (its handler, the events
/// that never ran, its binding).
///
/// The stage closes the intake of all its callbacks first, then fails every waiting feedback,
/// then drops what the callbacks held, and notifies the waiters last. A `Drop` or a waker that
/// panics or invokes a callback again therefore finds every callback closed and every outcome
/// stored.
pub(crate) struct StopLeftovers {
  waiting: Vec<FeedbackPromise>,
  held: ReleaseHeld,
}

impl StopLeftovers {
  pub(crate) fn new(waiting: Vec<FeedbackPromise>, held: ReleaseHeld) -> Self {
    Self { waiting, held }
  }

  /// Fails every waiting feedback with the one error that `detached` makes, releases what the
  /// stage and its callbacks still hold, then notifies the waiters
  /// (`afterPostStop`, `GraphStage.scala:1662-1665`).
  ///
  /// `outcome` keeps the first panic of a destructor. Such a panic stops nothing here.
  pub(crate) fn release(
    all: Vec<Self>,
    detached: impl FnOnce() -> StreamError,
    outcome: &mut Result<(), StreamError>,
    release_stage: impl FnOnce(&mut Result<(), StreamError>),
  ) {
    let mut notify = PendingWakers::new();
    let mut waiting = all.iter().flat_map(|leftovers| &leftovers.waiting).peekable();
    if waiting.peek().is_some() {
      let error = detached();
      waiting.for_each(|promise| notify.push(promise.settle(Err(error.clone()))));
    }
    release_stage(outcome);
    all.into_iter().for_each(|leftovers| (leftovers.held)(outcome));
    drop(notify);
  }
}
