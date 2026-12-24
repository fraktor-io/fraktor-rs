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

//! The resize state of a pool that carries a resizer.

use portable_atomic::{AtomicBool, Ordering};

use crate::kernel::{
  actor::supervision::ActorError,
  routing::{DefaultOptimalSizeExploringResizer, ResizeRecord, Resizer, Routee},
  sync::{Arc, SharedU64},
};

/// The resizer of a pool together with its message counter and whether a
/// resize is in progress.
///
/// Mirrors the state `ResizablePoolCell` adds to the routed cell: the
/// counter takes 0 for the initial resize and one more for every message
/// that is not a management message, and the flag lets one `Resize` wait
/// for the head at a time.
pub(crate) struct ResizablePool {
  resizer: Arc<dyn Resizer>,
  resize_in_progress: AtomicBool,
  resize_counter: SharedU64,
  initial_resize_pending: AtomicBool,
}

impl ResizablePool {
  /// Creates the state of a pool resized by `resizer`, reserving counter 0
  /// for the initial resize without calling the resizer until the pool starts.
  ///
  /// Mirrors `ResizablePoolCell.preSuperStart`, which asks the resizer
  /// when the pool starts (`routing/Resizer.scala:295-300`).
  pub(crate) fn new(resizer: Arc<dyn Resizer>) -> Self {
    Self {
      resizer,
      resize_in_progress: AtomicBool::new(false),
      resize_counter: SharedU64::new(1),
      initial_resize_pending: AtomicBool::new(true),
    }
  }

  /// Returns the resizer.
  pub(crate) fn resizer(&self) -> &dyn Resizer {
    &*self.resizer
  }

  /// Claims, once, the right to run the initial resize (`resize(initial = true)`).
  pub(crate) fn take_initial_resize(&self) -> bool {
    self.initial_resize_pending.swap(false, Ordering::AcqRel)
  }

  /// Re-arms the initial resize when a deferred pool creation is retried
  /// after a failed start.
  pub(crate) fn reset_initial_resize(&self) {
    self.initial_resize_pending.store(true, Ordering::Release);
  }

  /// Takes the next counter for a message that is not a management message
  /// and returns whether the head must be sent `Resize`: the resizer says
  /// it is time and no resize was in progress, which this call starts.
  ///
  /// Mirrors the condition of `ResizablePoolCell.sendMessage`. A message
  /// whose resize another one already started still takes its counter, and so does one whose check fails.
  pub(crate) fn starts_resize(&self) -> Result<bool, ActorError> {
    let due = self.resizer.is_time_for_resize(self.resize_counter.fetch_add(1, Ordering::AcqRel))?;
    Ok(due && self.resize_in_progress.compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire).is_ok())
  }

  /// Reports the current routees and message counter to an
  /// [`OptimalSizeExploringResizer`](crate::kernel::routing::OptimalSizeExploringResizer)
  /// before a resize runs.
  ///
  /// Mirrors `ResizablePoolCell.tryReportMessageCount`
  /// (`routing/Resizer.scala:330-335`).
  pub(crate) fn try_report_message_count(&self, current_routees: &[Routee]) -> Result<(), ActorError> {
    match self.resizer.as_optimal_size_exploring() {
      | Some(exploring) => exploring.report_message_count(current_routees, self.resize_counter.load(Ordering::Acquire)),
      | None => Ok(()),
    }
  }

  /// Captures the current [`ResizeRecord`] of a
  /// [`DefaultOptimalSizeExploringResizer`] so an aborted initial resize can
  /// restore it before a supervisor restart retries within `action_interval`.
  pub(crate) fn snapshot_exploring_record(&self) -> Option<ResizeRecord> {
    self.resizer.downcast_ref::<DefaultOptimalSizeExploringResizer>().map(DefaultOptimalSizeExploringResizer::record)
  }

  /// Restores a previously captured [`ResizeRecord`] after an initial resize
  /// fails before its routees are created.
  pub(crate) fn restore_exploring_record(&self, record: ResizeRecord) {
    if let Some(exploring) = self.resizer.downcast_ref::<DefaultOptimalSizeExploringResizer>() {
      exploring.set_record(record);
    }
  }

  /// Runs `resize` when a resize is in progress, and ends it afterwards,
  /// even when `resize` fails or panics.
  ///
  /// Mirrors `ResizablePoolCell.resize(initial = false)`, whose `finally`
  /// clears the flag. Returns `None` when no resize was in progress.
  pub(crate) fn resize_in_progress<R>(&self, resize: impl FnOnce(&dyn Resizer) -> R) -> Option<R> {
    if !self.resize_in_progress.load(Ordering::Acquire) {
      return None;
    }
    let _end = EndResize(&self.resize_in_progress);
    Some(resize(&*self.resizer))
  }
}

/// Clears the in-progress flag when dropped.
struct EndResize<'a>(&'a AtomicBool);

impl Drop for EndResize<'_> {
  fn drop(&mut self) {
    self.0.store(false, Ordering::Release);
  }
}
