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

//! Pure deferred `EmittingCompletion` lifecycle state (`GraphStage.scala:910-978,1241-1247`).

/// Tracks deferred output completion while a suspended `Emitting` handler is active.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EmittingLifecycleState {
  /// Whether an `Emitting` handler is currently suspended on the outlet.
  pub pending_emit: bool,
  /// Whether `complete` / `completeStage` was deferred as `EmittingCompletion`.
  pub deferred_complete: bool,
  /// Whether the outlet has been closed.
  pub out_closed: bool,
  /// Whether the outlet closed with failure.
  pub out_failed: bool,
}

impl EmittingLifecycleState {
  /// Creates an open outlet state with no pending emission.
  #[must_use]
  pub const fn new() -> Self {
    Self { pending_emit: false, deferred_complete: false, out_closed: false, out_failed: false }
  }

  /// Installs a suspended `Emitting` handler when the outlet is open.
  #[must_use]
  pub const fn start_emitting(self) -> Option<Self> {
    if !self.out_closed && !self.pending_emit {
      Some(Self { pending_emit: true, ..self })
    } else {
      None
    }
  }

  /// Handles `complete` / `completeStage` (`GraphStage.scala:910-914,970-974`).
  #[must_use]
  pub const fn on_complete_stage(self) -> Self {
    if self.pending_emit {
      Self { pending_emit: true, deferred_complete: true, out_closed: false, out_failed: self.out_failed }
    } else {
      Self { pending_emit: false, deferred_complete: false, out_closed: true, out_failed: self.out_failed }
    }
  }

  /// Flushes the suspended `Emitting` handler; closes output if completion was deferred.
  #[must_use]
  pub const fn on_flush_emit(self) -> Self {
    if self.pending_emit {
      let next_closed = if self.deferred_complete { true } else { self.out_closed };
      Self { pending_emit: false, deferred_complete: false, out_closed: next_closed, out_failed: self.out_failed }
    } else {
      self
    }
  }

  /// Handles `failStage`; aborts any pending emission and closes output as failed
  /// (`GraphStage.scala:957-978`).
  #[must_use]
  pub const fn on_fail_stage(self) -> Self {
    let next_failed = if !self.out_closed { true } else { self.out_failed };
    Self { pending_emit: false, deferred_complete: false, out_closed: true, out_failed: next_failed }
  }

  /// How many of `added` emissions stay when the callback of an emitted element queued them behind
  /// the emissions that wait already.
  ///
  /// A completion that waits too (`EmittingCompletion`) is moved behind the first of them, which cuts
  /// off the others (`dequeueHeadAndAddToTail`, `GraphStage.scala:1286-1333`).
  #[must_use]
  pub const fn follow_ups_kept(self, added: usize) -> usize {
    if self.deferred_complete && added > 1 {
      1
    } else {
      added
    }
  }
}

impl Default for EmittingLifecycleState {
  fn default() -> Self {
    Self::new()
  }
}
