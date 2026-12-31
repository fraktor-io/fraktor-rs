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

use portable_atomic::{AtomicBool, AtomicUsize, Ordering};

use super::Watching;

/// What one actor's cell and its executor entry share without the executor's
/// lock: whether the actor ever set a receive timeout, how many frames of
/// a message delivery or a lifecycle hook it runs, which execution context
/// currently runs a frame on this cell, and which actors it watches.
///
/// It goes with the cell: the node of the actor only finds it while the cell exists.
///
/// Pekko keeps `receiveTimeoutData` in the `ActorCell` itself, so
/// `ActorCell.invoke` reaches no shared table for an actor that never set a
/// receive timeout (`ReceiveTimeout.scala:34`, `ActorCell.scala:568-584`).
///
/// **One writer.** `frames` and `runner_context` are written by the run that
/// has the cell, and by nobody else: a [`CellFrame`](super::CellFrame) is made
/// from the cell, stays on its thread and ends before the run gives the cell
/// back. A plain load and store therefore lose no update. The hand-over of the
/// cell orders the last store of one run before the first load of the next, so
/// the loads of the writer are `Relaxed`. Its stores are `Release` for the
/// contexts that only look, whose loads are `Acquire`.
pub(crate) struct CellActivity {
  receive_timeout_set: AtomicBool,
  frames: AtomicUsize,
  runner_context: AtomicUsize,
  watching: Watching,
}

impl CellActivity {
  pub(crate) const fn new() -> Self {
    Self {
      receive_timeout_set: AtomicBool::new(false),
      frames: AtomicUsize::new(0),
      runner_context: AtomicUsize::new(0),
      watching: Watching::new(),
    }
  }

  /// Returns the actors that the actor watches.
  pub(crate) const fn watching(&self) -> &Watching {
    &self.watching
  }

  /// Records that the actor set a receive timeout. It stays recorded for the
  /// actor's whole life, restarts included, as the setting itself does.
  pub(in super::super) fn note_receive_timeout_set(&self) {
    self.receive_timeout_set.store(true, Ordering::Release);
  }

  /// Returns whether the actor may have receive timeout state to cancel and
  /// check; `false` means it never set one.
  pub(in super::super) fn receive_timeout_set(&self) -> bool {
    self.receive_timeout_set.load(Ordering::Acquire)
  }

  /// Counts one more frame of `context`, which runs the cell, and returns what
  /// [`exit_frame`](Self::exit_frame) puts back. Only that context calls either.
  ///
  /// `context` is the caller's
  /// [`effective_context_id`](crate::kernel::executor::Executor::effective_context_id),
  /// as in [`runs_on`](Self::runs_on): a frame that took the name of the host alone
  /// would not know a caller that only the boundary names (#3952).
  pub(super) fn enter_frame(&self, context: Option<usize>) -> usize {
    let encoded = context.map_or(0, |id| id.saturating_add(1));
    let previous = self.runner_context.load(Ordering::Relaxed);
    self.runner_context.store(encoded, Ordering::Release);
    self.frames.store(self.frames.load(Ordering::Relaxed) + 1, Ordering::Release);
    previous
  }

  pub(super) fn exit_frame(&self, previous: usize) {
    self.frames.store(self.frames.load(Ordering::Relaxed) - 1, Ordering::Release);
    self.runner_context.store(previous, Ordering::Release);
  }

  /// Returns whether a message delivery or a lifecycle hook of the actor is
  /// running.
  pub(crate) fn runs_frame(&self) -> bool {
    self.frames.load(Ordering::Acquire) > 0
  }

  /// Returns whether `context` currently runs a frame on this actor's cell. A
  /// caller without a name counts as the one that does.
  pub(crate) fn runs_on(&self, context: Option<usize>) -> bool {
    if !self.runs_frame() {
      return false;
    }
    match context {
      | Some(id) => self.runner_context.load(Ordering::Acquire) == id.saturating_add(1),
      | None => true,
    }
  }
}
