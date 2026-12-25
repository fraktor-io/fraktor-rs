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

use crate::kernel::execution_host;

/// What one actor's cell and its executor entry share without the executor's
/// lock: whether the actor ever set a receive timeout, how many frames of
/// a message delivery or a lifecycle hook it runs, and which execution context
/// currently runs a frame on this cell.
///
/// Pekko keeps `receiveTimeoutData` in the `ActorCell` itself, so
/// `ActorCell.invoke` reaches no shared table for an actor that never set a
/// receive timeout (`ReceiveTimeout.scala:34`, `ActorCell.scala:568-584`).
pub(in super::super) struct CellActivity {
  receive_timeout_set: AtomicBool,
  frames: AtomicUsize,
  runner_context: AtomicUsize,
}

impl CellActivity {
  pub(in super::super) const fn new() -> Self {
    Self {
      receive_timeout_set: AtomicBool::new(false),
      frames: AtomicUsize::new(0),
      runner_context: AtomicUsize::new(0),
    }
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

  pub(in super::super) fn enter_frame(&self) -> usize {
    let encoded = execution_host::context_id().map_or(0, |id| id.saturating_add(1));
    let previous = self.runner_context.swap(encoded, Ordering::AcqRel);
    self.frames.fetch_add(1, Ordering::AcqRel);
    previous
  }

  pub(in super::super) fn exit_frame(&self, previous: usize) {
    self.frames.fetch_sub(1, Ordering::AcqRel);
    self.runner_context.store(previous, Ordering::Release);
  }

  /// Returns whether a message delivery or a lifecycle hook of the actor is
  /// running.
  pub(in super::super) fn runs_frame(&self) -> bool {
    self.frames.load(Ordering::Acquire) > 0
  }

  /// Returns whether `context` currently runs a frame on this actor's cell.
  pub(in super::super) fn runs_on(&self, context: Option<usize>) -> bool {
    if self.frames.load(Ordering::Acquire) == 0 {
      return false;
    }
    match context {
      | Some(id) => self.runner_context.load(Ordering::Acquire) == id.saturating_add(1),
      | None => true,
    }
  }
}
