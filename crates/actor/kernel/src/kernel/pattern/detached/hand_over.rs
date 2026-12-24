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

//! The moment a poll hands the next one to its dispatcher.

use portable_atomic::{AtomicU8, Ordering};

use crate::kernel::execution_host::context_id;

const OPEN: u8 = 0;
const RETURNED: u8 = 1;
const CLOSED: u8 = 2;

/// Finds out whether a dispatcher runs a task in place, on the stack of the poll
/// that hands it over.
///
/// A dispatcher without threads does (`CallingThreadDispatcher.scala:248`). The
/// task then goes back to that poll, which runs it as its next turn, so that a
/// future that wakes itself does not deepen the stack with each poll.
///
/// A host that cannot tell its contexts apart ([`context_id`] is `None`) may also
/// give back a task that another thread of the dispatcher runs before the hand-over
/// ends. The next poll then runs on the thread that hands it over. It is still one
/// poll, and none is lost.
pub(super) struct HandOver {
  context: Option<usize>,
  state: AtomicU8,
}

impl HandOver {
  /// The hand-over that the calling context begins.
  pub(super) fn begin() -> Self {
    Self { context: context_id(), state: AtomicU8::new(OPEN) }
  }

  /// Gives the task back to the poll that hands it over, and returns whether
  /// that poll takes it: the task runs in the same context while the hand-over
  /// still goes on.
  pub(super) fn give_back(&self) -> bool {
    self.context == context_id()
      && self.state.compare_exchange(OPEN, RETURNED, Ordering::AcqRel, Ordering::Acquire).is_ok()
  }

  /// Ends the hand-over, and returns whether the task came back.
  pub(super) fn end(&self) -> bool {
    self.state.swap(CLOSED, Ordering::AcqRel) == RETURNED
  }
}
