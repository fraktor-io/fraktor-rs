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

//! Pure decisions for who runs the tasks of a queue when its runtime ends first.

use super::QueueLeaveDecision;

/// Whether a thread outside the runtime can take a queue over from its workers.
///
/// Pekko's executor never loses its threads before its shutdown. The workers of a
/// queue may depend on a runtime that somebody else ends, so one thread that does
/// not depend on it takes their place, once.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum QueueRescue {
  /// The queue ends with its workers, which do not depend on a runtime.
  Never,
  /// The workers run the tasks, and a thread can take their place.
  Ready,
  /// The runtime has ended. The workers leave together once no task runs.
  Retiring,
  /// The one thread has been asked for.
  Reserved,
}

impl QueueRescue {
  /// Notes the end of the runtime. A closed queue goes on, because its workers
  /// still run what it has taken, and so does one that a thread has taken over.
  #[must_use]
  pub const fn retire(self, closed: bool) -> Self {
    match self {
      | Self::Ready if !closed => Self::Retiring,
      | other => other,
    }
  }

  /// Whether the entered workers can leave. A running task may need another
  /// worker to run a later task, even after the executor closes.
  #[must_use]
  pub const fn retires_workers(self, running: usize) -> bool {
    matches!(self, Self::Retiring) && running == 0
  }

  /// Whether the one thread has been asked for.
  #[must_use]
  pub const fn is_reserved(self) -> bool {
    matches!(self, Self::Reserved)
  }

  /// Decides what a worker does that leaves the queue to `others` workers, while
  /// `waiting` tasks are in it.
  ///
  /// A closed queue gives up no task that it has taken (`Dispatcher.scala:135-139`,
  /// `ExecutorService.shutdown`), so it is rescued as well while a task waits.
  #[must_use]
  pub const fn leave(self, others: usize, closed: bool, waiting: usize) -> QueueLeaveDecision {
    if others > 0 {
      return QueueLeaveDecision::LeaveToOthers;
    }
    match self {
      | Self::Ready | Self::Retiring if !closed || waiting > 0 => QueueLeaveDecision::Rescue,
      | _ => QueueLeaveDecision::Close,
    }
  }
}
