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

//! The refusals of the stream queues.

use core::{error::Error, fmt};

/// Why a queue between a stream and its surroundings refuses a call.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum QueueError {
  /// The bounded queue was already completed, failed, or cancelled
  /// (`BoundedSourceQueue.scala:135,144`).
  AlreadyCompleted,
  /// An offer arrived while the previous one waits for room (`QueueSource.scala:172-174`).
  PreviousOfferPending,
  /// All permitted pulls of a sink queue wait for an element (`Sinks.scala:317-320`).
  TooManyConcurrentPulls {
    /// The number of pulls that may wait at the same time.
    max: usize,
  },
}

impl fmt::Display for QueueError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::AlreadyCompleted => f.write_str("The queue has already been completed."),
      | Self::PreviousOfferPending => {
        f.write_str("You have to wait for previous offer to be resolved to send another request")
      },
      | Self::TooManyConcurrentPulls { max } => write!(
        f,
        "Too many concurrent pulls. Specified maximum is {max}. You have to wait for one previous future to be \
         resolved to send another request"
      ),
    }
  }
}

impl Error for QueueError {}
