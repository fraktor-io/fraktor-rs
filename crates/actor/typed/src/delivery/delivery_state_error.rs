// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Messages that a producer controller cannot take in its state.

use core::{error::Error, fmt};

/// Why a producer controller fails on a message that it did not ask for.
///
/// Supervise a controller with `on_failure::<DeliveryStateError>` where Pekko code selects
/// `IllegalStateException`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DeliveryStateError {
  /// Chunks of the previous message are not sent yet (`ProducerControllerImpl.scala:457-461`).
  ChunksRemaining {
    /// Number of chunks that are not sent yet.
    remaining: usize,
  },
  /// The consumer controller has not asked for a message (`ProducerControllerImpl.scala:449-455`).
  NoDemand {
    /// Whether the producer has an open request.
    requested: bool,
    /// Highest requested sequence number.
    through: u64,
    /// Sequence number that the message would have.
    current: u64,
  },
}

impl fmt::Display for DeliveryStateError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::ChunksRemaining { remaining } => {
        write!(f, "Received unexpected message before sending remaining [{remaining}] chunks.")
      },
      | Self::NoDemand { requested, through, current } => write!(
        f,
        "Unexpected Msg when no demand, requested {requested}, requestedSeqNr {through}, currentSeqNr {current}"
      ),
    }
  }
}

impl Error for DeliveryStateError {}
