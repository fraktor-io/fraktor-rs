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

//! States that a producer controller cannot go on from.

use alloc::vec::Vec;
use core::{error::Error, fmt};

/// Why a producer controller fails on a message that it did not ask for, or on its durable queue.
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
  /// The durable queue has stopped (`ProducerControllerImpl.scala:314-315, 839-840`).
  DurableQueueTerminated,
  /// A chunk has to be stored again together with the first chunk of its message, which the
  /// controller does not keep any more (`ProducerControllerImpl.scala:606-611`).
  FirstChunkNotFound {
    /// Sequence numbers of the messages that the controller keeps.
    unconfirmed: Vec<u64>,
  },
  /// A work pulling producer controller got a message that it did not ask for
  /// (`WorkPullingProducerControllerImpl.scala:313-314`).
  NotRequested,
  /// A work pulling producer controller does not know for which worker a message was stored
  /// (`WorkPullingProducerControllerImpl.scala:327-328`).
  NoPreselectedWorker {
    /// Sequence number of the message in the durable queue.
    seq_nr: u64,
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
      | Self::DurableQueueTerminated => f.write_str("DurableQueue was unexpectedly terminated."),
      | Self::FirstChunkNotFound { unconfirmed } => {
        write!(f, "First chunk not found in unconfirmed: {unconfirmed:?}")
      },
      | Self::NotRequested => f.write_str("Unexpected message, wasn't requested nor unstashed."),
      | Self::NoPreselectedWorker { seq_nr } => write!(f, "Expected preselected worker for seqNr [{seq_nr}]."),
    }
  }
}

impl Error for DeliveryStateError {}
