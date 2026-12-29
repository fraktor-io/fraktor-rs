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

//! Arguments that a delivery controller rejects.

use alloc::string::String;
use core::{error::Error, fmt};

/// Why a delivery controller fails on a value that it was given.
///
/// Supervise a controller with `on_failure::<DeliveryArgumentError>` where Pekko code selects
/// `IllegalArgumentException`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DeliveryArgumentError {
  /// The address of a consumer or a producer has a host. The text says `Consumer` for a producer
  /// too (`ConsumerControllerImpl.scala:228-231`, `ProducerControllerImpl.scala:346-349`).
  NotLocal {
    /// The reference that is not local.
    actor: String,
  },
  /// A request would confirm more than it asks for (`ProducerControllerImpl.scala:105-107`).
  ConfirmedBeyondRequest {
    /// Highest confirmed sequence number.
    confirmed: u64,
    /// Highest requested sequence number.
    through: u64,
  },
  /// No more message can wait for a worker (`WorkPullingProducerControllerImpl.scala:236-239`).
  BufferFull {
    /// Number of messages that wait.
    size: usize,
  },
}

impl fmt::Display for DeliveryArgumentError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::NotLocal { actor } => write!(f, "Consumer [{actor}] should be local."),
      | Self::ConfirmedBeyondRequest { confirmed, through } => {
        write!(f, "requirement failed: confirmedSeqNr [{confirmed}] should be <= requestUpToSeqNr [{through}]")
      },
      | Self::BufferFull { size } => write!(f, "Buffer is full, size [{size}]."),
    }
  }
}

impl Error for DeliveryArgumentError {}
