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

//! Errors returned by [`crate::delivery::AtLeastOnceDelivery`].

use core::{error::Error, fmt};

/// Failure returned when issuing a delivery.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeliveryError {
  /// The unconfirmed delivery count has reached the configured `max_unconfirmed` cap.
  MaxUnconfirmedExceeded {
    /// Configured maximum number of unconfirmed deliveries.
    max_unconfirmed: u64,
  },
  /// Monotonic 64-bit delivery identifiers are exhausted.
  DeliveryIdExhausted,
  /// The destination is an actor selection with a wildcard, which has no single confirmation.
  WildcardSelection,
  /// The destination is an actor selection whose text is no actor path.
  MalformedSelection,
}

impl fmt::Display for DeliveryError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::MaxUnconfirmedExceeded { max_unconfirmed } => {
        write!(f, "Too many unconfirmed messages, maximum allowed is [{max_unconfirmed}]")
      },
      | Self::DeliveryIdExhausted => write!(f, "delivery id space exhausted"),
      // `AtLeastOnceDelivery.scala:295-299`, with the prefix of `require`.
      | Self::WildcardSelection => f.write_str(
        "requirement failed: Delivering to wildcard actor selections is not supported by AtLeastOnceDelivery. \
         Introduce an mediator Actor which this AtLeastOnceDelivery Actor will deliver the messages to,\
         and will handle the logic of fan-out and collecting individual confirmations, until it can signal \
         confirmation back to this Actor.",
      ),
      | Self::MalformedSelection => f.write_str("the actor selection is no actor path"),
    }
  }
}

impl Error for DeliveryError {}
