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

/// Failure returned when issuing a delivery or restoring an invalid delivery snapshot.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DeliveryError {
  /// The unconfirmed delivery count has reached the configured `max_unconfirmed` cap.
  MaxUnconfirmedExceeded {
    /// Configured maximum number of unconfirmed deliveries.
    max_unconfirmed: u64,
  },
  /// Monotonic 64-bit delivery identifiers are exhausted.
  DeliveryIdExhausted,
  /// A delivery snapshot violated delivery-id bounds, uniqueness, or the unconfirmed cap.
  InvalidSnapshot,
}

impl fmt::Display for DeliveryError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::MaxUnconfirmedExceeded { max_unconfirmed } => {
        write!(f, "max unconfirmed deliveries exceeded: {max_unconfirmed}")
      },
      | Self::DeliveryIdExhausted => write!(f, "delivery id space exhausted"),
      | Self::InvalidSnapshot => write!(f, "invalid at-least-once delivery snapshot"),
    }
  }
}

impl Error for DeliveryError {}
