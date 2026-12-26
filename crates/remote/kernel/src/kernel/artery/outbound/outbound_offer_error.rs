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

//! Why an outbound stream refuses a message (`Association.scala:77-120`).

use core::{error::Error, fmt};

/// Why an outbound stream refuses a message.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OutboundOfferError {
  /// The queue of the stream is full.
  Full,
  /// The stream has just ended and does not start again yet.
  Stopped,
  /// There are no large message destinations (`DisabledQueueWrapper`).
  Disabled,
  /// The association was removed after quarantine (`RemovedQueueWrapper`).
  Removed,
  /// The transport shuts down (`ShuttingDown`).
  ShuttingDown,
}

impl fmt::Display for OutboundOfferError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str(match self {
      | Self::Full => "the outbound queue is full",
      | Self::Stopped => "the outbound stream has just ended",
      | Self::Disabled => "the large message stream is disabled",
      | Self::Removed => "the association was removed after quarantine",
      | Self::ShuttingDown => "the transport shuts down",
    })
  }
}

impl Error for OutboundOfferError {}
