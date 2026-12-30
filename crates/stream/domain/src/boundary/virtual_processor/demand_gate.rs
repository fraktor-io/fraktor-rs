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

//! The demand of a subscriber whose `onSubscribe` still runs (`WrappedSubscription`,
//! `StreamLayout.scala:387-445`).

/// Holds the demand back until the subscriber has returned from `onSubscribe`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DemandGate {
  /// The sum of the demand that waits.
  Buffering(i64),
  /// Each request goes to the publisher.
  PassThrough,
}

impl DemandGate {
  /// A closed gate without demand (`NoBufferedDemand`).
  #[must_use]
  pub const fn new() -> Self {
    Self::Buffering(0)
  }

  /// Takes a request for `n` elements and returns how many to request from the publisher now, or 0.
  ///
  /// The sum wraps around at [`i64::MAX`], as it does in Pekko (`StreamLayout.scala:436`).
  #[must_use]
  pub const fn request(self, n: i64) -> (Self, i64) {
    match self {
      | Self::PassThrough => (self, n),
      | Self::Buffering(demand) => (Self::Buffering(demand.wrapping_add(n)), 0),
    }
  }

  /// Opens the gate and returns how many elements to request from the publisher now, or 0
  /// (`StreamLayout.scala:406-409`).
  #[must_use]
  pub const fn open(self) -> (Self, i64) {
    match self {
      | Self::Buffering(demand) if demand > 0 => (Self::PassThrough, demand),
      | Self::Buffering(_) | Self::PassThrough => (Self::PassThrough, 0),
    }
  }
}

impl Default for DemandGate {
  fn default() -> Self {
    Self::new()
  }
}
