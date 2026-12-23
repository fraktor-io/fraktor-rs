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

//! Where an element of a `PartitionHub` goes (`Hub.scala:1212-1236,1353-1357`).

/// Outcome of the choice of the partitioner for one element.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PartitionRoute {
  /// The element is dropped.
  Discard,
  /// The element is queued for this consumer.
  Deliver(usize),
  /// The partitioner made this id up, which fails the hub.
  Unknown(usize),
}

impl PartitionRoute {
  /// Judges the consumer that the partitioner chose, or `None` when it dropped the element.
  ///
  /// `offered` tells whether that consumer was in the list given to the partitioner, and `attached`
  /// whether it is still there. The element of a consumer that has left meanwhile goes with it.
  #[must_use]
  pub const fn judge(chosen: Option<usize>, offered: bool, attached: bool) -> Self {
    match chosen {
      | None => Self::Discard,
      | Some(id) if !offered => Self::Unknown(id),
      | Some(id) if attached => Self::Deliver(id),
      | Some(_) => Self::Discard,
    }
  }
}
