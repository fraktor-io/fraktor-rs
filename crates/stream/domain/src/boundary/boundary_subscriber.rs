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

//! Who subscribes to a publisher at the boundary of an island (`ActorGraphInterpreter.scala:182`).

/// The subscriber of a publisher that a materialized stream reads from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BoundarySubscriber {
  /// The input of an island. The actor of the island ends the subscription when it stops
  /// (`ActorGraphInterpreter.scala:1063-1081`).
  Island,
  /// A sink without an island. Only the materializer ends its subscription.
  Direct,
}

impl BoundarySubscriber {
  /// Returns whether the subscription takes place. `shut_down` tells whether the materializer has shut down.
  ///
  /// An island subscribes in the `preStart` of its logic and does not ask for the materializer
  /// (`ActorGraphInterpreter.scala:182`).
  #[must_use]
  pub const fn may_subscribe(self, shut_down: bool) -> bool {
    match self {
      | Self::Island => true,
      | Self::Direct => !shut_down,
    }
  }
}
