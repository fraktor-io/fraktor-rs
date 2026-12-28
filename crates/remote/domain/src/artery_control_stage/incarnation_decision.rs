// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Incarnation seen by a push (SystemMessageDelivery.scala:246-254).

use super::IncarnationStep;

/// Compares the incarnation that the stage saw last with the one of the association. `numbered` tells
/// whether the stage has given out a sequence number since it started or was cleared.
#[must_use]
pub const fn incarnation_step(numbered: bool, observed: u32, current: u32) -> IncarnationStep {
  if !numbered {
    IncarnationStep::Adopt
  } else if observed == current {
    IncarnationStep::Keep
  } else {
    IncarnationStep::Clear
  }
}
