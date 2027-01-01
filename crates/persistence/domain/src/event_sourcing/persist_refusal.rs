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

//! Why a classic persistent actor may not persist its next events.

/// The reason why `persist` or `persistAll` takes no events.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PersistRefusal {
  /// The actor still replays its events, or has stopped (`Eventsourced.scala:404,424,454,472`).
  DuringReplay,
  /// The sequence number of the last event would be above `u64::MAX`.
  SequenceNrOverflow,
}
