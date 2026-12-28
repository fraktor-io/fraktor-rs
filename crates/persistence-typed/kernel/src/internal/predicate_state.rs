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

//! Which state the snapshot predicate of a write sees.

/// Pekko asks `snapshotWhen` with another state for `Effect.persist(event)` than for
/// `Effect.persist(events)` (`Running.scala:573,617-618`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PredicateState {
  /// The state after the event: a single event.
  AfterEvent,
  /// The state before the event: a batch, also one of a single event.
  BeforeEvent,
}
