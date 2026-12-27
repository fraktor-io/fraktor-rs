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

//! Consequences of a full typed stash (StashManagement.scala:54-72).

use super::TypedStashOverflowStrategy;

/// What the host must do with a command that did not fit.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TypedStashOverflowOutcome {
  /// Warn with the command type and publish a dropped event.
  DropAndPublish,
  /// Raise the stash overflow error through actor supervision.
  FailActor,
}

/// Decides the outcome of one failed stash admission.
#[must_use]
pub const fn decide_typed_stash_overflow(strategy: TypedStashOverflowStrategy) -> TypedStashOverflowOutcome {
  if strategy.stops_actor() {
    TypedStashOverflowOutcome::FailActor
  } else {
    TypedStashOverflowOutcome::DropAndPublish
  }
}
