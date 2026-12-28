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

//! What a fisher decides about a message while a probe fishes.

/// What [`TestProbe::fish_for_message`](crate::test_probe::TestProbe::fish_for_message)
/// does with the message its fisher has just seen.
///
/// Mirrors `org.apache.pekko.actor.testkit.typed.FishingOutcome`, with the
/// values of `scaladsl.FishingOutcomes`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FishingOutcome {
  /// Collects the message and goes on with the next one.
  ///
  /// Mirrors `FishingOutcomes.continue`.
  Continue,
  /// Drops the message and goes on with the next one.
  ///
  /// Mirrors `FishingOutcomes.continueAndIgnore`.
  ContinueAndIgnore,
  /// Collects the message and returns every message collected so far.
  ///
  /// Mirrors `FishingOutcomes.complete`.
  Complete,
  /// Fails the fishing with this error.
  ///
  /// Mirrors `FishingOutcomes.fail(message)`.
  Fail(String),
}
