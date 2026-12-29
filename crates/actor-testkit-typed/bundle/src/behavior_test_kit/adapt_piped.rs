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

//! Marker envelope for the results `ActorContext::pipe_to_self` pipes.

use std::any::Any;

use fraktor_actor_typed_kernel::context::PipedAdaptation;

/// Envelope queued in a `StubbedActorContext`'s self inbox, holding the
/// unrun function applied to a piped result, for `BehaviorTestKit::run_one`
/// to run.
///
/// Mirrors the `AdaptMessage` that `BehaviorTestKitImpl.scala:232` adapts
/// when the message is run.
pub(crate) struct AdaptPiped {
  adapt: PipedAdaptation<Box<dyn Any + Send>>,
}

impl AdaptPiped {
  /// Creates an envelope that adapts with `adapt` when it is run.
  pub(crate) fn new(adapt: PipedAdaptation<Box<dyn Any + Send>>) -> Self {
    Self { adapt }
  }

  /// Runs the function and returns the message it adapted.
  pub(crate) fn adapt(self) -> Box<dyn Any + Send> {
    (self.adapt)()
  }
}
