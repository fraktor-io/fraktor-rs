// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Marker envelope for messages delivered through `ActorContext::message_adapter`.

use std::any::{Any, TypeId};

/// Envelope queued in a `StubbedActorContext`'s self inbox for adaptation
/// during `BehaviorTestKit::run_one`.
///
/// Mirrors `AdaptWithRegisteredMessageAdapter` in `BehaviorTestKitImpl.scala`.
pub(crate) struct AdaptRegistered {
  message_type: TypeId,
  payload: Box<dyn Any + Send>,
}

impl AdaptRegistered {
  /// Creates a new envelope for `payload` whose concrete type is
  /// `message_type`.
  pub(crate) fn new(message_type: TypeId, payload: Box<dyn Any + Send>) -> Self {
    Self { message_type, payload }
  }

  /// Splits the envelope into its `(TypeId, payload)` pair.
  pub(crate) fn into_parts(self) -> (TypeId, Box<dyn Any + Send>) {
    (self.message_type, self.payload)
  }
}
