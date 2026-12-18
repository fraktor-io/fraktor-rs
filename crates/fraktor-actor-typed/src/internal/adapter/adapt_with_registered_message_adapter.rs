// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Envelope carrying a message sent to the shared `message_adapter` reference.

use alloc::boxed::Box;
use core::any::Any;

use spin::Mutex;

/// Carries a boxed message sent through the shared `message_adapter`
/// reference so [`ActorAdapter`](crate::internal::adapter::actor::ActorAdapter) can look up
/// the registered adapter by concrete `TypeId` on the actor's own turn.
///
/// Mirrors Pekko's `AdaptWithRegisteredMessageAdapter`.
pub(crate) struct AdaptWithRegisteredMessageAdapter {
  message: Mutex<Option<Box<dyn Any + Send>>>,
}

impl AdaptWithRegisteredMessageAdapter {
  /// Wraps `message` in an envelope.
  pub(crate) fn new(message: Box<dyn Any + Send>) -> Self {
    Self { message: Mutex::new(Some(message)) }
  }

  /// Takes the boxed message out, leaving the envelope empty.
  pub(crate) fn take(&self) -> Option<Box<dyn Any + Send>> {
    self.message.lock().take()
  }
}
