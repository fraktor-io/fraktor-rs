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

//! Envelope that runs an adaptation closure inside the owning typed actor.

use alloc::boxed::Box;

use spin::Mutex;

/// Carries a one-shot adaptation closure to be executed inside
/// [`ActorAdapter`](crate::internal::adapter::actor::ActorAdapter) on the actor's own turn.
///
/// Mirrors Pekko's `AdaptMessage`.
pub(crate) struct AdaptMessage<T> {
  adapt: Mutex<Option<Box<dyn FnOnce() -> T + Send>>>,
}

impl<T> AdaptMessage<T> {
  /// Wraps `adapt` in an envelope to be executed once inside the actor.
  pub(crate) fn new(adapt: impl FnOnce() -> T + Send + 'static) -> Self {
    Self { adapt: Mutex::new(Some(Box::new(adapt))) }
  }

  /// Takes the adaptation closure out, leaving the envelope empty.
  pub(crate) fn take(&self) -> Option<Box<dyn FnOnce() -> T + Send>> {
    self.adapt.lock().take()
  }
}
