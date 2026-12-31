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

use fraktor_actor_kernel::kernel::UserValue;
use spin::Mutex;

/// A closure that makes the message of the actor, run at most once.
type Adapt<T> = Box<dyn FnOnce() -> T + Send>;

/// Carries a one-shot adaptation closure to be executed inside
/// [`ActorAdapter`](crate::internal::adapter::actor::ActorAdapter) on the actor's own turn.
///
/// Mirrors Pekko's `AdaptMessage`. One that nobody runs, as after the end of the actor, keeps the
/// panic of its `Drop` inside: the kernel drops a dead letter outside every catcher.
pub(crate) struct AdaptMessage<T> {
  adapt: Mutex<Option<UserValue<Adapt<T>>>>,
}

impl<T> AdaptMessage<T> {
  /// Wraps `adapt` in an envelope to be executed once inside the actor.
  pub(crate) fn new(adapt: impl FnOnce() -> T + Send + 'static) -> Self {
    Self { adapt: Mutex::new(Some(UserValue::new(Box::new(adapt)))) }
  }

  /// Takes the adaptation closure out, leaving the envelope empty.
  pub(crate) fn take(&self) -> Option<Adapt<T>> {
    self.adapt.lock().take().map(UserValue::into_inner)
  }
}
