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

//! A behavior that handles its inputs itself.

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;

use crate::{
  behavior::{Behavior, Signal},
  context::ActorContext,
};

/// A behavior that handles messages and signals with its own code.
///
/// Mirrors `org.apache.pekko.actor.typed.ExtensibleBehavior`. Wrap one with
/// [`Behavior::from_extensible`]. The returned behavior may be `same`,
/// `unhandled` or a deferred one; the interpreter resolves it.
pub trait ExtensibleBehavior<T: 'static>: Send + Sync {
  /// Handles `message`, and returns the next behavior.
  ///
  /// # Errors
  ///
  /// Returns [`ActorError`] when message handling fails.
  fn receive(&self, ctx: &mut dyn ActorContext<T>, message: T) -> Result<Behavior<T>, ActorError>;

  /// Handles `signal`, and returns the next behavior.
  ///
  /// # Errors
  ///
  /// Returns [`ActorError`] when signal handling fails.
  fn receive_signal(&self, ctx: &mut dyn ActorContext<T>, signal: &Signal) -> Result<Behavior<T>, ActorError>;
}
