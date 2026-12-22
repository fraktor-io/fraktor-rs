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

//! A receive that handles only the messages it is defined at.

use core::any::Any;

use crate::kernel::actor::ActorContext;
use crate::kernel::message::Message;

/// A partial receive: it handles the messages it is defined at.
///
/// Mirrors `org.apache.pekko.actor.Actor.Receive`, which is
/// `PartialFunction[Any, Unit]`. An actor runs one through
/// [`receive`](Self::receive), which is the `applyOrElse(msg, unhandled)`
/// that Pekko's `Actor.aroundReceive` performs.
pub trait Receive: Any + Send {
  /// Returns whether this receive handles `message`.
  ///
  /// Mirrors `PartialFunction.isDefinedAt`.
  fn is_defined_at(&self, context: &ActorContext<'_>, message: &Message) -> bool;

  /// Handles `message`, which this receive is defined at.
  ///
  /// Mirrors `PartialFunction.apply`.
  fn apply(&mut self, context: &mut ActorContext<'_>, message: Message);

  /// Handles `message` when this receive is defined at it, and otherwise
  /// reports it as unhandled.
  ///
  /// Mirrors `receive.applyOrElse(msg, unhandled)` in `Actor.aroundReceive`.
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) {
    if self.is_defined_at(context, &message) {
      self.apply(context, message);
    } else {
      context.unhandled(message);
    }
  }
}
