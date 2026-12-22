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

//! An actor whose log carries a diagnostic context for each message.

use crate::kernel::actor::logging::{empty_mdc, LogPublisher, Mdc};
use crate::kernel::actor::Actor;
use crate::kernel::message::Message;

/// An actor whose log carries the diagnostic context of the message it is
/// handling.
///
/// Mirrors `org.apache.pekko.actor.DiagnosticActorLogging`. Before each
/// message the system installs [`mdc`](Self::mdc) of that message on
/// [`log`](Self::log), and it clears the context once the behaviour has
/// returned, also when the delivery failed. A behaviour that `push_behavior`
/// or `change_behavior` installed runs inside the same context, as Pekko wraps
/// the head of the behaviour stack. The lifecycle hooks are not wrapped, so a
/// log in `pre_start` or `post_stop` carries the empty context.
///
/// Rust has no mixin that overrides `aroundReceive`, so the actor is created
/// with [`Props::diagnostic`](crate::kernel::actor::Props::diagnostic), which
/// hands the factory the actor's log. The log publishes on the system's event
/// stream with the actor's path as its source, as Pekko's `Logging(this)` does.
/// Subscribers can read the concrete actor type through
/// [`LogEvent::actor_log_class`](crate::kernel::actor::logging::LogEvent::actor_log_class).
pub trait DiagnosticActorLogging: Actor {
  /// Returns the log the diagnostic context is installed on.
  ///
  /// Mirrors `DiagnosticActorLogging.log`. Return the log the factory of
  /// [`Props::diagnostic`](crate::kernel::actor::Props::diagnostic) handed
  /// over.
  fn log(&mut self) -> &mut LogPublisher;

  /// Returns the diagnostic context for `current_message`.
  ///
  /// Mirrors `DiagnosticActorLogging.mdc(currentMessage)`. The system calls it
  /// once before each message, so it may count or otherwise change the actor.
  /// The default is the empty context.
  fn mdc(&mut self, _current_message: &Message) -> Mdc {
    empty_mdc()
  }
}
