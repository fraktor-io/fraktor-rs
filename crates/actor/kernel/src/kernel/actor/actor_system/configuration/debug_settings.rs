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

//! The actor debug settings of an actor system.

use crate::kernel::actor::setup::Setup;

/// The values under `pekko.actor.debug` that an actor system reads.
///
/// Mirrors the actor debug flags of Pekko's `ActorSystem.Settings`
/// (`pekko.actor.debug.receive`, `autoreceive`, `lifecycle`, `fsm`,
/// `event-stream`, `unhandled` and `router-misconfiguration` in
/// `reference.conf:778-805`). The port has no
/// configuration layer for them, so the values are handed in as a typed
/// setup value and placed in the system's setup, where
/// [`ActorSystem::with_setup`](crate::kernel::actor::actor_system::ActorSystem::with_setup)
/// reads them before any actor starts.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct DebugSettings {
  receive: bool,
  autoreceive: bool,
  lifecycle: bool,
  event_stream: bool,
  fsm: bool,
  unhandled: bool,
  router_misconfiguration: bool,
}

impl Setup for DebugSettings {}

impl DebugSettings {
  /// Returns the settings Pekko's `reference.conf` gives by default:
  /// `pekko.actor.debug.receive`, `autoreceive`, `lifecycle`, `fsm`,
  /// `event-stream`, `unhandled` and `router-misconfiguration` are `off`.
  pub const fn defaults() -> Self {
    Self {
      receive: false,
      autoreceive: false,
      lifecycle: false,
      event_stream: false,
      fsm: false,
      unhandled: false,
      router_misconfiguration: false,
    }
  }

  /// Returns a copy of these settings with `pekko.actor.debug.receive` set to
  /// `enabled`.
  ///
  /// Mirrors `Settings.AddLoggingReceive`, which decides whether
  /// `LoggingReceive` decorates a receive. The decorated receive logs at the
  /// debug level by default, which the event stream admits only when
  /// `pekko.loglevel` is `DEBUG`
  /// ([`LoggingSettings`](super::LoggingSettings)).
  #[must_use]
  pub const fn with_receive(mut self, enabled: bool) -> Self {
    self.receive = enabled;
    self
  }

  /// Returns whether `pekko.actor.debug.receive` is enabled.
  pub const fn receive(&self) -> bool {
    self.receive
  }

  /// Returns a copy of these settings with `pekko.actor.debug.autoreceive`
  /// set to `enabled`.
  ///
  /// Mirrors `Settings.DebugAutoReceive`, which logs each auto-received
  /// message such as `PoisonPill` and `Kill`.
  #[must_use]
  pub const fn with_autoreceive(mut self, enabled: bool) -> Self {
    self.autoreceive = enabled;
    self
  }

  /// Returns whether `pekko.actor.debug.autoreceive` is enabled.
  pub const fn autoreceive(&self) -> bool {
    self.autoreceive
  }

  /// Returns a copy of these settings with `pekko.actor.debug.lifecycle`
  /// set to `enabled`.
  #[must_use]
  pub const fn with_lifecycle(mut self, enabled: bool) -> Self {
    self.lifecycle = enabled;
    self
  }

  /// Returns whether `pekko.actor.debug.lifecycle` is enabled.
  pub const fn lifecycle(&self) -> bool {
    self.lifecycle
  }

  /// Returns a copy of these settings with `pekko.actor.debug.event-stream`
  /// set to `enabled`.
  ///
  /// The system reads it when it builds its event stream, as Pekko's
  /// `new EventStream(this, DebugEventStream)` does: with the flag on, the
  /// stream publishes a debug event for each subscription, each removal, and
  /// each watch and unwatch of its unsubscriber.
  #[must_use]
  pub const fn with_event_stream(mut self, enabled: bool) -> Self {
    self.event_stream = enabled;
    self
  }

  /// Returns whether `pekko.actor.debug.event-stream` is enabled.
  pub const fn event_stream(&self) -> bool {
    self.event_stream
  }

  /// Returns a copy of these settings with `pekko.actor.debug.fsm` set to
  /// `enabled`.
  ///
  /// Mirrors `Settings.FsmDebugEvent`, which a `LoggingFSM` reads as its
  /// `debugEvent`: with the flag on, a machine built with
  /// [`Fsm::enable_logging_fsm`](crate::kernel::actor::fsm::Fsm::enable_logging_fsm)
  /// logs each event it processes, each transition, and each timer it
  /// sets or cancels at the debug level. A plain machine logs nothing.
  #[must_use]
  pub const fn with_fsm(mut self, enabled: bool) -> Self {
    self.fsm = enabled;
    self
  }

  /// Returns whether `pekko.actor.debug.fsm` is enabled.
  pub const fn fsm(&self) -> bool {
    self.fsm
  }

  /// Returns a copy of these settings with `pekko.actor.debug.unhandled` set
  /// to `enabled`.
  ///
  /// Mirrors `Settings.DebugUnhandledMessage`, which
  /// `LoggingBus.startDefaultLoggers` reads (`event/Logging.scala:164-173`):
  /// with the flag on, each message that an actor leaves unhandled is
  /// published as a debug event that names the sender, the message and the
  /// recipient.
  #[must_use]
  pub const fn with_unhandled(mut self, enabled: bool) -> Self {
    self.unhandled = enabled;
    self
  }

  /// Returns whether `pekko.actor.debug.unhandled` is enabled.
  pub const fn unhandled(&self) -> bool {
    self.unhandled
  }

  /// Returns a copy of these settings with
  /// `pekko.actor.debug.router-misconfiguration` set to `enabled`.
  ///
  /// Mirrors `Settings.DebugRouterMisconfiguration`, which
  /// `LocalActorRefProvider.actorOf` reads (`ActorRefProvider.scala:677-685`):
  /// with the flag on, an actor whose `Props` name no router although the
  /// deployment of its path does is created as before, and a warning says so.
  #[must_use]
  pub const fn with_router_misconfiguration(mut self, enabled: bool) -> Self {
    self.router_misconfiguration = enabled;
    self
  }

  /// Returns whether `pekko.actor.debug.router-misconfiguration` is enabled.
  pub const fn router_misconfiguration(&self) -> bool {
    self.router_misconfiguration
  }
}
