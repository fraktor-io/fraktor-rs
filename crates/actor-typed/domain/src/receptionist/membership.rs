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

//! One actor's service and subscriber membership for one key.

use crate::receptionist::{ReceptionistAction, ReceptionistTransition};

/// One actor incarnation's roles under one service key.
///
/// The two roles are independent. An actor may receive listings for a
/// service that it also provides.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Membership {
  /// The actor appears in listings for the key.
  pub registered: bool,
  /// The actor receives published listings for the key.
  pub subscribed: bool,
}

impl Membership {
  /// Returns whether the actor holds a role under this key, so that its
  /// entry stays in the registry.
  pub const fn holds_a_role(self) -> bool {
    self.registered || self.subscribed
  }

  /// Combines the roles an actor holds under two keys, so that folding the
  /// memberships of all keys gives the roles it holds anywhere, as
  /// `servicesPerActor` and `subscriptionsPerActor` record them
  /// (`LocalReceptionist.scala:72-76`).
  pub const fn merge(self, other: Self) -> Self {
    Self { registered: self.registered || other.registered, subscribed: self.subscribed || other.subscribed }
  }

  /// Returns whether `action` makes the receptionist watch the actor, given
  /// the roles the actor holds under all keys before it.
  ///
  /// Each role has its own watch: Register watches an actor that provides no
  /// service yet (`LocalReceptionist.scala:187-188`), and Subscribe watches
  /// one that subscribes to no key yet (`:225-226`).
  pub const fn needs_watch(self, action: ReceptionistAction) -> bool {
    match action {
      | ReceptionistAction::Register => !self.registered,
      | ReceptionistAction::Subscribe => !self.subscribed,
      | ReceptionistAction::Deregister { .. }
      | ReceptionistAction::ServiceTerminated
      | ReceptionistAction::SubscriberTerminated => false,
    }
  }

  /// Returns whether a deregistration ends the service watch, given the
  /// roles the actor holds under all keys after it: the watch ends with the
  /// last service (`LocalReceptionist.scala:202-203`).
  pub const fn ends_service_watch(self) -> bool {
    !self.registered
  }

  /// Applies one operation to the membership of the named actor and key.
  ///
  /// Mirrors the set updates and changed-key decisions in
  /// `LocalReceptionist.scala:183-253`. Register publishes even for a
  /// duplicate. Deregister is silent only when the service actor has no
  /// registrations. The first reply to Subscribe is sent to its requester.
  /// Each role ends with the termination message of its own watch
  /// (`:240-253`): a stopped service publishes, a stopped subscriber does not.
  pub const fn apply(self, action: ReceptionistAction) -> ReceptionistTransition {
    let (membership, publish) = match action {
      | ReceptionistAction::Register => (Self { registered: true, ..self }, true),
      | ReceptionistAction::Deregister { has_registration: true } => (Self { registered: false, ..self }, true),
      | ReceptionistAction::Deregister { has_registration: false } => (self, false),
      | ReceptionistAction::Subscribe => (Self { subscribed: true, ..self }, false),
      | ReceptionistAction::ServiceTerminated => (Self { registered: false, ..self }, self.registered),
      | ReceptionistAction::SubscriberTerminated => (Self { subscribed: false, ..self }, false),
    };
    ReceptionistTransition { membership, publish }
  }
}
