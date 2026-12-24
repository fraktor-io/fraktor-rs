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

//! Unregistration message for [`EventStreamUnsubscriber`](super::EventStreamUnsubscriber).

use crate::kernel::actor::actor_ref::ActorRef;

/// Tells [`EventStreamUnsubscriber`](super::EventStreamUnsubscriber) to check
/// whether `actor` still holds any subscriptions and unwatch it if none remain.
///
/// Mirrors
/// `org.apache.pekko.event.EventStreamUnsubscriber.UnregisterIfNoMoreSubscribedChannels`
/// (`event/EventStreamUnsubscriber.scala:82`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct UnregisterIfNoMoreSubscribedChannels {
  actor: ActorRef,
}

impl UnregisterIfNoMoreSubscribedChannels {
  /// Creates an unregistration check command for `actor`.
  pub(crate) fn new(actor: ActorRef) -> Self {
    Self { actor }
  }

  /// Returns the actor whose remaining subscriptions should be checked.
  pub(crate) fn actor(&self) -> &ActorRef {
    &self.actor
  }
}
