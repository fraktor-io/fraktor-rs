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

//! Registration message for [`EventStreamUnsubscriber`](super::EventStreamUnsubscriber).

use crate::kernel::actor::actor_ref::ActorRef;

/// Tells [`EventStreamUnsubscriber`](super::EventStreamUnsubscriber) to watch
/// `actor` so it is unsubscribed from the event stream upon termination.
///
/// Mirrors `org.apache.pekko.event.EventStreamUnsubscriber.Register`
/// (`event/EventStreamUnsubscriber.scala:80`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Register {
  actor: ActorRef,
}

impl Register {
  /// Creates a registration command for `actor`.
  pub(crate) fn new(actor: ActorRef) -> Self {
    Self { actor }
  }

  /// Returns the subscribed actor to watch.
  pub(crate) fn actor(&self) -> &ActorRef {
    &self.actor
  }
}
