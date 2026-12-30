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

//! The states of the processor and their transitions (`StreamLayout.scala:74-130`).

use super::{ElementArrival, EndArrival, Establishment, SubscriberArrival, SubscriptionArrival};

/// The kind of value that the atomic reference of Pekko's `VirtualProcessor` holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VirtualProcessorPhase {
  /// `null`: nobody has come.
  Vacant,
  /// `Subscriber`: the publisher is missing.
  SubscriberWaits,
  /// `Subscription`: the subscriber is missing.
  SubscriptionWaits,
  /// `Publisher`: the publisher has ended, and the subscriber is missing.
  EndWaits,
  /// `Establishing`: the subscriber handles its `onSubscribe`.
  Establishing,
  /// `Establishing` with a buffered completion or failure.
  EstablishingEnded,
  /// `Both`: the two sides are connected.
  Both,
  /// `Inert`: the stream has ended for the subscriber.
  Inert,
}

impl VirtualProcessorPhase {
  /// A subscriber arrives (`StreamLayout.scala:138-159`).
  #[must_use]
  pub const fn subscribe(self) -> (Self, SubscriberArrival) {
    match self {
      | Self::Vacant => (Self::SubscriberWaits, SubscriberArrival::Keep),
      | Self::SubscriptionWaits => (Self::Establishing, SubscriberArrival::Establish),
      | Self::EndWaits => (Self::Inert, SubscriberArrival::End),
      | Self::SubscriberWaits | Self::Establishing | Self::EstablishingEnded | Self::Both | Self::Inert => {
        (self, SubscriberArrival::Reject)
      },
    }
  }

  /// A subscription arrives (`StreamLayout.scala:168-198`).
  #[must_use]
  pub const fn on_subscribe(self) -> (Self, SubscriptionArrival) {
    match self {
      | Self::Vacant => (Self::SubscriptionWaits, SubscriptionArrival::Keep),
      | Self::SubscriberWaits => (Self::Establishing, SubscriptionArrival::Establish),
      | Self::SubscriptionWaits
      | Self::EndWaits
      | Self::Establishing
      | Self::EstablishingEnded
      | Self::Both
      | Self::Inert => (self, SubscriptionArrival::Cancel),
    }
  }

  /// The `onSubscribe` of the subscriber has returned (`StreamLayout.scala:213-246`).
  ///
  /// The processor stays in its phase until the subscriber has got the end that waits
  /// (`StreamLayout.scala:229-230,236-237`). [`Self::Inert`] follows then.
  #[must_use]
  pub const fn established(self) -> (Self, Establishment) {
    match self {
      | Self::Establishing => (Self::Both, Establishment::Open),
      | Self::EstablishingEnded => (Self::EstablishingEnded, Establishment::End),
      | Self::Vacant | Self::SubscriberWaits | Self::SubscriptionWaits | Self::EndWaits | Self::Both | Self::Inert => {
        (self, Establishment::Cancel)
      },
    }
  }

  /// The publisher completes or fails (`StreamLayout.scala:256-323`).
  #[must_use]
  pub const fn on_end(self) -> (Self, EndArrival) {
    match self {
      | Self::Vacant | Self::SubscriptionWaits => (Self::EndWaits, EndArrival::Keep),
      | Self::SubscriberWaits => (Self::Inert, EndArrival::ForwardUnsubscribed),
      | Self::Establishing => (Self::EstablishingEnded, EndArrival::Keep),
      | Self::Both => (Self::Inert, EndArrival::Forward),
      | Self::EndWaits | Self::EstablishingEnded | Self::Inert => (self, EndArrival::Ignore),
    }
  }

  /// The publisher sends an element (`StreamLayout.scala:347-383`).
  #[must_use]
  pub const fn on_next(self) -> (Self, ElementArrival) {
    match self {
      | Self::Vacant | Self::SubscriptionWaits => (Self::EndWaits, ElementArrival::RefuseAndKeep),
      | Self::SubscriberWaits => (Self::Inert, ElementArrival::RefuseAndTell),
      | Self::Establishing | Self::EstablishingEnded | Self::Both => (self, ElementArrival::Forward),
      | Self::EndWaits | Self::Inert => (self, ElementArrival::Ignore),
    }
  }

  /// Whether a subscriber has its subscription and has not ended (`HasActualSubscriber`,
  /// `StreamLayout.scala:56-68`). Only that one hears of a demand that is not positive (`:417-422`).
  #[must_use]
  pub const fn has_actual_subscriber(self) -> bool {
    matches!(self, Self::Establishing | Self::EstablishingEnded | Self::Both)
  }
}
