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

//! Observation emitted by [`subscriber`](super::subscriber) when it receives a message.

use crate::typed_pubsub_topic::TopicMessage;

/// Event forwarded by a topic subscriber to an observer actor.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SubscriberEvent {
  subscriber: String,
  message: TopicMessage,
}

impl SubscriberEvent {
  /// Creates a new [`SubscriberEvent`] for `subscriber` and `message`.
  #[must_use]
  pub fn new(subscriber: impl Into<String>, message: TopicMessage) -> Self {
    Self { subscriber: subscriber.into(), message }
  }

  /// Returns the logical subscriber name.
  #[must_use]
  pub fn subscriber(&self) -> &str {
    &self.subscriber
  }

  /// Returns the received [`TopicMessage`].
  #[must_use]
  pub const fn message(&self) -> &TopicMessage {
    &self.message
  }
}
