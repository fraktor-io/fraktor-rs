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

//! Snapshot statistics for a local [`Topic`](crate::pubsub::topic::Topic) actor.

/// Response to [`Topic::get_topic_stats`](crate::pubsub::topic::Topic::get_topic_stats).
///
/// Mirrors `org.apache.pekko.actor.typed.pubsub.Topic.TopicStats`.
/// This is a point-in-time snapshot and cannot be used to guarantee message
/// delivery, but is useful for observing completed subscriptions.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TopicStats {
  local_subscriber_count: usize,
  topic_instance_count: usize,
}

impl TopicStats {
  pub(crate) const fn new(local_subscriber_count: usize, topic_instance_count: usize) -> Self {
    Self { local_subscriber_count, topic_instance_count }
  }

  /// Returns the number of local subscribers subscribed to this topic actor
  /// instance when the request was handled.
  ///
  /// Mirrors `Topic.TopicStats.localSubscriberCount`.
  #[must_use]
  pub const fn local_subscriber_count(&self) -> usize {
    self.local_subscriber_count
  }

  /// Returns the number of known topic actor instances for this topic that
  /// have at least one subscriber.
  ///
  /// Mirrors `Topic.TopicStats.topicInstanceCount`.
  #[must_use]
  pub const fn topic_instance_count(&self) -> usize {
    self.topic_instance_count
  }
}
