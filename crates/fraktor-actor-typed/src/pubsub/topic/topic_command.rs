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

//! Public command protocol of a typed pub-sub topic.

use core::fmt;

use crate::pubsub::TopicCommandKind;

/// A command accepted by a [`Topic`](crate::pubsub::topic::Topic) actor.
///
/// Mirrors `org.apache.pekko.actor.typed.pubsub.Topic.Command`.
/// Constructed through [`Topic::publish`](crate::pubsub::topic::Topic::publish),
/// [`Topic::subscribe`](crate::pubsub::topic::Topic::subscribe),
/// [`Topic::unsubscribe`](crate::pubsub::topic::Topic::unsubscribe), and
/// [`Topic::get_topic_stats`](crate::pubsub::topic::Topic::get_topic_stats).
#[derive(Clone)]
pub struct TopicCommand<T>(pub(crate) TopicCommandKind<T>);

impl<T: fmt::Debug> fmt::Debug for TopicCommand<T> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    fmt::Debug::fmt(&self.0, f)
  }
}
