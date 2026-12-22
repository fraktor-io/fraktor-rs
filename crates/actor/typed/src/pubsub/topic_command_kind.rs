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

//! Internal command representation for a typed pub-sub topic actor.

use alloc::vec::Vec;

use crate::{
  actor_ref::ActorRef,
  pubsub::topic::{TopicCommand, TopicStats},
};

/// Internal protocol variants handled by [`TopicBehavior`](crate::pubsub::TopicBehavior).
///
/// Mirrors the sealed command hierarchy in `TopicImpl.scala`.
#[derive(Clone, Debug)]
pub(crate) enum TopicCommandKind<T> {
  Publish(T),
  Subscribe(ActorRef<T>),
  Unsubscribe(ActorRef<T>),
  GetTopicStats(ActorRef<TopicStats>),
  TopicInstancesUpdated(Vec<ActorRef<TopicCommand<T>>>),
  MessagePublished(T),
}
