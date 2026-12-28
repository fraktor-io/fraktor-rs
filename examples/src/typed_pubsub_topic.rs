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

//! Shared actors and protocol for the typed pub-sub `Topic` example.
//!
//! Origin:
//! Apache Pekko v2.0.0
//! `actor-typed-tests/src/test/scala/docs/org/apache/pekko/typed/pubsub/PubSubExample.scala`
//! (`#start-topic`, `#subscribe`, `#publish`).

mod subscriber_event;
mod topic_message;

use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
  pubsub::topic::{Topic, TopicCommand},
};

pub use subscriber_event::SubscriberEvent;
pub use topic_message::TopicMessage;

/// Default topic name used by the typed pub-sub example (`#start-topic`).
pub const DEFAULT_TOPIC_NAME: &str = "my-topic";

/// Creates a typed pub-sub [`Topic`] behavior for [`TopicMessage`] (`#start-topic`).
#[must_use]
pub fn topic_behavior(topic_name: impl Into<String>) -> Behavior<TopicCommand<TopicMessage>> {
  Topic::create::<TopicMessage>(topic_name)
}

/// Creates a subscriber actor that logs each received [`TopicMessage`] and reports it
/// as a [`SubscriberEvent`] to `observer` (`#subscribe`).
#[must_use]
pub fn subscriber(name: impl Into<String>, observer: ActorRef<SubscriberEvent>) -> Behavior<TopicMessage> {
  let subscriber_name = name.into();
  Behaviors::receive(move |ctx, message: TopicMessage| {
    ctx.log().info(&format!("[{}] received: {}", subscriber_name, message.text()));
    observer.tell(SubscriberEvent::new(subscriber_name.clone(), message));
    Behaviors::same()
  })
}
