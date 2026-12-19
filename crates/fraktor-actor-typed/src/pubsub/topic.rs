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

//! A pub-sub topic, the commands it accepts and the statistics it reports.
//!
//! Mirrors the types of `org/apache/pekko/actor/typed/pubsub/Topic.scala`.

mod topic_command;
mod topic_stats;

pub use topic_command::TopicCommand;
pub use topic_stats::TopicStats;

use alloc::{format, string::String};
use core::any;

use crate::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
  pubsub::{TopicBehavior, TopicCommandKind},
  receptionist::{Listing, Receptionist, ServiceKey},
};

/// A pub-sub topic actor that manages local subscriptions and broadcasts
/// published messages to all subscribed actors across local topic instances.
///
/// Mirrors `org.apache.pekko.actor.typed.pubsub.Topic`.
/// Each topic uses a [`ServiceKey`] in the [`Receptionist`] to discover other
/// topic actor instances with active subscribers.
pub struct Topic;

impl Topic {
  /// Creates a topic actor behavior for `topic_name` and message type `T`.
  ///
  /// Mirrors `Topic.apply[T](topicName)` and `Topic.create(messageClass, topicName)`.
  #[must_use]
  pub fn create<T: Clone + Send + 'static>(topic_name: impl Into<String>) -> Behavior<TopicCommand<T>> {
    let topic_name = topic_name.into();
    Behaviors::setup(move |ctx| {
      let topic_service_key = ServiceKey::<TopicCommand<T>>::new(&topic_name);
      ctx.log().debug(&format!(
        "Starting up pub-sub topic [{}] for messages of type [{}]",
        topic_name,
        any::type_name::<T>()
      ));
      let receptionist = ctx.system().receptionist();
      let key_for_adapter = topic_service_key.clone();
      let receptionist_adapter = ctx.message_adapter(move |listing: Listing| {
        let topics = listing.service_instances(&key_for_adapter);
        TopicCommand(TopicCommandKind::TopicInstancesUpdated(topics))
      });
      receptionist.tell(Receptionist::subscribe(&topic_service_key, receptionist_adapter));
      TopicBehavior::new(topic_service_key, receptionist).into_behavior()
    })
  }

  /// Creates a command to publish `message` to all currently known subscribers.
  ///
  /// Mirrors `Topic.Publish(message)` and `Topic.publish(message)`.
  #[must_use]
  pub const fn publish<T>(message: T) -> TopicCommand<T> {
    TopicCommand(TopicCommandKind::Publish(message))
  }

  /// Creates a command to subscribe `subscriber` to this topic.
  ///
  /// Mirrors `Topic.Subscribe(subscriber)` and `Topic.subscribe(subscriber)`.
  #[must_use]
  pub const fn subscribe<T>(subscriber: ActorRef<T>) -> TopicCommand<T> {
    TopicCommand(TopicCommandKind::Subscribe(subscriber))
  }

  /// Creates a command to unsubscribe `subscriber` from this topic.
  ///
  /// Mirrors `Topic.Unsubscribe(subscriber)` and `Topic.unsubscribe(subscriber)`.
  #[must_use]
  pub const fn unsubscribe<T>(subscriber: ActorRef<T>) -> TopicCommand<T> {
    TopicCommand(TopicCommandKind::Unsubscribe(subscriber))
  }

  /// Creates a command to request a point-in-time [`TopicStats`] snapshot from
  /// the local topic actor.
  ///
  /// Mirrors `Topic.GetTopicStats(replyTo)` and `Topic.getTopicStats(replyTo)`.
  #[must_use]
  pub const fn get_topic_stats<T>(reply_to: ActorRef<TopicStats>) -> TopicCommand<T> {
    TopicCommand(TopicCommandKind::GetTopicStats(reply_to))
  }
}
