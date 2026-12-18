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

//! Behavior implementation for a local typed pub-sub topic actor.

use alloc::{format, sync::Arc, vec::Vec};
use core::any;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;

use crate::{
  actor_ref::ActorRef,
  behavior::{Behavior, ExtensibleBehavior, Signal},
  context::ActorContext,
  internal::adapter::carried::CarriedMessage,
  pubsub::{
    topic::{TopicCommand, TopicStats},
    TopicCommandKind,
  },
  receptionist::{Receptionist, ReceptionistCommand, ServiceKey},
};

/// Internal behavior state of a [`Topic`](crate::pubsub::topic::Topic) actor.
///
/// Mirrors `org.apache.pekko.actor.typed.internal.pubsub.TopicImpl`.
/// Maintains the local subscriber set and the latest receptionist listing of
/// topic actor instances registered for the topic's [`ServiceKey`].
pub(crate) struct TopicBehavior<T: 'static> {
  topic_service_key: ServiceKey<TopicCommand<T>>,
  receptionist: ActorRef<ReceptionistCommand>,
  topic_instances: Vec<ActorRef<TopicCommand<T>>>,
  local_subscribers: Vec<ActorRef<T>>,
}

impl<T: 'static> Clone for TopicBehavior<T> {
  fn clone(&self) -> Self {
    Self {
      topic_service_key: self.topic_service_key.clone(),
      receptionist: self.receptionist.clone(),
      topic_instances: self.topic_instances.clone(),
      local_subscribers: self.local_subscribers.clone(),
    }
  }
}

impl<T: Clone + Send + 'static> TopicBehavior<T> {
  pub(crate) const fn new(
    topic_service_key: ServiceKey<TopicCommand<T>>,
    receptionist: ActorRef<ReceptionistCommand>,
  ) -> Self {
    Self { topic_service_key, receptionist, topic_instances: Vec::new(), local_subscribers: Vec::new() }
  }

  pub(crate) fn into_behavior(self) -> Behavior<TopicCommand<T>> {
    Behavior::from_extensible(Arc::new(self))
  }

  fn publish(&self, ctx: &mut dyn ActorContext<TopicCommand<T>>, message: T) -> Behavior<TopicCommand<T>> {
    if self.topic_instances.is_empty() {
      if self.local_subscribers.is_empty() {
        ctx
          .log()
          .trace(&format!("Publishing message of type [{}] but no subscribers, dropping", any::type_name::<T>()));
        ctx.publish_dropped(CarriedMessage::new(message).into_message(), "No topic subscribers known");
      } else {
        ctx.log().trace(&format!(
          "Publishing message of type [{}] to local subscribers only (topic listing not seen yet)",
          any::type_name::<T>()
        ));
        broadcast_message(&self.local_subscribers, message);
      }
    } else {
      ctx.log().trace(&format!("Publishing message of type [{}]", any::type_name::<T>()));
      broadcast_published(&self.topic_instances, message);
    }
    Behavior::same()
  }

  fn message_published(&self, ctx: &mut dyn ActorContext<TopicCommand<T>>, message: T) -> Behavior<TopicCommand<T>> {
    ctx.log().trace(&format!("Message of type [{}] published", any::type_name::<T>()));
    broadcast_message(&self.local_subscribers, message);
    Behavior::same()
  }

  fn subscribe(
    &self,
    ctx: &mut dyn ActorContext<TopicCommand<T>>,
    subscriber: ActorRef<T>,
  ) -> Behavior<TopicCommand<T>> {
    if self.local_subscribers.contains(&subscriber) {
      ctx.log().debug(&format!("Local subscriber [{subscriber:?}] already subscribed, ignoring Subscribe command"));
      return Behavior::same();
    }

    ctx.watch(&subscriber);
    let mut updated = self.clone();
    updated.local_subscribers.push(subscriber.clone());
    if updated.local_subscribers.len() == 1 {
      ctx.log().debug(&format!(
        "Local subscriber [{subscriber:?}] added, went from no subscribers to one, registering with receptionist"
      ));
      self.receptionist.tell(Receptionist::register(&self.topic_service_key, ctx.self_ref()));
    } else {
      ctx.log().debug(&format!("Local subscriber [{subscriber:?}] added"));
    }
    updated.into_behavior()
  }

  fn unsubscribe(
    &self,
    ctx: &mut dyn ActorContext<TopicCommand<T>>,
    subscriber: ActorRef<T>,
  ) -> Behavior<TopicCommand<T>> {
    ctx.unwatch(&subscriber);
    let mut updated = self.clone();
    updated.local_subscribers.retain(|existing| existing != &subscriber);
    if updated.local_subscribers.is_empty() {
      ctx.log().debug(&format!("Last local subscriber [{subscriber:?}] unsubscribed, deregistering from receptionist"));
      self.receptionist.tell(Receptionist::deregister(&self.topic_service_key, ctx.self_ref()));
    } else {
      ctx.log().debug(&format!("Local subscriber [{subscriber:?}] unsubscribed"));
    }
    updated.into_behavior()
  }

  fn topic_instances_updated(
    &self,
    ctx: &mut dyn ActorContext<TopicCommand<T>>,
    new_topics: Vec<ActorRef<TopicCommand<T>>>,
  ) -> Behavior<TopicCommand<T>> {
    ctx.log().debug(&format!("Topic list updated [{new_topics:?}]"));
    let mut updated = self.clone();
    updated.topic_instances = new_topics;
    updated.into_behavior()
  }
}

impl<T: Clone + Send + 'static> ExtensibleBehavior<TopicCommand<T>> for TopicBehavior<T> {
  fn receive(
    &self,
    ctx: &mut dyn ActorContext<TopicCommand<T>>,
    command: TopicCommand<T>,
  ) -> Result<Behavior<TopicCommand<T>>, ActorError> {
    Ok(match command.0 {
      | TopicCommandKind::Publish(message) => self.publish(ctx, message),
      | TopicCommandKind::MessagePublished(message) => self.message_published(ctx, message),
      | TopicCommandKind::Subscribe(subscriber) => self.subscribe(ctx, subscriber),
      | TopicCommandKind::Unsubscribe(subscriber) => self.unsubscribe(ctx, subscriber),
      | TopicCommandKind::TopicInstancesUpdated(new_topics) => self.topic_instances_updated(ctx, new_topics),
      | TopicCommandKind::GetTopicStats(reply_to) => {
        reply_to.tell(TopicStats::new(self.local_subscribers.len(), self.topic_instances.len()));
        Behavior::same()
      },
    })
  }

  fn receive_signal(
    &self,
    ctx: &mut dyn ActorContext<TopicCommand<T>>,
    signal: &Signal,
  ) -> Result<Behavior<TopicCommand<T>>, ActorError> {
    match signal {
      | Signal::Terminated(terminated) => {
        let mut updated = self.clone();
        let before = updated.local_subscribers.len();
        updated.local_subscribers.retain(|existing| existing != terminated.actor_ref());
        if updated.local_subscribers.len() == before {
          return Ok(Behavior::same());
        }
        if updated.local_subscribers.is_empty() {
          ctx.log().debug(&format!(
            "Last local subscriber [{:?}] terminated, deregistering from receptionist",
            terminated.actor_ref()
          ));
          self.receptionist.tell(Receptionist::deregister(&self.topic_service_key, ctx.self_ref()));
        } else {
          ctx.log().debug(&format!(
            "Local subscriber [{:?}] terminated, removing from subscriber list",
            terminated.actor_ref()
          ));
        }
        Ok(updated.into_behavior())
      },
      | _ => Ok(Behavior::unhandled()),
    }
  }
}

fn broadcast_message<T: Clone>(subscribers: &[ActorRef<T>], message: T) {
  if let Some((last, rest)) = subscribers.split_last() {
    for subscriber in rest {
      subscriber.tell(message.clone());
    }
    last.tell(message);
  }
}

fn broadcast_published<T: Clone>(topics: &[ActorRef<TopicCommand<T>>], message: T) {
  if let Some((last, rest)) = topics.split_last() {
    for topic in rest {
      topic.tell(TopicCommand(TopicCommandKind::MessagePublished(message.clone())));
    }
    last.tell(TopicCommand(TopicCommandKind::MessagePublished(message)));
  }
}
