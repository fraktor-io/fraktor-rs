// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Producer controller entry points.

use alloc::string::String;
use core::time::Duration;

use super::{
  durable_producer_queue::Command, ConsumerController, ProducerCommand, ProducerConnection, ProducerControllerSettings,
  RequestNext,
};
use crate::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
  props::Props,
};

/// The command protocol and behavior factory for a local producer controller.
#[derive(Clone, Debug)]
pub struct ProducerController<T>(pub(super) ProducerCommand<T>);

impl<T: Clone + Send + Sync + 'static> ProducerController<T> {
  /// Creates a controller for a single producer and consumer pair with the
  /// default Pekko `resend-first-interval` of 1 second.
  #[must_use]
  pub fn create(producer_id: impl Into<String>) -> Behavior<Self> {
    Self::with_settings(producer_id, ProducerControllerSettings::default())
  }

  /// Creates a controller that resends the first unconfirmed message every
  /// `resend_first_interval` until it is confirmed.
  ///
  /// # Panics
  ///
  /// Panics if `resend_first_interval` is zero.
  #[must_use]
  pub fn with_resend_first_interval(producer_id: impl Into<String>, resend_first_interval: Duration) -> Behavior<Self> {
    Self::with_settings(producer_id, ProducerControllerSettings { resend_first_interval, ..Default::default() })
  }

  /// Creates a controller with the given settings
  /// (`ProducerController.scala:265-270`).
  ///
  /// With [`chunk_large_messages_bytes`](ProducerControllerSettings::chunk_large_messages_bytes)
  /// every message is serialized and sent in chunks. Each chunk has its own
  /// sequence number, and the message has the one of its last chunk. A message
  /// that cannot be serialized fails the controller.
  ///
  /// # Panics
  ///
  /// Panics if `resend_first_interval` is zero.
  #[must_use]
  pub fn with_settings(producer_id: impl Into<String>, settings: ProducerControllerSettings) -> Behavior<Self> {
    Self::build(producer_id.into(), None, settings)
  }

  /// Creates a controller that keeps its messages in `durable_queue`, which it runs as its child
  /// `durable` (`ProducerController.scala:265-270`).
  ///
  /// The controller loads the state of the queue before it asks for the first message, and sends
  /// the unconfirmed messages of an earlier controller again. It stores each message before it
  /// sends it. A [`MessageWithConfirmation`](super::MessageWithConfirmation) gets its reply when
  /// the message is stored, not when the consumer confirms it.
  ///
  /// An ask that the queue does not answer within
  /// [`durable_queue_request_timeout`](ProducerControllerSettings::durable_queue_request_timeout) is repeated. The
  /// controller fails after
  /// [`durable_queue_retry_attempts`](ProducerControllerSettings::durable_queue_retry_attempts) asks, and when the
  /// queue stops.
  ///
  /// # Panics
  ///
  /// Panics if `resend_first_interval` is zero.
  #[must_use]
  pub fn with_durable_queue(
    producer_id: impl Into<String>,
    durable_queue: Behavior<Command<T>>,
    settings: ProducerControllerSettings,
  ) -> Behavior<Self> {
    Self::build(producer_id.into(), Some(durable_queue), settings)
  }

  fn build(
    id: String,
    durable_queue: Option<Behavior<Command<T>>>,
    settings: ProducerControllerSettings,
  ) -> Behavior<Self> {
    assert!(!settings.resend_first_interval.is_zero(), "delivery requires a positive resend_first_interval");
    Behaviors::with_timers(move |timers| {
      let (id, durable_queue) = (id.clone(), durable_queue.clone());
      Behaviors::setup(move |ctx| {
        let send_to = ctx.message_adapter(|message| Self(ProducerCommand::Send(message)));
        let ask_to = ctx.message_adapter(|message| Self(ProducerCommand::SendWithConfirmation(message)));
        let durable_queue = durable_queue.clone().map(|behavior| {
          let queue = ctx.spawn_with_props(behavior, "durable", Props::empty().with_dispatcher_same_as_parent());
          ctx.watch_with_any(&queue, Self(ProducerCommand::DurableQueueTerminated));
          queue
        });
        ProducerConnection {
          id: id.clone(),
          self_ref: ctx.self_ref(),
          send_to,
          ask_to,
          timers: timers.clone(),
          durable_queue,
          settings,
        }
        .start(ctx)
      })
    })
  }

  /// Connects the actor that produces one message for each request.
  ///
  /// The producer must run on this node. When a connected controller is started again with one on
  /// another node, it fails with
  /// [`DeliveryArgumentError`](super::DeliveryArgumentError).
  #[must_use]
  pub const fn start(producer: ActorRef<RequestNext<T>>) -> Self {
    Self(ProducerCommand::Start(producer))
  }

  /// Connects a consumer controller from the producer side. A consumer that was
  /// connected to another producer controller switches to this one when the first
  /// message arrives.
  #[must_use]
  pub const fn register_consumer(consumer: ActorRef<ConsumerController<T>>) -> Self {
    Self(ProducerCommand::Register(consumer))
  }
}
