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

//! Producer controller that still waits for one of its two sides.

use alloc::string::String;

use super::{
  ConsumerController, MessageWithConfirmation, Producer, ProducerCommand, ProducerController,
  ProducerControllerSettings, RequestNext,
};
use crate::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, PartialReceive},
  timer::TimerScheduler,
};

/// References that a producer controller has before both sides are connected.
#[derive(Clone)]
pub(super) struct ProducerConnection<T: 'static> {
  pub(super) id: String,
  pub(super) self_ref: ActorRef<ProducerController<T>>,
  pub(super) send_to: ActorRef<T>,
  pub(super) ask_to: ActorRef<MessageWithConfirmation<T>>,
  pub(super) timers: TimerScheduler<ProducerController<T>>,
  pub(super) settings: ProducerControllerSettings,
}

impl<T: Clone + Send + Sync + 'static> ProducerConnection<T> {
  /// Waits for the producer and the consumer controller in any order. Every other message is
  /// given back as unhandled, also one for the references of an incarnation before a restart.
  pub(super) fn behavior(
    self,
    producer: Option<ActorRef<RequestNext<T>>>,
    consumer: Option<ActorRef<ConsumerController<T>>>,
  ) -> Behavior<ProducerController<T>> {
    Behaviors::receive_message_partial(move |command: ProducerController<T>| {
      let (producer, consumer) = match command.0 {
        | ProducerCommand::Start(producer) => (Some(producer), consumer.clone()),
        | ProducerCommand::Register(consumer) => (producer.clone(), Some(consumer)),
        | other => return PartialReceive::Unhandled(ProducerController(other)),
      };
      PartialReceive::Handled(match (producer, consumer) {
        | (Some(producer), Some(consumer)) => Producer::connect(self.clone(), producer, consumer),
        | (producer, consumer) => self.clone().behavior(producer, consumer),
      })
    })
  }
}
