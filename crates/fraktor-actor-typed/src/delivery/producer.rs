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

//! Producer state for one live registration.

use alloc::string::String;

use fraktor_actor_typed_domain::delivery::DeliveryWindow;

use super::{ConsumerCommand, ConsumerController, ProducerCommand, ProducerController, RequestNext};
use crate::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
};

#[derive(Clone)]
pub(super) struct Producer<T> {
  id:       String,
  producer: Option<ActorRef<RequestNext<T>>>,
  consumer: Option<ActorRef<ConsumerController<T>>>,
  send_to:  ActorRef<T>,
  sent:     u64,
  window:   DeliveryWindow,
}

impl<T: Clone + Send + Sync + 'static> Producer<T> {
  pub(super) const fn new(id: String, send_to: ActorRef<T>) -> Self {
    Self { id, producer: None, consumer: None, send_to, sent: 0, window: DeliveryWindow::INITIAL }
  }

  pub(super) fn behavior(self) -> Behavior<ProducerController<T>> {
    Behaviors::receive_message(move |command: ProducerController<T>| {
      let mut state = self.clone();
      match command.0 {
        | ProducerCommand::Start(producer) => {
          state.producer = Some(producer);
          state.request_next();
        },
        | ProducerCommand::Register(consumer) if state.consumer.is_none() => {
          state.consumer = Some(consumer);
          state.request_next();
        },
        | ProducerCommand::Send(message) => state.send(message),
        | ProducerCommand::Request(window) => {
          let exhausted = state.window.next(state.sent).is_none();
          state.window = window;
          if exhausted {
            state.request_next();
          }
        },
        | ProducerCommand::Register(_) => return Behaviors::same(),
      }
      state.behavior()
    })
  }

  fn request_next(&self) {
    if let (Some(producer), Some(_), Some(seq)) = (&self.producer, &self.consumer, self.window.next(self.sent)) {
      producer.tell(RequestNext {
        producer_id:      self.id.clone(),
        current_seq_nr:   seq,
        confirmed_seq_nr: self.window.confirmed,
        send_next_to:     self.send_to.clone(),
      });
    }
  }

  fn send(&mut self, message: T) {
    if let (Some(consumer), Some(seq_nr)) = (&self.consumer, self.window.next(self.sent)) {
      self.sent = seq_nr;
      consumer.tell(ConsumerController(ConsumerCommand::Sequenced { producer_id: self.id.clone(), seq_nr, message }));
      self.request_next();
    }
  }
}
