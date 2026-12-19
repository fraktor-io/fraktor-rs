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

use alloc::{collections::VecDeque, string::String};

use fraktor_actor_typed_domain::DeliveryWindow;

use super::{ConsumerCommand, ConsumerController, ProducerCommand, ProducerController, RequestNext};
use crate::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
};

#[derive(Clone)]
pub(super) struct Producer<T> {
  id: String,
  producer: Option<ActorRef<RequestNext<T>>>,
  consumer: Option<ActorRef<ConsumerController<T>>>,
  send_to: ActorRef<T>,
  sent: u64,
  first_seq_nr: u64,
  window: DeliveryWindow,
  unconfirmed: VecDeque<(u64, T)>,
}

impl<T: Clone + Send + Sync + 'static> Producer<T> {
  pub(super) const fn new(id: String, send_to: ActorRef<T>) -> Self {
    Self {
      id,
      producer: None,
      consumer: None,
      send_to,
      sent: 0,
      first_seq_nr: 1,
      window: DeliveryWindow::INITIAL,
      unconfirmed: VecDeque::new(),
    }
  }

  pub(super) fn behavior(self) -> Behavior<ProducerController<T>> {
    Behaviors::receive_message(move |command: ProducerController<T>| {
      let mut state = self.clone();
      match command.0 {
        | ProducerCommand::Start(producer) => {
          state.producer = Some(producer);
          state.request_next();
        },
        | ProducerCommand::Register(consumer) => {
          if state.consumer.as_ref() == Some(&consumer) {
            return Behaviors::same();
          }
          let replacing = state.consumer.is_some();
          state.consumer = Some(consumer);
          if replacing {
            state.first_seq_nr = state.unconfirmed.front().map_or(state.sent + 1, |(seq_nr, _)| *seq_nr);
            state.resend_unconfirmed();
          } else {
            state.request_next();
          }
        },
        | ProducerCommand::Send(message) => state.send(message),
        | ProducerCommand::Request { consumer, window } => {
          // Pekko keeps the highest request from any sender, but this consumer drops
          // sequences beyond its own window, so a replaced consumer must not set demand.
          if state.consumer.as_ref() != Some(&consumer) {
            return Behaviors::same();
          }
          let exhausted = state.window.next(state.sent).is_none();
          state.window = state.window.apply_request(window);
          state.trim_confirmed();
          if exhausted {
            state.request_next();
          }
        },
      }
      state.behavior()
    })
  }

  fn request_next(&self) {
    if let (Some(producer), Some(_), Some(seq)) = (&self.producer, &self.consumer, self.window.next(self.sent)) {
      producer.tell(RequestNext {
        producer_id: self.id.clone(),
        current_seq_nr: seq,
        confirmed_seq_nr: self.window.confirmed,
        send_next_to: self.send_to.clone(),
      });
    }
  }

  fn send(&mut self, message: T) {
    if let (Some(consumer), Some(seq_nr)) = (&self.consumer, self.window.next(self.sent)) {
      self.sent = seq_nr;
      self.unconfirmed.push_back((seq_nr, message.clone()));
      consumer.tell(ConsumerController(ConsumerCommand::Sequenced {
        producer_id: self.id.clone(),
        seq_nr,
        message,
        first: seq_nr == self.first_seq_nr,
      }));
      self.request_next();
    }
  }

  fn resend_unconfirmed(&self) {
    let Some(consumer) = &self.consumer else {
      return;
    };
    for (seq_nr, message) in &self.unconfirmed {
      consumer.tell(ConsumerController(ConsumerCommand::Sequenced {
        producer_id: self.id.clone(),
        seq_nr: *seq_nr,
        message: message.clone(),
        first: *seq_nr == self.first_seq_nr,
      }));
    }
  }

  fn trim_confirmed(&mut self) {
    while self.unconfirmed.front().is_some_and(|(seq_nr, _)| *seq_nr <= self.window.confirmed) {
      self.unconfirmed.pop_front();
    }
  }
}
