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

use alloc::{collections::VecDeque, format, string::String};

use fraktor_actor_kernel::kernel::actor::{error::IllegalStateException, supervision::ActorError};
use fraktor_actor_typed_domain::DeliveryWindow;

use super::{
  ConsumerCommand, ConsumerController, MessageWithConfirmation, ProducerCommand, ProducerController, RequestNext,
  SequencedMessage,
};
use crate::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
};

#[derive(Clone)]
pub(super) struct Producer<T> {
  id: String,
  self_ref: ActorRef<ProducerController<T>>,
  producer: Option<ActorRef<RequestNext<T>>>,
  consumer: Option<ActorRef<ConsumerController<T>>>,
  send_to: ActorRef<T>,
  ask_to: ActorRef<MessageWithConfirmation<T>>,
  sent: u64,
  first_seq_nr: u64,
  window: DeliveryWindow,
  unconfirmed: VecDeque<(u64, T, bool)>,
  replies: VecDeque<(u64, ActorRef<u64>)>,
}

impl<T: Clone + Send + Sync + 'static> Producer<T> {
  pub(super) const fn new(
    id: String,
    self_ref: ActorRef<ProducerController<T>>,
    send_to: ActorRef<T>,
    ask_to: ActorRef<MessageWithConfirmation<T>>,
  ) -> Self {
    Self {
      id,
      self_ref,
      producer: None,
      consumer: None,
      send_to,
      ask_to,
      sent: 0,
      first_seq_nr: 1,
      window: DeliveryWindow::INITIAL,
      unconfirmed: VecDeque::new(),
      replies: VecDeque::new(),
    }
  }

  pub(super) fn behavior(self) -> Behavior<ProducerController<T>> {
    Behaviors::try_receive(move |_, command: ProducerController<T>| {
      let mut state = self.clone();
      match command.0 {
        | ProducerCommand::Start(producer) => {
          state.producer = Some(producer);
          state.request_next();
        },
        | ProducerCommand::Register(consumer) => {
          let replacing = state.consumer.is_some();
          state.consumer = Some(consumer);
          if replacing {
            state.first_seq_nr = state.unconfirmed.front().map_or(state.sent + 1, |(seq_nr, ..)| *seq_nr);
            state.resend_unconfirmed();
          } else {
            state.request_next();
          }
        },
        | _ if state.producer.is_none() || state.consumer.is_none() => return Ok(Behaviors::unhandled()),
        | ProducerCommand::Send(message) => state.send(message, None)?,
        | ProducerCommand::SendWithConfirmation(MessageWithConfirmation { message, reply_to }) => {
          state.send(message, Some(reply_to))?;
        },
        | ProducerCommand::Request(window) => {
          let exhausted = state.window.next(state.sent).is_none();
          state.window = state.window.apply_request(window);
          state.on_confirmed();
          if exhausted {
            state.request_next();
          }
        },
        | ProducerCommand::Ack(seq_nr) => {
          state.window = state.window.acknowledge(seq_nr);
          state.on_confirmed();
        },
      }
      Ok(state.behavior())
    })
  }

  fn request_next(&self) {
    if let (Some(producer), Some(_), Some(seq)) = (&self.producer, &self.consumer, self.window.next(self.sent)) {
      producer.tell(RequestNext {
        producer_id: self.id.clone(),
        current_seq_nr: seq,
        confirmed_seq_nr: self.window.confirmed,
        send_next_to: self.send_to.clone(),
        ask_next_to: self.ask_to.clone(),
      });
    }
  }

  /// Accepts one message for each [`RequestNext`]. Another one breaks the protocol, and
  /// dropping it would leave the producer waiting for a reply that never comes.
  fn send(&mut self, message: T, reply_to: Option<ActorRef<u64>>) -> Result<(), ActorError> {
    let Some(seq_nr) = self.window.next(self.sent) else {
      return Err(self.without_demand().into());
    };
    let ack = reply_to.is_some();
    if let Some(reply_to) = reply_to {
      self.replies.push_back((seq_nr, reply_to));
    }
    self.unconfirmed.push_back((seq_nr, message.clone(), ack));
    if let Some(consumer) = &self.consumer {
      consumer.tell(self.sequenced(seq_nr, message, ack));
    }
    self.sent = seq_nr;
    self.request_next();
    Ok(())
  }

  fn without_demand(&self) -> IllegalStateException {
    IllegalStateException::new(format!(
      "Unexpected Msg when no demand, requested false, requestedSeqNr {}, currentSeqNr {}",
      self.window.through,
      self.sent + 1
    ))
  }

  fn resend_unconfirmed(&self) {
    let Some(consumer) = &self.consumer else {
      return;
    };
    for (seq_nr, message, ack) in &self.unconfirmed {
      consumer.tell(self.sequenced(*seq_nr, message.clone(), *ack));
    }
  }

  fn sequenced(&self, seq_nr: u64, message: T, ack: bool) -> ConsumerController<T> {
    ConsumerController(ConsumerCommand::Sequenced(SequencedMessage {
      producer_id: self.id.clone(),
      seq_nr,
      message,
      first: seq_nr == self.first_seq_nr,
      ack,
      producer_controller: self.self_ref.clone(),
    }))
  }

  fn on_confirmed(&mut self) {
    let confirmed = self.window.confirmed;
    while let Some((seq_nr, reply_to)) = self.replies.pop_front_if(|(seq_nr, _)| *seq_nr <= confirmed) {
      reply_to.tell(seq_nr);
    }
    while self.unconfirmed.front().is_some_and(|(seq_nr, ..)| *seq_nr <= confirmed) {
      self.unconfirmed.pop_front();
    }
  }
}
