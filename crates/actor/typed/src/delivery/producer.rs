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

//! Producer state while a producer and a consumer controller are connected.

use alloc::{collections::VecDeque, format};

use fraktor_actor_kernel::kernel::actor::{error::IllegalStateException, supervision::ActorError};
use fraktor_actor_typed_domain::DeliveryDemand;

use super::{
  enforce_local, ConsumerCommand, ConsumerController, MessageWithConfirmation, ProducerCommand, ProducerConnection,
  ProducerController, RequestNext, SequencedMessage,
};
use crate::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
};

const RESEND_FIRST_TIMER_KEY: &str = "ResendFirst";

#[derive(Clone)]
pub(super) struct Producer<T: 'static> {
  connection: ProducerConnection<T>,
  producer: ActorRef<RequestNext<T>>,
  consumer: ActorRef<ConsumerController<T>>,
  demand: DeliveryDemand,
  first_seq_nr: u64,
  /// True after a new consumer controller registered while unconfirmed messages
  /// existed, until that consumer confirms `first_seq_nr`. Late confirmations
  /// from a replaced consumer must not drop unconfirmed messages before the
  /// new consumer receives them (#2394).
  holding_for_replacement: bool,
  unconfirmed: VecDeque<(u64, T, bool)>,
  replies: VecDeque<(u64, ActorRef<u64>)>,
}

impl<T: Clone + Send + Sync + 'static> Producer<T> {
  /// Asks the producer for the first message.
  pub(super) fn connect(
    connection: ProducerConnection<T>,
    producer: ActorRef<RequestNext<T>>,
    consumer: ActorRef<ConsumerController<T>>,
  ) -> Behavior<ProducerController<T>> {
    let state = Self {
      connection,
      producer,
      consumer,
      demand: DeliveryDemand::INITIAL,
      first_seq_nr: 1,
      holding_for_replacement: false,
      unconfirmed: VecDeque::new(),
      replies: VecDeque::new(),
    };
    state.request_next(state.demand.confirmed);
    state.behavior()
  }

  fn behavior(self) -> Behavior<ProducerController<T>> {
    Behaviors::try_receive(move |_, command: ProducerController<T>| {
      let mut state = self.clone();
      match command.0 {
        | ProducerCommand::Start(producer) => {
          enforce_local(&producer)?;
          state.producer = producer;
          if state.demand.requested {
            state.request_next(state.demand.confirmed);
          }
        },
        | ProducerCommand::Register(consumer) => {
          state.consumer = consumer;
          state.first_seq_nr = state.unconfirmed.front().map_or(state.demand.sent + 1, |(seq_nr, ..)| *seq_nr);
          state.holding_for_replacement = !state.unconfirmed.is_empty();
          if state.holding_for_replacement {
            state.start_resend_first_timer();
            state.resend_first();
          } else {
            state.connection.timers.cancel(RESEND_FIRST_TIMER_KEY);
          }
        },
        | ProducerCommand::Send(message) => state.send(message, None)?,
        | ProducerCommand::SendWithConfirmation(MessageWithConfirmation { message, reply_to }) => {
          state.send(message, Some(reply_to))?;
        },
        | ProducerCommand::Request { window, via_timeout } => {
          let requested = state.demand.requested;
          state.demand = state.demand.request(window.confirmed, window.through);
          state.on_confirmed(window.confirmed);
          if via_timeout || window.confirmed == state.first_seq_nr {
            state.resend_unconfirmed();
          }
          if state.demand.requested && !requested {
            state.request_next(window.confirmed);
          }
        },
        | ProducerCommand::Ack(seq_nr) => {
          state.demand = state.demand.acknowledge(seq_nr);
          state.on_confirmed(seq_nr);
          if seq_nr == state.first_seq_nr && !state.unconfirmed.is_empty() {
            state.resend_unconfirmed();
          }
        },
        | ProducerCommand::Resend(from_seq_nr) => {
          state.resend_from(from_seq_nr);
        },
        | ProducerCommand::ResendFirst => {
          state.resend_first();
        },
      }
      Ok(state.behavior())
    })
  }

  /// `confirmed` is the confirmation that the producer sees with the request. After a consumer
  /// request it is the one of that request, and 0 when a new consumer sent it.
  fn request_next(&self, confirmed: u64) {
    self.producer.tell(RequestNext {
      producer_id: self.connection.id.clone(),
      current_seq_nr: self.demand.sent + 1,
      confirmed_seq_nr: confirmed,
      send_next_to: self.connection.send_to.clone(),
      ask_next_to: self.connection.ask_to.clone(),
    });
  }

  /// Accepts one message for each [`RequestNext`]. Another one breaks the protocol, and
  /// dropping it would leave the producer waiting for a reply that never comes.
  fn send(&mut self, message: T, reply_to: Option<ActorRef<u64>>) -> Result<(), ActorError> {
    let Some(demand) = self.demand.send() else {
      return Err(self.without_demand().into());
    };
    let (seq_nr, ack) = (demand.sent, reply_to.is_some());
    if let Some(reply_to) = reply_to {
      self.replies.push_back((seq_nr, reply_to));
    }
    self.unconfirmed.push_back((seq_nr, message.clone(), ack));
    if seq_nr == self.first_seq_nr {
      self.start_resend_first_timer();
    }
    self.consumer.tell(self.sequenced(seq_nr, message, ack));
    self.demand = demand;
    if demand.requested {
      self.request_next(demand.confirmed);
    }
    Ok(())
  }

  fn start_resend_first_timer(&self) {
    self.connection.timers.start_timer_with_fixed_delay(
      RESEND_FIRST_TIMER_KEY,
      ProducerController(ProducerCommand::ResendFirst),
      self.connection.resend_first_interval,
    );
  }

  fn without_demand(&self) -> IllegalStateException {
    IllegalStateException::new(format!(
      "Unexpected Msg when no demand, requested {}, requestedSeqNr {}, currentSeqNr {}",
      self.demand.requested,
      self.demand.through,
      self.demand.sent + 1
    ))
  }

  fn resend_first(&self) {
    if let Some((seq_nr, message, ack)) = self.unconfirmed.front() {
      if *seq_nr == self.first_seq_nr {
        self.consumer.tell(self.sequenced(*seq_nr, message.clone(), *ack));
        return;
      }
    }
    if self.demand.sent >= self.first_seq_nr {
      self.connection.timers.cancel(RESEND_FIRST_TIMER_KEY);
    }
  }

  fn resend_from(&mut self, from_seq_nr: u64) {
    for (seq_nr, message, ack) in &self.unconfirmed {
      if *seq_nr >= from_seq_nr {
        self.consumer.tell(self.sequenced(*seq_nr, message.clone(), *ack));
      }
    }
    if from_seq_nr == 0 {
      if let Some((head_seq_nr, ..)) = self.unconfirmed.front() {
        self.first_seq_nr = *head_seq_nr;
      }
    }
  }

  fn resend_unconfirmed(&self) {
    for (seq_nr, message, ack) in &self.unconfirmed {
      self.consumer.tell(self.sequenced(*seq_nr, message.clone(), *ack));
    }
  }

  fn sequenced(&self, seq_nr: u64, message: T, ack: bool) -> ConsumerController<T> {
    ConsumerController(ConsumerCommand::Sequenced(SequencedMessage {
      producer_id: self.connection.id.clone(),
      seq_nr,
      message,
      first: seq_nr == self.first_seq_nr,
      ack,
      producer_controller: self.connection.self_ref.clone(),
    }))
  }

  fn on_confirmed(&mut self, new_confirmed_seq_nr: u64) {
    while let Some((seq_nr, reply_to)) = self.replies.pop_front_if(|(seq_nr, _)| *seq_nr <= new_confirmed_seq_nr) {
      reply_to.tell(seq_nr);
    }
    if new_confirmed_seq_nr == self.first_seq_nr {
      self.connection.timers.cancel(RESEND_FIRST_TIMER_KEY);
      self.holding_for_replacement = false;
      while self.unconfirmed.front().is_some_and(|(seq_nr, ..)| *seq_nr <= new_confirmed_seq_nr) {
        self.unconfirmed.pop_front();
      }
    } else if !self.holding_for_replacement {
      if new_confirmed_seq_nr >= self.first_seq_nr {
        self.connection.timers.cancel(RESEND_FIRST_TIMER_KEY);
      }
      while self.unconfirmed.front().is_some_and(|(seq_nr, ..)| *seq_nr <= new_confirmed_seq_nr) {
        self.unconfirmed.pop_front();
      }
    }
  }
}
