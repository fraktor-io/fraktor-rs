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
  enforce_local, serialization, ChunkedMessage, ConsumerCommand, ConsumerController, MessageOrChunk,
  MessageWithConfirmation, ProducerCommand, ProducerConnection, ProducerController, RemainingChunks, RequestNext,
  SequencedMessage, SharedList,
};
use crate::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
  context::ActorContext,
};

const RESEND_FIRST_TIMER_KEY: &str = "ResendFirst";

#[derive(Clone)]
pub(super) struct Producer<T: 'static> {
  connection: ProducerConnection<T>,
  producer: ActorRef<RequestNext<T>>,
  consumer: ActorRef<ConsumerController<T>>,
  demand: DeliveryDemand,
  first_seq_nr: u64,
  registration_id: u64,
  /// True after a new consumer controller registered while unconfirmed messages
  /// existed, until that consumer confirms `first_seq_nr` (or higher). Late
  /// confirmations from a replaced consumer are ignored via `registration_id`
  /// so they cannot drop unconfirmed messages before the new consumer receives
  /// them (#2394).
  holding_for_replacement: bool,
  /// False after a request of a consumer that only uses flow control. No message is kept or
  /// sent again then (`ProducerControllerImpl.scala:417-419, 477-479`).
  support_resend: bool,
  /// All chunks of a message stay here until its last one is confirmed.
  unconfirmed: SharedList<(u64, MessageOrChunk<T>, bool)>,
  /// Chunks after the last one that was sent. The producer is not asked for another message until
  /// all of them are sent (`ProducerControllerImpl.scala:426-437`).
  remaining: RemainingChunks,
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
      registration_id: 0,
      holding_for_replacement: false,
      support_resend: true,
      unconfirmed: SharedList::new(),
      remaining: RemainingChunks::none(),
      replies: VecDeque::new(),
    };
    state.request_next(state.demand.confirmed);
    state.behavior()
  }

  fn behavior(self) -> Behavior<ProducerController<T>> {
    Behaviors::try_receive(move |ctx, command: ProducerController<T>| {
      let mut state = self.clone();
      match command.0 {
        | ProducerCommand::Start(producer) => {
          enforce_local(&producer)?;
          state.producer = producer;
          if state.demand.requested && state.remaining.is_empty() {
            state.request_next(state.demand.confirmed);
          }
        },
        | ProducerCommand::Register(consumer) => {
          if state.consumer != consumer {
            state.registration_id = state.registration_id.saturating_add(1);
            state.consumer = consumer;
          }
          state.first_seq_nr = state.unconfirmed.oldest().map_or(state.demand.sent + 1, |(seq_nr, ..)| *seq_nr);
          state.holding_for_replacement = !state.unconfirmed.is_empty();
          if state.holding_for_replacement {
            state.start_resend_first_timer();
            state.resend_first();
          } else {
            state.connection.timers.cancel(RESEND_FIRST_TIMER_KEY);
          }
        },
        | ProducerCommand::Send(message) => state.send(ctx, message, None)?,
        | ProducerCommand::SendWithConfirmation(MessageWithConfirmation { message, reply_to }) => {
          state.send(ctx, message, Some(reply_to))?;
        },
        | ProducerCommand::Request { registration_id, window, support_resend, via_timeout } => {
          let is_current = registration_id == state.registration_id;
          let DeliveryDemand { requested, through: allowed, .. } = state.demand;
          let was_holding = state.holding_for_replacement;
          let through = if support_resend {
            window.through
          } else {
            state.demand.limit_without_resend(window.confirmed, window.through)
          };
          state.demand = state.demand.request(window.confirmed, through);
          state.on_confirmed(window.confirmed, is_current);
          // Every request sets the flag, also a late one of a replaced consumer
          // (`ProducerControllerImpl.scala:511-521`). Such a request must not drop the messages
          // that are already held for the new consumer (#2394).
          state.support_resend = support_resend;
          if !support_resend && (is_current || !was_holding) {
            state.unconfirmed = SharedList::new();
            state.holding_for_replacement = false;
          }
          if is_current
            && support_resend
            && (via_timeout
              || (!state.holding_for_replacement && (was_holding || window.confirmed == state.first_seq_nr)))
          {
            state.resend_unconfirmed();
          }
          if state.demand.through > allowed && !state.remaining.is_empty() {
            state.request_chunk();
          }
          if state.demand.requested && !requested {
            state.request_next(window.confirmed);
          }
        },
        | ProducerCommand::Ack { registration_id, seq_nr } => {
          let is_current = registration_id == state.registration_id;
          let was_holding = state.holding_for_replacement;
          state.demand = state.demand.acknowledge(seq_nr);
          state.on_confirmed(seq_nr, is_current);
          if is_current
            && !state.holding_for_replacement
            && (was_holding || seq_nr == state.first_seq_nr)
            && !state.unconfirmed.is_empty()
          {
            state.resend_unconfirmed();
          }
        },
        | ProducerCommand::Resend { registration_id, from_seq_nr } => {
          if registration_id != state.registration_id {
            return Ok(Behaviors::same());
          }
          state.resend_from(from_seq_nr);
        },
        | ProducerCommand::ResendFirst => {
          state.resend_first();
        },
        | ProducerCommand::SendChunk => state.send_next_chunk(),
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
  fn send(
    &mut self,
    ctx: &mut dyn ActorContext<ProducerController<T>>,
    message: T,
    reply_to: Option<ActorRef<u64>>,
  ) -> Result<(), ActorError> {
    if !self.remaining.is_empty() {
      return Err(ActorError::from(IllegalStateException::new(format!(
        "Received unexpected message before sending remaining [{}] chunks.",
        self.remaining.len()
      ))));
    }
    if self.demand.send().is_none() {
      return Err(self.without_demand().into());
    }
    let ack = reply_to.is_some();
    let size = self.connection.settings.chunk_large_messages_bytes;
    let whole = if size == 0 {
      Some(message)
    } else {
      self.remaining = RemainingChunks::new(ChunkedMessage::create(message, size, &*serialization(ctx)?)?, ack);
      None
    };
    if let Some(reply_to) = reply_to {
      // The message has the sequence of its last chunk (`ProducerControllerImpl.scala:778`).
      let count = self.remaining.len().max(1) as u64;
      self.replies.push_back((self.demand.sent.saturating_add(count), reply_to));
    }
    match whole {
      | Some(message) => self.send_part(MessageOrChunk::Message(message), ack),
      | None => self.send_next_chunk(),
    }
    Ok(())
  }

  /// Sends one chunk, unless the limit does not allow it yet. The request that raises the limit
  /// asks again (`ProducerControllerImpl.scala:714-733`).
  fn send_next_chunk(&mut self) {
    if self.demand.sent >= self.demand.through {
      return;
    }
    if let Some((chunk, ack)) = self.remaining.next() {
      self.remaining.advance();
      self.send_part(MessageOrChunk::Chunk(chunk), ack);
    }
  }

  /// One chunk for each message of the mailbox, so that others come in between.
  fn request_chunk(&self) {
    self.connection.self_ref.tell(ProducerController(ProducerCommand::SendChunk));
  }

  fn send_part(&mut self, message: MessageOrChunk<T>, ack: bool) {
    let Some(demand) = self.demand.send_chunk(message.is_last_chunk()) else {
      return;
    };
    let seq_nr = demand.sent;
    // Only the first chunk of a message can be marked, also when the consumer is replaced before
    // the rest is sent (`ProducerControllerImpl.scala:762`).
    let first = seq_nr == self.first_seq_nr && message.is_first_chunk();
    // The new consumer confirms nothing before it has the last chunk, so chunks do not wait for that.
    let held =
      self.holding_for_replacement && seq_nr != self.first_seq_nr && matches!(message, MessageOrChunk::Message(_));
    if self.support_resend {
      self.unconfirmed.push((seq_nr, message.clone(), ack));
    }
    if seq_nr == self.first_seq_nr {
      self.start_resend_first_timer();
    }
    // A message that is not kept can only be sent now.
    if !self.support_resend || !held {
      self.consumer.tell(self.sequenced(seq_nr, message, first, ack));
    }
    self.demand = demand;
    if self.remaining.is_empty() {
      if demand.requested {
        self.request_next(demand.confirmed);
      }
    } else if demand.sent < demand.through {
      self.request_chunk();
    }
  }

  fn start_resend_first_timer(&self) {
    self.connection.timers.start_timer_with_fixed_delay(
      RESEND_FIRST_TIMER_KEY,
      ProducerController(ProducerCommand::ResendFirst),
      self.connection.settings.resend_first_interval,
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
    if let Some((seq_nr, message, ack)) = self.unconfirmed.oldest() {
      if *seq_nr == self.first_seq_nr {
        self.consumer.tell(self.sequenced(*seq_nr, message.clone(), true, *ack));
        return;
      }
    }
    if self.demand.sent >= self.first_seq_nr {
      self.connection.timers.cancel(RESEND_FIRST_TIMER_KEY);
    }
  }

  fn resend_from(&mut self, from_seq_nr: u64) {
    if from_seq_nr == 0 {
      if let Some((head_seq_nr, ..)) = self.unconfirmed.oldest() {
        self.first_seq_nr = *head_seq_nr;
      }
    }
    for (seq_nr, message, ack) in self.unconfirmed.oldest_first() {
      if *seq_nr >= from_seq_nr {
        self.consumer.tell(self.sequenced(*seq_nr, message.clone(), *seq_nr == self.first_seq_nr, *ack));
      }
    }
  }

  fn resend_unconfirmed(&self) {
    for (seq_nr, message, ack) in self.unconfirmed.oldest_first() {
      self.consumer.tell(self.sequenced(*seq_nr, message.clone(), *seq_nr == self.first_seq_nr, *ack));
    }
  }

  fn sequenced(&self, seq_nr: u64, message: MessageOrChunk<T>, first: bool, ack: bool) -> ConsumerController<T> {
    ConsumerController(ConsumerCommand::Sequenced(SequencedMessage {
      producer_id: self.connection.id.clone(),
      seq_nr,
      message,
      first,
      ack,
      registration_id: self.registration_id,
      producer_controller: self.connection.self_ref.clone(),
    }))
  }

  fn on_confirmed(&mut self, new_confirmed_seq_nr: u64, is_current: bool) {
    while let Some((seq_nr, reply_to)) = self.replies.pop_front_if(|(seq_nr, _)| *seq_nr <= new_confirmed_seq_nr) {
      reply_to.tell(seq_nr);
    }
    if is_current && new_confirmed_seq_nr >= self.first_seq_nr {
      self.connection.timers.cancel(RESEND_FIRST_TIMER_KEY);
      self.holding_for_replacement = false;
    }
    if !self.holding_for_replacement
      && self.unconfirmed.oldest().is_some_and(|(seq_nr, ..)| *seq_nr <= new_confirmed_seq_nr)
    {
      let mut unconfirmed = SharedList::new();
      for entry in self.unconfirmed.oldest_first() {
        if entry.0 > new_confirmed_seq_nr {
          unconfirmed.push(entry.clone());
        }
      }
      self.unconfirmed = unconfirmed;
    }
  }
}
