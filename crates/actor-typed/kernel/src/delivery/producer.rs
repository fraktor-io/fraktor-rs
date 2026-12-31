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

use alloc::{collections::VecDeque, format, vec::Vec};

use fraktor_actor_kernel::kernel::{
  actor::{scheduler::ScheduleError, supervision::ActorError},
  collections::drop_one_by_one::DropOneByOne,
  routing::TimeoutError,
};
use fraktor_actor_port::execution_host;
use fraktor_actor_typed_domain::{DeliveryDemand, DeliveryWindow, DurableQueueAttempt};

use super::{
  durable_producer_queue::{Command, MessageSent, State, StoreMessageSentAck, NO_QUALIFIER},
  enforce_local, serialization, ChunkedMessage, ConsumerCommand, ConsumerController, DeliveryStateError,
  MessageOrChunk, MessageWithConfirmation, ProducerCommand, ProducerConnection, ProducerController, RemainingChunks,
  RequestNext, SequencedMessage,
};
use crate::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
  context::ActorContext,
  logging::LoggerOps,
};

const RESEND_FIRST_TIMER_KEY: &str = "ResendFirst";

pub(super) struct Producer<T: 'static> {
  connection: ProducerConnection<T>,
  producer: ActorRef<RequestNext<T>>,
  consumer: ActorRef<ConsumerController<T>>,
  demand: DeliveryDemand,
  first_seq_nr: u64,
  /// The first message that the durable queue gave back. It stays marked as the first one for a
  /// consumer controller (`ProducerControllerImpl.scala:246-248`).
  loaded_first_seq_nr: Option<u64>,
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
  unconfirmed: DropOneByOne<VecDeque<(u64, MessageOrChunk<T>, bool)>>,
  /// Chunks after the last one that was sent. The producer is not asked for another message until
  /// all of them are sent (`ProducerControllerImpl.scala:426-437`).
  remaining: RemainingChunks<T>,
  /// Sequence of the first remaining chunk while the durable queue stores it.
  storing: Option<u64>,
  replies: VecDeque<(u64, ActorRef<u64>)>,
}

impl<T: Clone + Send + Sync + 'static> Producer<T> {
  /// Goes on from `loaded`. Asks the producer for the next message, or sends the first unconfirmed
  /// one again (`ProducerControllerImpl.scala:240-262, 319-344`).
  pub(super) fn connect(
    ctx: &mut dyn ActorContext<ProducerController<T>>,
    connection: ProducerConnection<T>,
    producer: ActorRef<RequestNext<T>>,
    consumer: ActorRef<ConsumerController<T>>,
    loaded: State<T>,
  ) -> Behavior<ProducerController<T>> {
    let state = Self {
      connection,
      producer,
      consumer,
      demand: loaded.progress().demand(loaded.unconfirmed.is_empty()),
      first_seq_nr: loaded.highest_confirmed_seq_nr.saturating_add(1),
      loaded_first_seq_nr: loaded.unconfirmed.first().map(|sent| sent.seq_nr),
      registration_id: 0,
      holding_for_replacement: false,
      support_resend: true,
      unconfirmed: DropOneByOne(
        loaded.unconfirmed.into_iter().map(|sent| (sent.seq_nr, sent.message, sent.ack)).collect(),
      ),
      remaining: RemainingChunks::none(),
      storing: None,
      replies: VecDeque::new(),
    };
    if state.demand.requested {
      state.request_next(state.demand.confirmed);
    } else {
      ctx.log().debug_n("Starting with [{}] unconfirmed.", &[&state.unconfirmed.len()]);
      state.connection.self_ref.tell(ProducerController(ProducerCommand::ResendFirst));
    }
    Behaviors::try_receive_mut(state, Self::on_command)
  }

  /// Handles one command. A failure leaves the state as it was, because Pekko's state is a value
  /// that only a successful command replaces.
  fn on_command(
    &mut self,
    ctx: &mut dyn ActorContext<ProducerController<T>>,
    command: ProducerController<T>,
  ) -> Result<Behavior<ProducerController<T>>, ActorError> {
    match command.0 {
      | ProducerCommand::Start(producer) => self.start(producer)?,
      | ProducerCommand::Register(consumer) => self.register(consumer)?,
      | ProducerCommand::Send(message) => self.send(ctx, message, None)?,
      | ProducerCommand::SendWithConfirmation(MessageWithConfirmation { message, reply_to }) => {
        self.send(ctx, message, Some(reply_to))?;
      },
      | ProducerCommand::Request { registration_id, window, support_resend, via_timeout } => {
        self.on_request(registration_id, window, support_resend, via_timeout);
      },
      | ProducerCommand::Ack { registration_id, seq_nr } => self.on_ack(registration_id, seq_nr),
      | ProducerCommand::Resend { registration_id, from_seq_nr } => {
        if registration_id == self.registration_id {
          self.resend_from(from_seq_nr);
        }
      },
      | ProducerCommand::ResendFirst => self.resend_first(),
      | ProducerCommand::SendChunk => self.on_send_chunk(ctx)?,
      | ProducerCommand::StoreMessageSentCompleted { seq_nr } => self.on_stored(ctx, seq_nr)?,
      | ProducerCommand::StoreMessageSentFailed { sent, attempt } => self.on_store_failed(ctx, sent, attempt)?,
      | ProducerCommand::DurableQueueTerminated => return Err(DeliveryStateError::DurableQueueTerminated.into()),
      | ProducerCommand::LoadStateReply(_) | ProducerCommand::LoadStateFailed(_) => {
        return Err(ActorError::message("Unexpected message: the state of the durable queue is loaded."));
      },
    }
    Ok(Behaviors::same())
  }

  fn start(&mut self, producer: ActorRef<RequestNext<T>>) -> Result<(), ActorError> {
    enforce_local(&producer)?;
    self.producer = producer;
    if self.demand.requested && self.remaining.is_empty() {
      self.request_next(self.demand.confirmed);
    }
    Ok(())
  }

  fn register(&mut self, consumer: ActorRef<ConsumerController<T>>) -> Result<(), ScheduleError> {
    if !self.unconfirmed.is_empty() {
      self.start_resend_first_timer()?;
    }
    if self.consumer != consumer {
      self.registration_id = self.registration_id.saturating_add(1);
      self.consumer = consumer;
    }
    self.first_seq_nr = self.unconfirmed.front().map_or(self.demand.sent + 1, |(seq_nr, ..)| *seq_nr);
    self.holding_for_replacement = !self.unconfirmed.is_empty();
    if self.holding_for_replacement {
      self.resend_first();
    } else {
      self.connection.timers.cancel(RESEND_FIRST_TIMER_KEY);
    }
    Ok(())
  }

  fn on_request(&mut self, registration_id: u64, window: DeliveryWindow, support_resend: bool, via_timeout: bool) {
    let is_current = registration_id == self.registration_id;
    let was_holding = self.holding_for_replacement;
    let through =
      if support_resend { window.through } else { self.demand.limit_without_resend(window.confirmed, window.through) };
    let confirmed = self.on_confirmed(window.confirmed, is_current);
    if is_current
      && support_resend
      && (via_timeout || (!self.holding_for_replacement && (was_holding || window.confirmed == self.first_seq_nr)))
    {
      self.resend_unconfirmed();
    }
    // Every request sets the flag, also a late one of a replaced consumer
    // (`ProducerControllerImpl.scala:511-521`). Such a request must not drop the messages
    // that are already held for the new consumer (#2394).
    self.support_resend = support_resend;
    if !support_resend && (is_current || !was_holding) {
      self.unconfirmed.clear();
      self.holding_for_replacement = false;
    }
    // Cloning a message to send it again can panic. The new demand is taken after that, so that
    // the producer is still asked for the next message when a later request arrives.
    self.raise_demand(confirmed, through);
  }

  /// Goes on with the message or asks for the next one, unless the durable queue is storing a message
  /// (`ProducerControllerImpl.scala:499-521`).
  fn raise_demand(&mut self, confirmed: u64, through: u64) {
    let before = self.demand;
    self.demand = before.request(confirmed, through);
    if self.storing.is_some() {
      self.demand.requested = before.requested;
      return;
    }
    if self.demand.through > before.through && !self.remaining.is_empty() {
      self.request_chunk();
    }
    if self.demand.requested && !before.requested {
      self.request_next(confirmed);
    }
  }

  fn on_ack(&mut self, registration_id: u64, seq_nr: u64) {
    let is_current = registration_id == self.registration_id;
    let was_holding = self.holding_for_replacement;
    let confirmed = self.on_confirmed(seq_nr, is_current);
    self.demand = self.demand.acknowledge(confirmed);
    if is_current && !self.holding_for_replacement && (was_holding || seq_nr == self.first_seq_nr) {
      self.resend_unconfirmed();
    }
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
      return Err(ActorError::from(DeliveryStateError::ChunksRemaining { remaining: self.remaining.len() }));
    }
    let ack = reply_to.is_some();
    let sent = self.demand.sent;
    let size = self.connection.settings.chunk_large_messages_bytes;
    if self.connection.durable_queue.is_some() {
      let parts = if size == 0 { Vec::from([MessageOrChunk::Message(message)]) } else { chunks(ctx, message, size)? };
      if let Some(reply_to) = reply_to {
        self.replies.push_back((sent.saturating_add(parts.len() as u64), reply_to));
      }
      self.remaining = RemainingChunks::new(parts, ack);
      self.store_next_part(ctx);
      return Ok(());
    }
    if self.demand.send().is_none() {
      return Err(self.without_demand().into());
    }
    let count = if size == 0 {
      self.start_timer_of_next_message()?;
      self.send_part(MessageOrChunk::Message(message), ack);
      1
    } else {
      let chunks = chunks(ctx, message, size)?;
      let count = chunks.len() as u64;
      self.remaining = RemainingChunks::new(chunks, ack);
      if let Err(refused) = self.send_next_chunk() {
        self.remaining = RemainingChunks::none();
        return Err(refused.into());
      }
      count
    };
    if let Some(reply_to) = reply_to {
      // The message has the sequence of its last chunk (`ProducerControllerImpl.scala:778`).
      self.replies.push_back((sent.saturating_add(count), reply_to));
    }
    Ok(())
  }

  /// Goes on with the next chunk, unless the limit does not allow it yet or the durable queue is
  /// storing it. The request that raises the limit asks again
  /// (`ProducerControllerImpl.scala:714-733`).
  fn on_send_chunk(&mut self, ctx: &mut dyn ActorContext<ProducerController<T>>) -> Result<(), ScheduleError> {
    if self.connection.durable_queue.is_none() {
      return self.send_next_chunk();
    }
    if self.storing.is_none() && self.demand.sent < self.demand.through {
      self.store_next_part(ctx);
    }
    Ok(())
  }

  /// Sends one chunk, if the limit allows it.
  fn send_next_chunk(&mut self) -> Result<(), ScheduleError> {
    if self.demand.sent >= self.demand.through {
      return Ok(());
    }
    if !self.remaining.is_empty() {
      self.start_timer_of_next_message()?;
    }
    if let Some((part, ack)) = self.remaining.pop_next() {
      self.send_part(part, ack);
    }
    Ok(())
  }

  /// Stores the next part of the message. It is sent when the queue has acknowledged it
  /// (`ProducerControllerImpl.scala:773-807`).
  fn store_next_part(&mut self, ctx: &mut dyn ActorContext<ProducerController<T>>) {
    let Some((message, ack)) = self.remaining.next() else {
      return;
    };
    let sent = message_sent(self.demand.sent + 1, message.clone(), ack);
    self.store(ctx, sent, DurableQueueAttempt::FIRST);
  }

  /// Asks the durable queue to store `sent` (`ProducerControllerImpl.scala:847-854`).
  fn store(
    &mut self,
    ctx: &mut dyn ActorContext<ProducerController<T>>,
    sent: MessageSent<T>,
    attempt: DurableQueueAttempt,
  ) {
    let Some(durable_queue) = &self.connection.durable_queue else {
      return;
    };
    let seq_nr = sent.seq_nr;
    let to_store = sent.clone();
    ctx.ask(
      durable_queue,
      self.connection.settings.durable_queue_request_timeout,
      move |reply_to| Command::StoreMessageSent { sent: to_store, reply_to },
      move |stored: Result<StoreMessageSentAck, _>| {
        ProducerController(match stored {
          | Ok(_) => ProducerCommand::StoreMessageSentCompleted { seq_nr },
          | Err(_) => ProducerCommand::StoreMessageSentFailed { sent: sent.clone(), attempt },
        })
      },
    );
    self.storing = Some(seq_nr);
  }

  /// Sends a message that is stored, and tells the producer that it is
  /// (`ProducerControllerImpl.scala:562-586`).
  fn on_stored(&mut self, ctx: &mut dyn ActorContext<ProducerController<T>>, seq_nr: u64) -> Result<(), ActorError> {
    if self.storing != Some(seq_nr) {
      ctx.log().debug2(
        "Received StoreMessageSentCompleted for seqNr [{}] but waiting for [{}]. Probably due to retry.",
        seq_nr,
        self.storing.unwrap_or_default(),
      );
      return Ok(());
    }
    let reply = self.replies.iter().position(|(replied, _)| *replied == seq_nr);
    if let Some((_, reply_to)) = reply.and_then(|index| self.replies.get(index)) {
      reply_to.tell(seq_nr);
    }
    // A message without demand is stored all the same, and then fails the controller
    // (`ProducerControllerImpl.scala:411, 449-455`).
    if self.demand.send().is_none() {
      return Err(self.without_demand().into());
    }
    self.start_timer_of_next_message()?;
    reply.and_then(|index| self.replies.remove(index));
    self.storing = None;
    if let Some((part, ack)) = self.remaining.pop_next() {
      self.send_part(part, ack);
    }
    Ok(())
  }

  /// Stores a message again that the durable queue did not acknowledge in time, until the attempts
  /// are used up (`ProducerControllerImpl.scala:588-643`).
  fn on_store_failed(
    &mut self,
    ctx: &mut dyn ActorContext<ProducerController<T>>,
    sent: MessageSent<T>,
    failed: DurableQueueAttempt,
  ) -> Result<(), ActorError> {
    let seq_nr = sent.seq_nr;
    if self.storing != Some(seq_nr) {
      return Ok(());
    }
    let (DurableQueueAttempt(attempt), limit) = (failed, self.connection.settings.durable_queue_retry_attempts);
    let Some(next) = failed.retry(limit) else {
      let gave_up = format!("StoreMessageSentFailed seqNr [{seq_nr}] failed after [{attempt}] attempts, giving up.");
      ctx.log().error(&gave_up);
      return Err(TimeoutError::new(gave_up).into());
    };
    ctx
      .log()
      .warn_n("StoreMessageSent seqNr [{}] failed, attempt [{}] of [{}], retrying.", &[&seq_nr, &attempt, &limit]);
    let sent = if sent.is_first_chunk() { sent } else { self.go_back_to_first_chunk(ctx)? };
    self.store(ctx, sent, next);
    Ok(())
  }

  /// Takes back the chunks of the message that were sent already, because the durable queue drops
  /// the chunks of an incomplete message when it starts again
  /// (`ProducerControllerImpl.scala:606-638`).
  fn go_back_to_first_chunk(
    &mut self,
    ctx: &mut dyn ActorContext<ProducerController<T>>,
  ) -> Result<MessageSent<T>, DeliveryStateError> {
    let index = self.unconfirmed.iter().rposition(|(_, message, _)| message.is_first_chunk());
    let Some((index, (seq_nr, chunk, ack))) = index.and_then(|index| Some((index, self.unconfirmed.get(index)?)))
    else {
      let unconfirmed = self.unconfirmed.iter().map(|(seq_nr, ..)| *seq_nr).collect();
      return Err(DeliveryStateError::FirstChunkNotFound { unconfirmed });
    };
    let first_chunk = message_sent(*seq_nr, chunk.clone(), *ack);
    let sent = self.unconfirmed.split_off(index);
    self.remaining.put_back(sent.into_iter().map(|(_, chunk, _)| chunk).collect());
    self.demand = self.demand.rewind(first_chunk.seq_nr);
    ctx.log().debug2("Store all [{}] chunks again, starting at seqNr [{}].", self.remaining.len(), first_chunk.seq_nr);
    Ok(first_chunk)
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
    // The new consumer confirms nothing before it has the last chunk, so chunks do not wait for that.
    let held =
      self.holding_for_replacement && seq_nr != self.first_seq_nr && matches!(message, MessageOrChunk::Message(_));
    if self.support_resend {
      self.unconfirmed.push_back((seq_nr, message.clone(), ack));
    }
    // A message that is not kept can only be sent now.
    if !self.support_resend || !held {
      let first = message.is_first_chunk() && self.is_first(seq_nr);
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

  /// Starts the timer that sends the first message again, when the next one is the first
  /// (`ProducerControllerImpl.scala:421-422`). It comes before the message is taken, because the
  /// scheduler can refuse it.
  fn start_timer_of_next_message(&self) -> Result<(), ScheduleError> {
    if self.demand.sent + 1 == self.first_seq_nr {
      self.start_resend_first_timer()?;
    }
    Ok(())
  }

  fn start_resend_first_timer(&self) -> Result<(), ScheduleError> {
    self.connection.timers.start_timer_with_fixed_delay(
      RESEND_FIRST_TIMER_KEY,
      ProducerController(ProducerCommand::ResendFirst),
      self.connection.settings.resend_first_interval,
    )
  }

  /// Whether the message with this sequence is marked as the first one for a consumer controller.
  fn is_first(&self, seq_nr: u64) -> bool {
    seq_nr == self.first_seq_nr || Some(seq_nr) == self.loaded_first_seq_nr
  }

  fn without_demand(&self) -> DeliveryStateError {
    DeliveryStateError::NoDemand {
      requested: self.demand.requested,
      through: self.demand.through,
      current: self.demand.sent + 1,
    }
  }

  fn resend_first(&self) {
    if let Some((seq_nr, message, ack)) = self.unconfirmed.front() {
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
      if let Some((head_seq_nr, ..)) = self.unconfirmed.front() {
        self.first_seq_nr = *head_seq_nr;
      }
    }
    for (seq_nr, message, ack) in self.unconfirmed.iter() {
      if *seq_nr >= from_seq_nr {
        self.consumer.tell(self.sequenced(*seq_nr, message.clone(), self.is_first(*seq_nr), *ack));
      }
    }
  }

  fn resend_unconfirmed(&self) {
    for (seq_nr, message, ack) in self.unconfirmed.iter() {
      self.consumer.tell(self.sequenced(*seq_nr, message.clone(), self.is_first(*seq_nr), *ack));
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

  /// A late request can extend the window, but its confirmation must leave the durable queue
  /// and the sequence used to detect the next write in sync (#2394).
  fn on_confirmed(&mut self, new_confirmed_seq_nr: u64, is_current: bool) -> u64 {
    if !is_current && self.connection.durable_queue.is_some() {
      return self.demand.confirmed;
    }
    while let Some((seq_nr, reply_to)) = self.replies.pop_front_if(|(seq_nr, _)| *seq_nr <= new_confirmed_seq_nr) {
      reply_to.tell(seq_nr);
    }
    if is_current && new_confirmed_seq_nr >= self.first_seq_nr {
      self.connection.timers.cancel(RESEND_FIRST_TIMER_KEY);
      self.holding_for_replacement = false;
    }
    if !self.holding_for_replacement {
      while self.unconfirmed.pop_front_if(|(seq_nr, ..)| *seq_nr <= new_confirmed_seq_nr).is_some() {}
    }
    // The confirmation can be written behind, because messages are delivered at least once
    // (`ProducerControllerImpl.scala:550-558`).
    if let Some(durable_queue) = &self.connection.durable_queue {
      if new_confirmed_seq_nr > self.demand.confirmed {
        durable_queue.tell(Command::StoreMessageConfirmed {
          seq_nr: new_confirmed_seq_nr,
          confirmation_qualifier: NO_QUALIFIER.into(),
          timestamp_millis: now_millis(),
        });
      }
    }
    new_confirmed_seq_nr
  }
}

/// Serializes `message` and splits it into chunks of `size` bytes.
fn chunks<T: Clone + Send + Sync + 'static>(
  ctx: &mut dyn ActorContext<ProducerController<T>>,
  message: T,
  size: u32,
) -> Result<Vec<MessageOrChunk<T>>, ActorError> {
  let chunks = ChunkedMessage::create(message, size, &*serialization(ctx)?)?;
  Ok(chunks.into_iter().map(MessageOrChunk::Chunk).collect())
}

fn message_sent<T>(seq_nr: u64, message: MessageOrChunk<T>, ack: bool) -> MessageSent<T> {
  let confirmation_qualifier = NO_QUALIFIER.into();
  MessageSent { seq_nr, message, ack, confirmation_qualifier, timestamp_millis: now_millis() }
}

/// `System.currentTimeMillis`, or 0 on a host without a wall clock.
fn now_millis() -> i64 {
  execution_host().wall_clock_millis().unwrap_or_default()
}
