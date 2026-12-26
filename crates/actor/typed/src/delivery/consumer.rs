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

//! In-order delivery and flow control for one producer at a time.

use alloc::{collections::VecDeque, format, sync::Arc};
use core::{mem, time::Duration};

use fraktor_actor_kernel::kernel::actor::{error::IllegalArgumentException, supervision::ActorError};
use fraktor_actor_typed_domain::{ChunkCollection, DeliveryArrival, DeliveryStash, DeliveryWindow};

use super::{
  enforce_local, serialization, CollectedChunks, Confirmed, ConsumerCommand, ConsumerController,
  ConsumerControllerSettings, Delivery, MessageOrChunk, ProducerCommand, ProducerController, SequencedMessage,
};
use crate::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, Signal},
  context::ActorContext,
  timer::TimerScheduler,
};

const RETRY_TIMER_KEY: &str = "Retry";

#[derive(Clone)]
pub(super) struct Consumer<T: 'static> {
  settings: ConsumerControllerSettings,
  confirm_to: ActorRef<Confirmed>,
  timers: TimerScheduler<ConsumerController<T>>,
  retry_interval: Duration,
  /// The associated producer, whose messages are delivered.
  producer: Option<ActorRef<ProducerController<T>>>,
  /// Registration generation echoed back in `Request`, `Ack`, and `Resend`.
  registration_id: u64,
  /// The producer this controller registered to and waits for.
  registering: Option<ActorRef<ProducerController<T>>>,
  destination: Option<ActorRef<Delivery<T>>>,
  window: DeliveryWindow,
  received: u64,
  /// Highest confirmed sequence of the associated producer, or 0.
  confirmed: u64,
  /// Chunks of the message that is still incomplete. A lost message or another producer controller
  /// does not clear them. The next first chunk does (`ConsumerControllerImpl.scala:499`).
  collected: CollectedChunks,
  in_flight: Option<Arc<SequencedMessage<T, T>>>,
  /// True after a sequence gap triggered `Resend`, until `received + 1` arrives.
  resending: bool,
  /// Messages that arrived before `Start` or while a delivery is in flight,
  /// bounded by `size` (`flowControlWindow`).
  stash: VecDeque<Arc<SequencedMessage<T>>>,
  /// `DeliverThenStop` arrived, and the messages held here come first.
  stopping: bool,
}

impl<T: Clone + Send + Sync + 'static> Consumer<T> {
  pub(super) fn new(
    settings: ConsumerControllerSettings,
    confirm_to: ActorRef<Confirmed>,
    timers: TimerScheduler<ConsumerController<T>>,
  ) -> Self {
    Self {
      settings,
      confirm_to,
      timers,
      retry_interval: settings.resend_interval_min,
      producer: None,
      registration_id: 0,
      registering: None,
      destination: None,
      window: DeliveryWindow::open(settings.flow_control_window),
      received: 0,
      confirmed: 0,
      collected: CollectedChunks::default(),
      in_flight: None,
      resending: false,
      stash: VecDeque::new(),
      stopping: false,
    }
  }

  pub(super) fn start_retry_timer(&mut self) {
    self.retry_interval = self.settings.resend_interval_min;
    self.timers.start_timer_with_fixed_delay(
      RETRY_TIMER_KEY,
      ConsumerController(ConsumerCommand::Retry),
      self.retry_interval,
    );
  }

  fn schedule_next_retry(&mut self) {
    if self.retry_interval < self.settings.resend_interval_max {
      let nanos = self.retry_interval.as_nanos();
      let grown_nanos = nanos.saturating_add(nanos / 2);
      let grown = u64::try_from(grown_nanos)
        .map_or(self.settings.resend_interval_max, Duration::from_nanos)
        .min(self.settings.resend_interval_max);
      if grown != self.retry_interval {
        self.retry_interval = grown;
        self.timers.start_timer_with_fixed_delay(
          RETRY_TIMER_KEY,
          ConsumerController(ConsumerCommand::Retry),
          self.retry_interval,
        );
      }
    }
  }

  fn reset_retry_timer(&mut self) {
    if self.retry_interval != self.settings.resend_interval_min {
      self.start_retry_timer();
    }
  }

  pub(super) fn behavior(self) -> Behavior<ConsumerController<T>> {
    let watched_destination = self.destination.clone();
    let (producer, registration_id, confirmed) = (self.producer.clone(), self.registration_id, self.confirmed);
    Behaviors::try_receive_with_signal(
      move |ctx, command: ConsumerController<T>| {
        let mut state = self.clone();
        match command.0 {
          | ConsumerCommand::Start(destination) => state.start(ctx, destination)?,
          | ConsumerCommand::Register(producer) if state.producer.as_ref() != Some(&producer) => {
            state.start_retry_timer();
            producer.tell(ProducerController(ProducerCommand::Register(ctx.self_ref())));
            state.registering = Some(producer);
            state.resending = false;
          },
          | ConsumerCommand::Sequenced(sequenced) => state.on_sequenced(ctx, sequenced)?,
          | ConsumerCommand::Confirm if state.in_flight.is_none() => {
            ctx.log().warn("Received unexpected Confirmed from consumer.");
            return Ok(Behaviors::unhandled());
          },
          | ConsumerCommand::Confirm => return state.confirm(ctx),
          | ConsumerCommand::DeliverThenStop if state.is_drained() => return Ok(Behaviors::stopped()),
          | ConsumerCommand::DeliverThenStop => state.stopping = true,
          | ConsumerCommand::Retry => state.on_retry(ctx)?,
          | _ => return Ok(Behaviors::same()),
        }
        Ok(state.behavior())
      },
      move |_, signal| match signal {
        | Signal::Terminated(terminated)
          if watched_destination
            .as_ref()
            .is_some_and(|destination| terminated.actor_ref() == &destination.to_nothing()) =>
        {
          Ok(Behaviors::stopped())
        },
        | Signal::PostStop => {
          acknowledge(producer.as_ref(), registration_id, confirmed);
          Ok(Behaviors::same())
        },
        | _ => Ok(Behaviors::unhandled()),
      },
    )
  }

  fn advertise(&self, via_timeout: bool) -> Result<(), ActorError> {
    if let Some(producer) = &self.producer {
      let window = DeliveryWindow { confirmed: self.confirmed, ..self.window };
      if !window.is_request_valid() {
        return Err(ActorError::from(IllegalArgumentException::new(format!(
          "requirement failed: confirmedSeqNr [{}] should be <= requestUpToSeqNr [{}]",
          window.confirmed, window.through
        ))));
      }
      producer.tell(ProducerController(ProducerCommand::Request {
        registration_id: self.registration_id,
        window,
        support_resend: !self.settings.only_flow_control,
        via_timeout,
      }));
    }
    Ok(())
  }

  fn retry_request(&mut self) -> Result<(), ActorError> {
    if self.settings.only_flow_control {
      self.window = self.window.retry_without_resend(self.received, self.settings.flow_control_window);
    }
    self.advertise(true)
  }

  fn on_retry(&mut self, ctx: &dyn ActorContext<ConsumerController<T>>) -> Result<(), ActorError> {
    if self.destination.is_none() {
      // ConsumerControllerImpl.scala:177-182: before Start, Retry stays at resendIntervalMin
      // and only repeats RegisterConsumer.
      if let Some(reg) = &self.registering {
        reg.tell(ProducerController(ProducerCommand::Register(ctx.self_ref())));
      }
      return Ok(());
    }
    if self.in_flight.is_some() {
      return Ok(());
    }
    self.schedule_next_retry();
    if let Some(reg) = &self.registering {
      reg.tell(ProducerController(ProducerCommand::Register(ctx.self_ref())));
    } else if self.resending {
      if let Some(producer) = &self.producer {
        producer.tell(ProducerController(ProducerCommand::Resend {
          registration_id: self.registration_id,
          from_seq_nr: self.received.saturating_add(1),
        }));
      }
    } else {
      self.retry_request()?;
    }
    Ok(())
  }

  /// A consumer that starts again does not know the delivery in flight any more, so it
  /// receives that one again. A consumer on another node fails the controller.
  fn start(
    &mut self,
    ctx: &mut dyn ActorContext<ConsumerController<T>>,
    destination: ActorRef<Delivery<T>>,
  ) -> Result<(), ActorError> {
    let initial_start = self.destination.is_none();
    if let Some(in_flight) = &self.in_flight {
      destination.tell(self.delivery(in_flight));
    }
    enforce_local(&destination)?;
    if self.destination.as_ref() != Some(&destination) {
      if let Some(previous) = &self.destination {
        ctx.unwatch(previous);
      }
      ctx.watch(&destination);
      self.destination = Some(destination);
    }
    if initial_start {
      // ConsumerControllerImpl.scala:151-155, 285: RetryTimer starts fresh upon initial Start.
      self.start_retry_timer();
    }
    self.deliver_stashed(ctx)?;
    Ok(())
  }

  fn delivery(&self, sequenced: &SequencedMessage<T, T>) -> Delivery<T> {
    Delivery {
      producer_id: sequenced.producer_id.clone(),
      seq_nr: sequenced.seq_nr,
      message: sequenced.message.clone(),
      confirm_to: self.confirm_to.clone(),
    }
  }

  fn on_sequenced(
    &mut self,
    ctx: &mut dyn ActorContext<ConsumerController<T>>,
    sequenced: SequencedMessage<T>,
  ) -> Result<(), ActorError> {
    if self.destination.is_none() {
      if self.stash.len() < self.settings.flow_control_window as usize {
        self.stash.push_back(Arc::new(sequenced));
      }
      return Ok(());
    }
    if let Some(held) = &self.in_flight {
      let stash_len = u32::try_from(self.stash.len()).unwrap_or(u32::MAX);
      let same_producer = sequenced.producer_controller == held.producer_controller;
      match DeliveryStash::decide(
        held.seq_nr,
        stash_len,
        self.settings.flow_control_window,
        sequenced.seq_nr,
        same_producer,
      ) {
        | DeliveryStash::Duplicate => {
          if sequenced.first && sequenced.registration_id > self.registration_id {
            self.registration_id = sequenced.registration_id;
          }
        },
        | DeliveryStash::DropFull => {},
        | DeliveryStash::Stash => {
          self.stash.push_back(Arc::new(sequenced));
        },
      }
      return Ok(());
    }
    self.handle_sequenced(ctx, sequenced)
  }

  /// Takes stashed messages until one is in flight or a gap enters `resending`.
  fn deliver_stashed(&mut self, ctx: &mut dyn ActorContext<ConsumerController<T>>) -> Result<(), ActorError> {
    while self.in_flight.is_none() && !self.resending {
      if self.destination.is_none() {
        return Ok(());
      }
      let Some(sequenced) = self.stash.pop_front() else {
        return Ok(());
      };
      self.handle_sequenced(ctx, Arc::unwrap_or_clone(sequenced))?;
    }
    Ok(())
  }

  /// Delivers a whole message, or collects a chunk until its message is complete
  /// (`ConsumerControllerImpl.scala:498-533`).
  fn deliver(
    &mut self,
    ctx: &mut dyn ActorContext<ConsumerController<T>>,
    sequenced: SequencedMessage<T>,
  ) -> Result<(), ActorError> {
    self.received = sequenced.seq_nr;
    let message = &sequenced.message;
    let collection = ChunkCollection::decide(message.is_first_chunk(), message.is_last_chunk());
    if matches!(collection, ChunkCollection::Begin | ChunkCollection::Whole) {
      self.collected = CollectedChunks::default();
    }
    let chunk = match &sequenced.message {
      | MessageOrChunk::Message(message) => {
        let message = message.clone();
        self.deliver_now(sequenced.with_message(message));
        return Ok(());
      },
      | MessageOrChunk::Chunk(chunk) => chunk,
    };
    let collected = mem::take(&mut self.collected).with(chunk, sequenced.first);
    if matches!(collection, ChunkCollection::Begin | ChunkCollection::Append) {
      self.collected = collected;
      return self.request_while_collecting(sequenced.seq_nr);
    }
    let message = collected.assemble(chunk, &*serialization(ctx)?)?;
    let first = collected.first();
    if first {
      // The confirmation of the last chunk confirms the first message of the producer controller
      // (`ConsumerControllerImpl.scala:547, 565-574`).
      self.window = DeliveryWindow::open_at(sequenced.seq_nr, self.settings.flow_control_window);
    }
    self.deliver_now(SequencedMessage { first, ..sequenced.with_message(message) });
    Ok(())
  }

  fn deliver_now(&mut self, sequenced: SequencedMessage<T, T>) {
    if let Some(destination) = &self.destination {
      destination.tell(self.delivery(&sequenced));
      self.in_flight = Some(Arc::new(sequenced));
    }
  }

  /// Nothing is confirmed before the last chunk, so the window has to grow without a confirmation.
  fn request_while_collecting(&mut self, seq_nr: u64) -> Result<(), ActorError> {
    if let Some(window) = self.window.collect(seq_nr, self.settings.flow_control_window) {
      self.window = window;
      self.advertise(false)?;
      self.start_retry_timer();
    }
    Ok(())
  }

  fn handle_sequenced(
    &mut self,
    ctx: &mut dyn ActorContext<ConsumerController<T>>,
    sequenced: SequencedMessage<T>,
  ) -> Result<(), ActorError> {
    if !self.resending {
      self.reset_retry_timer();
    }
    let associated = self.producer.as_ref() == Some(&sequenced.producer_controller);
    let registering = self.registering.is_some();
    let arrival = if self.settings.only_flow_control {
      DeliveryArrival::decide_without_resend(self.received, sequenced.seq_nr, sequenced.first, associated, registering)
    } else {
      DeliveryArrival::decide(self.received, sequenced.seq_nr, sequenced.first, associated, registering, self.resending)
    };
    match arrival {
      | DeliveryArrival::Associate => {
        self.resending = false;
        self.associate(&sequenced)?;
        self.deliver(ctx, sequenced)?;
      },
      | DeliveryArrival::ResendAll => {
        sequenced.producer_controller.tell(ProducerController(ProducerCommand::Resend {
          registration_id: sequenced.registration_id,
          from_seq_nr: 0,
        }));
        self.stash.clear();
        self.start_retry_timer();
        self.resending = true;
      },
      | DeliveryArrival::Next => {
        self.resending = false;
        self.deliver(ctx, sequenced)?;
      },
      | DeliveryArrival::Gap => {
        let expected = self.received.saturating_add(1);
        sequenced.producer_controller.tell(ProducerController(ProducerCommand::Resend {
          registration_id: self.registration_id,
          from_seq_nr: expected,
        }));
        self.stash.clear();
        self.start_retry_timer();
        self.resending = true;
      },
      | DeliveryArrival::RetryRequest => {
        if sequenced.registration_id > self.registration_id {
          self.registration_id = sequenced.registration_id;
        }
        self.retry_request()?;
      },
      | DeliveryArrival::Discard => {},
    }
    Ok(())
  }

  fn associate(&mut self, sequenced: &SequencedMessage<T>) -> Result<(), ActorError> {
    if self.registering.as_ref() == Some(&sequenced.producer_controller) {
      self.registering = None;
    }
    self.producer = Some(sequenced.producer_controller.clone());
    self.registration_id = sequenced.registration_id;
    let size = self.settings.flow_control_window;
    self.window = if self.settings.only_flow_control {
      DeliveryWindow::open_without_resend(sequenced.seq_nr, size, sequenced.first)
    } else {
      DeliveryWindow::open_at(sequenced.seq_nr, size)
    };
    self.confirmed = 0;
    self.advertise(false)
  }

  fn is_drained(&self) -> bool {
    let stash_len = u32::try_from(self.stash.len()).unwrap_or(u32::MAX);
    DeliveryStash::is_drained(stash_len, self.received, self.confirmed)
  }

  fn confirm(
    mut self,
    ctx: &mut dyn ActorContext<ConsumerController<T>>,
  ) -> Result<Behavior<ConsumerController<T>>, ActorError> {
    if let Some(sequenced) = self.in_flight.take() {
      self.confirmed = sequenced.seq_nr;
      let window = self.window.confirm(sequenced.seq_nr, self.settings.flow_control_window);
      if window != self.window {
        let extended = window.through > self.window.through;
        self.window = window;
        self.advertise(false)?;
        if extended {
          // ConsumerControllerImpl.scala:581: reset interval since Request was just sent.
          self.start_retry_timer();
        }
      } else if sequenced.ack {
        acknowledge(self.producer.as_ref(), self.registration_id, sequenced.seq_nr);
      }
      if self.stopping && self.is_drained() {
        // ConsumerControllerImpl.scala:594-599: `PostStop` still acknowledges the confirmation
        // before this one, and the callback acknowledges this one after it.
        return Ok(Behaviors::stopped_with_post_stop(move || {
          acknowledge(self.producer.as_ref(), self.registration_id, self.confirmed);
        }));
      }
      self.deliver_stashed(ctx)?;
    }
    Ok(self.behavior())
  }
}

fn acknowledge<T>(producer: Option<&ActorRef<ProducerController<T>>>, registration_id: u64, seq_nr: u64)
where
  T: Clone + Send + Sync + 'static,
{
  if let Some(producer) = producer {
    producer.tell(ProducerController(ProducerCommand::Ack { registration_id, seq_nr }));
  }
}
