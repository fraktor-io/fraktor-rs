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

use alloc::collections::VecDeque;
use core::time::Duration;

use fraktor_actor_kernel::kernel::{
  actor::{scheduler::ScheduleError, supervision::ActorError},
  collections::drop_one_by_one::DropOneByOne,
};
use fraktor_actor_typed_domain::{ChunkCollection, DeliveryArrival, DeliveryStash, DeliveryWindow};

use super::{
  enforce_local, serialization, ChunkedMessage, CollectedChunks, Confirmed, ConsumerCommand, ConsumerController,
  ConsumerControllerSettings, Delivery, DeliveryArgumentError, MessageOrChunk, ProducerCommand, ProducerController,
  SequencedMessage,
};
use crate::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, Signal},
  context::ActorContext,
  timer::TimerScheduler,
};

const RETRY_TIMER_KEY: &str = "Retry";

/// The state that one behavior keeps and changes in place. Pekko replaces a `State` value once a
/// command has succeeded (`ConsumerControllerImpl.scala:498-533`), so a step that can fail comes
/// before the first change here.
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
  in_flight: Option<SequencedMessage<T, T>>,
  /// True after a sequence gap triggered `Resend`, until `received + 1` arrives.
  resending: bool,
  /// Messages that arrived before `Start` or while a delivery is in flight,
  /// bounded by `size` (`flowControlWindow`).
  stash: DropOneByOne<VecDeque<SequencedMessage<T>>>,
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
      collected: CollectedChunks::none(),
      in_flight: None,
      resending: false,
      stash: DropOneByOne::default(),
      stopping: false,
    }
  }

  pub(super) fn start_retry_timer(&mut self) -> Result<(), ScheduleError> {
    self.retry_interval = self.settings.resend_interval_min;
    self.timers.start_timer_with_fixed_delay(
      RETRY_TIMER_KEY,
      ConsumerController(ConsumerCommand::Retry),
      self.retry_interval,
    )
  }

  fn schedule_next_retry(&mut self) -> Result<(), ScheduleError> {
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
        )?;
      }
    }
    Ok(())
  }

  fn reset_retry_timer(&mut self) -> Result<(), ScheduleError> {
    if self.retry_interval != self.settings.resend_interval_min {
      self.start_retry_timer()?;
    }
    Ok(())
  }

  pub(super) fn behavior(self) -> Behavior<ConsumerController<T>> {
    Behaviors::try_receive_mut_with_signal(self, Self::on_command, |state, _, signal| Ok(state.on_signal(signal)))
  }

  fn on_command(
    &mut self,
    ctx: &mut dyn ActorContext<ConsumerController<T>>,
    command: ConsumerController<T>,
  ) -> Result<Behavior<ConsumerController<T>>, ActorError> {
    match command.0 {
      | ConsumerCommand::Start(destination) => self.start(ctx, destination)?,
      | ConsumerCommand::Register(producer) if self.producer.as_ref() != Some(&producer) => {
        self.start_retry_timer()?;
        producer.tell(ProducerController(ProducerCommand::Register(ctx.self_ref())));
        self.registering = Some(producer);
        self.resending = false;
      },
      | ConsumerCommand::Register(_) => {},
      | ConsumerCommand::Sequenced(sequenced) => self.on_sequenced(ctx, sequenced)?,
      | ConsumerCommand::Confirm => return self.confirm(ctx),
      | ConsumerCommand::DeliverThenStop if self.is_drained(self.confirmed) => return Ok(Behaviors::stopped()),
      | ConsumerCommand::DeliverThenStop => self.stopping = true,
      | ConsumerCommand::Retry => self.on_retry(ctx)?,
    }
    Ok(Behaviors::same())
  }

  fn on_signal(&self, signal: &Signal) -> Behavior<ConsumerController<T>> {
    match signal {
      | Signal::Terminated(terminated)
        if self.destination.as_ref().is_some_and(|destination| terminated.actor_ref() == &destination.to_nothing()) =>
      {
        Behaviors::stopped()
      },
      | Signal::PostStop => {
        acknowledge(self.producer.as_ref(), self.registration_id, self.confirmed);
        Behaviors::same()
      },
      | _ => Behaviors::unhandled(),
    }
  }

  /// Requests `window` from the associated producer with `confirmed` as the last confirmation.
  fn advertise(&self, window: DeliveryWindow, confirmed: u64, via_timeout: bool) -> Result<(), ActorError> {
    if let Some(producer) = &self.producer {
      let window = DeliveryWindow { confirmed, ..window };
      if !window.is_request_valid() {
        return Err(ActorError::from(DeliveryArgumentError::ConfirmedBeyondRequest {
          confirmed: window.confirmed,
          through: window.through,
        }));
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
    let window = if self.settings.only_flow_control {
      self.window.retry_without_resend(self.received, self.settings.flow_control_window)
    } else {
      self.window
    };
    self.advertise(window, self.confirmed, true)?;
    self.window = window;
    Ok(())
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
    self.schedule_next_retry()?;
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
      self.start_retry_timer()?;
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
        self.stash.push_back(sequenced);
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
          self.stash.push_back(sequenced);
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
      self.handle_sequenced(ctx, sequenced)?;
    }
    Ok(())
  }

  /// Delivers a whole message, or collects a chunk until its message is complete
  /// (`ConsumerControllerImpl.scala:498-533`). With `association`, the message is the first one of a
  /// new producer, whose state is taken together with the message. The chunks can fail to give a
  /// message, and cloning a message can panic. Both come before the first change.
  fn deliver(
    &mut self,
    ctx: &mut dyn ActorContext<ConsumerController<T>>,
    sequenced: SequencedMessage<T>,
    association: Option<DeliveryWindow>,
  ) -> Result<(), ActorError> {
    let seq_nr = sequenced.seq_nr;
    let (message, envelope) = sequenced.split();
    let collection = ChunkCollection::decide(message.is_first_chunk(), message.is_last_chunk());
    let (whole, reopens) = match (message, collection) {
      | (MessageOrChunk::Message(message), _) => (envelope.with_message(message), false),
      | (MessageOrChunk::Chunk(chunk), ChunkCollection::Begin | ChunkCollection::Append) => {
        if let Some(window) = association {
          self.associate(&envelope, window);
        }
        return self.collect(chunk, collection, &envelope);
      },
      | (MessageOrChunk::Chunk(chunk), ChunkCollection::Whole | ChunkCollection::Complete) => {
        let nothing = CollectedChunks::none();
        let collected = if collection == ChunkCollection::Whole { &nothing } else { &self.collected };
        let message = collected.assemble(&chunk, &*serialization(ctx)?)?;
        let first = collected.first(envelope.first);
        (SequencedMessage { first, ..envelope.with_message(message) }, first)
      },
    };
    let delivery = self.delivery(&whole);
    if let Some(window) = association {
      self.associate(&whole, window);
    }
    if reopens {
      // The confirmation of the last chunk confirms the first message of the producer controller
      // (`ConsumerControllerImpl.scala:547, 565-574`).
      self.window = DeliveryWindow::open_at(seq_nr, self.settings.flow_control_window);
    }
    self.resending = false;
    self.received = seq_nr;
    self.collected.clear();
    if let Some(destination) = &self.destination {
      destination.tell(delivery);
      self.in_flight = Some(whole);
    }
    Ok(())
  }

  /// Keeps a chunk of a message that is not complete. Nothing is confirmed before the last chunk, so
  /// the window has to grow without a confirmation.
  fn collect(
    &mut self,
    chunk: ChunkedMessage,
    collection: ChunkCollection,
    envelope: &SequencedMessage<T, ()>,
  ) -> Result<(), ActorError> {
    if let Some(window) = self.window.collect(envelope.seq_nr, self.settings.flow_control_window) {
      self.advertise(window, self.confirmed, false)?;
      self.start_retry_timer()?;
      self.window = window;
    }
    self.resending = false;
    self.received = envelope.seq_nr;
    if collection == ChunkCollection::Begin {
      self.collected.clear();
    }
    self.collected.push(chunk, envelope.first);
    Ok(())
  }

  fn handle_sequenced(
    &mut self,
    ctx: &mut dyn ActorContext<ConsumerController<T>>,
    sequenced: SequencedMessage<T>,
  ) -> Result<(), ActorError> {
    // Pekko resets the timer before it reads the message, and the timer is not in `State`, so a failure
    // does not undo this (`ConsumerControllerImpl.scala:233-266, 308`).
    if !self.resending {
      self.reset_retry_timer()?;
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
        let window = self.request_first(&sequenced);
        self.deliver(ctx, sequenced, Some(window))?;
      },
      | DeliveryArrival::ResendAll => {
        sequenced.producer_controller.tell(ProducerController(ProducerCommand::Resend {
          registration_id: sequenced.registration_id,
          from_seq_nr: 0,
        }));
        self.stash.clear();
        self.start_retry_timer()?;
        self.resending = true;
      },
      | DeliveryArrival::Next => {
        self.deliver(ctx, sequenced, None)?;
      },
      | DeliveryArrival::Gap => {
        let expected = self.received.saturating_add(1);
        sequenced.producer_controller.tell(ProducerController(ProducerCommand::Resend {
          registration_id: self.registration_id,
          from_seq_nr: expected,
        }));
        self.stash.clear();
        self.start_retry_timer()?;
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

  /// Sends the first request to a new producer and returns its window. The request is out before the
  /// message is delivered (`ConsumerControllerImpl.scala:376-391`).
  fn request_first(&self, sequenced: &SequencedMessage<T>) -> DeliveryWindow {
    let size = self.settings.flow_control_window;
    let window = if self.settings.only_flow_control {
      DeliveryWindow::open_without_resend(sequenced.seq_nr, size, sequenced.first)
    } else {
      DeliveryWindow::open_at(sequenced.seq_nr, size)
    };
    sequenced.producer_controller.tell(ProducerController(ProducerCommand::Request {
      registration_id: sequenced.registration_id,
      window,
      support_resend: !self.settings.only_flow_control,
      via_timeout: false,
    }));
    window
  }

  fn associate<M>(&mut self, first: &SequencedMessage<T, M>, window: DeliveryWindow) {
    if self.registering.as_ref() == Some(&first.producer_controller) {
      self.registering = None;
    }
    self.producer = Some(first.producer_controller.clone());
    self.registration_id = first.registration_id;
    self.window = window;
    self.confirmed = 0;
  }

  /// Whether nothing is left once `confirmed` is the last confirmation.
  fn is_drained(&self, confirmed: u64) -> bool {
    let stash_len = u32::try_from(self.stash.len()).unwrap_or(u32::MAX);
    DeliveryStash::is_drained(stash_len, self.received, confirmed)
  }

  fn confirm(
    &mut self,
    ctx: &mut dyn ActorContext<ConsumerController<T>>,
  ) -> Result<Behavior<ConsumerController<T>>, ActorError> {
    let Some(in_flight) = &self.in_flight else {
      ctx.log().warn("Received unexpected Confirmed from consumer.");
      return Ok(Behaviors::unhandled());
    };
    let (seq_nr, ack) = (in_flight.seq_nr, in_flight.ack);
    let window = self.window.confirm(seq_nr, self.settings.flow_control_window);
    if window != self.window {
      self.advertise(window, seq_nr, false)?;
      if window.through > self.window.through {
        // ConsumerControllerImpl.scala:581: reset interval since Request was just sent.
        self.start_retry_timer()?;
      }
    } else if ack {
      acknowledge(self.producer.as_ref(), self.registration_id, seq_nr);
    }
    if self.stopping && self.is_drained(seq_nr) {
      // ConsumerControllerImpl.scala:594-599: `PostStop` still acknowledges the confirmation
      // before this one, so it stays in the state. The callback acknowledges this one after it.
      let (producer, registration_id) = (self.producer.clone(), self.registration_id);
      return Ok(Behaviors::stopped_with_post_stop(move || {
        acknowledge(producer.as_ref(), registration_id, seq_nr);
      }));
    }
    self.window = window;
    self.confirmed = seq_nr;
    self.in_flight = None;
    // A stashed message that fails leaves this confirmation in place, as `unstash` does with the
    // behavior that it was given (`ConsumerControllerImpl.scala:601-604`).
    self.deliver_stashed(ctx)?;
    Ok(Behaviors::same())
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
