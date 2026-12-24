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

use alloc::{collections::VecDeque, sync::Arc};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_typed_domain::{DeliveryArrival, DeliveryWindow};

use super::{
  Confirmed, ConsumerCommand, ConsumerController, Delivery, NotLocalException, ProducerCommand, ProducerController,
  SequencedMessage,
};
use crate::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, Signal},
  context::ActorContext,
};

#[derive(Clone)]
pub(super) struct Consumer<T> {
  size: u32,
  confirm_to: ActorRef<Confirmed>,
  /// The associated producer, whose messages are delivered.
  producer: Option<ActorRef<ProducerController<T>>>,
  /// The producer this controller registered to and waits for.
  registering: Option<ActorRef<ProducerController<T>>>,
  destination: Option<ActorRef<Delivery<T>>>,
  window: DeliveryWindow,
  received: u64,
  /// Highest confirmed sequence of the associated producer, or 0.
  confirmed: u64,
  in_flight: Option<Arc<SequencedMessage<T>>>,
  /// Messages that arrived before `Start` or while a delivery is in flight.
  stash: VecDeque<Arc<SequencedMessage<T>>>,
}

impl<T: Clone + Send + Sync + 'static> Consumer<T> {
  pub(super) const fn new(size: u32, confirm_to: ActorRef<Confirmed>) -> Self {
    Self {
      size,
      confirm_to,
      producer: None,
      registering: None,
      destination: None,
      window: DeliveryWindow::open(size),
      received: 0,
      confirmed: 0,
      in_flight: None,
      stash: VecDeque::new(),
    }
  }

  pub(super) fn behavior(self) -> Behavior<ConsumerController<T>> {
    let watched_destination = self.destination.clone();
    let (producer, confirmed) = (self.producer.clone(), self.confirmed);
    Behaviors::try_receive_with_signal(
      move |ctx, command: ConsumerController<T>| {
        let mut state = self.clone();
        match command.0 {
          | ConsumerCommand::Start(destination) => state.start(ctx, destination)?,
          | ConsumerCommand::Register(producer) if state.producer.as_ref() != Some(&producer) => {
            producer.tell(ProducerController(ProducerCommand::Register(ctx.self_ref())));
            state.registering = Some(producer);
          },
          | ConsumerCommand::Sequenced(sequenced) => {
            state.stash.push_back(Arc::new(sequenced));
            state.deliver();
          },
          | ConsumerCommand::Confirm if state.in_flight.is_none() => {
            ctx.log().warn("Received unexpected Confirmed from consumer.");
            return Ok(Behaviors::unhandled());
          },
          | ConsumerCommand::Confirm => state.confirm(),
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
          acknowledge(producer.as_ref(), confirmed);
          Ok(Behaviors::same())
        },
        | _ => Ok(Behaviors::unhandled()),
      },
    )
  }

  fn advertise(&self) {
    if let Some(producer) = &self.producer {
      producer.tell(ProducerController(ProducerCommand::Request(self.window)));
    }
  }

  /// A consumer that starts again does not know the delivery in flight any more, so it
  /// receives that one again. A consumer on another node fails the controller.
  fn start(
    &mut self,
    ctx: &mut dyn ActorContext<ConsumerController<T>>,
    destination: ActorRef<Delivery<T>>,
  ) -> Result<(), ActorError> {
    if let Some(in_flight) = &self.in_flight {
      destination.tell(self.delivery(in_flight));
    }
    NotLocalException::check(&destination)?;
    if self.destination.as_ref() != Some(&destination) {
      if let Some(previous) = &self.destination {
        ctx.unwatch(previous);
      }
      ctx.watch(&destination);
      self.destination = Some(destination);
    }
    self.deliver();
    Ok(())
  }

  fn delivery(&self, sequenced: &SequencedMessage<T>) -> Delivery<T> {
    Delivery {
      producer_id: sequenced.producer_id.clone(),
      seq_nr: sequenced.seq_nr,
      message: sequenced.message.clone(),
      confirm_to: self.confirm_to.clone(),
    }
  }

  /// Takes stashed messages until one is in flight.
  fn deliver(&mut self) {
    while self.in_flight.is_none() {
      let Some(destination) = self.destination.clone() else {
        return;
      };
      let Some(sequenced) = self.stash.pop_front() else {
        return;
      };
      if self.accept(&sequenced) {
        self.received = sequenced.seq_nr;
        destination.tell(self.delivery(&sequenced));
        self.in_flight = Some(sequenced);
      }
    }
  }

  fn accept(&mut self, sequenced: &SequencedMessage<T>) -> bool {
    let associated = self.producer.as_ref() == Some(&sequenced.producer_controller);
    let registering = self.registering.is_some();
    match DeliveryArrival::decide(self.received, sequenced.seq_nr, sequenced.first, associated, registering) {
      | DeliveryArrival::Associate => {
        self.associate(sequenced);
        true
      },
      | DeliveryArrival::Next => true,
      | DeliveryArrival::Discard => false,
    }
  }

  fn associate(&mut self, sequenced: &SequencedMessage<T>) {
    if self.registering.as_ref() == Some(&sequenced.producer_controller) {
      self.registering = None;
    }
    self.producer = Some(sequenced.producer_controller.clone());
    self.window = DeliveryWindow::open_at(sequenced.seq_nr, self.size);
    self.confirmed = 0;
    self.advertise();
  }

  fn confirm(&mut self) {
    if let Some(sequenced) = self.in_flight.take() {
      self.confirmed = sequenced.seq_nr;
      let window = self.window.confirm(sequenced.seq_nr, self.size);
      if window != self.window {
        self.window = window;
        self.advertise();
      } else if sequenced.ack {
        acknowledge(self.producer.as_ref(), sequenced.seq_nr);
      }
      self.deliver();
    }
  }
}

fn acknowledge<T>(producer: Option<&ActorRef<ProducerController<T>>>, seq_nr: u64)
where
  T: Clone + Send + Sync + 'static,
{
  if let Some(producer) = producer {
    producer.tell(ProducerController(ProducerCommand::Ack(seq_nr)));
  }
}
