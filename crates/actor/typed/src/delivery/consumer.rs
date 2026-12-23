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

use fraktor_actor_typed_domain::{DeliveryArrival, DeliveryWindow};

use super::{
  Confirmed, ConsumerCommand, ConsumerController, Delivery, ProducerCommand, ProducerController, SequencedMessage,
};
use crate::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, Signal},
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
  in_flight: Option<(u64, bool)>,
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
      in_flight: None,
      stash: VecDeque::new(),
    }
  }

  pub(super) fn behavior(self) -> Behavior<ConsumerController<T>> {
    let watched_destination = self.destination.clone();
    Behaviors::receive_with_signal(
      move |ctx, command: ConsumerController<T>| {
        let mut state = self.clone();
        match command.0 {
          | ConsumerCommand::Start(destination) if state.destination.is_none() => {
            ctx.watch(&destination);
            state.destination = Some(destination);
            state.deliver();
          },
          | ConsumerCommand::Register(producer) if state.producer.as_ref() != Some(&producer) => {
            producer.tell(ProducerController(ProducerCommand::Register(ctx.self_ref())));
            state.registering = Some(producer);
          },
          | ConsumerCommand::Sequenced(sequenced) => {
            state.stash.push_back(Arc::new(sequenced));
            state.deliver();
          },
          | ConsumerCommand::Confirm => state.confirm(),
          | _ => return Behaviors::same(),
        }
        state.behavior()
      },
      move |_, signal| {
        if let Signal::Terminated(terminated) = signal {
          if watched_destination.as_ref().is_some_and(|destination| terminated.actor_ref() == &destination.to_nothing())
          {
            return Behaviors::stopped();
          }
        }
        Behaviors::unhandled()
      },
    )
  }

  fn advertise(&self) {
    if let Some(producer) = &self.producer {
      producer.tell(ProducerController(ProducerCommand::Request(self.window)));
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
        self.in_flight = Some((sequenced.seq_nr, sequenced.ack));
        let SequencedMessage { producer_id, seq_nr, message, .. } = Arc::unwrap_or_clone(sequenced);
        destination.tell(Delivery { producer_id, seq_nr, message, confirm_to: self.confirm_to.clone() });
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
    self.advertise();
  }

  fn confirm(&mut self) {
    if let Some((seq, ack)) = self.in_flight.take() {
      let window = self.window.confirm(seq, self.size);
      if window != self.window {
        self.window = window;
        self.advertise();
      } else if ack {
        self.acknowledge(seq);
      }
      self.deliver();
    }
  }

  fn acknowledge(&self, seq_nr: u64) {
    if let Some(producer) = &self.producer {
      producer.tell(ProducerController(ProducerCommand::Ack(seq_nr)));
    }
  }
}
