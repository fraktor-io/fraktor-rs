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

//! In-order delivery and flow control for one producer.

use alloc::{collections::VecDeque, sync::Arc};

use fraktor_actor_typed_domain::DeliveryWindow;

use super::{Confirmed, ConsumerCommand, ConsumerController, Delivery, ProducerCommand, ProducerController};
use crate::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, Signal},
};

#[derive(Clone)]
pub(super) struct Consumer<T> {
  size: u32,
  confirm_to: ActorRef<Confirmed>,
  producer: Option<ActorRef<ProducerController<T>>>,
  destination: Option<ActorRef<Delivery<T>>>,
  window: DeliveryWindow,
  received: u64,
  in_flight: Option<(u64, bool)>,
  pending: VecDeque<(Arc<Delivery<T>>, bool)>,
}

impl<T: Clone + Send + Sync + 'static> Consumer<T> {
  pub(super) const fn new(size: u32, confirm_to: ActorRef<Confirmed>) -> Self {
    Self {
      size,
      confirm_to,
      producer: None,
      destination: None,
      window: DeliveryWindow::open(size),
      received: 0,
      in_flight: None,
      pending: VecDeque::new(),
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
            state.register(ctx.self_ref());
          },
          | ConsumerCommand::Register(producer) if state.producer.is_none() => {
            state.producer = Some(producer);
            state.register(ctx.self_ref());
          },
          | ConsumerCommand::Sequenced { producer_id, seq_nr, message, first, ack } => {
            if first {
              state.restart_at(seq_nr);
            }
            if seq_nr == state.received + 1 {
              state.received = seq_nr;
              let delivery = Delivery { producer_id, seq_nr, message, confirm_to: state.confirm_to.clone() };
              state.pending.push_back((Arc::new(delivery), ack));
              state.deliver();
            }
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

  fn register(&self, controller: ActorRef<ConsumerController<T>>) {
    if let (Some(producer), Some(_)) = (&self.producer, &self.destination) {
      producer.tell(ProducerController(ProducerCommand::Register(controller)));
    }
  }

  fn advertise(&self) {
    if let Some(producer) = &self.producer {
      producer.tell(ProducerController(ProducerCommand::Request(self.window)));
    }
  }

  fn restart_at(&mut self, first_seq_nr: u64) {
    self.window = DeliveryWindow::open_at(first_seq_nr, self.size);
    self.received = first_seq_nr.saturating_sub(1);
    self.in_flight = None;
    self.pending.clear();
    self.advertise();
  }

  fn deliver(&mut self) {
    let (None, Some(destination)) = (self.in_flight, &self.destination) else {
      return;
    };
    if let Some((delivery, ack)) = self.pending.pop_front() {
      self.in_flight = Some((delivery.seq_nr, ack));
      destination.tell(Arc::unwrap_or_clone(delivery));
    }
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
