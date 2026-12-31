// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The controllers of reliable delivery that keep messages until they end (#3915).

use std::{
  mem::forget,
  sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
  },
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::{
  actor_ref::ActorRef as ClassicActorRef, actor_system::ActorSystem, Props as ClassicProps,
};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  adapter::{classic::ClassicActorRefOps, PropsAdapter},
  behavior::{Behavior, Behaviors},
  delivery::{
    durable_producer_queue::{Command, MessageSent, State, NO_QUALIFIER},
    work_pulling_producer_controller::{self as work_pulling, WorkPullingProducerController},
    ConsumerController, ConsumerControllerSettings, Delivery, ProducerController, ProducerControllerSettings,
    RequestNext,
  },
  props::Props,
  receptionist::ServiceKey,
};

use crate::{
  ending_typed_behavior::{EndingBehavior, Surface},
  frail::{Frail, Journal},
  worker_pool::WorkerPool,
};

/// Far beyond the length of a test, so that no controller sends or asks for anything again.
const NEVER: Duration = Duration::from_secs(3600);

/// The actors around a controller, which fill its buffers. They drop no message themselves.
pub(crate) struct KeptDeliveries<'a> {
  system: &'a mut ActorSystem,
  pool: &'a WorkerPool,
  journal: &'a Arc<Journal>,
}

impl<'a> KeptDeliveries<'a> {
  pub(crate) const fn new(system: &'a mut ActorSystem, pool: &'a WorkerPool, journal: &'a Arc<Journal>) -> Self {
    Self { system, pool, journal }
  }

  /// The recipe of the controller for `surface`, if a controller is its owner.
  pub(crate) fn props(surface: Surface, journal: &Arc<Journal>) -> Option<ClassicProps> {
    Some(match surface {
      | Surface::LoadedMessages => {
        Self::recipe(ProducerController::with_durable_queue("loaded", queue(journal), producer_settings()))
      },
      | Surface::UnconfirmedMessages => {
        Self::recipe(ProducerController::<Frail>::with_settings("p", producer_settings()))
      },
      | Surface::StashedDeliveries => Self::recipe(ConsumerController::<Frail>::with_settings(consumer_settings())),
      | Surface::WorkerMessages => {
        Self::recipe(WorkPullingProducerController::<Frail>::with_settings("p", workers(), work_pulling_settings()))
      },
      | Surface::WaitingWork | Surface::StoringWork | Surface::LoadedWork => Self::recipe(
        WorkPullingProducerController::with_durable_queue("p", workers(), queue(journal), work_pulling_settings()),
      ),
      | _ => return None,
    })
  }

  /// Lets `target` take the messages of `surface`.
  pub(crate) fn fill(&mut self, surface: Surface, target: &ClassicActorRef) {
    match surface {
      | Surface::UnconfirmedMessages => {
        let consumer = self.consumer(ConsumerController::with_settings(consumer_settings()));
        self.connect(&target.to_typed(), &consumer);
      },
      | Surface::StashedDeliveries => {
        let producer = self.spawn(ProducerController::with_settings("p", producer_settings()));
        self.deliver_to_destination(&target.to_typed());
        self.connect(&producer, &target.to_typed());
      },
      | Surface::WorkerMessages => {
        self.worker();
        self.start_work(&target.to_typed(), 2);
      },
      | Surface::WaitingWork => self.start_work(&target.to_typed(), 0),
      | Surface::StoringWork => {
        self.start_work(&target.to_typed(), 0);
        self.worker();
        self.worker();
        assert_eq!(self.journal.count("asked to store"), 2, "each worker has a message to come");
      },
      | _ => {},
    }
  }

  fn recipe<M: Clone + Send + Sync + 'static>(behavior: Behavior<M>) -> ClassicProps {
    PropsAdapter::props(behavior, &Props::empty())
  }

  fn spawn<M: Clone + Send + Sync + 'static>(&mut self, behavior: Behavior<M>) -> ActorRef<M> {
    let spawned = self.system.actor_of(Self::recipe(behavior)).to_typed();
    EndingBehavior::rest(self.pool);
    spawned
  }

  /// Hands `message` to `actor`, and waits until nothing is left to run.
  fn tell<M: Send + 'static>(&self, actor: &ActorRef<M>, message: M) {
    actor.tell(message);
    EndingBehavior::rest(self.pool);
  }

  fn consumer(&mut self, controller: Behavior<ConsumerController<Frail>>) -> ActorRef<ConsumerController<Frail>> {
    let controller = self.spawn(controller);
    self.deliver_to_destination(&controller);
    controller
  }

  fn worker(&mut self) {
    self.consumer(ConsumerController::with_service_key(workers(), consumer_settings()));
  }

  /// Gives `controller` a destination that confirms nothing.
  fn deliver_to_destination(&mut self, controller: &ActorRef<ConsumerController<Frail>>) {
    let journal = Arc::clone(self.journal);
    let destination = self.spawn(Behaviors::receive_message(move |delivery: Delivery<Frail>| {
      journal.note("delivered");
      forget(delivery);
      Behaviors::same()
    }));
    self.tell(controller, ConsumerController::start(destination));
  }

  /// Lets both controllers keep the same three messages.
  fn connect(
    &mut self,
    producer: &ActorRef<ProducerController<Frail>>,
    consumer: &ActorRef<ConsumerController<Frail>>,
  ) {
    self.tell(producer, ProducerController::register_consumer(consumer.clone()));
    let (journal, sent) = (Arc::clone(self.journal), AtomicU64::new(0));
    let source = self.spawn(Behaviors::receive_message(move |next: RequestNext<Frail>| {
      if sent.fetch_add(1, Ordering::SeqCst) < 3 {
        next.send_next_to.tell(Frail::new(&journal));
      }
      Behaviors::same()
    }));
    self.tell(producer, ProducerController::start(source));
    assert_eq!(self.journal.count("delivered"), 1, "the other messages wait for the confirmation of the first one");
  }

  /// Connects a producer to `controller` that sends one message for each of the first `count`
  /// requests.
  fn start_work(&mut self, controller: &ActorRef<WorkPullingProducerController<Frail>>, count: u64) {
    let (journal, sent) = (Arc::clone(self.journal), AtomicU64::new(0));
    let source = self.spawn(Behaviors::receive_message(move |next: work_pulling::RequestNext<Frail>| {
      if sent.fetch_add(1, Ordering::SeqCst) < count {
        next.send_next_to.tell(Frail::new(&journal));
      }
      Behaviors::same()
    }));
    self.tell(controller, WorkPullingProducerController::start(source));
  }
}

/// A durable queue that has loaded two messages. It notes each message that it is to store, and
/// answers no such request.
fn queue(journal: &Arc<Journal>) -> Behavior<Command<Frail>> {
  let journal = Arc::clone(journal);
  Behaviors::receive_message(move |command| {
    match command {
      | Command::LoadState { reply_to } => reply_to.tell(two_messages(&journal)),
      | other => {
        journal.note("asked to store");
        forget(other);
      },
    }
    Behaviors::same()
  })
}

/// The state of a durable queue with two messages that nobody has confirmed.
pub(crate) fn two_messages(journal: &Arc<Journal>) -> State<Frail> {
  let sent = |seq_nr| MessageSent::new(seq_nr, Frail::new(journal), false, NO_QUALIFIER, 0);
  State::empty().add_message_sent(sent(1)).add_message_sent(sent(2))
}

fn producer_settings() -> ProducerControllerSettings {
  ProducerControllerSettings {
    resend_first_interval: NEVER,
    durable_queue_request_timeout: NEVER,
    ..Default::default()
  }
}

fn consumer_settings() -> ConsumerControllerSettings {
  ConsumerControllerSettings { resend_interval_min: NEVER, resend_interval_max: NEVER, ..Default::default() }
}

fn work_pulling_settings() -> work_pulling::Settings {
  work_pulling::Settings {
    internal_ask_timeout: NEVER,
    producer_controller_settings: producer_settings(),
    ..Default::default()
  }
}

fn workers() -> ServiceKey<ConsumerController<Frail>> {
  ServiceKey::new("workers")
}
