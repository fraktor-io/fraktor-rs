// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! What `WorkPullingSpec` and `DurableWorkPullingSpec` have in common: a work pulling producer
//! controller whose producer and workers are probes.

use std::{
  convert::Infallible,
  result::Result as StdResult,
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{actor::supervision::ActorError, Done};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{BehaviorInterceptor, Behaviors, PartialReceive, ReceiveTarget},
  context::ActorContext,
  delivery::{
    durable_producer_queue::State,
    work_pulling_producer_controller::{
      MessageWithConfirmation, RequestNext, Settings, WorkPullingProducerController, WorkerStats,
    },
    ConsumerController, ProducerController,
  },
  receptionist::{Receptionist, ServiceKey},
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe};

use super::{
  reliable_delivery_durable_path::consumer_command,
  reliable_delivery_durable_queue::{test_durable_producer_queue, StateHolder},
  reliable_delivery_path::{field, number, Heard},
};

type Controller = WorkPullingProducerController<String>;

pub(super) fn worker_service_key() -> ServiceKey<ConsumerController<String>> {
  ServiceKey::new("worker")
}

/// Keeps the children of the controller, because the reference to a producer controller within a
/// message is private.
#[derive(Clone, Default)]
struct Children(Arc<Mutex<Vec<ActorRef<Infallible>>>>);

impl BehaviorInterceptor<Controller> for Children {
  fn around_receive(
    &self,
    ctx: &mut dyn ActorContext<Controller>,
    message: Controller,
    target: &ReceiveTarget<'_, Controller>,
  ) -> StdResult<PartialReceive<Controller>, ActorError> {
    let handled = target.apply(ctx, message);
    *self.0.lock().expect("children") = ctx.children();
    handled
  }
}

pub(super) struct WorkPulling {
  pub(super) kit: ActorTestKit,
  pub(super) controller: ActorRef<Controller>,
  children: Children,
}

impl WorkPulling {
  /// Starts a controller, with a durable queue when there is a `holder` for its state.
  pub(super) fn new(name: &str, holder: Option<&StateHolder<String>>) -> Self {
    let kit = ActorTestKit::new(name);
    let children = Children::default();
    let behavior = match holder {
      | None => WorkPullingProducerController::create("p-1", worker_service_key()),
      | Some(holder) => {
        let queue = test_durable_producer_queue(Duration::ZERO, Arc::clone(holder), |_| false);
        WorkPullingProducerController::with_durable_queue("p-1", worker_service_key(), queue, Settings::default())
      },
    };
    let kept = children.clone();
    let controller = kit.spawn(Behaviors::intercept(move || kept.clone(), behavior));
    Self { kit, controller, children }
  }

  /// Connects a producer.
  pub(super) fn producer(&self) -> Producer {
    let probe = self.kit.create_test_probe();
    self.controller.tell(WorkPullingProducerController::start(probe.actor_ref().clone()));
    Producer(probe)
  }

  /// Registers a worker, and waits until the controller has `count` of them.
  pub(super) fn worker(&self, count: usize) -> Worker {
    let probe = self.kit.create_test_probe();
    let receptionist = self.kit.system().receptionist();
    receptionist.tell(Receptionist::register(&worker_service_key(), probe.actor_ref().clone()));
    self.await_workers_registered(count);
    Worker { probe, children: self.children.clone() }
  }

  /// `WorkPullingSpec.scala:47-55`.
  pub(super) fn await_workers_registered(&self, count: usize) {
    let probe = self.kit.create_test_probe::<WorkerStats>();
    probe.await_assert_default(|| {
      self.controller.tell(WorkPullingProducerController::get_worker_stats(probe.actor_ref().clone()));
      assert_eq!(probe.receive_message().number_of_workers, count);
    });
  }

  /// Waits until the state in `holder` is `expected`. The UUIDs of the workers are not compared.
  ///
  /// `DurableWorkPullingSpec.scala:63-74` compares the unconfirmed messages of the state with
  /// themselves. Here they are compared with the expected ones.
  pub(super) fn await_state(&self, holder: &StateHolder<String>, expected: &State<String>) {
    self.kit.create_test_probe::<Done>().await_assert_default(|| {
      let mut state = holder.lock().expect("state").clone();
      state.confirmed_seq_nr.clear();
      for sent in state.unconfirmed.iter_mut() {
        sent.confirmation_qualifier.clear();
      }
      assert_eq!(&state, expected);
    });
  }
}

impl Drop for WorkPulling {
  fn drop(&mut self) {
    self.kit.shutdown_test_kit();
  }
}

pub(super) struct Producer(TestProbe<RequestNext<String>>);

impl Producer {
  pub(super) fn send(&self, message: &str) {
    self.0.receive_message().send_next_to.tell(message.to_owned());
  }

  pub(super) fn ask(&self, message: &str, replies: &TestProbe<Done>) {
    let message = MessageWithConfirmation { message: message.to_owned(), reply_to: replies.actor_ref().clone() };
    self.0.receive_message().ask_next_to.tell(message);
  }

  pub(super) fn is_asked(&self) {
    self.0.receive_message();
  }

  pub(super) fn is_not_asked(&self) {
    self.0.expect_no_message();
  }
}

/// A probe in the place of a consumer controller.
pub(super) struct Worker {
  probe: TestProbe<ConsumerController<String>>,
  children: Children,
}

impl Worker {
  pub(super) fn receive(&self) -> Received {
    let text = format!("{:?}", self.probe.receive_message());
    let producer_id = field(&text, "producer_id: ").trim_matches('"').to_owned();
    let children = self.children.0.lock().expect("children");
    let sender = children.iter().find(|child| producer_id.ends_with(child.path().name())).cloned();
    Received {
      message: field(&text, "Message(\"").trim_end_matches('"').to_owned(),
      seq_nr: number(&text, "seq_nr: "),
      ack: field(&text, " ack: ") == "true",
      producer_controller: sender.expect("the producer controller is a child").unsafe_upcast(),
    }
  }

  /// Checks the content of the next message.
  pub(super) fn receive_text(&self, message: &str) -> Received {
    let received = self.receive();
    assert_eq!(received.message, message);
    received
  }

  pub(super) fn receive_nothing(&self) {
    self.probe.expect_no_message();
  }

  pub(super) fn stop(&self) {
    self.probe.stop();
  }
}

/// A `SequencedMessage`.
pub(super) struct Received {
  message: String,
  pub(super) seq_nr: u64,
  pub(super) ack: bool,
  producer_controller: ActorRef<ProducerController<String>>,
}

impl Received {
  /// Answers as a consumer controller does.
  pub(super) fn answer(&self, command: &Heard) {
    self.producer_controller.tell(consumer_command(command, false, false));
  }
}
