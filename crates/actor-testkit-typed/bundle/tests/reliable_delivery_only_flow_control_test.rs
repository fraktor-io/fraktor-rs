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

//! Consumer controllers that use flow control and do not ask for lost messages again (#433).

use std::sync::{
  atomic::{AtomicBool, Ordering},
  Arc,
};

use fraktor_actor_typed_kernel::{
  behavior::Behaviors,
  delivery::{Confirmed, ConsumerController, Delivery, ProducerController, RequestNext},
};
use fraktor_testkit_itf::replay::ReplayDriver;
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, Step,
};
use serde::Deserialize;

use super::{
  reliable_delivery_path::{asked, flow_control_path, settings, Asked, DeliveryPath, Inbox},
  reliable_delivery_retry_test::{settle, DebugFilter, ManualClock},
  reliable_delivery_walk::{
    cached, divergences, mutant_copy, replay_cached, replay_cached_mutant, Divergence, Snapshot, Walk, WalkDriver,
  },
};

const SPEC: &str = "../../actor-typed/kernel/specs/interface/typed_delivery_only_flow_control_contract.qnt";
const SEED: &str = "0x433";

// ConsumerControllerImpl.scala:376 and 565-575: without resending, a message that is not marked
// as the first one connects a new consumer controller too, and its confirmation asks for nothing.
#[test]
fn a_new_consumer_starts_with_the_second_message_when_the_first_is_lost() {
  let mut path = flow_control_path("ReliableDeliveryLostFirstOfReplacement", 6);
  path.send(1, false);
  path.confirm(&path.receive(1));
  path.replace();
  path.take_requests();

  path.send(2, true);
  path.send(3, false);
  let delivery = path.receive(3);
  assert_eq!(path.take_requests(), vec![asked(0, 8, false)]);
  path.confirm(&delivery);
  assert_eq!(path.take_requests(), Vec::new());
}

// ProducerControllerImpl.scala:417-425 and 477-484: the request of a new consumer that only uses
// flow control drops the unconfirmed messages, and later ones do not wait for its confirmation.
#[test]
fn a_replacement_without_resending_receives_messages_sent_before_its_first_confirmation() {
  let mut path = DeliveryPath::new("ReliableDeliverySwitchToFlowControl", settings(4, false));
  path.start();
  path.send(1, false);
  path.confirm(&path.receive(1));
  path.send(2, false);
  path.receive(2);
  path.send(3, false);
  path.take_requests();

  path.settings.only_flow_control = true;
  path.replace();
  let second = path.receive(2);
  path.send(4, false);
  path.confirm(&second);
  path.receive(4);
}

// ProducerControllerImpl.scala:417-425 and 511-521: every request sets `supportResend`, also a late
// one of a replaced consumer. A message sent after it goes to the new consumer at once. The message
// that is held for the new consumer stays (#2394).
#[test]
fn a_late_request_of_a_replaced_consumer_turns_resending_off() {
  let (mut kit, _clock) = ManualClock::kit("ReliableDeliveryLateFlowControlRequest");
  let requests = Inbox::<RequestNext<u64>>::new(&kit);
  let lose_request = Arc::new(AtomicBool::new(true));
  let producer = kit.spawn(Behaviors::intercept(
    move || {
      let lose_request = Arc::clone(&lose_request);
      DebugFilter(move |message: &str| !(message.contains("Request {") && lose_request.swap(false, Ordering::SeqCst)))
    },
    ProducerController::create("p"),
  ));
  producer.tell(ProducerController::start(requests.actor_ref.clone()));
  let deliveries = Inbox::<Delivery<u64>>::new(&kit);
  let replaced = kit.spawn(ConsumerController::with_settings(settings(4, true)));
  replaced.tell(ConsumerController::start(deliveries.actor_ref.clone()));
  replaced.tell(ConsumerController::register_to_producer_controller(producer.clone()));
  settle(&kit);

  // The request that belongs to 1 is lost, so the producer controller still keeps 1.
  requests.take().expect("a request for 1").send_next_to.tell(1);
  settle(&kit);
  let first = deliveries.take().expect("a delivery of 1");
  let connect = || {
    let consumer = Inbox::<ConsumerController<u64>>::new(&kit);
    producer.tell(ProducerController::register_consumer(consumer.actor_ref.clone()));
    settle(&kit);
    consumer
  };
  let sequence = |consumer: &Inbox<ConsumerController<u64>>| {
    consumer.take().map(|message| {
      let text = format!("{message:?}");
      let start = text.find("seq_nr: ").expect("a sequenced message") + "seq_nr: ".len();
      text[start..].split(',').next().expect("a sequence").parse::<u64>().expect("a number")
    })
  };
  let second = connect();
  assert_eq!(sequence(&second), Some(1), "1 is held for the new consumer");

  first.confirm_to.tell(Confirmed);
  settle(&kit);
  requests.take().expect("the late request asks for 2").send_next_to.tell(2);
  settle(&kit);
  assert_eq!(sequence(&second), Some(2), "2 does not wait for the confirmation of 1");

  let third = connect();
  assert_eq!(sequence(&third), Some(1), "the late request does not drop 1");
  kit.shutdown_test_kit();
}

/// Whether the producer was asked for a message, as a part of the producer controller's state.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
struct Demand {
  sent: u64,
  open: bool,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct Observation {
  demand: Demand,
  delivered: u64,
  confirmed: u64,
  asked: Vec<Asked>,
}

struct FlowWalk {
  path: DeliveryPath,
  request: Option<RequestNext<u64>>,
  delivery: Option<Delivery<u64>>,
  seen: Observation,
}

impl FlowWalk {
  fn send(&mut self, lost: bool) {
    let request = self.request.take().expect("the producer was asked for a message");
    self.seen.demand.sent += 1;
    let message = self.seen.demand.sent;
    self.path.answer(&request, message, lost, |request| request.send_next_to.tell(message));
  }

  /// Notes what the controllers did in this step.
  fn note(&mut self) {
    if self.delivery.is_none() {
      self.delivery = self.path.delivery();
    }
    if self.request.is_none() {
      self.request = self.path.demand();
    }
    self.seen.delivered = self.delivery.as_ref().map_or(0, |delivery| delivery.seq_nr);
    self.seen.demand.open = self.request.is_some();
    self.seen.asked = self.path.take_requests();
  }
}

impl Walk for FlowWalk {
  type Observation = Observation;

  fn begin() -> Self {
    let demand = Demand { sent: 0, open: true };
    let seen = Observation { demand, delivered: 0, confirmed: 0, asked: Vec::new() };
    let mut walk =
      Self { path: flow_control_path("ReliableDeliveryOnlyFlowControlMbt", 4), request: None, delivery: None, seen };
    walk.note();
    walk
  }

  fn perform(&mut self, action: &str) -> bool {
    match action {
      | "send" => self.send(false),
      | "lose" => self.send(true),
      | "confirm" => {
        let delivery = self.delivery.take().expect("a delivery in flight");
        self.path.confirm(&delivery);
        self.seen.confirmed = delivery.seq_nr;
      },
      | "retry" => self.path.retry(),
      | "replace" => {
        self.path.replace();
        self.delivery = None;
        self.seen.confirmed = 0;
      },
      | _ => return false,
    }
    self.note();
    true
  }

  fn observe(&self) -> Observation {
    self.seen.clone()
  }
}

impl Driver for WalkDriver<FlowWalk> {
  type State = Snapshot<Observation>;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

fn config(spec: &str) -> Config<RunConfig> {
  Config {
    test_name: "typed_delivery_only_flow_control".to_owned(),
    gen_config: RunConfig {
      spec: spec.to_owned(),
      main: Some("typed_delivery_only_flow_control".to_owned()),
      init: None,
      step: Some("step".to_owned()),
      max_samples: Some(12),
      max_steps: Some(20),
      seed: SEED.to_owned(),
    },
  }
}

fn run_mbt(spec: &str, driver: WalkDriver<FlowWalk>) -> Result {
  let config = config(spec);
  if cached() {
    return replay_cached(&config, driver);
  }
  run_test(driver, config)
}

fn assert_rejects_mutants(spec: &str, name: &str, from: &str, to: &str, driver: WalkDriver<FlowWalk>) -> Result {
  if cached() {
    return replay_cached_mutant(spec, name, driver);
  }
  let copy = mutant_copy(spec, from, to);
  run_mbt(copy.path().to_str().expect("a UTF-8 path"), driver)
}

fn mutant(name: &str, from: &str, to: &str) -> Vec<Divergence<Observation>> {
  let (driver, judge) = WalkDriver::judging();
  let replayed = assert_rejects_mutants(SPEC, name, from, to, driver);
  divergences(replayed, &judge)
}

#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn only_flow_control_matches_quint() {
  run_mbt(SPEC, WalkDriver::default()).expect("flow control matches typed_delivery_only_flow_control_contract.qnt");
}

#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn rejects_a_window_that_is_not_expanded() {
  for divergence in mutant(
    "window_not_expanded",
    "if (asked.through <= following) following + (asked.through - asked.confirmed) else asked.through",
    "asked.through",
  ) {
    // The window that is too small shows with the retry, or when a later message uses it up.
    let expected = Observation { demand: Demand { open: true, ..divergence.model.demand }, ..divergence.model.clone() };
    assert!(!divergence.model.demand.open, "the mutant asks for no message: {divergence:?}");
    assert_eq!(divergence.actual, expected, "only the demand differs");
  }
}

#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn rejects_a_retry_that_keeps_the_window() {
  for divergence in mutant(
    "retry_keeps_the_window",
    "val requested = if (received > 0) received + WINDOW / 2 else window",
    "val requested = window",
  ) {
    assert_eq!(divergence.action, "retry");
    assert_ne!(divergence.model.asked[0].through, divergence.actual.asked[0].through);
  }
}

#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn rejects_a_first_mark_on_every_connecting_message() {
  for divergence in mutant(
    "every_connecting_message_is_first",
    "marked' = if (waits) marked else seq == first,",
    "marked' = if (waits) marked else (connects or seq == first),",
  ) {
    assert_eq!(divergence.action, "confirm");
    assert_eq!((divergence.model.asked.len(), divergence.actual.asked.len()), (1, 0));
  }
}

#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn rejects_a_gap_that_is_not_delivered() {
  for divergence in mutant(
    "gap_not_delivered",
    "delivered' = if (waits) delivered else seq,",
    "delivered' = if (waits) delivered else if (connects or seq == received + 1) seq else 0,",
  ) {
    assert_eq!(divergence.action, "send");
    assert_eq!((divergence.model.delivered, divergence.actual.delivered), (0, divergence.actual.demand.sent));
  }
}
