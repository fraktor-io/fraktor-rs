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

use fraktor_actor_typed::delivery::{Delivery, RequestNext};
use quint_connect::runner::{Config, RunConfig};
use serde::Deserialize;

use super::{
  reliable_delivery_path::{asked, flow_control_path, settings, Asked, DeliveryPath},
  reliable_delivery_walk::{replay, replay_mutant, Divergence, Walk},
};

const SPEC: &str = "../typed/specs/interface/typed_delivery_only_flow_control_contract.qnt";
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

fn config() -> Config<RunConfig> {
  Config {
    test_name: "typed_delivery_only_flow_control".to_owned(),
    gen_config: RunConfig {
      spec: SPEC.to_owned(),
      main: Some("typed_delivery_only_flow_control".to_owned()),
      init: None,
      step: Some("step".to_owned()),
      max_samples: Some(12),
      max_steps: Some(20),
      seed: SEED.to_owned(),
    },
  }
}

fn mutant(name: &str, from: &str, to: &str) -> Divergence<Observation> {
  replay_mutant::<FlowWalk>(config(), name, from, to)
}

#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn only_flow_control_matches_quint() {
  replay::<FlowWalk>(config()).expect("flow control matches typed_delivery_only_flow_control_contract.qnt");
}

#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn rejects_a_window_that_is_not_expanded() {
  let divergence = mutant(
    "window_not_expanded",
    "if (asked.through <= following) following + (asked.through - asked.confirmed) else asked.through",
    "asked.through",
  );
  // The window that is too small shows with the retry, or when a later message uses it up.
  let expected = Observation { demand: Demand { open: true, ..divergence.model.demand }, ..divergence.model.clone() };
  assert!(!divergence.model.demand.open, "the mutant asks for no message: {divergence:?}");
  assert_eq!(divergence.actual, expected, "only the demand differs");
}

#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn rejects_a_retry_that_keeps_the_window() {
  let divergence = mutant(
    "retry_keeps_the_window",
    "val requested = if (received > 0) received + WINDOW / 2 else window",
    "val requested = window",
  );
  assert_eq!(divergence.action, "retry");
  assert_ne!(divergence.model.asked[0].through, divergence.actual.asked[0].through);
}

#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn rejects_a_first_mark_on_every_connecting_message() {
  let divergence = mutant(
    "every_connecting_message_is_first",
    "marked' = if (waits) marked else seq == first,",
    "marked' = if (waits) marked else (connects or seq == first),",
  );
  assert_eq!(divergence.action, "confirm");
  assert_eq!((divergence.model.asked.len(), divergence.actual.asked.len()), (1, 0));
}

#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn rejects_a_gap_that_is_not_delivered() {
  let divergence = mutant(
    "gap_not_delivered",
    "delivered' = if (waits) delivered else seq,",
    "delivered' = if (waits) delivered else if (connects or seq == received + 1) seq else 0,",
  );
  assert_eq!(divergence.action, "send");
  assert_eq!((divergence.model.delivered, divergence.actual.delivered), (0, divergence.actual.demand.sent));
}
