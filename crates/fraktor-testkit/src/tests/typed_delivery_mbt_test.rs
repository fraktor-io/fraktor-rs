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

//! Replays the full window and its renewal against two live typed controllers.

use std::io;

use fraktor_actor_typed::delivery::{Confirmed, ConsumerController, Delivery, ProducerController, RequestNext};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe};
use quint_connect::{Driver, Result, State, Step};
use serde::Deserialize;

use crate::tests::{assert_rejects_mutants, run_mbt, MbtMutant};

const SPEC: &str = "../fraktor-actor-typed/specs/typed_delivery.qnt";
const SEED: &str = "0x433";

#[derive(Debug, Deserialize, PartialEq, Eq)]
struct Observation {
  requested:    u64,
  acknowledged: u64,
  delivered:    u64,
}

struct Session {
  kit:          ActorTestKit,
  requests:     TestProbe<RequestNext<u64>>,
  deliveries:   TestProbe<Delivery<u64>>,
  request:      Option<RequestNext<u64>>,
  delivery:     Option<Delivery<u64>>,
  sent:         u64,
  confirmed:    u64,
  acknowledged: u64,
}

impl Session {
  fn register() -> Self {
    let kit = ActorTestKit::new("DeliveryReplay");
    let requests = kit.create_test_probe::<RequestNext<u64>>();
    let deliveries = kit.create_test_probe::<Delivery<u64>>();
    let producer = kit.spawn(ProducerController::create("mbt"));
    let consumer = kit.spawn(ConsumerController::with_window(4));
    consumer.tell(ConsumerController::register_to_producer_controller(producer.clone()));
    consumer.tell(ConsumerController::start(deliveries.actor_ref().clone()));
    producer.tell(ProducerController::start(requests.actor_ref().clone()));
    let request = Some(requests.receive_message());
    Self { kit, requests, deliveries, request, delivery: None, sent: 0, confirmed: 0, acknowledged: 0 }
  }

  fn observe_request(&mut self) {
    let request = self.requests.receive_message();
    self.acknowledged = request.confirmed_seq_nr;
    self.request = Some(request);
  }

  fn send(&mut self) {
    let request = self.request.take().expect("send requires demand");
    self.sent += 1;
    request.send_next_to.tell(self.sent);
    if self.delivery.is_none() {
      self.delivery = Some(self.deliveries.receive_message());
    } else {
      self.deliveries.expect_no_message();
    }
    if self.sent == self.acknowledged + 4 {
      self.requests.expect_no_message();
    } else {
      self.observe_request();
    }
  }

  fn confirm(&mut self) {
    self.delivery.take().expect("confirm requires delivery").confirm_to.tell(Confirmed);
    self.confirmed += 1;
    self.delivery = Some(self.deliveries.receive_message());
    if self.confirmed % 2 == 0 {
      self.observe_request();
    } else {
      self.requests.expect_no_message();
    }
  }
}

impl Drop for Session {
  fn drop(&mut self) {
    self.kit.shutdown_test_kit();
  }
}

#[derive(Default)]
struct Replay(Option<Session>);

impl Driver for Replay {
  type State = Observation;

  fn step(&mut self, step: &Step) -> Result {
    match step.action_taken.as_str() {
      | "init" => self.0 = Some(Session::register()),
      | "send" => self.0.as_mut().expect("init before send").send(),
      | "confirm" => self.0.as_mut().expect("init before confirm").confirm(),
      | action => return Err(io::Error::other(format!("unknown delivery action {action}")).into()),
    }
    Ok(())
  }
}

impl State<Replay> for Observation {
  fn from_driver(driver: &Replay) -> Result<Self> {
    let session = driver.0.as_ref().expect("initialized delivery controllers");
    let delivered = session.delivery.as_ref().map_or(0, |delivery| {
      assert_eq!(delivery.message, delivery.seq_nr, "payload of delivered sequence");
      delivery.seq_nr
    });
    Ok(Self {
      requested: session.request.as_ref().map_or(0, |r| r.current_seq_nr),
      acknowledged: session.acknowledged,
      delivered,
    })
  }
}

#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn delivery_matches_quint() {
  run_mbt("typed_delivery", SPEC, SEED, 1, 10, Replay::default()).expect("delivery follows the window trace");
}

#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn rejects_skipped_delivery() {
  assert_rejects_mutants::<Replay>(SPEC, SEED, 1, 6, &[MbtMutant {
    name:    "skip-first-buffered-delivery",
    from:    "delivered' = delivered + 1",
    to:      "delivered' = delivered + 2",
    at:      "confirm",
    differs: |model, rust| {
      model.delivered == 3
        && rust.delivered == 2
        && model.requested == rust.requested
        && model.acknowledged == rust.acknowledged
    },
  }]);
}
