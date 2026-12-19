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

//! Pekko v2.0.0 ReliableDeliverySpec, illustrate point-to-point usage.

use std::{cell::RefCell, fs, io, rc::Rc};

use fraktor_actor_typed::delivery::{Confirmed, ConsumerController, Delivery, ProducerController, RequestNext};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::Deserialize;

#[test]
fn illustrate_point_to_point_usage() {
  let mut kit = ActorTestKit::new("ReliableDelivery");
  let requests = kit.create_test_probe::<RequestNext<u64>>();
  let deliveries = kit.create_test_probe::<Delivery<u64>>();
  let producer = kit.spawn(ProducerController::create("p-1"));
  let consumer = kit.spawn(ConsumerController::with_window(20));
  consumer.tell(ConsumerController::start(deliveries.actor_ref().clone()));
  producer.tell(ProducerController::start(requests.actor_ref().clone()));
  requests.expect_no_message();
  consumer.tell(ConsumerController::register_to_producer_controller(producer.clone()));
  for n in 1..=42 {
    let request = requests.receive_message();
    assert_eq!(request.producer_id, "p-1");
    assert_eq!(request.current_seq_nr, n);
    assert!(request.confirmed_seq_nr < n);
    request.send_next_to.tell(n * 3);
    if n == 20 {
      requests.expect_no_message();
      let first = deliveries.receive_message();
      assert_eq!((first.seq_nr, first.message), (1, 3));
      deliveries.expect_no_message();
      first.confirm_to.tell(Confirmed);
      for i in 2..=20 {
        let delivery = deliveries.receive_message();
        assert_eq!(delivery.producer_id, "p-1");
        assert_eq!((delivery.seq_nr, delivery.message), (i, i * 3));
        delivery.confirm_to.tell(Confirmed);
      }
    } else if n > 20 {
      let delivery = deliveries.receive_message();
      assert_eq!((delivery.seq_nr, delivery.message), (n, n * 3));
      delivery.confirm_to.tell(Confirmed);
    }
  }
  kit.stop(&producer);
  kit.stop(&consumer);
  kit.shutdown_test_kit();
}

const SPEC: &str = "../fraktor-actor-typed/specs/typed_delivery.qnt";

#[derive(Debug, Deserialize, PartialEq, Eq)]
struct Observation {
  requested: u64,
  acknowledged: u64,
  delivered: u64,
}

#[derive(Debug, Deserialize)]
#[serde(from = "Observation")]
struct Snapshot {
  state: Observation,
  runtime: Option<(String, Mismatch)>,
}

type Mismatch = Rc<RefCell<Option<Divergence>>>;

impl From<Observation> for Snapshot {
  fn from(state: Observation) -> Self {
    Self { state, runtime: None }
  }
}

#[derive(Debug, PartialEq, Eq)]
struct Divergence {
  action: String,
  model: u64,
  actual: u64,
  same_demand: bool,
}

impl PartialEq for Snapshot {
  fn eq(&self, other: &Self) -> bool {
    if self.state == other.state {
      return true;
    }
    let (model, actual) = if self.runtime.is_some() { (other, self) } else { (self, other) };
    if let Some((action, mismatch)) = &actual.runtime {
      mismatch.borrow_mut().get_or_insert(Divergence {
        action: action.clone(),
        model: model.state.delivered,
        actual: actual.state.delivered,
        same_demand: model.state.requested == actual.state.requested
          && model.state.acknowledged == actual.state.acknowledged,
      });
    }
    false
  }
}

struct Session {
  kit: ActorTestKit,
  requests: TestProbe<RequestNext<u64>>,
  deliveries: TestProbe<Delivery<u64>>,
  request: Option<RequestNext<u64>>,
  delivery: Option<Delivery<u64>>,
  sent: u64,
  confirmed: u64,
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
    if self.confirmed.is_multiple_of(2) {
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
struct Replay {
  session: Option<Session>,
  action: String,
  mismatch: Mismatch,
}

impl Driver for Replay {
  type State = Snapshot;

  fn step(&mut self, step: &Step) -> Result {
    self.action.clone_from(&step.action_taken);
    match step.action_taken.as_str() {
      | "init" => self.session = Some(Session::register()),
      | "send" => self.session.as_mut().expect("init before send").send(),
      | "confirm" => self.session.as_mut().expect("init before confirm").confirm(),
      | action => return Err(io::Error::other(format!("unknown delivery action {action}")).into()),
    }
    Ok(())
  }
}

impl State<Replay> for Snapshot {
  fn from_driver(driver: &Replay) -> Result<Self> {
    let session = driver.session.as_ref().expect("initialized delivery controllers");
    let delivered = session.delivery.as_ref().map_or(0, |delivery| {
      assert_eq!(delivery.message, delivery.seq_nr, "payload of delivered sequence");
      delivery.seq_nr
    });
    let state = Observation {
      requested: session.request.as_ref().map_or(0, |r| r.current_seq_nr),
      acknowledged: session.acknowledged,
      delivered,
    };
    Ok(Self { state, runtime: Some((driver.action.clone(), Rc::clone(&driver.mismatch))) })
  }
}

fn run_mbt(test_name: &str, spec: &str, seed: &str, steps: usize, driver: Replay) -> Result {
  let gen_config = RunConfig {
    spec: spec.to_owned(),
    main: None,
    init: None,
    step: None,
    max_samples: Some(1),
    max_steps: Some(steps),
    seed: seed.to_owned(),
  };
  run_test(driver, Config { test_name: test_name.to_owned(), gen_config })
}

fn assert_rejects_mutants(spec: &str, from: &str, to: &str, steps: usize, driver: Replay) -> Result {
  let source = fs::read_to_string(spec).expect("read delivery model");
  assert_eq!(source.matches(from).count(), 1, "the mutation names one place in {spec}");
  let dir = tempfile::tempdir().expect("isolate the delivery mutant");
  let path = dir.path().join("typed_delivery.qnt");
  fs::write(&path, source.replace(from, to)).expect("write delivery mutant");
  run_mbt("typed_delivery_mutant", path.to_str().expect("UTF-8 model path"), "0x433", steps, driver)
}

#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn delivery_matches_quint() {
  run_mbt("typed_delivery", SPEC, "0x433", 10, Replay::default()).expect("delivery follows the window trace");
}

#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn rejects_skipped_delivery() {
  let driver = Replay::default();
  let mismatch = Rc::clone(&driver.mismatch);
  let error = assert_rejects_mutants(SPEC, "delivered' = delivered + 1", "delivered' = delivered + 2", 6, driver)
    .expect_err("confirm must skip delivery 2");
  assert_eq!(error.to_string(), "State invariant failed", "confirm state divergence");
  assert_eq!(
    mismatch.take(),
    Some(Divergence { action: "confirm".into(), model: 3, actual: 2, same_demand: true }),
    "only the delivered sequence must differ at the first confirmation"
  );
}
