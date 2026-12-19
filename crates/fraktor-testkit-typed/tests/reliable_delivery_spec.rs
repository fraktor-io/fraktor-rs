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

//! Pekko v2.0.0 ReliableDeliverySpec, point-to-point usage and destination replacement.

use std::{
  cell::RefCell,
  fs, io,
  rc::Rc,
  sync::{Arc, Mutex},
};

use fraktor_actor_typed::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
  delivery::{Confirmed, ConsumerController, Delivery, ProducerController, RequestNext},
};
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

// ReliableDeliverySpec.scala L137-165: "allow replacement of destination"
#[test]
fn allows_replacement_of_destination() {
  let mut kit = ActorTestKit::new("ReliableDeliveryReplacement");
  let requests = kit.create_test_probe::<RequestNext<u64>>();
  let producer = kit.spawn(ProducerController::create("p-1"));
  producer.tell(ProducerController::start(requests.actor_ref().clone()));

  let first_end = kit.create_test_probe::<Vec<u64>>();
  let first_controller = kit.spawn(ConsumerController::with_window(20));
  let first_destination = kit.spawn(collecting_destination(first_end.actor_ref().clone(), 42));
  first_controller.tell(ConsumerController::start(first_destination));
  first_controller.tell(ConsumerController::register_to_producer_controller(producer.clone()));

  for n in 1..=42 {
    let request = requests.receive_message();
    assert_eq!((request.producer_id.as_str(), request.current_seq_nr), ("p-1", n));
    request.send_next_to.tell(n);
  }
  assert_eq!(first_end.receive_message(), (1..=42).collect::<Vec<_>>());
  first_end.expect_terminated(&first_controller);

  let second_end = kit.create_test_probe::<Vec<u64>>();
  let second_controller = kit.spawn(ConsumerController::with_window(20));
  let second_destination = kit.spawn(collecting_destination(second_end.actor_ref().clone(), 42));
  second_controller.tell(ConsumerController::start(second_destination));
  second_controller.tell(ConsumerController::register_to_producer_controller(producer.clone()));

  assert_eq!(second_end.receive_message(), vec![41, 42]);
  second_end.expect_terminated(&second_controller);

  kit.stop(&producer);
  kit.shutdown_test_kit();
}

fn collecting_destination(end: ActorRef<Vec<u64>>, end_seq: u64) -> Behavior<Delivery<u64>> {
  let seen = Arc::new(Mutex::new(Vec::new()));
  Behaviors::receive_message(move |delivery: Delivery<u64>| {
    assert_eq!(delivery.message, delivery.seq_nr);
    delivery.confirm_to.tell(Confirmed);
    let mut seq_nrs = seen.lock().expect("destination sequence log");
    seq_nrs.push(delivery.seq_nr);
    let done = delivery.seq_nr == end_seq;
    if done {
      end.tell(seq_nrs.clone());
    }
    drop(seq_nrs);
    if done {
      Behaviors::stopped()
    } else {
      Behaviors::same()
    }
  })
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
  producer: ActorRef<ProducerController<u64>>,
  consumer: ActorRef<ConsumerController<u64>>,
  requests: TestProbe<RequestNext<u64>>,
  deliveries: TestProbe<Delivery<u64>>,
  request: Option<RequestNext<u64>>,
  delivery: Option<Delivery<u64>>,
  sent: u64,
  confirmed: u64,
  acknowledged: u64,
  advertised: u64,
  first: u64,
  limit: u64,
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
    Self {
      kit,
      producer,
      consumer,
      requests,
      deliveries,
      request,
      delivery: None,
      sent: 0,
      confirmed: 0,
      acknowledged: 0,
      advertised: 0,
      first: 1,
      limit: 1,
    }
  }

  fn observe_request(&mut self) {
    let request = self.requests.receive_message();
    self.acknowledged = request.confirmed_seq_nr;
    self.request = Some(request);
  }

  fn send(&mut self) {
    let request = self.request.take().expect("send requires demand");
    self.sent += 1;
    if self.sent == 1 {
      self.limit = 4;
    }
    request.send_next_to.tell(self.sent);
    if self.delivery.is_none() {
      self.delivery = Some(self.deliveries.receive_message());
    } else {
      self.deliveries.expect_no_message();
    }
    if self.sent < self.limit {
      self.observe_request();
    } else {
      self.requests.expect_no_message();
    }
  }

  fn confirm(&mut self) {
    self.delivery.take().expect("confirm requires delivery").confirm_to.tell(Confirmed);
    self.confirmed += 1;
    let n = self.confirmed;
    let first_confirm = n == self.first;
    let extend = self.limit - n == 2;
    if first_confirm || extend {
      self.advertised = n;
    }
    if extend {
      self.limit += 2;
    }
    self.delivery = Some(self.deliveries.receive_message());
    if extend {
      self.observe_request();
    } else {
      self.requests.expect_no_message();
    }
  }

  fn restart(&mut self) {
    let old_consumer = self.consumer.clone();
    self.kit.stop(&old_consumer);
    self.requests.expect_terminated(&old_consumer);
    self.confirmed = self.advertised;
    self.first = self.advertised + 1;
    self.limit = self.advertised + 4;
    self.request = None;
    self.delivery = None;
    let deliveries = self.kit.create_test_probe::<Delivery<u64>>();
    let consumer = self.kit.spawn(ConsumerController::with_window(4));
    consumer.tell(ConsumerController::register_to_producer_controller(self.producer.clone()));
    consumer.tell(ConsumerController::start(deliveries.actor_ref().clone()));
    self.consumer = consumer;
    self.deliveries = deliveries;
    self.requests.expect_no_message();
    self.delivery = Some(self.deliveries.receive_message());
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
      | "restart" => self.session.as_mut().expect("init before restart").restart(),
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

fn assert_rejects_mutants(spec: &str, from: &str, to: &str, seed: &str, steps: usize, driver: Replay) -> Result {
  let source = fs::read_to_string(spec).expect("read delivery model");
  assert_eq!(source.matches(from).count(), 1, "the mutation names one place in {spec}");
  let dir = tempfile::tempdir().expect("isolate the delivery mutant");
  let path = dir.path().join("typed_delivery.qnt");
  fs::write(&path, source.replace(from, to)).expect("write delivery mutant");
  run_mbt("typed_delivery_mutant", path.to_str().expect("UTF-8 mutant path"), seed, steps, driver)
}

#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn delivery_matches_quint() {
  run_mbt("typed_delivery", SPEC, "0x434", 14, Replay::default()).expect("delivery follows the window trace");
}

#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn rejects_skipped_delivery() {
  let driver = Replay::default();
  let mismatch = Rc::clone(&driver.mismatch);
  let error =
    assert_rejects_mutants(SPEC, "delivered' = delivered + 1", "delivered' = delivered + 2", "0x433", 6, driver)
      .expect_err("confirm must skip delivery 2");
  assert_eq!(error.to_string(), "State invariant failed", "confirm state divergence");
  assert_eq!(
    mismatch.take(),
    Some(Divergence { action: "confirm".into(), model: 3, actual: 2, same_demand: true }),
    "only the delivered sequence must differ at the first confirmation"
  );
}

#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn rejects_missing_restart_delivery() {
  let driver = Replay::default();
  let mismatch = Rc::clone(&driver.mismatch);
  let error =
    assert_rejects_mutants(SPEC, "delivered' = advertised + 1", "delivered' = delivered", "0x434", 14, driver)
      .expect_err("restart must redeliver the first unconfirmed message");
  assert_eq!(error.to_string(), "State invariant failed", "restart state divergence");
  assert_eq!(
    mismatch.take(),
    Some(Divergence { action: "restart".into(), model: 4, actual: 3, same_demand: true }),
    "only the redelivered sequence must differ after restart"
  );
}
