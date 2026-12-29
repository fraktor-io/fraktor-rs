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

//! Graceful stop of a consumer controller with `DeliverThenStop` (#433).

use fraktor_actor_typed_kernel::delivery::{ConsumerController, Delivery};
use fraktor_testkit_itf::replay::ReplayDriver;
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, Step,
};
use serde::Deserialize;

use super::{
  reliable_delivery_path::{settings, DeliveryPath},
  reliable_delivery_walk::{
    cached, divergences, mutant_copy, replay_cached, replay_cached_mutant, Divergence, Snapshot, Walk, WalkDriver,
  },
};

const SPEC: &str = "../../actor-typed/kernel/specs/interface/typed_delivery_graceful_stop_contract.qnt";
const SEED: &str = "0x433";

fn path(name: &str) -> DeliveryPath {
  DeliveryPath::new(name, settings(20, false))
}

// ConsumerControllerImpl.scala:173-175.
#[test]
fn stops_at_once_before_start_when_nothing_arrived() {
  let path = path("ReliableDeliveryStopEmpty");
  path.command(ConsumerController::deliver_then_stop());
  assert!(path.has_stopped(), "the controller stops");
  assert_eq!(path.take_acks(), Vec::<u64>::new());
}

// ConsumerControllerImpl.scala:176-178 and 211-226: the wish to stop outlives `Start`.
#[test]
fn delivers_the_message_that_arrived_before_start_and_stops() {
  let path = path("ReliableDeliveryStopBeforeStart");
  path.send(1, false);
  path.command(ConsumerController::deliver_then_stop());
  path.start();
  path.confirm(&path.receive(1));
  assert!(path.has_stopped(), "the controller stops");
  assert_eq!(path.take_acks(), vec![0, 1]);
}

// ConsumerControllerImpl.scala:703-705.
#[test]
fn stops_at_once_when_every_message_is_confirmed() {
  let path = path("ReliableDeliveryStopIdle");
  path.start();
  path.send(1, false);
  path.confirm(&path.receive(1));
  path.command(ConsumerController::deliver_then_stop());
  assert!(path.has_stopped(), "the controller stops");
  assert_eq!(path.take_acks(), vec![1]);
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct Observation {
  sent: u64,
  delivered: u64,
  confirmed: u64,
  stopped: bool,
  acks: Vec<u64>,
}

struct StopWalk {
  path: DeliveryPath,
  delivery: Option<Delivery<u64>>,
  seen: Observation,
}

impl StopWalk {
  /// Notes what the controllers did in this step.
  fn note(&mut self) {
    if self.delivery.is_none() {
      self.delivery = self.path.delivery();
    }
    self.seen.delivered = self.delivery.as_ref().map_or(0, |delivery| delivery.seq_nr);
    self.seen.stopped = self.path.has_stopped();
    self.seen.acks.extend(self.path.take_acks());
  }
}

impl Walk for StopWalk {
  type Observation = Observation;

  fn begin() -> Self {
    let path = DeliveryPath::new("ReliableDeliveryGracefulStopMbt", settings(4, false));
    let seen = Observation { sent: 0, delivered: 0, confirmed: 0, stopped: false, acks: Vec::new() };
    Self { path, delivery: None, seen }
  }

  fn perform(&mut self, action: &str) -> bool {
    match action {
      | "send" => {
        self.seen.sent += 1;
        self.path.send(self.seen.sent, false);
      },
      | "start" => self.path.start(),
      | "deliverThenStop" => self.path.command(ConsumerController::deliver_then_stop()),
      | "confirm" => {
        let delivery = self.delivery.take().expect("a delivery in flight");
        self.path.confirm(&delivery);
        self.seen.confirmed = delivery.seq_nr;
      },
      | "staysStopped" => {},
      | _ => return false,
    }
    self.note();
    true
  }

  fn observe(&self) -> Observation {
    self.seen.clone()
  }
}

impl Driver for WalkDriver<StopWalk> {
  type State = Snapshot<Observation>;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

fn config(spec: &str, step: &str) -> Config<RunConfig> {
  Config {
    test_name: "typed_delivery_graceful_stop".to_owned(),
    gen_config: RunConfig {
      spec: spec.to_owned(),
      main: Some("typed_delivery_graceful_stop".to_owned()),
      init: None,
      step: Some(step.to_owned()),
      max_samples: Some(12),
      max_steps: Some(14),
      seed: SEED.to_owned(),
    },
  }
}

fn run_mbt(spec: &str, step: &str, driver: WalkDriver<StopWalk>) -> Result {
  let config = config(spec, step);
  if cached() {
    return replay_cached(&config, driver);
  }
  run_test(driver, config)
}

fn assert_rejects_mutants(
  spec: &str,
  step: &str,
  name: &str,
  from: &str,
  to: &str,
  driver: WalkDriver<StopWalk>,
) -> Result {
  if cached() {
    return replay_cached_mutant(spec, name, driver);
  }
  let copy = mutant_copy(spec, from, to);
  run_mbt(copy.path().to_str().expect("a UTF-8 path"), step, driver)
}

fn mutant(step: &str, name: &str, from: &str, to: &str) -> Vec<Divergence<Observation>> {
  let (driver, judge) = WalkDriver::judging();
  let replayed = assert_rejects_mutants(SPEC, step, name, from, to, driver);
  divergences(replayed, &judge)
}

#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn graceful_stop_matches_quint() {
  for step in ["step", "laterStopStep"] {
    run_mbt(SPEC, step, WalkDriver::default())
      .expect("the graceful stop matches typed_delivery_graceful_stop_contract.qnt");
  }
}

#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn rejects_a_stop_that_leaves_the_stash() {
  for divergence in
    mutant("laterStopStep", "stop_leaves_the_stash", "val ends = stopping and seq == sent", "val ends = stopping")
  {
    assert_eq!(divergence.action, "confirm");
    assert!(divergence.model.stopped && !divergence.actual.stopped, "the controller delivers the rest: {divergence:?}");
    assert_eq!(divergence.actual.delivered, divergence.actual.confirmed + 1);
  }
}

#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn rejects_a_stop_without_the_final_acknowledgement() {
  for divergence in
    mutant("laterStopStep", "stop_without_the_final_ack", "if (ends) [confirmed, seq]", "if (ends) [confirmed]")
  {
    assert_eq!(divergence.action, "confirm");
    let last = divergence.actual.confirmed;
    assert_eq!((divergence.model.acks, divergence.actual.acks), (vec![last - 1], vec![last - 1, last]));
  }
}

#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn rejects_a_stop_that_ignores_held_messages() {
  for divergence in
    mutant("step", "stop_ignores_held_messages", "val drained = sent == confirmed", "val drained = true")
  {
    assert_eq!(divergence.action, "deliverThenStop");
    assert!(divergence.model.stopped && !divergence.actual.stopped, "the controller holds a message: {divergence:?}");
    assert!(divergence.actual.sent > divergence.actual.confirmed);
  }
}
