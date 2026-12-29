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

//! Replays the contract for messages in chunks on the producer and consumer controllers (#433).

use fraktor_actor_typed_kernel::delivery::Delivery;
use fraktor_testkit_itf::replay::ReplayDriver;
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, Step,
};
use serde::Deserialize;

use super::{
  reliable_delivery_chunked_path::{ChunkedPath, Sent},
  reliable_delivery_path::{settings, Asked},
  reliable_delivery_walk::{
    cached, divergences, mutant_copy, replay_cached, replay_cached_mutant, Divergence, Snapshot, Walk, WalkDriver,
  },
};

const SPEC: &str = "../../actor-typed/kernel/specs/interface/typed_delivery_chunked_contract.qnt";
const SEED: &str = "0x433";
const WINDOW: u32 = 4;

/// The part of the model's state that shows on the path between the controllers and at their users.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct Seen {
  open: bool,
  wire: Vec<Sent>,
  delivered: Delivered,
  asked: Vec<Asked>,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq)]
struct Delivered {
  seq: u64,
  /// The sequence of every chunk in the message.
  parts: Vec<u64>,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct Observation {
  state: Seen,
}

/// The chunk with sequence `seq` is one letter that stands for `seq`.
fn letter(seq: u64) -> char {
  char::from(b'0' + u8::try_from(seq).expect("a short walk"))
}

fn sequence(letter: char) -> u64 {
  u64::from(u32::from(letter) - u32::from(b'0'))
}

/// `THREADS`: worker threads run the actors, and not the test.
struct ChunkedWalk<const THREADS: bool = false> {
  path: ChunkedPath,
  /// The sequence of the last chunk of the last message.
  last: u64,
  delivery: Option<Delivery<String>>,
  asked: Vec<Asked>,
}

impl<const THREADS: bool> ChunkedWalk<THREADS> {
  fn send(&mut self, count: u64) {
    let message: String = (1..=count).map(|i| letter(self.last + i)).collect();
    self.path.send(&message);
    self.last += count;
  }
}

impl<const THREADS: bool> Walk for ChunkedWalk<THREADS> {
  type Observation = Observation;

  fn begin() -> Self {
    let start = if THREADS { ChunkedPath::on_threads } else { ChunkedPath::new };
    let path = start("ReliableDeliveryChunkedMbt", 1, settings(WINDOW, false));
    Self { path, last: 0, delivery: None, asked: Vec::new() }
  }

  fn perform(&mut self, action: &str) -> bool {
    match action {
      | "sendOne" => self.send(1),
      | "sendTwo" => self.send(2),
      | "sendThree" => self.send(3),
      | "pass" => self.path.pass(1),
      | "lose" => self.path.lose(),
      | "confirm" => self.path.confirm(&self.delivery.take().expect("a delivery in flight")),
      | "retry" => self.path.retry(),
      | "restartProducer" => {
        self.path.restart_producer();
        self.last = 0;
      },
      | _ => return false,
    }
    self.asked = self.path.take_requests();
    if self.delivery.is_none() {
      self.delivery = self.path.delivery();
    }
    true
  }

  fn observe(&self) -> Observation {
    let delivered = self.delivery.as_ref().map_or_else(Delivered::default, |delivery| Delivered {
      seq: delivery.seq_nr,
      parts: delivery.message.chars().map(sequence).collect(),
    });
    let state = Seen { open: self.path.is_asked(), wire: self.path.wire(), delivered, asked: self.asked.clone() };
    Observation { state }
  }
}

impl<const THREADS: bool> Driver for WalkDriver<ChunkedWalk<THREADS>> {
  type State = Snapshot<Observation>;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

fn config(spec: &str, step: &str) -> Config<RunConfig> {
  Config {
    test_name: "typed_delivery_chunked_contract".to_owned(),
    gen_config: RunConfig {
      spec: spec.to_owned(),
      main: Some("typed_delivery_chunked_contract".to_owned()),
      init: None,
      step: Some(step.to_owned()),
      max_samples: Some(12),
      max_steps: Some(24),
      seed: SEED.to_owned(),
    },
  }
}

fn run_mbt<const THREADS: bool>(spec: &str, step: &str, driver: WalkDriver<ChunkedWalk<THREADS>>) -> Result {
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
  driver: WalkDriver<ChunkedWalk>,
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
fn chunked_messages_match_quint() {
  for step in ["walk", "restartStep"] {
    run_mbt(SPEC, step, WalkDriver::<ChunkedWalk>::default())
      .expect("messages in chunks match typed_delivery_chunked_contract.qnt");
  }
}

#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn chunked_messages_match_quint_on_threads() {
  for step in ["walk", "restartStep"] {
    run_mbt(SPEC, step, WalkDriver::<ChunkedWalk<true>>::default())
      .expect("messages in chunks match typed_delivery_chunked_contract.qnt on worker threads");
  }
}

// ConsumerControllerImpl.scala:499
#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn rejects_chunks_kept_from_an_incomplete_message() {
  for divergence in mutant(
    "restartStep",
    "earlier_chunks_kept",
    "val earlier = if (chunk.begins) [] else s.collected",
    "val earlier = s.collected",
  ) {
    let (model, actual) = (divergence.model.state.delivered, divergence.actual.state.delivered);
    assert_eq!((divergence.action.as_str(), model.seq), ("pass", actual.seq));
    assert!(model.parts.len() > actual.parts.len() && model.parts.ends_with(&actual.parts), "{model:?} {actual:?}");
  }
}

// ConsumerControllerImpl.scala:508-526
#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn rejects_a_collection_that_requests_nothing() {
  for divergence in mutant(
    "walk",
    "no_request_while_collecting",
    "else if (s.window - chunk.seq == WINDOW / 2) {",
    "else if (s.window - chunk.seq == WINDOW) {",
  ) {
    // A confirmation also collects the chunks that were held behind the delivery.
    assert!(["pass", "confirm"].contains(&divergence.action.as_str()), "{}", divergence.action);
    let (model, actual) = (divergence.model.state, divergence.actual.state);
    assert_eq!((model.asked.len() + 1, model.delivered), (actual.asked.len(), Delivered::default()));
    assert_eq!(actual.asked.last().map(|asked| asked.via_timeout), Some(false), "{actual:?}");
  }
}

// ConsumerControllerImpl.scala:535-549, 566-575
#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn rejects_a_first_confirmation_without_the_mark_of_the_first_chunk() {
  for divergence in mutant("walk", "mark_of_the_last_chunk", "mark: all_chunks[0].mark,", "mark: chunk.mark,") {
    assert_eq!(divergence.action, "confirm");
    let (model, actual) = (divergence.model.state, divergence.actual.state);
    assert_ne!(model.asked, actual.asked, "the request of the first confirmation");
    let asked = actual.asked[0];
    assert_eq!(asked.through, asked.confirmed - 1 + u64::from(WINDOW));
  }
}

// ProducerControllerImpl.scala:426-437, 473-477
#[test]
#[ignore = "requires quint CLI on PATH, run by the quint job"]
fn rejects_chunks_past_the_requested_limit() {
  for divergence in mutant(
    "walk",
    "chunks_past_the_limit",
    "val count = if (room < s.remaining.length()) room else s.remaining.length()",
    "val count = s.remaining.length()",
  ) {
    let (model, actual) = (divergence.model.state, divergence.actual.state);
    assert!(["sendTwo", "sendThree"].contains(&divergence.action.as_str()), "{}", divergence.action);
    assert!(model.wire.len() > actual.wire.len() && model.wire.starts_with(&actual.wire), "{model:?} {actual:?}");
    assert!(!actual.wire.last().expect("a chunk").ends, "chunks remain");
  }
}
