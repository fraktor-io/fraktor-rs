// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! 1:1 MBT replay of `crates/stream/kernel/specs/interface/numeric_ack_values_contract.qnt` against the
//! published Classic `ActorRefBackpressureSink` (#1898).
//!
//! Each run configures the sink with the row's `configured` acknowledgement as an `i64`, `f32` or
//! `f64`, and every `targetReplies` step sends the row's `lastReply` the same way. The released
//! element and the completion message are counted after every step and compared with the model's
//! `sentElements` and `completeSent`.

extern crate fraktor_actor;

#[allow(dead_code, reason = "the actor interop tests share these helpers, and each test uses a part of them")]
mod support {
  mod actor_probe;
  mod actor_stream_probe;
  mod test_system;
  mod test_time;

  pub(super) use actor_probe::ActorProbe;
  pub(super) use actor_stream_probe::ActorStreamProbe;
  pub(super) use test_system::TestSystem;
  pub(super) use test_time::TestTime;
}

use std::{any::Any, collections::BTreeMap, time::Duration};

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, actor_system::ActorSystem},
  message::Message,
};
use fraktor_stream_kernel::kernel::{
  actor_interop::ActorRefBackpressureSink, attributes::Attributes, error::StreamError, stage_actor::StreamSupervisor,
};
use serde::Deserialize;
use serde_json::Value;
use support::{ActorProbe, ActorStreamProbe, TestSystem};

const INIT_MESSAGE: &str = "start";
const COMPLETE_MESSAGE: &str = "done";
const FAIL_MESSAGE: &str = "failed";
const RUNS: [&str; 4] =
  ["floatZeroAcrossKindsTest", "doubleFiniteAcrossKindsTest", "integerZeroAcrossKindsTest", "nanNeverAdvancesTest"];

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Row {
  action: String,
  configured: Value,
  sent_elements: i64,
  complete_sent: i64,
  last_reply: Value,
}

fn load(text: &str) -> BTreeMap<String, Vec<Row>> {
  serde_json::from_str(text).expect("trace fixture")
}

/// One acknowledgement of the spec as the Rust number the sink and the target exchange.
#[derive(Clone, Copy, Debug)]
enum Ack {
  Integer(i64),
  Float(f32),
  Double(f64),
}

impl Ack {
  fn of(ack: &Value) -> Self {
    let tag = |field: &str| ack[field]["tag"].as_str().expect("a variant tag").to_owned();
    let value = match tag("value").as_str() {
      | "Nan" => f64::NAN,
      | "PositiveZero" => 0.0,
      | "NegativeZero" => -0.0,
      | "Finite" => ack["value"]["value"].as_i64().expect("a finite value") as f64,
      | other => panic!("unknown value {other}"),
    };
    match tag("kind").as_str() {
      | "Integer" => {
        assert!(value.is_finite(), "an integer acknowledgement holds a finite value");
        Self::Integer(value as i64)
      },
      | "Float" => Self::Float(value as f32),
      | "Double" => Self::Double(value),
      | other => panic!("unknown kind {other}"),
    }
  }

  fn send(self, stage: &ActorRef, sender: ActorRef) {
    match self {
      | Self::Integer(value) => stage.tell(value, sender),
      | Self::Float(value) => stage.tell(value, sender),
      | Self::Double(value) => stage.tell(value, sender),
    }
  }
}

struct Harness {
  // keeps the system alive while the sink runs
  _system: ActorSystem,
  _supervisor: StreamSupervisor,
  target: ActorProbe,
  publisher: ActorStreamProbe<i32, ()>,
  stage: ActorRef,
  sent_elements: i64,
  complete_sent: i64,
}

impl Harness {
  fn start(label: &str, configured: Ack) -> Self {
    let (mut system, supervisor) = TestSystem::start(label);
    let mut target = ActorProbe::new(&mut system);
    let sink = match configured {
      | Ack::Integer(value) => sink(&target, value),
      | Ack::Float(value) => sink(&target, value),
      | Ack::Double(value) => sink(&target, value),
    };
    let mut publisher = ActorStreamProbe::<i32, ()>::sink(
      &supervisor,
      sink,
      &Attributes::input_buffer(1, 1).expect("valid input buffer"),
    );
    target.expect_msg(INIT_MESSAGE);
    let stage = target.last_sender();
    publisher.expect_request().send_next(42).send_complete();
    Self { _system: system, _supervisor: supervisor, target, publisher, stage, sent_elements: 0, complete_sent: 0 }
  }

  fn reply(&mut self, reply: Ack) {
    reply.send(&self.stage, self.target.reference());
    self.publisher.pump();
    if let Some(message) = self.target.receive(Duration::ZERO) {
      if message.downcast_ref::<i32>() == Some(&42) {
        self.sent_elements += 1;
      } else if message.downcast_ref::<&str>() == Some(&COMPLETE_MESSAGE) {
        self.complete_sent += 1;
      } else {
        panic!("unexpected message to the target: {message:?}");
      }
    }
    self.target.expect_no_message(Duration::ZERO);
  }
}

fn sink<A: Any + PartialEq + Send + Sync>(target: &ActorProbe, ack: A) -> Box<ActorRefBackpressureSink<i32>> {
  Box::new(ActorRefBackpressureSink::<i32>::new(
    target.reference(),
    |_, element| Message::new(element),
    |_| Message::new(INIT_MESSAGE),
    Some(ack),
    Message::new(COMPLETE_MESSAGE),
    |_: StreamError| Message::new(FAIL_MESSAGE),
  ))
}

/// Replays `rows` and returns the diagnostic for the first diverging step.
fn replay_run(run: &str, rows: &[Row]) -> Result<(), String> {
  assert!(rows[0].action.starts_with("initWith("), "{run} step 0: unexpected action {}", rows[0].action);
  let mut harness = Harness::start(run, Ack::of(&rows[0].configured));
  for (step, row) in rows.iter().enumerate() {
    if step > 0 {
      assert!(row.action.starts_with("targetReplies("), "{run} step {step}: unexpected action {}", row.action);
      harness.reply(Ack::of(&row.last_reply));
    }
    let at = format!("{run} step {step} ({})", row.action);
    if harness.sent_elements != row.sent_elements {
      return Err(format!("{at} sentElements: got {}, expected {}", harness.sent_elements, row.sent_elements));
    }
    if harness.complete_sent != row.complete_sent {
      return Err(format!("{at} completeSent: got {}, expected {}", harness.complete_sent, row.complete_sent));
    }
  }
  Ok(())
}

#[test]
fn numeric_ack_values_replay_on_the_published_sink() {
  let traces = load(include_str!("numeric_ack_values_traces.json"));
  assert_eq!(traces.len(), RUNS.len());
  for run in RUNS {
    assert_eq!(replay_run(run, &traces[run]), Ok(()), "{run}");
  }
}

#[test]
fn numeric_ack_values_reject_a_nan_that_matches_itself() {
  let run = "nanNeverAdvancesTest";
  let mutant = load(include_str!("numeric_ack_values_nan_matches_nan_traces.json"));
  assert_eq!(mutant.len(), 1);
  assert_eq!(mutant[run][1].sent_elements, 1);
  assert_eq!(
    replay_run(run, &mutant[run]).err().as_deref(),
    Some("nanNeverAdvancesTest step 1 (targetReplies({ kind: Double, value: Nan })) sentElements: got 0, expected 1"),
  );
}

#[test]
fn numeric_ack_values_reject_signed_zeros_that_differ() {
  let run = "floatZeroAcrossKindsTest";
  let original = load(include_str!("numeric_ack_values_traces.json"));
  let mutant = load(include_str!("numeric_ack_values_zeros_keep_their_sign_traces.json"));
  assert_eq!(mutant.len(), 1);
  assert_eq!(original[run][4].sent_elements, 1);
  assert_eq!(mutant[run][4].sent_elements, 0);
  assert_eq!(
    replay_run(run, &mutant[run]).err().as_deref(),
    Some(
      "floatZeroAcrossKindsTest step 4 (targetReplies({ kind: Double, value: PositiveZero })) sentElements: got 1, \
       expected 0"
    ),
  );
}
