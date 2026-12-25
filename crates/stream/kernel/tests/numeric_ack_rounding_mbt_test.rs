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

//! 1:1 MBT replay of `crates/stream/kernel/specs/interface/numeric_ack_rounding_contract.qnt` against the
//! published Classic `ActorRefBackpressureSink` with a Long ACK and Float replies (#1898).
//!
//! Each `targetReplies` step sends the row's `lastReply` as an `f32`; the values are exact in
//! binary32. The released element and the completion message are counted after every step and
//! compared with the model's `sentElements` and `completeSent`.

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

use std::{collections::BTreeMap, time::Duration};

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, actor_system::ActorSystem},
  message::Message,
};
use fraktor_stream_kernel::kernel::{
  actor_interop::ActorRefBackpressureSink, attributes::Attributes, error::StreamError, stage_actor::StreamSupervisor,
};
use serde::Deserialize;
use support::{ActorProbe, ActorStreamProbe, TestSystem};

const INIT_MESSAGE: &str = "start";
const COMPLETE_MESSAGE: &str = "done";
const FAIL_MESSAGE: &str = "failed";
const RUN: &str = "directlyRoundedFloatAcknowledgesTest";
// 2^62 + 2^38 + 1, `CONFIGURED_LONG` in the spec
const CONFIGURED_LONG: i64 = 4_611_686_293_305_294_849;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Row {
  action: String,
  sent_elements: i64,
  complete_sent: i64,
  last_reply: i64,
}

fn load(text: &str) -> BTreeMap<String, Vec<Row>> {
  serde_json::from_str(text).expect("trace fixture")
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
  fn start(label: &str) -> Self {
    let (mut system, supervisor) = TestSystem::start(label);
    let mut target = ActorProbe::new(&mut system);
    let sink = Box::new(ActorRefBackpressureSink::<i32>::new(
      target.reference(),
      |_, element| Message::new(element),
      |_| Message::new(INIT_MESSAGE),
      Some(CONFIGURED_LONG),
      Message::new(COMPLETE_MESSAGE),
      |_: StreamError| Message::new(FAIL_MESSAGE),
    ));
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

  fn reply(&mut self, value: i64) {
    // the spec's replies are exact binary32 values
    let reply = value as f32;
    self.stage.tell(reply, self.target.reference());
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

/// Replays `rows` and returns the diagnostic for the first diverging step.
fn replay_run(run: &str, rows: &[Row]) -> Result<(), String> {
  let mut harness = Harness::start(run);
  for (step, row) in rows.iter().enumerate() {
    if step > 0 {
      assert!(row.action.starts_with("targetReplies("), "{run} step {step}: unexpected action {}", row.action);
      harness.reply(row.last_reply);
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
fn numeric_ack_rounding_replays_on_the_published_sink() {
  let traces = load(include_str!("numeric_ack_rounding_traces.json"));
  assert_eq!(traces.len(), 1);
  assert_eq!(replay_run(RUN, &traces[RUN]), Ok(()));
}

#[test]
fn numeric_ack_rounding_rejects_rounding_through_double() {
  let original = load(include_str!("numeric_ack_rounding_traces.json"));
  let mutant = load(include_str!("numeric_ack_rounding_round_through_double_traces.json"));
  assert_eq!(mutant.len(), 1);
  assert_eq!(original[RUN][1].sent_elements, 0);
  assert_eq!(mutant[RUN][1].sent_elements, 1);
  assert_eq!(
    replay_run(RUN, &mutant[RUN]).err().as_deref(),
    Some("directlyRoundedFloatAcknowledgesTest step 1 (targetReplies(LOWER_FLOAT)) sentElements: got 0, expected 1"),
  );
}
