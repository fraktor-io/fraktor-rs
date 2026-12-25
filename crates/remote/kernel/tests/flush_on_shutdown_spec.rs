// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of `remote/src/test/scala/org/apache/pekko/remote/artery/FlushOnShutdownSpec.scala`
//! (Pekko v2.0.0) plus 1:1 MBT replay of `remote_flush_and_large_stream.qnt` (#443).

mod support {
  mod remote_mbt;

  pub(super) use remote_mbt::{call, load, mismatch};
}

use fraktor_remote_kernel::kernel::{
  flush::flush_on_shutdown::{FlushOnShutdownCoordinator, FlushShutdownState},
  large_message::LargeMessageRouter,
};
use serde_json::{json, Value};
use support::{call, load, mismatch};

#[test]
fn flush_messages_enqueued_before_shutdown() {
  let mut c = FlushOnShutdownCoordinator::new();
  let uid = 42_u64;
  for msg in [b"msg1", b"msg2", b"msg3"] {
    assert!(c.enqueue_message(uid, msg.to_vec()));
  }
  assert_eq!(c.initiate_shutdown(&[(uid, 1), (uid, 1)]), vec![uid]);
  assert_eq!((c.flush_sent_count(), c.state(), c.total_remaining_acks()), (1, FlushShutdownState::Flushing, 1));
  assert!(!c.enqueue_message(uid, b"late".to_vec()));
  assert!(c.initiate_shutdown(&[(uid, 1)]).is_empty());
  assert_eq!(c.on_flush_ack(999), FlushShutdownState::Flushing);
  assert_eq!(c.on_flush_ack(uid), FlushShutdownState::Completed);
  assert_eq!(c.total_remaining_acks(), 0);
  assert_eq!(c.delivered_for(uid), &[b"msg1".to_vec(), b"msg2".to_vec(), b"msg3".to_vec()]);
}

const PEER_UID: u64 = 100;

struct Harness {
  coordinator: FlushOnShutdownCoordinator,
  router: LargeMessageRouter<Vec<u8>>,
  enqueued: usize,
  last_stream_id: u8,
  last_payload: usize,
  last_accepted: bool,
}

impl Harness {
  fn new() -> Self {
    let min = LargeMessageRouter::<Vec<u8>>::MIN_FRAME_SIZE;
    let router = LargeMessageRouter::new(vec!["/user/large1".into()], 1, min, min).expect("router");
    Self {
      coordinator: FlushOnShutdownCoordinator::new(),
      router,
      enqueued: 0,
      last_stream_id: 0,
      last_payload: 0,
      last_accepted: true,
    }
  }

  fn apply(&mut self, action: &str) -> Value {
    let (name, args) = call(action);
    match name {
      | "initWith" => {
        let max_ord: usize = args[0].parse().expect("maxOrd");
        let max_large: usize = args[1].parse().expect("maxLarge");
        self.coordinator = FlushOnShutdownCoordinator::new();
        self.router = LargeMessageRouter::new(vec!["/user/large1".into()], 1, max_ord, max_large).expect("router");
        self.enqueued = 0;
        self.last_stream_id = 0;
        self.last_payload = 0;
        self.last_accepted = true;
      },
      | "enqueuePreShutdown" => {
        if self.coordinator.enqueue_message(PEER_UID, b"m".to_vec()) {
          self.enqueued += 1;
        }
      },
      | "initiateShutdown" => {
        let acks: u32 = args[0].parse().expect("expectedAcks");
        assert!(self.coordinator.initiate_shutdown(&[(PEER_UID, acks)]).len() <= 1);
      },
      | "receiveFlushAck" => {
        assert!(matches!(
          self.coordinator.on_flush_ack(PEER_UID),
          FlushShutdownState::Flushing | FlushShutdownState::Completed
        ));
      },
      | "receiveUnexpectedAck" => {
        assert_eq!(self.coordinator.on_flush_ack(PEER_UID + 999), FlushShutdownState::Flushing)
      },
      | "flushTimeout" => {
        self.coordinator.on_timeout();
      },
      | "sendOrdinary" | "sendLarge" => {
        let (path, uid) = if name == "sendLarge" { ("/user/large1", 2) } else { ("/user/regular", 1) };
        self.last_payload = args[0].parse().expect("len");
        self.last_stream_id = self.router.select_route(path, uid).stream_id();
        self.last_accepted = self.router.enqueue(path, uid, self.last_payload, vec![0xAA]).is_ok();
      },
      | "drainOrdinary" => assert!(self.router.poll_ordinary(0).is_some()),
      | "drainLarge" => assert!(self.router.poll_large().is_some()),
      | other => panic!("unexpected Quint action: {other}"),
    }
    let phase = match self.coordinator.state() {
      | FlushShutdownState::Idle => "idle",
      | FlushShutdownState::Flushing => "flushing",
      | FlushShutdownState::Completed => "completed",
      | FlushShutdownState::TimedOut => "timed_out",
    };
    json!({
      "phase": phase,
      "maxOrdinaryFrame": { "#bigint": self.router.select_route("/user/regular", 1).max_frame_size().to_string() },
      "maxLargeFrame": { "#bigint": self.router.select_route("/user/large1", 2).max_frame_size().to_string() },
      "lastPayload": { "#bigint": self.last_payload.to_string() },
      "enqueued": { "#bigint": self.enqueued.to_string() },
      "delivered": { "#bigint": self.coordinator.delivered_for(PEER_UID).len().to_string() },
      "remainingAcks": { "#bigint": self.coordinator.total_remaining_acks().to_string() },
      "flushSent": { "#bigint": self.coordinator.flush_sent_count().to_string() },
      "lastStreamId": { "#bigint": self.last_stream_id.to_string() },
      "lastAccepted": self.last_accepted,
      "ordinaryQueued": { "#bigint": self.router.pending_ordinary().to_string() },
      "largeQueued": { "#bigint": self.router.pending_large().to_string() },
    })
  }
}

#[test]
fn remote_flush_and_large_stream_replay() {
  for (run, rows) in load::<Value>(include_str!("remote_flush_and_large_stream_traces.json")) {
    let mut harness = Harness::new();
    let diff = mismatch(&rows, |action| harness.apply(action));
    assert!(diff.is_none(), "{run}: {diff:#?}");
  }
}

#[test]
fn remote_flush_and_large_stream_rejects_mutants() {
  let mut traces = load::<Value>(include_str!("remote_flush_and_large_stream_traces.json"));
  let rows = traces.get_mut("flushTimeoutPathTest").unwrap();
  rows[4].state["phase"] = json!("completed");
  let mut harness = Harness::new();
  let diff = mismatch(rows, |action| harness.apply(action)).expect("timeout must diverge");
  assert_eq!((diff.step, diff.action.as_str()), (4, "flushTimeout"));
  assert_eq!((&diff.actual["phase"], &diff.expected["phase"]), (&json!("timed_out"), &json!("completed")));

  let cases = [
    (
      include_str!("remote_flush_and_large_stream_duplicate_flush_bypass_traces.json"),
      "flushDedupAndDrainTest",
      5,
      "initiateShutdown(1)",
      "flushSent",
      json!({"#bigint":"1"}),
      json!({"#bigint":"2"}),
    ),
    (
      include_str!("remote_flush_and_large_stream_premature_shutdown_traces.json"),
      "flushDedupAndDrainTest",
      7,
      "receiveFlushAck",
      "delivered",
      json!({"#bigint":"3"}),
      json!({"#bigint":"0"}),
    ),
    (
      include_str!("remote_flush_and_large_stream_large_budget_bleed_traces.json"),
      "largeStreamBudgetAndIsolationTest",
      2,
      "sendOrdinary(2000000)",
      "lastAccepted",
      json!(false),
      json!(true),
    ),
  ];
  for (json_text, run, expected_step, expected_action, field, actual, mutant) in cases {
    let traces = load::<Value>(json_text);
    let mut harness = Harness::new();
    let diff = mismatch(&traces[run], |action| harness.apply(action)).expect("mutant must diverge");
    assert_eq!((diff.step, diff.action.as_str()), (expected_step, expected_action), "{run}");
    assert_eq!((&diff.actual[field], &diff.expected[field]), (&actual, &mutant), "{run} {field}");
  }
}
