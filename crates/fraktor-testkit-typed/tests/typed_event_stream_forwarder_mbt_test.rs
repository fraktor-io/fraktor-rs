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

//! 1:1 real-path MBT replay of `crates/fraktor-actor-typed/specs/typed_event_stream_forwarder.qnt`
//! (#431) against the typed event stream on `ActorTestKit`, plus negative controls.
//!
//! Class 0 of the model is `Base` and class 1 is `Derived`, declared a
//! subclass of `Base`. A subscriber subscribes through `narrow` to either
//! class, as Pekko's `Subscribe[E](ref)` takes a reference of a wider type,
//! and reports the class of each event it receives. Bridge steps happen on
//! their own in the real system, so the replay compares what the
//! subscribers received whenever every bridge of the model is drained.

use std::collections::BTreeMap;

use fraktor_actor_typed::eventstream::EventStream;
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;
use serde::Deserialize;

#[derive(Clone, Debug)]
struct Base(i64);

#[derive(Clone, Debug)]
struct Derived(i64);

#[derive(Clone, Debug)]
struct Checkpoint(usize);

#[derive(Debug)]
enum Got {
  Event(i64),
  Checkpoint(usize),
}

impl From<Checkpoint> for Got {
  fn from(checkpoint: Checkpoint) -> Self {
    Self::Checkpoint(checkpoint.0)
  }
}

impl From<Derived> for Base {
  fn from(event: Derived) -> Self {
    Self(event.0)
  }
}

impl From<Base> for Got {
  fn from(event: Base) -> Self {
    Self::Event(event.0)
  }
}

impl From<Derived> for Got {
  fn from(event: Derived) -> Self {
    Self::Event(event.0)
  }
}

#[derive(Deserialize)]
struct ItfBigInt {
  #[serde(rename = "#bigint")]
  value: String,
}

impl ItfBigInt {
  fn as_i64(&self) -> i64 {
    self.value.parse().expect("valid ITF bigint")
  }
}

#[derive(Deserialize)]
struct ItfMap<V> {
  #[serde(rename = "#map")]
  entries: Vec<(ItfBigInt, V)>,
}

#[derive(Deserialize)]
struct Frame {
  action: String,
  mailbox: ItfMap<Vec<serde_json::Value>>,
  received: ItfMap<Vec<ItfBigInt>>,
}

impl Frame {
  fn mailbox_drained(&self) -> bool {
    self.mailbox.entries.iter().all(|(_, queue)| queue.is_empty())
  }

  fn received_by_subscriber(&self) -> [Vec<i64>; 2] {
    let mut out = [Vec::new(), Vec::new()];
    for (subscriber, events) in &self.received.entries {
      let index = usize::try_from(subscriber.as_i64()).expect("valid subscriber index");
      out[index] = events.iter().map(ItfBigInt::as_i64).collect();
    }
    out
  }
}

fn args(action: &str) -> Vec<usize> {
  let inner = action.split_once('(').map_or("", |(_, rest)| rest.trim_end_matches(')'));
  inner.split(',').filter(|arg| !arg.trim().is_empty()).map(|arg| arg.trim().parse().expect("an index")).collect()
}

#[derive(Debug, PartialEq)]
struct Mismatch {
  run: String,
  step: usize,
  action: String,
  model: [Vec<i64>; 2],
  actual: [Vec<i64>; 2],
}

fn replay_run(run: String, frames: Vec<Frame>) -> Option<Mismatch> {
  assert_eq!(frames[0].action, "init");
  assert!(frames[0].received_by_subscriber().iter().all(Vec::is_empty));
  assert!(frames.len() > 1 && frames.last().unwrap().mailbox_drained());
  let kit = ActorTestKit::new("TypedEventStreamForwarderMbt");
  let stream = kit.system().event_stream();
  stream.tell(EventStream::declare_subclass::<Derived, Base>());
  let probes = [kit.create_test_probe::<Got>(), kit.create_test_probe::<Got>()];
  let subscribers = probes.each_ref().map(|probe| probe.actor_ref().clone());
  let mut received = [Vec::new(), Vec::new()];
  for (step, frame) in frames.into_iter().enumerate().skip(1) {
    let name = frame.action.split('(').next().unwrap_or_default();
    let args = args(&frame.action);
    match name {
      | "subscribe" if args[1] == 0 => stream.tell(EventStream::subscribe(subscribers[args[0]].narrow::<Base>())),
      | "subscribe" => stream.tell(EventStream::subscribe(subscribers[args[0]].narrow::<Derived>())),
      | "unsubscribe" => stream.tell(EventStream::unsubscribe(subscribers[args[0]].clone())),
      | "publish" if args[0] == 0 => stream.tell(EventStream::publish(Base(0))),
      | "publish" => stream.tell(EventStream::publish(Derived(1))),
      | "bridgeStep" => {},
      | other => panic!("unexpected action {other}"),
    }
    if frame.mailbox_drained() {
      // A checkpoint follows earlier events through the same bridge, even after unsubscribe clears
      // its topics.
      for subscriber in &subscribers {
        stream.tell(EventStream::subscribe(subscriber.narrow::<Checkpoint>()));
      }
      stream.tell(EventStream::publish(Checkpoint(step)));
      for (probe, seen) in probes.iter().zip(&mut received) {
        loop {
          match probe.receive_message() {
            | Got::Event(class) => seen.push(class),
            | Got::Checkpoint(at) => {
              assert_eq!(at, step, "{run}");
              break;
            },
          }
        }
      }
      let expected = frame.received_by_subscriber();
      if received != expected {
        return Some(Mismatch { run, step, action: frame.action, model: expected, actual: received });
      }
    }
  }
  None
}

fn replay_fixture(json: &str, expected_runs: &[&str]) -> Option<Mismatch> {
  let runs: BTreeMap<String, Vec<Frame>> = serde_json::from_str(json).expect("valid fixture json");
  assert_eq!(runs.keys().map(String::as_str).collect::<Vec<_>>(), expected_runs);
  runs.into_iter().find_map(|(run, frames)| replay_run(run, frames))
}

#[test]
fn typed_event_stream_forwarder_replays_the_runs() {
  let runs =
    ["overlappingTopicsTest", "resubscribeKeepsOrderTest", "subscribeAndPublishTest", "unsubscribeKeepsQueuedTest"];
  assert_eq!(replay_fixture(include_str!("typed_event_stream_forwarder_traces.json"), &runs), None);
}

#[test]
fn typed_event_stream_forwarder_rejects_clearing_ahead_of_the_queue() {
  let run = "unsubscribeKeepsQueuedTest";
  assert_eq!(
    replay_fixture(include_str!("typed_event_stream_forwarder_clears_ahead_of_queue_traces.json"), &[run]),
    Some(Mismatch {
      run: run.into(),
      step: 11,
      action: "bridgeStep(1)".into(),
      model: [vec![], vec![1, 1]],
      actual: [vec![1], vec![1, 1]],
    })
  );
}

#[test]
fn typed_event_stream_forwarder_rejects_adding_outside_the_mailbox() {
  let run = "resubscribeKeepsOrderTest";
  assert_eq!(
    replay_fixture(include_str!("typed_event_stream_forwarder_adds_outside_mailbox_traces.json"), &[run]),
    Some(Mismatch {
      run: run.into(),
      step: 8,
      action: "bridgeStep(0)".into(),
      model: [vec![0], vec![]],
      actual: [vec![0, 1], vec![]],
    })
  );
}

#[test]
fn typed_event_stream_forwarder_rejects_delivering_per_topic() {
  let run = "overlappingTopicsTest";
  assert_eq!(
    replay_fixture(include_str!("typed_event_stream_forwarder_delivers_per_topic_traces.json"), &[run]),
    Some(Mismatch {
      run: run.into(),
      step: 6,
      action: "bridgeStep(0)".into(),
      model: [vec![1, 1], vec![]],
      actual: [vec![1], vec![]],
    })
  );
}
