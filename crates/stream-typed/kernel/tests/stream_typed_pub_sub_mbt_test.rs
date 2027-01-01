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

//! Replays the PubSub projection of stream_typed_materializer_pubsub.qnt.

extern crate fraktor_actor;

mod dsl_graph {
  mod connect;

  pub(super) use connect::connect;
}

mod pub_sub {
  mod graph;

  pub(super) use graph::{await_subscribers, publish, Payload, Subscription, TopicRef};
}

use std::{
  collections::BTreeMap,
  sync::{Arc, Weak},
};

use fraktor_actor_kernel::kernel::actor::ClassicActorSystemProvider;
use fraktor_actor_typed_kernel::pubsub::topic::{Topic, TopicCommand};
use fraktor_stream_kernel::kernel::{operators::OverflowStrategy, stage_actor::StreamSupervisor};
use fraktor_stream_typed_kernel::pub_sub::PubSub;
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;
use pub_sub::{await_subscribers, publish, Payload, Subscription, TopicRef};
use serde::Deserialize;

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Row {
  action: String,
  pub_sub_overflow_strategy: String,
  topic_alive: bool,
  pub_sub_source_state: String,
  pub_sub_buffered: usize,
  pub_sub_delivered: usize,
  pub_sub_dropped_on_cancel: usize,
  pub_sub_dropped_on_overflow: usize,
  pub_sub_published: usize,
  pub_sub_dead_letters: usize,
}

struct Runtime {
  kit: ActorTestKit,
  sup: StreamSupervisor,
  topic: TopicRef,
  strategy: &'static str,
  source: Option<Subscription>,
  pending: Option<TopicCommand<Payload>>,
  state: &'static str,
  buffered: Vec<Weak<String>>,
  delivered: usize,
  cancelled: usize,
  overflow: usize,
  published: usize,
  dead: usize,
}

impl Runtime {
  fn new(name: &str) -> Self {
    let kit = ActorTestKit::new(name);
    let sup = StreamSupervisor::start(kit.system().classic_system()).expect("supervisor");
    let topic = kit.spawn(Topic::create::<Payload>("events"));
    Self {
      kit,
      sup,
      topic,
      strategy: "",
      source: None,
      pending: None,
      state: "idle",
      buffered: Vec::new(),
      delivered: 0,
      cancelled: 0,
      overflow: 0,
      published: 0,
      dead: 0,
    }
  }

  fn materialize(&mut self) {
    let strategy = match self.strategy {
      | "dropHead" => OverflowStrategy::DropHead,
      | "dropBuffer" => OverflowStrategy::DropBuffer,
      | "fail" => OverflowStrategy::Fail,
      | other => panic!("unknown strategy {other}"),
    };
    // Hold the actual Subscribe in transit until the trace schedules its arrival.
    let gate = self.kit.create_test_probe::<TopicCommand<Payload>>();
    let source = PubSub::source(gate.actor_ref().clone(), 2, strategy);
    self.source = Some(Subscription::start(&self.sup, &source));
    self.pending = Some(gate.receive_message());
    self.state = "subscribing";
  }

  fn confirm(&mut self) {
    self.topic.tell(self.pending.take().expect("pending subscription"));
    await_subscribers(&self.kit, &self.topic, 1);
    self.state = "subscribed";
  }

  fn topic_alive(&self) -> bool {
    !self.topic.classic_ref().expect("local topic").is_terminated()
  }

  fn send(&mut self) {
    let value = Arc::new(self.published.to_string());
    let sink = PubSub::sink(self.topic.clone());
    if !self.topic_alive() {
      let probe = self.kit.create_dead_letter_probe();
      publish(&self.sup, &sink, value);
      let letter = probe.receive_message();
      assert_eq!(letter.recipient(), &self.topic.classic_ref().expect("topic"));
      assert_eq!(letter.with_message::<TopicCommand<Payload>, _>(|_| true), Some(true));
      self.dead += 1;
    } else if self.state != "subscribed" {
      let probe = self.kit.create_dropped_message_probe();
      publish(&self.sup, &sink, value.clone());
      let event = probe.receive_message();
      assert_eq!(event.reason(), "No topic subscribers known");
      assert_eq!(event.with_message::<Payload, _>(|v| Arc::ptr_eq(v, &value)), Some(true));
      self.dead += 1;
    } else {
      self.buffered.push(Arc::downgrade(&value));
      publish(&self.sup, &sink, value);
      if self.source.as_mut().expect("source").receive(&self.sup) {
        await_subscribers(&self.kit, &self.topic, 0);
        self.state = "failed";
      }
      self.overflow += released(&mut self.buffered);
    }
    self.published += 1;
  }

  fn deliver(&mut self) {
    let got = self.source.as_mut().expect("source").pull();
    assert!(self.buffered.remove(0).ptr_eq(&Arc::downgrade(&got)), "source delivery order");
    self.delivered += 1;
  }

  fn cancel(&mut self) {
    self.source.as_mut().expect("source").cancel();
    await_subscribers(&self.kit, &self.topic, 0);
    self.cancelled += released(&mut self.buffered);
    self.state = "cancelled";
  }

  fn step(&mut self, action: &str) {
    match action {
      | "initWith(\"dropHead\")" => self.strategy = "dropHead",
      | "initWith(\"dropBuffer\")" => self.strategy = "dropBuffer",
      | "initWith(\"fail\")" => self.strategy = "fail",
      | "pubSubSourceMaterialize" => self.materialize(),
      | "pubSubTopicConfirmSubscribe" => self.confirm(),
      | "pubSubSinkPublish" | "bugDropPublishWithoutDeadLetter" => self.send(),
      | "pubSubSourceDeliver" => self.deliver(),
      | "pubSubSourceCancel" | "bugLeakBufferOnPubSubCancel" => self.cancel(),
      | "topicActorStops" => self.kit.stop(&self.topic),
      | other => panic!("unexpected action {other}"),
    }
  }

  fn differences(&self, row: &Row) -> Vec<&'static str> {
    [
      ("pubSubOverflowStrategy", self.strategy != row.pub_sub_overflow_strategy),
      ("topicAlive", self.topic_alive() != row.topic_alive),
      ("pubSubSourceState", self.state != row.pub_sub_source_state),
      ("pubSubBuffered", self.buffered.len() != row.pub_sub_buffered),
      ("pubSubDelivered", self.delivered != row.pub_sub_delivered),
      ("pubSubDroppedOnCancel", self.cancelled != row.pub_sub_dropped_on_cancel),
      ("pubSubDroppedOnOverflow", self.overflow != row.pub_sub_dropped_on_overflow),
      ("pubSubPublished", self.published != row.pub_sub_published),
      ("pubSubDeadLetters", self.dead != row.pub_sub_dead_letters),
    ]
    .into_iter()
    .filter_map(|(field, differs)| differs.then_some(field))
    .collect()
  }
}

// Keep the graph alive while measuring release so interpreter destruction cannot mask a leak.
fn released(payloads: &mut Vec<Weak<String>>) -> usize {
  let before = payloads.len();
  payloads.retain(|value| value.upgrade().is_some());
  before - payloads.len()
}

fn replay(name: &str, rows: &[Row]) -> Option<(usize, String, Vec<&'static str>)> {
  let mut runtime = Runtime::new(name);
  let mismatch = rows.iter().enumerate().find_map(|(step, row)| {
    runtime.step(&row.action);
    let fields = runtime.differences(row);
    (!fields.is_empty()).then(|| (step, row.action.clone(), fields))
  });
  if runtime.state == "subscribed" {
    runtime.source.as_mut().expect("source").cancel();
  }
  runtime.kit.shutdown_test_kit();
  mismatch
}

#[test]
fn replays_pub_sub_runs() {
  let traces: BTreeMap<String, Vec<Row>> =
    serde_json::from_str(include_str!("stream_typed_pub_sub_traces.json")).expect("traces");
  let runs = [
    ("pubSubSourceAndSinkDeliveryTest", 7),
    ("pubSubOverflowAndDeadTopicTest", 8),
    ("pubSubOverflowDropBufferTest", 6),
    ("pubSubOverflowFailTest", 7),
    ("pubSubDeadTopicAndCancelDropTest", 7),
  ];
  assert_eq!(traces.len(), runs.len());
  for (name, steps) in runs {
    assert_eq!(traces[name].len(), steps, "{name}");
    assert_eq!(replay(name, &traces[name]), None, "{name}");
  }
}

#[test]
fn rejects_leaked_buffer_on_cancel() {
  let traces: BTreeMap<String, Vec<Row>> =
    serde_json::from_str(include_str!("stream_typed_pub_sub_leak_buffer_traces.json")).expect("traces");
  let name = "bugLeakBufferOnPubSubCancelTest";
  assert_eq!(
    replay(name, &traces[name]),
    Some((4, "bugLeakBufferOnPubSubCancel".into(), vec!["pubSubBuffered", "pubSubDroppedOnCancel"]))
  );
}

#[test]
fn rejects_missing_dead_letter() {
  let traces: BTreeMap<String, Vec<Row>> =
    serde_json::from_str(include_str!("stream_typed_pub_sub_missing_dead_letter_traces.json")).expect("traces");
  let name = "bugDropPublishWithoutDeadLetterTest";
  assert_eq!(
    replay(name, &traces[name]),
    Some((2, "bugDropPublishWithoutDeadLetter".into(), vec!["pubSubDeadLetters"]))
  );
}
