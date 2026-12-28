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

//! 1:1 real-path MBT replay of `crates/actor-typed/kernel/specs/interface/local_pubsub_topic_contract.qnt`
//! (#432) against a real `ActorTestKit` running `Topic::create::<String>()`.

use std::{
  collections::{BTreeMap, BTreeSet},
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
  },
};

use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::Behaviors,
  eventstream::Dropped,
  pubsub::topic::{Topic, TopicCommand, TopicStats},
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe};
use serde::Deserialize;

#[derive(Debug, PartialEq, Eq)]
struct Snapshot {
  local_subscribers: Vec<String>,
  registered: bool,
  topic_instances: usize,
  delivered_sub1: usize,
  delivered_sub2: usize,
  dropped_count: usize,
  publish_count: usize,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Frame {
  action: String,
  local_subscribers: Vec<String>,
  registered: bool,
  topic_instances: usize,
  delivered_sub1: usize,
  delivered_sub2: usize,
  dropped_count: usize,
  publish_count: usize,
}

struct SubscriberSlot {
  actor: ActorRef<String>,
  probe: TestProbe<String>,
  received: Arc<AtomicUsize>,
}

struct Model {
  kit: ActorTestKit,
  topic: ActorRef<TopicCommand<String>>,
  stats_probe: TestProbe<TopicStats>,
  dropped_probe: TestProbe<Dropped>,
  sub1: SubscriberSlot,
  sub2: SubscriberSlot,
  active_subscribers: BTreeSet<String>,
  dropped_count: usize,
  publish_count: usize,
}

impl Model {
  fn new() -> Self {
    let kit = ActorTestKit::new("LocalPubSubMbt");
    let dropped_probe = kit.create_dropped_message_probe();
    let stats_probe = kit.create_test_probe::<TopicStats>();
    let topic = kit.spawn(Topic::create::<String>("mbt-topic"));
    let sub1 = spawn_subscriber(&kit);
    let sub2 = spawn_subscriber(&kit);
    Self {
      kit,
      topic,
      stats_probe,
      dropped_probe,
      sub1,
      sub2,
      active_subscribers: BTreeSet::new(),
      dropped_count: 0,
      publish_count: 0,
    }
  }

  fn query_stats(&self) -> TopicStats {
    self.topic.tell(Topic::get_topic_stats(self.stats_probe.actor_ref().clone()));
    self.stats_probe.receive_message()
  }

  fn wait_for_stats(&self, expected_local: usize, expected_instances: usize) {
    self.stats_probe.await_assert_default(|| {
      let stats = self.query_stats();
      assert_eq!(stats.local_subscriber_count(), expected_local);
      assert_eq!(stats.topic_instance_count(), expected_instances);
    });
  }

  fn snapshot(&self) -> Snapshot {
    let stats = self.query_stats();
    Snapshot {
      local_subscribers: self.active_subscribers.iter().cloned().collect(),
      registered: stats.topic_instance_count() > 0,
      topic_instances: stats.topic_instance_count(),
      delivered_sub1: self.sub1.received.load(Ordering::SeqCst),
      delivered_sub2: self.sub2.received.load(Ordering::SeqCst),
      dropped_count: self.dropped_count,
      publish_count: self.publish_count,
    }
  }

  fn subscriber_ref(&self, name: &str) -> ActorRef<String> {
    match name {
      | "sub1" => self.sub1.actor.clone(),
      | "sub2" => self.sub2.actor.clone(),
      | other => panic!("unknown subscriber {other}"),
    }
  }

  fn subscribe(&mut self, name: &str) {
    let sub = self.subscriber_ref(name);
    self.topic.tell(Topic::subscribe(sub));
    self.active_subscribers.insert(String::from(name));
    self.wait_for_stats(self.active_subscribers.len(), 1);
  }

  fn unsubscribe(&mut self, name: &str) {
    let sub = self.subscriber_ref(name);
    self.topic.tell(Topic::unsubscribe(sub));
    self.active_subscribers.remove(name);
    let expected_instances = usize::from(!self.active_subscribers.is_empty());
    self.wait_for_stats(self.active_subscribers.len(), expected_instances);
  }

  fn terminate_subscriber(&mut self, name: &str) {
    let sub = self.subscriber_ref(name);
    self.kit.stop(&sub);
    self.active_subscribers.remove(name);
    let expected_instances = usize::from(!self.active_subscribers.is_empty());
    self.wait_for_stats(self.active_subscribers.len(), expected_instances);
  }

  fn publish(&mut self) {
    self.publish_count += 1;
    let payload = format!("msg-{}", self.publish_count);
    self.topic.tell(Topic::publish(payload.clone()));
    if self.active_subscribers.is_empty() {
      let dropped = self.dropped_probe.receive_message();
      assert_eq!(dropped.reason(), "No topic subscribers known");
      assert_eq!(dropped.with_message::<String, _>(|msg| msg == &payload), Some(true));
      self.dropped_count += 1;
    } else {
      if self.active_subscribers.contains("sub1") {
        self.sub1.probe.expect_message(payload.clone());
      }
      if self.active_subscribers.contains("sub2") {
        self.sub2.probe.expect_message(payload);
      }
      self.kit.system().classic().downgrade().run_until_idle();
    }
  }

  fn apply(&mut self, action: &str) {
    if action == "init" {
      return;
    }
    if let Some(raw) = action.strip_prefix("subscribe(").and_then(|s| s.strip_suffix(')')) {
      self.subscribe(raw.trim_matches('"'));
      return;
    }
    if let Some(raw) = action.strip_prefix("unsubscribe(").and_then(|s| s.strip_suffix(')')) {
      self.unsubscribe(raw.trim_matches('"'));
      return;
    }
    if let Some(raw) = action.strip_prefix("terminateSubscriber(").and_then(|s| s.strip_suffix(')')) {
      self.terminate_subscriber(raw.trim_matches('"'));
      return;
    }
    if action == "publish" {
      self.publish();
      return;
    }
    panic!("unknown action in local_pubsub_topic trace: {action}");
  }

  fn shutdown(mut self) {
    self.kit.stop(&self.topic);
    self.kit.shutdown_test_kit();
  }
}

fn spawn_subscriber(kit: &ActorTestKit) -> SubscriberSlot {
  let probe = kit.create_test_probe::<String>();
  let probe_ref = probe.actor_ref().clone();
  let received = Arc::new(AtomicUsize::new(0));
  let counter = Arc::clone(&received);
  let actor = kit.spawn(Behaviors::receive_message(move |msg: String| {
    counter.fetch_add(1, Ordering::SeqCst);
    probe_ref.tell(msg);
    Behaviors::same()
  }));
  SubscriberSlot { actor, probe, received }
}

#[derive(Debug)]
struct ReplayMismatch {
  step: usize,
  action: String,
  expected: Snapshot,
  actual: Snapshot,
}

fn replay(frames: &[Frame]) -> Result<(), Box<ReplayMismatch>> {
  let mut model = Model::new();
  for (step, frame) in frames.iter().enumerate() {
    model.apply(&frame.action);
    let expected = Snapshot {
      local_subscribers: frame.local_subscribers.clone(),
      registered: frame.registered,
      topic_instances: frame.topic_instances,
      delivered_sub1: frame.delivered_sub1,
      delivered_sub2: frame.delivered_sub2,
      dropped_count: frame.dropped_count,
      publish_count: frame.publish_count,
    };
    let actual = model.snapshot();
    if actual != expected {
      model.shutdown();
      return Err(Box::new(ReplayMismatch { step, action: frame.action.clone(), expected, actual }));
    }
  }
  model.shutdown();
  Ok(())
}

#[test]
fn local_pubsub_topic_replays_the_runs() {
  let traces: BTreeMap<String, Vec<Frame>> =
    serde_json::from_str(include_str!("local_pubsub_topic_traces.json")).expect("valid traces json");
  assert!(!traces.is_empty());
  for (name, frames) in &traces {
    if let Err(err) = replay(frames) {
      panic!(
        "run {name} failed at step {} ({}):\n  expected: {:?}\n  actual:   {:?}",
        err.step, err.action, err.expected, err.actual
      );
    }
  }
}

#[test]
fn local_pubsub_topic_rejects_missing_deregister_on_termination() {
  let traces: BTreeMap<String, Vec<Frame>> =
    serde_json::from_str(include_str!("local_pubsub_topic_missing_deregister_on_termination_traces.json"))
      .expect("valid mutant traces json");
  assert!(!traces.is_empty());
  for (name, frames) in &traces {
    let Err(err) = replay(frames) else {
      panic!("missing_deregister_on_termination mutant run {name} must fail replay");
    };
    assert_eq!(err.step, 3, "mutant {name} must fail on terminateSubscriber(\"sub1\")");
    assert_eq!(err.action, "terminateSubscriber(\"sub1\")");
    assert!(err.expected.registered);
    assert!(!err.actual.registered);
    assert_eq!(err.expected.topic_instances, 1);
    assert_eq!(err.actual.topic_instances, 0);
  }
}

#[test]
fn local_pubsub_topic_rejects_missing_dropped_when_empty() {
  let traces: BTreeMap<String, Vec<Frame>> =
    serde_json::from_str(include_str!("local_pubsub_topic_missing_dropped_when_empty_traces.json"))
      .expect("valid mutant traces json");
  assert!(!traces.is_empty());
  for (name, frames) in &traces {
    let Err(err) = replay(frames) else {
      panic!("missing_dropped_when_empty mutant run {name} must fail replay");
    };
    assert_eq!(err.step, 7, "mutant {name} must fail on the final empty-topic publish");
    assert_eq!(err.action, "publish");
    assert_eq!(err.expected.dropped_count, 0);
    assert_eq!(err.actual.dropped_count, 1);
  }
}

#[test]
fn local_pubsub_topic_rejects_duplicate_subscribe_double_delivery() {
  let traces: BTreeMap<String, Vec<Frame>> =
    serde_json::from_str(include_str!("local_pubsub_topic_duplicate_subscribe_double_delivery_traces.json"))
      .expect("valid mutant traces json");
  assert!(!traces.is_empty());
  for (name, frames) in &traces {
    let Err(err) = replay(frames) else {
      panic!("duplicate_subscribe_double_delivery mutant run {name} must fail replay");
    };
    assert_eq!(err.step, 3, "mutant {name} must fail on publish after duplicate subscribe");
    assert_eq!(err.action, "publish");
    assert_eq!(err.expected.delivered_sub1, 2);
    assert_eq!(err.actual.delivered_sub1, 1);
  }
}
