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

//! 1:1 MBT replay of `crates/fraktor-stream-kernel/specs/virtual_publisher.qnt`
//! against `VirtualPublisher` and `ActorOutputBoundary` (#1884).

use std::{
  collections::BTreeMap,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
  },
};

use fraktor_stream_kernel::kernel::{
  attributes::SubscriptionTimeoutMode,
  boundary::{ActorOutputBoundary, Publisher, Subscriber, Subscription, VirtualPublisher},
  error::StreamError,
};
use serde::Deserialize;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct TraceRow {
  action: String,
  vp_state: String,
  publisher_registered: bool,
  real_subscriber_count: usize,
  cancelling_subscribed: bool,
  rejected_subscribers: usize,
  #[serde(rename = "timedOut")]
  _timed_out: bool,
  warn_logged: bool,
}

#[derive(Debug, PartialEq, Eq)]
struct Observed {
  vp_state: String,
  publisher_registered: bool,
  warn_logged: bool,
  real_subscriber_count: usize,
  cancelling_subscribed: bool,
  rejected_subscribers: usize,
}

impl Observed {
  fn of(row: &TraceRow) -> Self {
    Self {
      vp_state: row.vp_state.clone(),
      publisher_registered: row.publisher_registered,
      warn_logged: row.warn_logged,
      real_subscriber_count: row.real_subscriber_count,
      cancelling_subscribed: row.cancelling_subscribed,
      rejected_subscribers: row.rejected_subscribers,
    }
  }
}

#[derive(Debug)]
struct Divergence {
  step: usize,
  action: String,
  actual: Observed,
  expected: Observed,
}

#[derive(Default)]
struct RecordingSubscriber {
  on_subscribe_count: AtomicUsize,
  on_error_count: AtomicUsize,
  elements: Mutex<Vec<i32>>,
}

impl Subscriber<i32> for RecordingSubscriber {
  fn on_subscribe(&self, _subscription: Arc<dyn Subscription>) {
    self.on_subscribe_count.fetch_add(1, Ordering::SeqCst);
  }

  fn on_next(&self, element: i32) {
    self.elements.lock().unwrap().push(element);
  }

  fn on_error(&self, _error: StreamError) {
    self.on_error_count.fetch_add(1, Ordering::SeqCst);
  }

  fn on_complete(&self) {}
}

fn replay_run(run_name: &str, rows: &[TraceRow]) -> Result<(), Box<Divergence>> {
  let vp = Arc::new(VirtualPublisher::<i32>::new());
  let mut publisher: Option<Arc<ActorOutputBoundary<i32>>> = None;
  let mut real_sub: Option<Arc<RecordingSubscriber>> = None;
  let mut rejected_subs: Vec<Arc<RecordingSubscriber>> = Vec::new();

  for (idx, row) in rows.iter().enumerate() {
    match row.action.as_str() {
      | "init" | "idle" => {},
      | "userSubscribeFirst" | "userSubscribeAfterRegister" => {
        let sub = Arc::new(RecordingSubscriber::default());
        vp.subscribe(sub.clone());
        real_sub = Some(sub);
      },
      | "userSubscribeRejected" => {
        let sub = Arc::new(RecordingSubscriber::default());
        vp.subscribe(sub.clone());
        rejected_subs.push(sub);
      },
      | "registerPublisherFirst" | "registerPublisherAfterSubscribe" => {
        let boundary = ActorOutputBoundary::<i32>::new();
        vp.register_publisher(boundary.clone());
        publisher = Some(boundary);
      },
      | "timeoutCancelEmpty" | "timeoutCancelWithPublisher" => {
        vp.on_subscription_timeout(SubscriptionTimeoutMode::Cancel);
      },
      | "timeoutWarn" => {
        vp.on_subscription_timeout(SubscriptionTimeoutMode::Warn);
      },
      | other => panic!("{run_name} step {idx}: unexpected Quint action: {other}"),
    }

    let actual = Observed {
      vp_state: vp.state_name().to_string(),
      publisher_registered: vp.is_publisher_registered(),
      warn_logged: vp.warn_logged(),
      real_subscriber_count: vp.real_subscriber_count(),
      cancelling_subscribed: vp.is_cancelling_subscribed(),
      rejected_subscribers: vp.rejected_subscribers(),
    };
    let expected = Observed::of(row);
    if actual != expected {
      return Err(Box::new(Divergence { step: idx, action: row.action.clone(), actual, expected }));
    }
    if let Some(sub) = &real_sub {
      assert_eq!(sub.on_subscribe_count.load(Ordering::SeqCst), row.real_subscriber_count);
    }
    for sub in &rejected_subs {
      assert_eq!(sub.on_error_count.load(Ordering::SeqCst), 1);
    }
    if row.cancelling_subscribed && row.vp_state == "Inert" {
      assert!(publisher.as_ref().expect("publisher registered").is_downstream_cancelled());
    }
  }

  let weak_vp = Arc::downgrade(&vp);
  drop(publisher);
  drop(vp);
  assert!(weak_vp.upgrade().is_none(), "{run_name}: VirtualPublisher must not retain an Arc cycle");
  Ok(())
}

fn first_divergence(original: &[TraceRow], mutant: &[TraceRow]) -> usize {
  original
    .iter()
    .zip(mutant)
    .position(|(original, mutant)| original.action != mutant.action || Observed::of(original) != Observed::of(mutant))
    .expect("the mutant run departs from the original model")
}

#[test]
fn virtual_publisher_runs_replay() {
  let traces: BTreeMap<String, Vec<TraceRow>> =
    serde_json::from_str(include_str!("virtual_publisher_traces.json")).expect("decode virtual_publisher_traces.json");
  assert!(!traces.is_empty());
  for (run_name, rows) in &traces {
    if let Err(divergence) = replay_run(run_name, rows) {
      panic!("{run_name}: {divergence:?}");
    }
  }
}

#[test]
fn virtual_publisher_rejects_broken_modes() {
  // Mutant fixture negative control: the mutant omits incrementing rejectedSubscribers. The
  // publisher must part from it at the first step where the mutant departs from the original
  // model, in the state the original model holds there.
  let original: BTreeMap<String, Vec<TraceRow>> =
    serde_json::from_str(include_str!("virtual_publisher_traces.json")).expect("decode virtual_publisher_traces.json");
  let mutant_traces: BTreeMap<String, Vec<TraceRow>> =
    serde_json::from_str(include_str!("virtual_publisher_skip_reject_count_traces.json"))
      .expect("decode virtual_publisher_skip_reject_count_traces.json");
  assert!(!mutant_traces.is_empty());
  for (run_name, rows) in &mutant_traces {
    let model = &original[run_name];
    let step = first_divergence(model, rows);
    let divergence = replay_run(run_name, rows).expect_err("the publisher follows the skip_reject_count mutant");
    assert_eq!((divergence.step, divergence.action.as_str()), (step, "userSubscribeRejected"), "{run_name}");
    assert_eq!(divergence.actual, Observed::of(&model[step]), "{run_name}: state of the original model");
    assert_eq!(divergence.expected, Observed::of(&rows[step]), "{run_name}: state of the mutant");
    assert_eq!(
      divergence.actual,
      Observed { rejected_subscribers: divergence.expected.rejected_subscribers + 1, ..divergence.expected },
      "{run_name}"
    );
  }

  // Negative control 1 (bugAcceptSecondSubscriberTest): second subscriber is always rejected.
  let vp = Arc::new(VirtualPublisher::<i32>::new());
  vp.register_publisher(ActorOutputBoundary::<i32>::new());
  let first = Arc::new(RecordingSubscriber::default());
  let second = Arc::new(RecordingSubscriber::default());
  vp.subscribe(first);
  vp.subscribe(second.clone());
  assert_eq!(vp.real_subscriber_count(), 1);
  assert_eq!(second.on_error_count.load(Ordering::SeqCst), 1);

  // Negative control 2 (bugSubscribeAfterCancelTimeoutTest): user after Cancel timeout gets
  // onError.
  let vp2 = Arc::new(VirtualPublisher::<i32>::new());
  vp2.on_subscription_timeout(SubscriptionTimeoutMode::Cancel);
  let late = Arc::new(RecordingSubscriber::default());
  vp2.subscribe(late.clone());
  assert_eq!(vp2.real_subscriber_count(), 0);
  assert_eq!(late.on_error_count.load(Ordering::SeqCst), 1);

  // Negative control 3 (bugDeliverOnSubscribeWithoutPublisherTest): no onSubscribe before register.
  let vp3 = Arc::new(VirtualPublisher::<i32>::new());
  let waiting = Arc::new(RecordingSubscriber::default());
  vp3.subscribe(waiting.clone());
  assert_eq!(waiting.on_subscribe_count.load(Ordering::SeqCst), 0);
}
