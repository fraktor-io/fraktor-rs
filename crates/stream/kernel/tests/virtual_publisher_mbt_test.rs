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

//! 1:1 MBT replay of `crates/stream/kernel/specs/interface/virtual_publisher_contract.qnt`
//! against `VirtualPublisher` and `ActorOutputBoundary` (#1884).

extern crate fraktor_actor;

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
  dsl::{Sink, Source},
  error::StreamError,
  graph_ops::GraphDsl,
  stage::MaterializationEnv,
};
use serde::Deserialize;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct TraceRow {
  action: String,
  #[serde(flatten)]
  state: Observed,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Observed {
  timed_out: bool,
  duplicate_subscribe_violation: bool,
  post_timeout_accepted_violation: bool,
  vp_state: String,
  publisher_registered: bool,
  warn_logged: bool,
  real_subscriber_count: usize,
  cancelling_subscribed: bool,
  rejected_subscribers: usize,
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
  saved: Mutex<Option<Arc<dyn Subscription>>>,
  on_subscribe_count: AtomicUsize,
  on_error_count: AtomicUsize,
  elements: Mutex<Vec<i32>>,
}

impl Subscriber<i32> for RecordingSubscriber {
  fn on_subscribe(&self, subscription: Arc<dyn Subscription>) -> Result<(), StreamError> {
    *self.saved.lock().unwrap() = Some(subscription);
    self.on_subscribe_count.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }

  fn on_next(&self, element: i32) -> Result<(), StreamError> {
    self.elements.lock().unwrap().push(element);
    Ok(())
  }

  fn on_error(&self, _error: StreamError) -> Result<(), StreamError> {
    self.on_error_count.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }

  fn on_complete(&self) -> Result<(), StreamError> {
    Ok(())
  }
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
        vp.subscribe(sub.clone()).expect("subscribe");
        real_sub = Some(sub);
      },
      | "userSubscribeRejected" => {
        let sub = Arc::new(RecordingSubscriber::default());
        vp.subscribe(sub.clone()).expect("subscribe");
        rejected_subs.push(sub);
      },
      | "registerPublisherFirst" | "registerPublisherAfterSubscribe" => {
        let boundary = ActorOutputBoundary::<i32>::new();
        vp.register_publisher(boundary.clone()).expect("register_publisher");
        publisher = Some(boundary);
      },
      | "timeoutCancelEmpty" | "timeoutCancelWithPublisher" => {
        vp.on_subscription_timeout(SubscriptionTimeoutMode::Cancel).expect("on_subscription_timeout");
      },
      | "timeoutNoop" => {
        vp.on_subscription_timeout(SubscriptionTimeoutMode::Noop).expect("on_subscription_timeout");
      },
      | "timeoutWarn" => {
        vp.on_subscription_timeout(SubscriptionTimeoutMode::Warn).expect("on_subscription_timeout");
      },
      | other => panic!("{run_name} step {idx}: unexpected Quint action: {other}"),
    }

    let actual = Observed {
      timed_out: vp.warn_logged() || vp.is_cancelling_subscribed(),
      duplicate_subscribe_violation: vp.real_subscriber_count() > 1,
      post_timeout_accepted_violation: vp.is_cancelling_subscribed() && vp.real_subscriber_count() > 0,
      vp_state: vp.state_name().to_string(),
      publisher_registered: vp.is_publisher_registered(),
      warn_logged: vp.warn_logged(),
      real_subscriber_count: vp.real_subscriber_count(),
      cancelling_subscribed: vp.is_cancelling_subscribed(),
      rejected_subscribers: vp.rejected_subscribers(),
    };
    if actual != row.state {
      return Err(Box::new(Divergence { step: idx, action: row.action.clone(), actual, expected: row.state.clone() }));
    }
    if let Some(sub) = &real_sub {
      assert_eq!(sub.on_subscribe_count.load(Ordering::SeqCst), row.state.real_subscriber_count);
    }
    for sub in &rejected_subs {
      assert_eq!(sub.on_error_count.load(Ordering::SeqCst), 1);
    }
    if row.state.cancelling_subscribed && row.state.vp_state == "Inert" {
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
    .position(|(original, mutant)| original.action != mutant.action || original.state != mutant.state)
    .expect("the mutant run departs from the original model")
}

#[test]
fn virtual_publisher_runs_replay() {
  let traces: BTreeMap<String, Vec<TraceRow>> =
    serde_json::from_str(include_str!("virtual_publisher_traces.json")).expect("decode virtual_publisher_traces.json");
  assert_eq!(traces.len(), 8);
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
    assert_eq!(divergence.actual, model[step].state, "{run_name}: state of the original model");
    assert_eq!(divergence.expected, rows[step].state, "{run_name}: state of the mutant");
    assert_eq!(
      divergence.actual,
      Observed { rejected_subscribers: divergence.expected.rejected_subscribers + 1, ..divergence.expected },
      "{run_name}"
    );
  }

  // Negative control 1 (bugAcceptSecondSubscriberTest): second subscriber is always rejected.
  let vp = Arc::new(VirtualPublisher::<i32>::new());
  vp.register_publisher(ActorOutputBoundary::<i32>::new()).expect("register_publisher");
  let first = Arc::new(RecordingSubscriber::default());
  let second = Arc::new(RecordingSubscriber::default());
  vp.subscribe(first).expect("subscribe");
  vp.subscribe(second.clone()).expect("subscribe");
  assert_eq!(vp.real_subscriber_count(), 1);
  assert_eq!(second.on_error_count.load(Ordering::SeqCst), 1);

  // Negative control 2 (bugSubscribeAfterCancelTimeoutTest): user after Cancel timeout gets
  // onError.
  let vp2 = Arc::new(VirtualPublisher::<i32>::new());
  vp2.on_subscription_timeout(SubscriptionTimeoutMode::Cancel).expect("on_subscription_timeout");
  let late = Arc::new(RecordingSubscriber::default());
  vp2.subscribe(late.clone()).expect("subscribe");
  assert_eq!(vp2.real_subscriber_count(), 0);
  assert_eq!(late.on_error_count.load(Ordering::SeqCst), 1);

  // Negative control 3 (bugDeliverOnSubscribeWithoutPublisherTest): no onSubscribe before register.
  let vp3 = Arc::new(VirtualPublisher::<i32>::new());
  let waiting = Arc::new(RecordingSubscriber::default());
  vp3.subscribe(waiting.clone()).expect("subscribe");
  assert_eq!(waiting.on_subscribe_count.load(Ordering::SeqCst), 0);
}

#[test]
fn virtual_publisher_rejects_noop_side_effects() {
  let original: BTreeMap<String, Vec<TraceRow>> =
    serde_json::from_str(include_str!("virtual_publisher_traces.json")).unwrap();
  for (name, fixture, step, warns) in [
    ("noopBeforeRegisterTest", include_str!("virtual_publisher_noop_logs_traces.json"), 1, true),
    ("noopBeforeWarnTest", include_str!("virtual_publisher_noop_cancels_traces.json"), 2, false),
  ] {
    let mutant: BTreeMap<String, Vec<TraceRow>> = serde_json::from_str(fixture).unwrap();
    let rows = &mutant[name];
    let divergence = replay_run(name, rows).expect_err("Noop changed the publisher");
    assert_eq!((divergence.step, divergence.action.as_str()), (step, "timeoutNoop"));
    assert_eq!(divergence.actual, original[name][step].state);
    assert_eq!(
      divergence.expected,
      Observed { warn_logged: warns, cancelling_subscribed: !warns, ..divergence.actual.clone() }
    );
    let field = if warns { "warnLogged" } else { "cancellingSubscribed" };
    eprintln!("{name} step {step} timeoutNoop rejected {field} true, observed false");
  }
}

struct RefusingPublisher;

impl Publisher<i32> for RefusingPublisher {
  fn subscribe(&self, _: Arc<dyn Subscriber<i32>>) -> Result<(), StreamError> {
    Err(StreamError::from_message("attachment refused"))
  }
}

#[derive(Default)]
struct RefusingCancel {
  requests: Mutex<Vec<i64>>,
  cancellations: AtomicUsize,
}

impl Subscription for RefusingCancel {
  fn request(&self, n: i64) -> Result<(), StreamError> {
    self.requests.lock().unwrap().push(n);
    Ok(())
  }

  fn cancel(&self) -> Result<(), StreamError> {
    self.cancellations.fetch_add(1, Ordering::SeqCst);
    Err(StreamError::from_message("cancellation refused"))
  }
}

// The publisher hands over its subscription without retaining the subscriber.
struct Handoff(Arc<RefusingCancel>);

impl Publisher<i32> for Handoff {
  fn subscribe(&self, subscriber: Arc<dyn Subscriber<i32>>) -> Result<(), StreamError> {
    subscriber.on_subscribe(self.0.clone())
  }
}

fn handoff(upstream: Arc<RefusingCancel>, subscriber_first: bool) -> Arc<RecordingSubscriber> {
  let vp = VirtualPublisher::new();
  let subscriber = Arc::new(RecordingSubscriber::default());
  let publisher = Arc::new(Handoff(upstream));
  if subscriber_first {
    vp.subscribe(subscriber.clone()).unwrap();
    vp.register_publisher(publisher).unwrap();
  } else {
    vp.register_publisher(publisher).unwrap();
    vp.subscribe(subscriber.clone()).unwrap();
  }
  subscriber
}

#[test]
fn retained_publisher_forwards_saved_requests_and_cancellation_after_handoff() {
  for subscriber_first in [false, true] {
    let upstream = Arc::new(RefusingCancel::default());
    let subscriber = handoff(upstream.clone(), subscriber_first);
    let saved = subscriber.saved.lock().unwrap().clone().expect("subscription");
    saved.request(7).unwrap();
    let cancelled = saved.cancel();
    saved.request(9).unwrap();
    saved.cancel().unwrap();
    assert_eq!(*upstream.requests.lock().unwrap(), [7]);
    assert_eq!(upstream.cancellations.load(Ordering::SeqCst), 1);
    assert_eq!(cancelled.unwrap_err().to_string(), "cancellation refused");
  }
}

#[test]
fn retained_publisher_does_not_keep_the_subscriber_alive_through_its_saved_handle() {
  let upstream = Arc::new(RefusingCancel::default());
  let weak_upstream = Arc::downgrade(&upstream);
  let subscriber = handoff(upstream, false);
  let weak_subscriber = Arc::downgrade(&subscriber);
  let saved = subscriber.saved.lock().unwrap().clone().expect("subscription");
  drop(subscriber);
  assert!(weak_subscriber.upgrade().is_none(), "saved handle retained its subscriber");
  assert!(weak_upstream.upgrade().is_some(), "saved handle lost its upstream");
  drop(saved);
  assert!(weak_upstream.upgrade().is_none(), "upstream survived the last handle");
}

#[test]
fn pending_subscriptions_commit_keeps_the_saved_handle_after_an_unhosted_traversal() {
  let upstream = Arc::new(RefusingCancel::default());
  let subscriber = Arc::new(RecordingSubscriber::default());
  {
    let source = Source::from_publisher(Arc::new(Handoff(upstream.clone())));
    let sink = Sink::from_subscriber(subscriber.clone());
    let mut builder = GraphDsl::new();
    let (out, left) = source.graph().add_to(&mut builder).unwrap();
    let (input, right) = sink.graph().add_to(&mut builder).unwrap();
    builder.connect(out, input).unwrap();
    builder.discard(left).unwrap();
    builder.discard(right).unwrap();
    let graph = builder.build_closed().unwrap();
    drop(graph.materialize_islands(&MaterializationEnv::empty()).unwrap());
  }
  let saved = subscriber.saved.lock().unwrap().take().expect("subscription");
  saved.request(3).unwrap();
  assert_eq!(*upstream.requests.lock().unwrap(), [3]);
  assert_eq!(saved.cancel().unwrap_err().to_string(), "cancellation refused");
  assert_eq!(upstream.cancellations.load(Ordering::SeqCst), 1);
}

struct EndingPublisher {
  upstream: Arc<RefusingCancel>,
  fail: bool,
}

impl Publisher<i32> for EndingPublisher {
  fn subscribe(&self, subscriber: Arc<dyn Subscriber<i32>>) -> Result<(), StreamError> {
    subscriber.on_subscribe(self.upstream.clone())?;
    if self.fail {
      subscriber.on_error(StreamError::from_message("upstream failed"))
    } else {
      subscriber.on_complete()
    }
  }
}

#[test]
fn retained_publisher_clears_the_saved_handle_on_completion_and_error() {
  for fail in [false, true] {
    let vp = VirtualPublisher::new();
    let upstream = Arc::new(RefusingCancel::default());
    let weak = Arc::downgrade(&upstream);
    vp.register_publisher(Arc::new(EndingPublisher { upstream, fail })).unwrap();
    let subscriber = Arc::new(RecordingSubscriber::default());
    vp.subscribe(subscriber.clone()).unwrap();
    let saved = subscriber.saved.lock().unwrap().take().expect("subscription");
    assert_eq!(subscriber.on_error_count.load(Ordering::SeqCst), usize::from(fail));
    assert!(weak.upgrade().is_none(), "terminal signal left the upstream in the saved handle");
    saved.request(1).unwrap();
    saved.cancel().unwrap();
  }
}

#[test]
fn late_registration_reports_failure_and_ends_the_waiting_subscriber_once() {
  let vp = VirtualPublisher::new();
  let sub = Arc::new(RecordingSubscriber::default());
  vp.subscribe(sub.clone()).unwrap();
  let error = vp.register_publisher(Arc::new(RefusingPublisher)).unwrap_err();
  assert_eq!(error.to_string(), "attachment refused");
  assert_eq!(sub.on_subscribe_count.load(Ordering::SeqCst), 1);
  assert_eq!(sub.on_error_count.load(Ordering::SeqCst), 1);
  assert_eq!(vp.state_name(), "Inert");
}

#[test]
fn timeout_reports_failed_cancel_in_either_registration_order() {
  for timeout_first in [true, false] {
    let vp = VirtualPublisher::new();
    let register = || vp.register_publisher(Arc::new(Handoff(Arc::new(RefusingCancel::default()))));
    let timeout = || vp.on_subscription_timeout(SubscriptionTimeoutMode::Cancel);
    let error = if timeout_first {
      timeout().unwrap();
      register().unwrap_err()
    } else {
      register().unwrap();
      timeout().unwrap_err()
    };
    assert_eq!(error.to_string(), "cancellation refused");
    assert!(vp.is_cancelling_subscribed());
    assert_eq!(vp.state_name(), "Inert");
    timeout().unwrap();
  }
}

struct RefuseAfterSubscribe(Arc<AtomicUsize>);

impl Subscription for RefuseAfterSubscribe {
  fn request(&self, _: i64) -> Result<(), StreamError> {
    Ok(())
  }

  fn cancel(&self) -> Result<(), StreamError> {
    self.0.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }
}

impl Publisher<i32> for RefuseAfterSubscribe {
  fn subscribe(&self, subscriber: Arc<dyn Subscriber<i32>>) -> Result<(), StreamError> {
    subscriber.on_subscribe(Arc::new(Self(self.0.clone())))?;
    Err(StreamError::from_message("attachment failed after handshake"))
  }
}

#[test]
fn late_attachment_failure_after_handshake_cancels_and_ends_once() {
  let vp = VirtualPublisher::new();
  let sub = Arc::new(RecordingSubscriber::default());
  vp.subscribe(sub.clone()).unwrap();
  let cancelled = Arc::new(AtomicUsize::new(0));
  let reason = vp.register_publisher(Arc::new(RefuseAfterSubscribe(cancelled.clone()))).unwrap_err();
  assert_eq!(reason.to_string(), "attachment failed after handshake");
  assert_eq!(cancelled.load(Ordering::SeqCst), 1);
  assert_eq!(sub.on_subscribe_count.load(Ordering::SeqCst), 1);
  assert_eq!(sub.on_error_count.load(Ordering::SeqCst), 1);
}
