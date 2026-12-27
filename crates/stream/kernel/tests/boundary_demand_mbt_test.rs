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

//! 1:1 MBT replay of `crates/stream/kernel/specs/interface/boundary_demand_contract.qnt`
//! against `BatchingActorInputBoundary`, `ActorOutputBoundary`, and `BoundaryDemand` (#1884).

extern crate fraktor_actor;

use std::{
  collections::BTreeMap,
  sync::{
    atomic::{AtomicBool, AtomicI64, Ordering},
    Arc, Mutex,
  },
};

use fraktor_stream_kernel::kernel::{
  boundary::{ActorOutputBoundary, BatchingActorInputBoundary, Publisher, Subscriber, Subscription},
  error::StreamError,
};
use fraktor_stream_kernel_domain::boundary::{BoundaryDemand, BoundaryDemandError};
use serde::Deserialize;

const MODEL_MAX_DEMAND: i64 = 10;
const SATURATING_HALF_PLUS_ONE: i64 = i64::MAX / 2 + 1;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct TraceRow {
  action: String,
  in_subscribed: bool,
  in_buf_count: u32,
  in_total_requested: u64,
  in_total_received: u64,
  in_upstream_completed: bool,
  in_downstream_cancelled: bool,
  out_demand: i64,
  out_saturated: bool,
  out_delivered: u64,
  out_downstream_cancelled: bool,
  out_upstream_completed: bool,
  out_failed: bool,
}

/// What the replay reads from the boundaries after a step, in the units of the implementation.
#[derive(Debug, PartialEq, Eq)]
struct Observed {
  in_subscribed: bool,
  in_buf_count: u32,
  in_total_requested: u64,
  upstream_requested: u64,
  in_total_received: u64,
  in_upstream_completed: bool,
  in_downstream_cancelled: bool,
  out_demand: i64,
  out_delivered: u64,
  out_downstream_cancelled: bool,
  out_upstream_completed: bool,
  subscriber_completed: bool,
  out_failed: bool,
  subscriber_failed: bool,
}

impl Observed {
  /// What the boundaries show in the state a model row describes.
  fn of(row: &TraceRow) -> Self {
    let out_demand = if row.out_saturated {
      i64::MAX - (MODEL_MAX_DEMAND - row.out_demand)
    } else if row.out_demand == 6 {
      SATURATING_HALF_PLUS_ONE
    } else {
      row.out_demand
    };
    Self {
      in_subscribed: row.in_subscribed,
      in_buf_count: row.in_buf_count,
      in_total_requested: row.in_total_requested,
      upstream_requested: row.in_total_requested,
      in_total_received: row.in_total_received,
      in_upstream_completed: row.in_upstream_completed,
      in_downstream_cancelled: row.in_downstream_cancelled,
      out_demand,
      out_delivered: row.out_delivered,
      out_downstream_cancelled: row.out_downstream_cancelled,
      out_upstream_completed: row.out_upstream_completed,
      subscriber_completed: row.out_upstream_completed && !row.out_failed,
      out_failed: row.out_failed,
      subscriber_failed: row.out_failed,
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
struct RecordingSubscription {
  requested: AtomicI64,
  cancelled: AtomicBool,
}

impl Subscription for RecordingSubscription {
  fn request(&self, n: i64) -> Result<(), StreamError> {
    self.requested.fetch_add(n, Ordering::SeqCst);
    Ok(())
  }

  fn cancel(&self) -> Result<(), StreamError> {
    self.cancelled.store(true, Ordering::SeqCst);
    Ok(())
  }
}

#[derive(Default)]
struct CollectingSubscriber {
  subscription: Mutex<Option<Arc<dyn Subscription>>>,
  elements: Mutex<Vec<i32>>,
  completed: AtomicBool,
  errors: Mutex<Vec<StreamError>>,
}

impl Subscriber<i32> for CollectingSubscriber {
  fn on_subscribe(&self, subscription: Arc<dyn Subscription>) -> Result<(), StreamError> {
    *self.subscription.lock().unwrap() = Some(subscription);
    Ok(())
  }

  fn on_next(&self, element: i32) -> Result<(), StreamError> {
    self.elements.lock().unwrap().push(element);
    Ok(())
  }

  fn on_error(&self, error: StreamError) -> Result<(), StreamError> {
    self.errors.lock().unwrap().push(error);
    Ok(())
  }

  fn on_complete(&self) -> Result<(), StreamError> {
    self.completed.store(true, Ordering::SeqCst);
    Ok(())
  }
}

impl CollectingSubscriber {
  fn subscription(&self) -> Arc<dyn Subscription> {
    self.subscription.lock().unwrap().clone().expect("subscription received")
  }
}

fn replay_run(run_name: &str, rows: &[TraceRow]) -> Result<(), Box<Divergence>> {
  let mut input = BatchingActorInputBoundary::<i32>::try_new(4).expect("power-of-two capacity");
  let upstream_sub = Arc::new(RecordingSubscription::default());
  let out = ActorOutputBoundary::<i32>::new();
  let sub = Arc::new(CollectingSubscriber::default());
  out.subscribe(sub.clone()).expect("subscribe");

  let mut next_elem = 1_i32;
  let mut next_expected_dequeue = 1_i32;

  for (idx, row) in rows.iter().enumerate() {
    match row.action.as_str() {
      | "init" | "idle" => {},
      | "inReceiveSubscribe" => {
        input.receive_subscribe(upstream_sub.clone());
      },
      | "inReceiveNext" => {
        input.receive_next(next_elem).expect("within requested budget");
        next_elem += 1;
      },
      | "inDequeueToStage" => {
        assert_eq!(
          input.dequeue(),
          Some(next_expected_dequeue),
          "{run_name} step {idx}: expected FIFO element {next_expected_dequeue}"
        );
        next_expected_dequeue += 1;
      },
      | "inCompleteUpstream" => {
        input.receive_complete();
      },
      | "inCancelDownstream" => {
        input.cancel();
      },
      | "outRequestPositive(1)" => {
        sub.subscription().request(1).expect("request");
      },
      | "outRequestPositive(6)" => {
        sub.subscription().request(SATURATING_HALF_PLUS_ONE).expect("request");
      },
      | "outRequestNonPositive" => {
        sub.subscription().request(0).expect("request");
      },
      | "outDeliverNext" => {
        out.offer_upstream(42);
      },
      | "outCompleteUpstream" => {
        out.complete_upstream();
      },
      | "outCancelDownstream" => {
        sub.subscription().cancel().expect("cancel");
      },
      | other => panic!("{run_name} step {idx}: unexpected Quint action: {other}"),
    }

    let actual = Observed {
      in_subscribed: input.is_subscribed(),
      in_buf_count: input.budget().buffered,
      in_total_requested: input.total_requested(),
      upstream_requested: u64::try_from(upstream_sub.requested.load(Ordering::SeqCst)).expect("non-negative"),
      in_total_received: input.total_received(),
      in_upstream_completed: input.budget().upstream_completed,
      in_downstream_cancelled: input.is_downstream_cancelled(),
      out_demand: out.remaining_demand(),
      out_delivered: out.delivered_count(),
      out_downstream_cancelled: out.is_downstream_cancelled(),
      out_upstream_completed: out.is_upstream_completed(),
      subscriber_completed: sub.completed.load(Ordering::SeqCst),
      out_failed: out.is_failed(),
      subscriber_failed: !sub.errors.lock().unwrap().is_empty(),
    };
    let expected = Observed::of(row);
    if actual != expected {
      return Err(Box::new(Divergence { step: idx, action: row.action.clone(), actual, expected }));
    }
  }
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
fn boundary_demand_runs_replay() {
  let traces: BTreeMap<String, Vec<TraceRow>> =
    serde_json::from_str(include_str!("boundary_demand_traces.json")).expect("decode boundary_demand_traces.json");
  assert!(!traces.is_empty());
  for (run_name, rows) in &traces {
    if let Err(divergence) = replay_run(run_name, rows) {
      panic!("{run_name}: {divergence:?}");
    }
  }
}

#[test]
fn boundary_demand_rejects_broken_modes() {
  // Mutant fixture negative control: the mutant fails to decrement demand on delivery. The
  // boundary must part from it at the first step where the mutant departs from the original
  // model, in the state the original model holds there.
  let original: BTreeMap<String, Vec<TraceRow>> =
    serde_json::from_str(include_str!("boundary_demand_traces.json")).expect("decode boundary_demand_traces.json");
  let mutant_traces: BTreeMap<String, Vec<TraceRow>> =
    serde_json::from_str(include_str!("boundary_demand_keep_demand_traces.json"))
      .expect("decode boundary_demand_keep_demand_traces.json");
  assert!(!mutant_traces.is_empty());
  for (run_name, rows) in &mutant_traces {
    let model = &original[run_name];
    let step = first_divergence(model, rows);
    let divergence = replay_run(run_name, rows).expect_err("the boundary follows the keep_demand mutant");
    assert_eq!((divergence.step, divergence.action.as_str()), (step, "outDeliverNext"), "{run_name}");
    assert_eq!(divergence.actual, Observed::of(&model[step]), "{run_name}: state of the original model");
    assert_eq!(divergence.expected, Observed::of(&rows[step]), "{run_name}: state of the mutant");
    assert_eq!(
      divergence.actual,
      Observed { out_demand: divergence.expected.out_demand - 1, ..divergence.expected },
      "{run_name}"
    );
  }

  // Negative control 1 (bugInputBufferOverrunTest): invalid capacity rejected & 5th element fails.
  assert!(BatchingActorInputBoundary::<i32>::try_new(0).is_err());
  assert!(BatchingActorInputBoundary::<i32>::try_new(3).is_err());
  let mut input = BatchingActorInputBoundary::<i32>::try_new(4).expect("power-of-two capacity");
  let upstream_sub = Arc::new(RecordingSubscription::default());
  input.receive_subscribe(upstream_sub.clone());
  for elem in 0..4 {
    input.receive_next(elem).expect("fits in capacity 4");
  }
  assert!(input.receive_next(99).is_err(), "buffer overrun must be rejected");
  input.receive_complete();
  input.cancel();
  assert!(!upstream_sub.cancelled.load(Ordering::SeqCst), "must not cancel already-completed upstream");

  // Negative control 2 (bugDeliverWithoutDemandTest): enqueued element is not delivered with 0
  // demand.
  let out = ActorOutputBoundary::<i32>::new();
  let sub = Arc::new(CollectingSubscriber::default());
  out.subscribe(sub.clone()).expect("subscribe");
  out.offer_upstream(1);
  assert!(sub.elements.lock().unwrap().is_empty());
  assert_eq!(out.delivered_count(), 0);

  // Leak check: dropping both boundary and subscriber without request/cancel frees both cleanly.
  let leak_out = ActorOutputBoundary::<i32>::new();
  let leak_sub = Arc::new(CollectingSubscriber::default());
  leak_out.subscribe(leak_sub.clone()).expect("subscribe");
  leak_out.offer_upstream(77);
  let weak_out = Arc::downgrade(&leak_out);
  let weak_sub = Arc::downgrade(&leak_sub);
  drop(leak_out);
  drop(leak_sub);
  assert!(weak_out.upgrade().is_none(), "ActorOutputBoundary must not retain Arc cycle");
  assert!(weak_sub.upgrade().is_none(), "Subscriber must not retain Arc cycle");

  // Negative control 3 (bugDemandOverflowWrapsNegativeTest): saturation never wraps negative.
  let d = BoundaryDemand::zero().add_saturating(i64::MAX).expect("valid").add_saturating(1).expect("saturates");
  assert_eq!(d.remaining(), i64::MAX);
  assert_eq!(BoundaryDemand::zero().add_saturating(-5), Err(BoundaryDemandError::NonPositiveRequest));

  // Negative control 4 (bugNonPositiveRequestLeavesOpenTest): negative request cancels and signals
  // onError.
  sub.subscription().request(-1).expect("request");
  assert!(out.is_downstream_cancelled());
  assert_eq!(sub.errors.lock().unwrap().len(), 1);
}
