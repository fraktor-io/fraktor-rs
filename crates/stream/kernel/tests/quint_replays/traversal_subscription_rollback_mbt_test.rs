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

//! Real-path `quint-connect` and cached ITF replays of `specs/impl/traversal_subscription_rollback_impl.qnt`
//! over `StreamMaterializer`, `GraphDsl`, `RunnableGraph`, `ActorOutputBoundary`, and `VirtualPublisher`.

use std::mem;
use std::sync::{
  atomic::{AtomicUsize, Ordering},
  Arc, Mutex,
};

use fraktor_actor_kernel::kernel::actor::error::ActorCreationError;
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  boundary::{ActorOutputBoundary, Publisher, Subscriber, Subscription, VirtualPublisher},
  dsl::{RunnableGraph, Sink, Source},
  error::{MaterializerError, StreamError},
  graph_ops::GraphDsl,
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::{
  mbt_support_test::{assert_rejects_cached_run_mutants, assert_rejects_run_mutants, replay_cached_runs, replay_mbt},
  resting_system::RestingSystem,
};

const MISSING_DISPATCHER: &str = "missing-dispatcher";
const SPEC: &str = "specs/impl/traversal_subscription_rollback_impl.qnt";
const CACHE: &str = "traversal_subscription_rollback_impl";

const RUNS: &[(&str, usize)] = &[
  ("commitKeepsDirectAndAcceptsLateTest", 7),
  ("failedAttachmentRollsBackDirectAndRejectsLateTest", 7),
  ("failedIslandStartupRollsBackDirectAndRejectsLateTest", 6),
  ("emptyPendingRollbackRejectsLateTest", 5),
  ("emptyTraversalAttachmentFailureKeepsUnrelatedTest", 3),
  ("shutdownBeforeLateSubscribeRejectsLateTest", 6),
];

const MUTANTS: &[(&str, &str)] = &[
  (
    "mutantSkipDirectCancelTest",
    "step 3 MaterializeFailAttachment.directSub: expected {\"tag\":\"SubActive\"}, got {\"tag\":\"SubCancelled\"}",
  ),
  ("mutantFailIslandLeaksRetentionTest", "step 3 MaterializeFailIsland.retainedCount: expected 2, got 1"),
  (
    "mutantAcceptLateAfterAbortTest",
    "step 4 LateSubscribe.virtualSub: expected {\"tag\":\"SubActive\"}, got {\"tag\":\"SubRejected\"}",
  ),
  (
    "mutantCancelUnrelatedTest",
    "step 3 MaterializeFailAttachment.unrelated: expected {\"tag\":\"SubCancelled\"}, got {\"tag\":\"SubActive\"}",
  ),
  (
    "mutantCommitCancelsDirectTest",
    "step 3 MaterializeCommit.directSub: expected {\"tag\":\"SubCancelled\"}, got {\"tag\":\"SubActive\"}",
  ),
];

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "tag")]
enum Lifecycle {
  Planned,
  Committed,
  Aborted,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "tag")]
enum SubStatus {
  #[serde(rename = "SubAbsent")]
  Absent,
  #[serde(rename = "SubAwaitingLate")]
  AwaitingLate,
  #[serde(rename = "SubActive")]
  Active,
  #[serde(rename = "SubCancelled")]
  Cancelled,
  #[serde(rename = "SubRejected")]
  Rejected,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Observation {
  has_direct: bool,
  has_virtual: bool,
  direct_sub: SubStatus,
  lifecycle: Lifecycle,
  materializer_shut: bool,
  retained_count: usize,
  unrelated: SubStatus,
  virtual_sub: SubStatus,
}

struct RefusePublisher;

impl Publisher<i32> for RefusePublisher {
  fn subscribe(&self, _subscriber: Arc<dyn Subscriber<i32>>) -> Result<(), StreamError> {
    Err(StreamError::from_message("second attachment failed"))
  }
}

struct TrackedPublisher {
  inner: Arc<ActorOutputBoundary<i32>>,
  subscribes: AtomicUsize,
  cancels: Arc<AtomicUsize>,
}

impl TrackedPublisher {
  fn new() -> Arc<Self> {
    let inner = ActorOutputBoundary::new();
    let cancels = Arc::new(AtomicUsize::new(0));
    let cancel_count = cancels.clone();
    inner.set_signal_hooks(
      Arc::new(|_| {}),
      Arc::new(move || {
        cancel_count.fetch_add(1, Ordering::SeqCst);
      }),
    );
    Arc::new(Self { inner, subscribes: AtomicUsize::new(0), cancels })
  }

  fn subscribes(&self) -> usize {
    self.subscribes.load(Ordering::SeqCst)
  }

  fn cancels(&self) -> usize {
    self.cancels.load(Ordering::SeqCst)
  }

  fn is_cancelled(&self) -> bool {
    self.inner.is_downstream_cancelled()
  }
}

impl Publisher<i32> for TrackedPublisher {
  fn subscribe(&self, subscriber: Arc<dyn Subscriber<i32>>) -> Result<(), StreamError> {
    self.subscribes.fetch_add(1, Ordering::SeqCst);
    self.inner.subscribe(subscriber)
  }
}

#[derive(Default)]
struct TrackedSubscriber {
  on_subscribes: AtomicUsize,
  deliveries: AtomicUsize,
  completions: AtomicUsize,
  errors: Mutex<Vec<StreamError>>,
}

impl TrackedSubscriber {
  fn on_subscribes(&self) -> usize {
    self.on_subscribes.load(Ordering::SeqCst)
  }

  fn error_count(&self) -> usize {
    self.errors.lock().expect("errors").len()
  }

  fn first_error_same_instance(&self, expected: &StreamError) -> bool {
    self.errors.lock().expect("errors").first().is_some_and(|err| err.same_instance(expected))
  }
}

impl Subscriber<i32> for TrackedSubscriber {
  fn on_subscribe(&self, subscription: Arc<dyn Subscription>) -> Result<(), StreamError> {
    self.on_subscribes.fetch_add(1, Ordering::SeqCst);
    subscription.request(i64::MAX)
  }

  fn on_next(&self, _element: i32) -> Result<(), StreamError> {
    self.deliveries.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }

  fn on_error(&self, error: StreamError) -> Result<(), StreamError> {
    self.errors.lock().expect("errors").push(error);
    Ok(())
  }

  fn on_complete(&self) -> Result<(), StreamError> {
    self.completions.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }
}

enum MaterializeOutcome {
  Commit,
  FailAttachment,
  FailIsland,
}

type DirectWire = (Arc<TrackedPublisher>, Arc<TrackedSubscriber>);
type VirtualSlot = Arc<Mutex<Option<Arc<VirtualPublisher<i32>>>>>;

fn connect<M: Send + 'static>(builder: &mut GraphDsl, source: Source<i32>, sink: Sink<i32, M>) {
  let (out, left) = source.graph().add_to(builder).expect("add source");
  let (input, right) = sink.graph().add_to(builder).expect("add sink");
  builder.connect(out, input).expect("connect wire");
  builder.discard(left).expect("discard source value");
  builder.discard(right).expect("discard sink value");
}

struct RollbackDriver {
  system: RestingSystem,
  lifecycle: Lifecycle,
  builder: GraphDsl,
  unrelated: Option<DirectWire>,
  direct: Option<DirectWire>,
  virtual_wire: Option<(Arc<TrackedPublisher>, VirtualSlot)>,
  late_subscriber: Option<Arc<TrackedSubscriber>>,
  abort_error: Option<StreamError>,
}

impl Default for RollbackDriver {
  fn default() -> Self {
    Self {
      system: RestingSystem::on_this_thread(),
      lifecycle: Lifecycle::Planned,
      builder: GraphDsl::new(),
      unrelated: None,
      direct: None,
      virtual_wire: None,
      late_subscriber: None,
      abort_error: None,
    }
  }
}

impl RollbackDriver {
  fn start_unrelated(&mut self) {
    let publisher = TrackedPublisher::new();
    let subscriber = Arc::new(TrackedSubscriber::default());
    Source::from_publisher(publisher.clone())
      .run_with(&Sink::from_subscriber(subscriber.clone()), &self.system.materializer)
      .expect("unrelated stream must materialize");
    self.system.rest();
    self.unrelated = Some((publisher, subscriber));
  }

  fn add_direct(&mut self) {
    let publisher = TrackedPublisher::new();
    let subscriber = Arc::new(TrackedSubscriber::default());
    connect(&mut self.builder, Source::from_publisher(publisher.clone()), Sink::from_subscriber(subscriber.clone()));
    self.direct = Some((publisher, subscriber));
  }

  fn add_virtual(&mut self) {
    let publisher = TrackedPublisher::new();
    let captured = VirtualSlot::default();
    let slot = captured.clone();
    // The visit creates this publisher before wiring starts, even when run later fails.
    let sink = Sink::as_publisher(false).map_materialized_value(move |vp| {
      *slot.lock().expect("virtual publisher slot") = Some(vp);
    });
    connect(&mut self.builder, Source::from_publisher(publisher.clone()), sink);
    self.virtual_wire = Some((publisher, captured));
  }

  fn materialize(&mut self, outcome: MaterializeOutcome) {
    if matches!(outcome, MaterializeOutcome::FailAttachment) {
      let source = Source::from_publisher(Arc::new(RefusePublisher));
      let sink = Sink::from_subscriber(Arc::new(TrackedSubscriber::default()));
      connect(&mut self.builder, source, sink);
    }
    let closed = mem::take(&mut self.builder).build_closed().expect("build closed graph");
    let mut runnable = RunnableGraph::from_graph(closed);
    if matches!(outcome, MaterializeOutcome::FailIsland) {
      runnable = runnable.with_attributes(Attributes::dispatcher(MISSING_DISPATCHER));
    }
    let result = runnable.run(&self.system.materializer);
    self.system.rest();
    match result {
      | Ok(_) => {
        assert!(matches!(outcome, MaterializeOutcome::Commit), "a failed traversal committed");
        self.lifecycle = Lifecycle::Committed;
      },
      | Err(error) => {
        match outcome {
          | MaterializeOutcome::Commit => panic!("commit failed: {error}"),
          | MaterializeOutcome::FailAttachment => assert_eq!(error.to_string(), "second attachment failed"),
          | MaterializeOutcome::FailIsland => {
            assert!(
              matches!(error.downcast_ref::<ActorCreationError>(), Some(ActorCreationError::Configuration(_))),
              "expected an island dispatcher configuration error, got {error:?}"
            );
            assert!(error.to_string().contains(MISSING_DISPATCHER), "unexpected dispatcher error: {error}");
          },
        }
        if let Some((_, sub)) = &self.direct {
          assert!(sub.first_error_same_instance(&error), "direct subscriber lost the traversal failure");
        }
        self.lifecycle = Lifecycle::Aborted;
        self.abort_error = Some(error);
      },
    }
  }

  fn late_subscribe(&mut self) {
    let (_, slot) = self.virtual_wire.as_ref().expect("virtual publisher wire must exist");
    let vp = slot.lock().unwrap().clone().expect("publisher captured during the visit");
    let subscriber = Arc::new(TrackedSubscriber::default());
    let result = vp.subscribe(subscriber.clone());
    self.system.rest();
    if self.system.materializer.is_shutdown() {
      result.expect("shutdown rejection returns subscriber on_error result");
      let errors = subscriber.errors.lock().unwrap();
      assert_eq!(
        errors.first().and_then(StreamError::downcast_ref::<MaterializerError>),
        Some(&MaterializerError::ShutDown)
      );
    } else if self.lifecycle == Lifecycle::Committed {
      result.expect("late subscriber on committed traversal must succeed");
    } else {
      let err = result.expect_err("late subscriber on aborted traversal must be rejected");
      let abort_err = self.abort_error.as_ref().expect("materialization failed");
      assert!(err.same_instance(abort_err), "late subscriber must observe the traversal abort error");
      assert!(subscriber.first_error_same_instance(&err), "late subscriber must receive on_error with abort error");
    }
    self.late_subscriber = Some(subscriber);
  }

  fn check_delivery(&self) {
    for (publisher, subscriber) in self.unrelated.iter().chain(&self.direct) {
      if publisher.subscribes() == 1 && !publisher.is_cancelled() {
        let before = subscriber.deliveries.load(Ordering::SeqCst);
        publisher.inner.offer_upstream(7);
        assert_eq!(subscriber.deliveries.load(Ordering::SeqCst), before + 1, "active direct wire lost delivery");
      }
    }
    if let (Some((publisher, _)), Some(subscriber)) = (&self.virtual_wire, &self.late_subscriber) {
      if publisher.subscribes() == 1 && !publisher.is_cancelled() {
        let before = subscriber.deliveries.load(Ordering::SeqCst);
        publisher.inner.offer_upstream(9);
        assert_eq!(subscriber.deliveries.load(Ordering::SeqCst), before + 1, "active virtual wire lost delivery");
      }
    }
  }

  fn shutdown_materializer(&mut self) {
    self.system.materializer.shutdown();
    self.system.rest();
  }

  fn observe_direct_pair(pair: Option<&DirectWire>) -> SubStatus {
    let Some((publisher, subscriber)) = pair else {
      return SubStatus::Absent;
    };
    assert_eq!(subscriber.completions.load(Ordering::SeqCst), 0, "unexpected direct completion");
    assert_eq!(publisher.subscribes(), 1, "direct publisher subscription count");
    assert_eq!(subscriber.on_subscribes(), 1, "direct subscriber handshake count");
    if publisher.cancels() == 0 && subscriber.error_count() == 0 {
      assert!(!publisher.is_cancelled(), "active publisher must not be cancelled");
      SubStatus::Active
    } else {
      assert_eq!(publisher.cancels(), 1, "rolled-back or shut-down publisher must be cancelled exactly once");
      assert!(publisher.is_cancelled(), "cancelled publisher must report downstream cancelled");
      assert_eq!(subscriber.error_count(), 1, "cancelled subscriber must receive on_error exactly once");
      SubStatus::Cancelled
    }
  }

  fn observe_virtual(&self) -> SubStatus {
    let Some((publisher, slot)) = &self.virtual_wire else {
      return SubStatus::Absent;
    };
    if self.lifecycle == Lifecycle::Planned {
      assert!(slot.lock().unwrap().is_none(), "virtual publisher created before materialization");
      return SubStatus::Absent;
    }
    let vp = slot.lock().unwrap().clone().expect("virtual publisher captured during visit");
    let Some(subscriber) = &self.late_subscriber else {
      assert_eq!(vp.state_name(), "HasPublisher", "virtual publisher must hold registered publisher until subscribe");
      assert_eq!(publisher.subscribes(), 0, "underlying publisher must not subscribe before late subscriber arrives");
      assert_eq!(publisher.cancels(), 0, "unsubscribed publisher must not cancel");
      return SubStatus::AwaitingLate;
    };
    assert_eq!(subscriber.completions.load(Ordering::SeqCst), 0, "unexpected virtual completion");
    assert_eq!(subscriber.on_subscribes(), 1, "late subscriber handshake count");
    if publisher.subscribes() == 0 {
      assert_eq!(publisher.cancels(), 0, "rejected late subscriber must not cancel underlying publisher");
      assert_eq!(subscriber.error_count(), 1, "rejected late subscriber must receive on_error once");
      SubStatus::Rejected
    } else if publisher.cancels() == 0 && subscriber.error_count() == 0 {
      assert_eq!(publisher.subscribes(), 1, "accepted late subscriber must subscribe once");
      assert!(!publisher.is_cancelled(), "active virtual publisher must not be cancelled");
      SubStatus::Active
    } else {
      assert_eq!(publisher.subscribes(), 1, "shut-down virtual publisher must have subscribed once");
      assert_eq!(publisher.cancels(), 1, "shut-down virtual publisher must cancel once");
      assert!(publisher.is_cancelled(), "shut-down virtual publisher must report cancelled");
      assert_eq!(subscriber.error_count(), 1, "shut-down virtual subscriber must receive on_error once");
      SubStatus::Cancelled
    }
  }
}

impl ReplayDriver for RollbackDriver {
  type State = Observation;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    match step.action_taken() {
      | "Init" => {},
      | "StartUnrelated" => self.start_unrelated(),
      | "AddDirect" => self.add_direct(),
      | "AddVirtual" => self.add_virtual(),
      | "MaterializeCommit" => self.materialize(MaterializeOutcome::Commit),
      | "MaterializeFailAttachment" => self.materialize(MaterializeOutcome::FailAttachment),
      | "MaterializeFailIsland" => self.materialize(MaterializeOutcome::FailIsland),
      | "LateSubscribe" => self.late_subscribe(),
      | "ShutdownMaterializer" => self.shutdown_materializer(),
      | other => panic!("unknown traversal rollback action {other}"),
    }
    self.check_delivery();
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    let direct_sub = if self.lifecycle == Lifecycle::Planned {
      if let Some((publisher, _)) = &self.direct {
        assert_eq!(publisher.subscribes(), 0, "source started during graph construction");
      }
      SubStatus::Absent
    } else {
      Self::observe_direct_pair(self.direct.as_ref())
    };
    Ok(Observation {
      has_direct: self.direct.is_some(),
      has_virtual: self.virtual_wire.is_some(),
      direct_sub,
      lifecycle: self.lifecycle,
      materializer_shut: self.system.materializer.is_shutdown(),
      retained_count: self.system.materializer.retained_count(),
      unrelated: Self::observe_direct_pair(self.unrelated.as_ref()),
      virtual_sub: self.observe_virtual(),
    })
  }
}

impl Driver for RollbackDriver {
  type State = Observation;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<RollbackDriver> for Observation {
  fn from_driver(driver: &RollbackDriver) -> QuintResult<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn traversal_subscription_rollback_replays_all_runs() {
  replay_mbt(SPEC, RUNS, RollbackDriver::default);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn traversal_subscription_rollback_rejects_each_mutant() {
  assert_rejects_run_mutants(SPEC, MUTANTS, RollbackDriver::default);
}

#[test]
fn traversal_subscription_rollback_follows_the_cached_runs() {
  replay_cached_runs(CACHE, RUNS, RollbackDriver::default);
}

#[test]
fn traversal_subscription_rollback_rejects_the_cached_mutants() {
  assert_rejects_cached_run_mutants(CACHE, MUTANTS, RollbackDriver::default);
}
