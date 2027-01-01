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

//! Integration tests porting `SystemMaterializerSpec.scala:50-53` and
//! `ActorMaterializerSpec.scala:61-162` (#2787).

extern crate fraktor_actor;

use std::{
  env,
  sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Barrier,
  },
  thread,
  time::{Duration, Instant},
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::{
  actor::{actor_system::ActorSystem, setup::ActorSystemSetup},
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID},
  executor::ShardBoundary,
};
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  boundary::{ActorOutputBoundary, Subscriber, Subscription},
  dsl::{Sink, Source},
  error::{AbruptTerminationError, StreamError},
  graph_ops::{ClosedGraph, GraphDsl, GraphStage},
  materializer::{SystemMaterializer, SystemMaterializerId},
  stage::{CreateContext, StageLogic},
  traversal::NotUsed,
};

fn dilated(duration: Duration) -> Duration {
  let factor = env::var("FRAKTOR_TEST_TIME_FACTOR").ok().and_then(|s| s.parse::<f64>().ok()).unwrap_or(1.0);
  duration.mul_f64(factor.max(1.0))
}

fn wait_until(cond: impl Fn() -> bool, msg: &str) {
  let deadline = Instant::now() + dilated(Duration::from_secs(3));
  while !cond() && Instant::now() < deadline {
    thread::sleep(dilated(Duration::from_millis(2)));
  }
  assert!(cond(), "timed out waiting for: {msg}");
}

fn start_pooled(name: &str) -> ActorSystem {
  let boundary = Arc::new(ChannelBoundary::new());
  let disp = Dispatchers::with_defaults()
    .with_executor(DEFAULT_DISPATCHER_ID, boundary.default_dispatcher_executor_factory().unwrap(), Throughput::new(5))
    .with_executor(
      INTERNAL_DISPATCHER_ID,
      boundary.internal_dispatcher_executor_factory().unwrap(),
      Throughput::new(5),
    );
  let setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(disp);
  ActorSystem::with_setup(name, boundary, setup)
}

struct FlagStage {
  started: Arc<AtomicBool>,
  stopped: Arc<AtomicBool>,
}

impl GraphStage for FlagStage {
  type Shape = ();
  type Mat = NotUsed;

  fn inlet_count(&self) -> usize {
    0
  }

  fn outlet_count(&self) -> usize {
    0
  }

  fn shape(&self, _stage: usize) -> Self::Shape {}

  fn create_logic_and_materialized_value(
    &self,
    _ins: Vec<usize>,
    _outs: Vec<usize>,
    _cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    let mut logic = StageLogic::new(Vec::new(), Vec::new());
    let started = self.started.clone();
    let stopped = self.stopped.clone();
    logic.set_pre_start(move |cx| {
      cx.set_keep_going(true);
      started.store(true, Ordering::Release);
      Ok(())
    });
    logic.set_post_stop(move || {
      stopped.store(true, Ordering::Release);
    });
    Ok((logic, NotUsed))
  }
}

fn build_flag_graph() -> (ClosedGraph<NotUsed>, Arc<AtomicBool>, Arc<AtomicBool>) {
  let started = Arc::new(AtomicBool::new(false));
  let stopped = Arc::new(AtomicBool::new(false));
  let mut dsl = GraphDsl::new();
  dsl.add(FlagStage { started: started.clone(), stopped: stopped.clone() });
  (dsl.build_closed().expect("closed graph"), started, stopped)
}

// SystemMaterializerSpec.scala:50-53 — eager startup on system startup
#[test]
fn system_materializer_is_eagerly_started_under_materializers_guardian() {
  let mut system = ActorSystem::new("SystemMaterializerEagerStartupSpec", Arc::new(ChannelBoundary::new()));
  assert!(
    system.has_extension(&SystemMaterializerId),
    "SystemMaterializer must be eagerly registered via library_extension!"
  );

  let sys_mat = SystemMaterializer::get(&system);
  let supervisor = sys_mat.materializer().supervisor().expect("default materializer must own a StreamSupervisor");
  let path = supervisor.actor_ref().path().to_string();
  assert!(
    path.contains("/system/Materializers/StreamSupervisor-"),
    "expected default supervisor under /system/Materializers, got {path}"
  );

  let (graph, started, stopped) = build_flag_graph();
  sys_mat.materializer().materialize_graph(&graph).expect("materialize_graph works out of the box");
  system.run_until_idle();
  assert!(started.load(Ordering::Acquire));

  drop(system.terminate_and_run());
  assert!(sys_mat.materializer().is_shutdown());
  assert!(stopped.load(Ordering::Acquire));
}

// ActorMaterializerSpec.scala:61-95 — concurrent access without deadlock on pooled system
#[test]
fn concurrent_system_materializer_creation_does_not_deadlock_on_pooled_system() {
  let system = Arc::new(start_pooled("ActorMaterializerSpecDeadlock"));
  assert!(system.has_extension(&SystemMaterializerId));

  let workers = 5;
  let barrier = Arc::new(Barrier::new(workers));
  let mut handles = Vec::with_capacity(workers);
  for idx in 0..workers {
    let sys = system.clone();
    let gate = barrier.clone();
    handles.push(thread::spawn(move || {
      gate.wait();
      let sys_mat = SystemMaterializer::get(sys.as_ref());
      let mat = sys_mat
        .create_additional_system_materializer_with_attributes(Attributes::name(format!("worker-{idx}")))
        .expect("additional materializer");
      let (graph, started, stopped) = build_flag_graph();
      mat.materialize_graph(&graph).expect("materialize_graph on pooled system");
      wait_until(|| started.load(Ordering::Acquire), "pooled graph started");
      mat.shutdown();
      assert!(mat.is_shutdown());
      wait_until(|| stopped.load(Ordering::Acquire), "pooled graph stopped on shutdown");
      assert!(mat.materialize_graph(&graph).is_err(), "refuse materialization after shutdown");
    }));
  }

  for handle in handles {
    handle.join().expect("worker thread must not deadlock or panic");
  }

  let default_mat = SystemMaterializer::get(system.as_ref());
  assert!(!default_mat.materializer().is_shutdown(), "additional shutdowns must not affect default materializer");

  system.terminate();
  wait_until(|| default_mat.materializer().is_shutdown(), "system termination shuts down default materializer");
}

struct AbruptErrorSubscriber {
  abrupt_notified: Arc<AtomicBool>,
}

impl Subscriber<u32> for AbruptErrorSubscriber {
  fn on_subscribe(&self, _subscription: Arc<dyn Subscription>) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_next(&self, _element: u32) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_error(&self, error: StreamError) -> Result<(), StreamError> {
    if error.downcast_ref::<AbruptTerminationError>().is_some() {
      self.abrupt_notified.store(true, Ordering::Release);
    }
    Ok(())
  }

  fn on_complete(&self) -> Result<(), StreamError> {
    Ok(())
  }
}

#[test]
fn unstarted_additional_supervisor_shuts_down_retained_boundaries_on_immediate_terminate() {
  let mut system = ActorSystem::new("UnstartedSupervisorAbortSpec", Arc::new(ChannelBoundary::new()));
  let sys_mat = SystemMaterializer::get(&system);

  // Create an additional materializer without driving `run_until_idle()` so its
  // `StreamSupervisor` child actor has not yet processed `Supervise` under `/system/Materializers`.
  let additional = sys_mat.create_additional_system_materializer().expect("additional materializer");
  let abrupt_notified = Arc::new(AtomicBool::new(false));
  let subscriber = Arc::new(AbruptErrorSubscriber { abrupt_notified: abrupt_notified.clone() });
  Source::from_publisher(ActorOutputBoundary::<u32>::new())
    .run_with(&Sink::from_subscriber(subscriber), &additional)
    .expect("the stream runs");
  assert_eq!(additional.retained_count(), 1);
  assert!(!additional.is_shutdown());

  // Terminate immediately before the unstarted supervisor actor is ever started.
  drop(system.terminate_and_run());

  assert!(additional.is_shutdown(), "unstarted supervisor drop guard must set have_shut_down");
  assert_eq!(additional.retained_count(), 0, "unstarted supervisor drop guard must drain retained_registry");
  assert!(
    abrupt_notified.load(Ordering::Acquire),
    "retained boundary subscriber must receive AbruptTerminationError when unstarted supervisor is aborted"
  );
}
