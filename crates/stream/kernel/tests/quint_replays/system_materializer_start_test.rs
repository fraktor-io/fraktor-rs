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

//! Who starts the supervisors of the system materializers, and who waits for them
//! (`MaterializerGuardian.scala:58-85`, `SystemMaterializer.scala:52-115`, #3022).

use std::{
  sync::{
    atomic::Ordering,
    mpsc::{self, RecvTimeoutError},
    Arc,
  },
  thread,
  time::{Duration, Instant},
};

use fraktor_actor::adaptor::{spawn_system, ChannelBoundary};
use fraktor_actor_kernel::kernel::actor::{
  actor_system::ActorSystem, error::ActorCreationError, setup::ActorSystemSetup,
};
use fraktor_stream_kernel::kernel::{
  attributes::{Attributes, DispatcherAttribute},
  materializer::{MaterializerSettings, StreamMaterializer, SystemMaterializer},
};
use tokio::{
  runtime::{Builder, Runtime},
  time::timeout,
};

use crate::gated_executor::GatedExecutor;
use crate::system_materializer_guardian_mbt_test::{build_keep_going_graph, dilated, wait_until};

/// Runs `call` on its own thread while `internal` holds every run back, checks that it does not
/// return, and hands back what it returns once the guardian can run.
fn returns_only_after_the_guardian_ran<T: Send + 'static>(
  internal: &GatedExecutor,
  call: impl FnOnce() -> T + Send + 'static,
) -> T {
  internal.hold();
  let (returned, result) = mpsc::channel();
  let caller = thread::spawn(move || returned.send(call()).expect("the test waits for the call"));
  let early = result.recv_timeout(dilated(Duration::from_millis(200)));
  internal.release();
  assert!(
    matches!(early, Err(RecvTimeoutError::Timeout)),
    "the call returned although /system/Materializers has not run, so the guardian did not start the supervisor"
  );
  let value = result.recv_timeout(dilated(Duration::from_secs(10))).expect("the call returns once the guardian ran");
  caller.join().expect("caller");
  value
}

// MaterializerGuardian.scala:62-63, SystemMaterializer.scala:106-113
#[test]
fn auto_driven_start_awaits_the_supervisor_that_the_guardian_starts() {
  let internal = GatedExecutor::new();
  let starting = internal.clone();
  let system =
    returns_only_after_the_guardian_ran(&internal, move || starting.start_system("GuardianStartsDefaultMaterializer"));

  let materializer = SystemMaterializer::get(&system).materializer().clone();
  let path = materializer.supervisor().expect("supervisor").actor_ref().path().to_string();
  assert!(path.contains("/system/Materializers/StreamSupervisor-"), "{path}");
  let (graph, started) = build_keep_going_graph();
  materializer.materialize_graph(&graph).expect("the default materializer runs a graph");
  wait_until(|| started.load(Ordering::Acquire), "graph started");
}

// MaterializerGuardian.scala:65-72, SystemMaterializer.scala:77-91
#[test]
fn auto_driven_additional_materializers_come_from_the_guardian() {
  let internal = GatedExecutor::new();
  let system = internal.start_system("GuardianStartsAdditionalMaterializer");
  let sys_mat = SystemMaterializer::get(&system);

  let asked = Arc::clone(&sys_mat);
  let plain = returns_only_after_the_guardian_ran(&internal, move || asked.create_additional_system_materializer())
    .expect("additional materializer");
  let asked = Arc::clone(&sys_mat);
  let named = returns_only_after_the_guardian_ran(&internal, move || {
    asked.create_additional_system_materializer_with_attributes(Attributes::name("named"))
  })
  .expect("additional materializer with attributes");

  let path =
    |materializer: &StreamMaterializer| materializer.supervisor().expect("supervisor").actor_ref().path().to_string();
  let paths = [path(sys_mat.materializer()), path(&plain), path(&named)];
  assert!(paths.iter().all(|path| path.contains("/system/Materializers/StreamSupervisor-")), "{paths:?}");
  assert!(paths[0] != paths[1] && paths[1] != paths[2] && paths[0] != paths[2], "{paths:?}");
}

fn tokio_runtime() -> Runtime {
  Builder::new_multi_thread().worker_threads(2).enable_time().build().expect("Tokio runtime")
}

#[test]
fn tokio_system_on_threads_awaits_the_supervisor_that_the_guardian_starts() {
  let runtime = tokio_runtime();
  let handle = runtime.handle().clone();
  let internal = GatedExecutor::new();
  let setup = internal.setup();
  let (spawned, sys_mat) = returns_only_after_the_guardian_ran(&internal, move || {
    spawn_system(&handle, "TokioGuardianStarts", setup, |system| SystemMaterializer::get(system))
  });

  let asked = Arc::clone(&sys_mat);
  let additional =
    returns_only_after_the_guardian_ran(&internal, move || asked.create_additional_system_materializer())
      .expect("additional materializer");
  let (graph, started) = build_keep_going_graph();
  additional.materialize_graph(&graph).expect("the additional materializer runs a graph");
  wait_until(|| started.load(Ordering::Acquire), "graph started");

  let ended = runtime.block_on(async { timeout(dilated(Duration::from_secs(5)), spawned.shutdown()).await });
  assert!(matches!(ended, Ok(Ok(_))), "the Tokio system ends");
}

// Without `DispatcherPrerequisites` no executor runs the actors, and the Tokio task that drives them
// starts only after the system has been created.
#[test]
fn tokio_system_without_threads_starts_without_waiting_for_its_driver() {
  let runtime = tokio_runtime();
  let (spawned, sys_mat) =
    spawn_system(runtime.handle(), "TokioDrivenByOneTask", ActorSystemSetup::empty(), |system| {
      let sys_mat = SystemMaterializer::get(system);
      sys_mat.create_additional_system_materializer().expect("additional materializer");
      sys_mat
    });
  let (graph, started) = build_keep_going_graph();
  sys_mat.materializer().materialize_graph(&graph).expect("the default materializer runs a graph");
  wait_until(|| started.load(Ordering::Acquire), "graph started");

  let ended = runtime.block_on(async { timeout(dilated(Duration::from_secs(5)), spawned.shutdown()).await });
  assert!(matches!(ended, Ok(Ok(_))), "the Tokio system ends");
}

#[test]
fn auto_driven_guardian_reports_a_refused_supervisor_and_goes_on() {
  let system = GatedExecutor::new().start_system("GuardianReportsRefusal");
  let sys_mat = SystemMaterializer::get(&system);
  let missing = Attributes::none().and_attribute(DispatcherAttribute::new("missing-stream-dispatcher"));

  let refused = sys_mat.create_additional_system_materializer_with_attributes(missing);

  assert!(matches!(refused, Err(ActorCreationError::Configuration(_))), "{:?}", refused.err());
  assert!(!sys_mat.materializer().is_shutdown(), "a refusal leaves the default materializer alone");
  sys_mat.create_additional_system_materializer().expect("the guardian still answers");
}

#[test]
fn auto_driven_creation_after_termination_fails_without_waiting() {
  let system = GatedExecutor::new().start_system("GuardianIsGone");
  let sys_mat = SystemMaterializer::get(&system);
  system.terminate();
  wait_until(|| system.is_terminated(), "system terminated");

  let started = Instant::now();
  assert!(sys_mat.create_additional_system_materializer().is_err());
  assert!(started.elapsed() < dilated(Duration::from_secs(5)), "the call must not wait for creation-timeout");
}

/// Shorter than [`HELD`], so that a caller that honors it gives up before the guardian runs.
const CONFIGURED_TIMEOUT: Duration = Duration::from_secs(2);

/// Shorter than the default of 20 seconds, so that a caller that ignores the setting succeeds.
const HELD: Duration = Duration::from_secs(4);

fn setup_with_creation_timeout(internal: &GatedExecutor) -> ActorSystemSetup {
  let settings = MaterializerSettings::defaults().with_creation_timeout(dilated(CONFIGURED_TIMEOUT));
  internal.setup().with_setup(settings)
}

/// Runs `call` on its own thread, lets the guardian run only after [`HELD`], and hands back how the
/// call ended. The end of a system that did not start needs the guardian as well.
fn outcome_when_the_guardian_runs_late<T: Send + 'static>(
  internal: &GatedExecutor,
  call: impl FnOnce() -> T + Send + 'static,
) -> thread::Result<T> {
  internal.hold();
  let caller = thread::spawn(call);
  thread::sleep(dilated(HELD));
  internal.release();
  caller.join()
}

fn assert_additional_creation_gives_up(
  name: &str,
  create: fn(&SystemMaterializer) -> Result<StreamMaterializer, ActorCreationError>,
) {
  let internal = GatedExecutor::new();
  let setup = setup_with_creation_timeout(&internal);
  let system = ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup);
  let sys_mat = SystemMaterializer::get(&system);
  let created = outcome_when_the_guardian_runs_late(&internal, move || create(&sys_mat)).expect("no panic");
  assert!(created.is_err(), "the call waited longer than the configured creation-timeout");
}

// SystemMaterializer.scala:61-62,77-81
#[test]
fn an_additional_materializer_waits_no_longer_than_the_configured_creation_timeout() {
  assert_additional_creation_gives_up("ConfiguredTimeout", SystemMaterializer::create_additional_system_materializer);
}

// SystemMaterializer.scala:61-62,86-91
#[test]
fn an_additional_materializer_with_attributes_honors_the_configured_creation_timeout() {
  assert_additional_creation_gives_up("ConfiguredTimeoutWithAttributes", |sys_mat| {
    sys_mat.create_additional_system_materializer_with_attributes(Attributes::name("named"))
  });
}

// SystemMaterializer.scala:61-62,106-113
#[test]
fn the_start_of_a_system_waits_no_longer_than_the_configured_creation_timeout() {
  let internal = GatedExecutor::new();
  let setup = setup_with_creation_timeout(&internal);
  let started = outcome_when_the_guardian_runs_late(&internal, move || {
    ActorSystem::with_setup("ConfiguredTimeoutOfTheStart", Arc::new(ChannelBoundary::new()), setup)
  });

  let panic = started.expect_err("the start waited longer than the configured creation-timeout");
  let message = panic.downcast_ref::<String>().expect("panic message");
  assert!(message.contains("/system/Materializers did not answer within"), "{message}");
}

// reference.conf:148
#[test]
fn creation_timeout_is_20_seconds_by_default() {
  assert_eq!(MaterializerSettings::default().creation_timeout(), Duration::from_secs(20));
}
