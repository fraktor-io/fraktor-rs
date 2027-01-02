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

use fraktor_actor::adaptor::{ChannelBoundary, TokioRuntimeSetup};
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::ActorSystem,
    deploy::{Deployer, DeploymentSection},
    error::ActorCreationError,
    setup::ActorSystemSetup,
  },
  dispatch::INTERNAL_DISPATCHER_ID,
  pattern::AskError,
};
use fraktor_stream_kernel::kernel::{
  attributes::{Attributes, DispatcherAttribute},
  materializer::{MaterializerSettings, StreamMaterializer, SystemMaterializer, SystemMaterializerError},
};
use tokio::{
  runtime::{Builder, Handle, Runtime},
  time::{sleep, timeout},
};

use crate::gated_executor::GatedExecutor;
use crate::system_materializer_guardian_mbt_test::{build_keep_going_graph, dilated, wait_until};

/// Runs `call` on its own thread while `internal` holds every run back, checks that it does not
/// return, and hands back what it returns once the guardian can run.
pub(crate) fn returns_only_after_the_guardian_ran<T: Send + 'static>(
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

fn assert_tokio_system_awaits_its_guardian(internal: &GatedExecutor, name: &'static str, setup: ActorSystemSetup) {
  let runtime = tokio_runtime();
  let setup = setup.with_setup(TokioRuntimeSetup::new(runtime.handle().clone()));
  let (system, sys_mat) = returns_only_after_the_guardian_ran(internal, move || {
    let system = ActorSystem::create_with_setup(name, setup).expect("the system starts");
    let sys_mat = SystemMaterializer::get(&system);
    (system, sys_mat)
  });

  let asked = Arc::clone(&sys_mat);
  let additional = returns_only_after_the_guardian_ran(internal, move || asked.create_additional_system_materializer())
    .expect("additional materializer");
  let asked = Arc::clone(&sys_mat);
  returns_only_after_the_guardian_ran(internal, move || {
    asked.create_additional_system_materializer_with_attributes(Attributes::name("named"))
  })
  .expect("additional materializer with attributes");
  let (graph, started) = build_keep_going_graph();
  additional.materialize_graph(&graph).expect("the additional materializer runs a graph");
  wait_until(|| started.load(Ordering::Acquire), "graph started");

  runtime.block_on(assert_ends(&system));
}

async fn assert_ends(system: &ActorSystem) {
  timeout(dilated(Duration::from_secs(5)), system.terminate())
    .await
    .expect("the Tokio system ends")
    .expect("no report of the end failed");
}

#[test]
fn tokio_system_awaits_the_supervisor_that_the_guardian_starts() {
  let internal = GatedExecutor::new();
  assert_tokio_system_awaits_its_guardian(&internal, "TokioGuardianStarts", internal.setup());
}

// #3032
#[test]
fn tokio_system_without_prerequisites_awaits_the_supervisor_that_the_guardian_starts() {
  let internal = GatedExecutor::new();
  let setup = internal.setup_without_prerequisites();
  assert_tokio_system_awaits_its_guardian(&internal, "TokioGuardianStartsByDefault", setup);
}

/// Starts a system on `handle` from nothing but its runtime, and creates materializers at once.
fn start_from_an_empty_setup(handle: &Handle) -> (ActorSystem, Vec<StreamMaterializer>) {
  let setup = TokioRuntimeSetup::new(handle.clone());
  let system = ActorSystem::create_with_setup("TokioEmptySetup", setup).expect("the system starts");
  assert!(
    system.downgrade().dispatcher_has_executor(INTERNAL_DISPATCHER_ID),
    "threads run /system/Materializers, so that the caller can wait for it"
  );
  let sys_mat = SystemMaterializer::get(&system);
  let additional = sys_mat.create_additional_system_materializer().expect("additional materializer");
  let named = sys_mat
    .create_additional_system_materializer_with_attributes(Attributes::name("named"))
    .expect("additional materializer with attributes");
  (system, vec![sys_mat.materializer().clone(), additional, named])
}

/// The default dispatcher runs the graphs, on the workers of a runtime with several. The wait for them
/// must leave the runtime its workers.
async fn assert_runs_graphs_and_ends((system, materializers): (ActorSystem, Vec<StreamMaterializer>)) {
  for materializer in materializers {
    let (graph, started) = build_keep_going_graph();
    materializer.materialize_graph(&graph).expect("the materializer runs a graph");
    let running = async {
      while !started.load(Ordering::Acquire) {
        sleep(dilated(Duration::from_millis(2))).await;
      }
    };
    timeout(dilated(Duration::from_secs(3)), running).await.expect("graph started");
  }
  assert_ends(&system).await;
}

/// Runs `scenario` on its own thread, because no Tokio timeout ends a runtime worker that is blocked.
fn ends_without_a_deadlock(scenario: impl FnOnce() + Send + 'static) {
  let (ended, end) = mpsc::channel();
  let running = thread::spawn(move || {
    scenario();
    ended.send(()).expect("the test waits for the scenario");
  });
  let end = end.recv_timeout(dilated(Duration::from_secs(15)));
  assert!(!matches!(end, Err(RecvTimeoutError::Timeout)), "the start blocked the thread that it waits for");
  running.join().expect("the scenario passes");
}

fn current_thread_runtime() -> Runtime {
  Builder::new_current_thread().enable_time().build().expect("Tokio runtime")
}

#[test]
fn tokio_system_from_an_empty_setup_starts_outside_its_runtime() {
  for runtime in [tokio_runtime, current_thread_runtime] {
    ends_without_a_deadlock(move || {
      let runtime = runtime();
      let started = start_from_an_empty_setup(runtime.handle());
      runtime.block_on(assert_runs_graphs_and_ends(started));
    });
  }
}

// The caller blocks the only worker of a current-thread runtime while it waits for the guardian.
#[test]
fn tokio_system_from_an_empty_setup_starts_on_a_worker_of_its_runtime() {
  for runtime in [tokio_runtime, current_thread_runtime] {
    ends_without_a_deadlock(move || {
      runtime().block_on(async {
        let started = tokio::spawn(async { start_from_an_empty_setup(&Handle::current()) });
        assert_runs_graphs_and_ends(started.await.expect("the start does not panic")).await;
      });
    });
  }
}

const UNREGISTERED: &str = "missing-stream-dispatcher";

fn on_unregistered_dispatcher() -> Attributes {
  Attributes::none().and_attribute(DispatcherAttribute::new(UNREGISTERED))
}

/// Asks the guardian of `system` for a materializer on an unregistered dispatcher. The guardian fails on it,
/// `/system` restarts it, and the restart fails on the promise of the default materializer.
fn assert_refusal_stops_the_guardian(system: &ActorSystem) {
  let sys_mat = SystemMaterializer::get(system);
  let additional = sys_mat.create_additional_system_materializer().expect("additional materializer");
  let supervisor = sys_mat.materializer().supervisor().expect("supervisor").actor_ref().path();
  let guardian = system.resolve_actor_ref(&supervisor.parent());

  let started = Instant::now();
  let refused = sys_mat.create_additional_system_materializer_with_attributes(on_unregistered_dispatcher());

  assert_gave_up(&refused);
  assert!(started.elapsed() >= dilated(CONFIGURED_TIMEOUT), "nobody tells the caller why it gets no materializer");
  assert!(guardian.is_terminated(), "/system stops a guardian whose restart failed");
  assert!(sys_mat.materializer().is_shutdown(), "the restart stops the default materializer");
  assert!(additional.is_shutdown(), "the restart stops the additional materializers");

  let started = Instant::now();
  let refused = sys_mat.create_additional_system_materializer().err();
  assert!(
    matches!(&refused, Some(SystemMaterializerError::Ask(AskError::AskTimedOut(cause)))
      if cause.message().contains("had already been terminated")),
    "{refused:?}"
  );
  assert!(started.elapsed() < dilated(CONFIGURED_TIMEOUT), "a guardian that has terminated keeps nobody waiting");
}

// MaterializerGuardian.scala:62-63,68-72, ActorRefProvider.scala:539,711-712, dungeon/FaultHandling.scala:298-302 (#3864)
#[test]
fn auto_driven_guardian_fails_on_an_unregistered_dispatcher_and_system_stops_it() {
  let setup = setup_with_creation_timeout(&GatedExecutor::new());
  let system = ActorSystem::with_setup("GuardianFails", Arc::new(ChannelBoundary::new()), setup);
  assert_refusal_stops_the_guardian(&system);
}

#[test]
fn tokio_guardian_fails_on_an_unregistered_dispatcher_and_system_stops_it() {
  let runtime = tokio_runtime();
  let settings = MaterializerSettings::defaults().with_creation_timeout(dilated(CONFIGURED_TIMEOUT));
  let setup =
    ActorSystemSetup::empty().with_setup(settings).with_setup(TokioRuntimeSetup::new(runtime.handle().clone()));
  let system = ActorSystem::create_with_setup("TokioGuardianFails", setup).expect("the system starts");
  assert_refusal_stops_the_guardian(&system);
  runtime.block_on(assert_ends(&system));
}

// docs/pekko-differences/2787-materializer-guardian-nonblocking-attach.yaml (#3022)
#[test]
fn manually_driven_system_refuses_an_unregistered_dispatcher_at_once_and_keeps_its_guardian() {
  let mut system = ActorSystem::new("CallerAttaches", Arc::new(ChannelBoundary::new()));
  let sys_mat = SystemMaterializer::get(&system);
  system.run_until_idle();

  let refused = sys_mat.create_additional_system_materializer_with_attributes(on_unregistered_dispatcher());

  assert!(
    matches!(refused, Err(SystemMaterializerError::Supervisor(ActorCreationError::Configuration(_)))),
    "{:?}",
    refused.err()
  );
  system.run_until_idle();
  assert!(!sys_mat.materializer().is_shutdown(), "the guardian takes no part in the refusal");
  let additional = sys_mat.create_additional_system_materializer().expect("the guardian still takes a child");
  system.run_until_idle();
  assert!(!additional.is_shutdown());
}

// MaterializerGuardian.scala:62-63, SystemMaterializer.scala:106-113, ActorSystem.scala:1107-1112 (#3864)
#[test]
fn auto_driven_start_times_out_when_the_guardian_fails_on_the_default_materializer() {
  let section = DeploymentSection { dispatcher: UNREGISTERED.into(), ..DeploymentSection::empty() };
  let deployer = Deployer::from_sections([("/Materializers/*".to_string(), section)]).expect("a deployment");
  let setup = setup_with_creation_timeout(&GatedExecutor::new()).with_setup(deployer);

  let start = move || ActorSystem::with_setup("GuardianFailsAtStart", Arc::new(ChannelBoundary::new()), setup);
  let panic = thread::spawn(start).join().expect_err("the system has no default materializer");

  let message = panic.downcast_ref::<String>().expect("panic message");
  assert!(message.contains("/system/Materializers did not answer within"), "{message}");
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

/// The question and the wait for its answer have the same limit, so either may expire first.
fn assert_gave_up(created: &Result<StreamMaterializer, SystemMaterializerError>) {
  assert!(
    matches!(
      created,
      Err(SystemMaterializerError::TimedOut(_) | SystemMaterializerError::Ask(AskError::AskTimedOut(_)))
    ),
    "the call did not end at the configured creation-timeout: {:?}",
    created.as_ref().err()
  );
}

fn assert_additional_creation_gives_up(
  name: &str,
  create: fn(&SystemMaterializer) -> Result<StreamMaterializer, SystemMaterializerError>,
) {
  let internal = GatedExecutor::new();
  let setup = setup_with_creation_timeout(&internal);
  let system = ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup);
  let sys_mat = SystemMaterializer::get(&system);
  let created = outcome_when_the_guardian_runs_late(&internal, move || create(&sys_mat)).expect("no panic");
  assert_gave_up(&created);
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
