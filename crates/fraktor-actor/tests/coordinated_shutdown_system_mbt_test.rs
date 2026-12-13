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

//! Replays the named runs of `specs/coordinated_shutdown_system.qnt` on an
//! actor system (#1261).

use std::sync::Arc;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::coordinated_shutdown::{
  ActorSystemTerminateReason, CoordinatedShutdown, CoordinatedShutdownConfig, CoordinatedShutdownId,
  CoordinatedShutdownSettings, Reason, UnknownReason,
};
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::message::Message;
use serde::Deserialize;

use std::any::Any;
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum ModelReason {
  #[serde(rename = "NoReason")]
  Unset,
  #[serde(rename = "TerminateReason")]
  Terminate,
  #[serde(rename = "CustomReason")]
  Custom,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
struct SystemState {
  run_by_terminate: bool,
  terminate_actor_system: bool,
  config_rejected: bool,
  waits_for_actor: bool,
  reason: ModelReason,
  terminated: bool,
  run_done: bool,
}

#[derive(Deserialize)]
struct Step {
  action: String,
  system: SystemState,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct Traces {
  terminate_waits_for_the_actor_test: Vec<Step>,
  terminate_without_tasks_test: Vec<Step>,
  run_ends_the_system_test: Vec<Step>,
  not_run_by_terminate_test: Vec<Step>,
  terminate_directly_while_a_run_waits_test: Vec<Step>,
  terminate_off_run_leaves_system_alive_test: Vec<Step>,
  terminate_off_waits_for_actor_and_leaves_system_alive_test: Vec<Step>,
  conflicting_config_is_rejected_test: Vec<Step>,
  unwired_test: Vec<Step>,
}

/// What the replay reads of the system after each step, in the model's terms.
#[derive(Debug, Eq, PartialEq)]
struct Observed {
  reason: ModelReason,
  terminated: bool,
  run_done: bool,
}

#[derive(Debug)]
struct Difference {
  action: String,
  model: Observed,
  actual: Observed,
}

#[derive(Debug)]
struct CustomReason;

impl Reason for CustomReason {}

fn reason_of(co: &CoordinatedShutdown) -> ModelReason {
  match co.shutdown_reason() {
    | None => ModelReason::Unset,
    | Some(reason) if (&*reason as &dyn Any).is::<ActorSystemTerminateReason>() => ModelReason::Terminate,
    | Some(reason) if (&*reason as &dyn Any).is::<CustomReason>() => ModelReason::Custom,
    | Some(reason) => panic!("the replay starts no run with {reason:?}"),
  }
}

fn observe(system: &ActorSystem, co: &CoordinatedShutdown) -> Observed {
  let reason = reason_of(co);
  // A run that has started answers its completion to a later call without
  // starting another.
  let run_done = reason != ModelReason::Unset && co.run(UnknownReason).is_completed();
  Observed { reason, terminated: system.when_terminated().is_completed(), run_done }
}

fn replay(steps: &[Step]) -> Result<(), Difference> {
  let first = steps[0].system;
  let config = CoordinatedShutdownConfig {
    run_by_actor_system_terminate: first.run_by_terminate,
    terminate_actor_system: first.terminate_actor_system,
    ..CoordinatedShutdownConfig::default()
  };
  let settings = match CoordinatedShutdownSettings::try_from(config) {
    | Ok(settings) => {
      assert!(!first.config_rejected, "model expected configuration rejection");
      settings
    },
    | Err(_) => {
      assert!(first.config_rejected, "unexpected configuration rejection");
      return Ok(());
    },
  };
  let mut system = ActorSystem::with_setup(
    "coordinatedShutdownSystem",
    Arc::new(ChannelBoundary::new()),
    ActorSystemSetup::empty().with_setup(settings),
  );
  let co = system.register_extension(&CoordinatedShutdownId).expect("the extension is created");
  let actor = system.function_ref("watched", |_: Option<&ActorRef>, _: Message| {});
  if first.waits_for_actor {
    co.add_actor_termination_task("before-actor-system-terminate", "watched", &actor, None).unwrap();
  }
  for step in steps {
    match step.action.as_str() {
      | "initWaiting"
      | "initNoTask"
      | "initNotRunByTerminate"
      | "initNoTerminateWaiting"
      | "initNoTerminateNoTask"
      | "initConflictingConfig"
      | "initUnwired"
      | "idle" => {},
      | "terminate" => drop(system.terminate()),
      | "runCustom" => drop(co.run(CustomReason)),
      | "stopActor" => system.stop(&actor),
      | action => panic!("unrecognized action {action}"),
    }
    system.run_until_idle();
    let model =
      Observed { reason: step.system.reason, terminated: step.system.terminated, run_done: step.system.run_done };
    let actual = observe(&system, &co);
    if actual != model {
      return Err(Difference { action: step.action.clone(), model, actual });
    }
  }
  Ok(())
}

#[test]
fn coordinated_shutdown_system_replays_every_run_of_the_spec() {
  let traces: Traces = itf::from_str(include_str!("coordinated_shutdown_system_traces.json")).unwrap();
  for trace in [
    traces.terminate_waits_for_the_actor_test,
    traces.terminate_without_tasks_test,
    traces.run_ends_the_system_test,
    traces.not_run_by_terminate_test,
    traces.terminate_directly_while_a_run_waits_test,
    traces.terminate_off_run_leaves_system_alive_test,
    traces.terminate_off_waits_for_actor_and_leaves_system_alive_test,
    traces.conflicting_config_is_rejected_test,
  ] {
    assert!(!trace.is_empty());
    replay(&trace).unwrap();
  }
}

#[test]
fn coordinated_shutdown_system_rejects_a_run_that_leaves_the_system_running() {
  let traces: Traces = itf::from_str(include_str!("coordinated_shutdown_system_unwired_traces.json")).unwrap();
  let difference = replay(&traces.unwired_test).unwrap_err();
  assert_eq!(difference.action, "runCustom");
  assert!(!difference.model.terminated);
  assert!(difference.actual.terminated);
}
