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

//! Replays the `runningShutdownHook = true` runs of
//! `../kernel/specs/interface/coordinated_shutdown_system_contract.qnt` in an isolated integration-test
//! binary (#549), comparing every field of the spec's `system` record after
//! every step.
//!
//! Because `CoordinatedShutdown` tracks an active process shutdown hook in a
//! process-wide flag, these replays run in their own binary so the flag cannot
//! leak into non-hook replays.

mod support {
  mod coordinated_shutdown_replay;
  pub(super) use coordinated_shutdown_replay::{
    replay, Difference, RecordingExit, ReplayBoundary, ReplayShutdownHooks, Step,
  };
}

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Once};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::coordinated_shutdown::{
  settings::{CoordinatedShutdownConfig, CoordinatedShutdownSettings},
  CoordinatedShutdownId,
};
use fraktor_actor_kernel::kernel::actor::actor_system::{configuration::ShutdownHooksSettings, ActorSystem};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use serde::Deserialize;
use support::{replay, Difference, RecordingExit, ReplayBoundary, ReplayShutdownHooks, Step};

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct Traces {
  exit_process_skipped_when_hook_running_test: Vec<Step>,
  exit_process_immediate_while_hook_running_test: Vec<Step>,
  exit_process_bug_exits_during_hook_test: Vec<Step>,
}

/// Set once this binary has invoked a system shutdown hook.
static HOOK_INVOKED: AtomicBool = AtomicBool::new(false);

/// Invokes the system shutdown hook of a primer system, as the process does
/// when it begins shutting down, so that a hook is running for every replay.
fn activate_running_jvm_hook() -> bool {
  static ACTIVATED: Once = Once::new();
  ACTIVATED.call_once(|| {
    let hooks = Arc::new(ReplayShutdownHooks::new());
    let settings = CoordinatedShutdownSettings::try_from(CoordinatedShutdownConfig {
      run_by_shutdown_hook: true,
      ..CoordinatedShutdownConfig::default()
    })
    .unwrap();
    let setup = ActorSystemSetup::empty().with_setup(settings).with_setup(ShutdownHooksSettings::new(true));
    let boundary =
      Arc::new(ReplayBoundary::new(ChannelBoundary::new(), Arc::clone(&hooks), Arc::new(RecordingExit::default())));
    let mut system = ActorSystem::with_setup("hookExitPrimer", boundary, setup);
    drop(system.register_extension(&CoordinatedShutdownId).expect("primer extension is created"));
    let captured = hooks.take_all();
    assert_eq!(captured.len(), 1, "primer system must register one system shutdown hook");
    drop(system.terminate());
    system.run_until_idle();
    assert!(system.when_terminated().is_completed(), "primer system must terminate before invoking hook");
    for hook in captured {
      hook();
    }
    HOOK_INVOKED.store(true, Ordering::Release);
  });
  HOOK_INVOKED.load(Ordering::Acquire)
}

#[test]
fn coordinated_shutdown_hook_exit_replays_hook_running_scenarios() {
  let traces: Traces = itf::from_str(include_str!("coordinated_shutdown_system_traces.json")).unwrap();
  for trace in
    [traces.exit_process_skipped_when_hook_running_test, traces.exit_process_immediate_while_hook_running_test]
  {
    assert!(!trace.is_empty());
    replay(&trace, ChannelBoundary::new(), activate_running_jvm_hook()).unwrap();
  }
}

#[test]
fn coordinated_shutdown_hook_exit_rejects_exit_during_hook() {
  let traces: Traces = itf::from_str(include_str!("coordinated_shutdown_system_unwired_traces.json")).unwrap();
  let Difference { step, action, field, expected, actual } =
    replay(&traces.exit_process_bug_exits_during_hook_test, ChannelBoundary::new(), activate_running_jvm_hook())
      .expect_err("the broken run departs from the system");
  assert_eq!(
    (step, action.as_str(), field, expected.as_str(), actual.as_str()),
    (1, "runCustomBugExitsDuringHook", "processExited", "true", "false"),
    "while a shutdown hook runs, the run terminates the system without exiting the process"
  );
}
