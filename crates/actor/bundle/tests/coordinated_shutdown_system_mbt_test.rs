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

//! Replays the named runs of `../kernel/specs/interface/coordinated_shutdown_system_contract.qnt` on an
//! actor system (#1261, #47, #144, #390), comparing every field of the spec's
//! `system` record after every step. The negative controls replay the
//! `unwired` mutant's runs and the spec's broken transitions; each is rejected
//! at the step, action and field where its state first departs.

mod support {
  mod coordinated_shutdown_replay;
  pub(super) use coordinated_shutdown_replay::{replay, Difference, Step};
}

use fraktor_actor::adaptor::ChannelBoundary;
use serde::Deserialize;
use support::{replay, Difference, Step};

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
  user_hook_with_run_by_hook_off_terminate_off_test: Vec<Step>,
  user_hook_with_run_by_hook_on_terminate_off_test: Vec<Step>,
  user_hook_with_run_by_hook_on_terminate_on_test: Vec<Step>,
  user_hook_with_run_by_hook_on_jvm_hooks_off_test: Vec<Step>,
  access_extension_after_termination_test: Vec<Step>,
  exit_process_after_terminate_test: Vec<Step>,
  exit_process_immediate_when_terminate_off_test: Vec<Step>,
  cancel_refused_during_shutdown_in_progress_then_succeeds_test: Vec<Step>,
  add_user_hook_refused_during_shutdown_in_progress_test: Vec<Step>,
  discarded_user_hook_clears_registration_test: Vec<Step>,
  reentrant_hook_callback_succeeds_test: Vec<Step>,
  unwired_test: Vec<Step>,
  bug_registers_system_hook_when_jvm_hooks_off_test: Vec<Step>,
  bug_leaks_system_hook_on_termination_test: Vec<Step>,
  bug_post_termination_extension_leaks_hook_test: Vec<Step>,
  exit_process_bug_exits_when_off_test: Vec<Step>,
  bug_cancel_user_hook_clears_during_shutdown_in_progress_test: Vec<Step>,
  bug_add_user_hook_admits_during_shutdown_in_progress_test: Vec<Step>,
  bug_discard_user_hook_leaves_registered_test: Vec<Step>,
}

/// No system shutdown hook runs in this binary.
const RUNNING_SHUTDOWN_HOOK: bool = false;

#[track_caller]
fn divergence(steps: &[Step]) -> (usize, String, &'static str, String, String) {
  let Difference { step, action, field, expected, actual } =
    replay(steps, ChannelBoundary::new(), RUNNING_SHUTDOWN_HOOK).expect_err("the broken run departs from the system");
  (step, action, field, expected, actual)
}

fn at(
  step: usize,
  action: &str,
  field: &'static str,
  expected: &str,
  actual: &str,
) -> (usize, String, &'static str, String, String) {
  (step, String::from(action), field, String::from(expected), String::from(actual))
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
    traces.user_hook_with_run_by_hook_off_terminate_off_test,
    traces.user_hook_with_run_by_hook_on_terminate_off_test,
    traces.user_hook_with_run_by_hook_on_terminate_on_test,
    traces.user_hook_with_run_by_hook_on_jvm_hooks_off_test,
    traces.access_extension_after_termination_test,
    traces.exit_process_after_terminate_test,
    traces.exit_process_immediate_when_terminate_off_test,
    traces.cancel_refused_during_shutdown_in_progress_then_succeeds_test,
    traces.add_user_hook_refused_during_shutdown_in_progress_test,
    traces.discarded_user_hook_clears_registration_test,
    traces.reentrant_hook_callback_succeeds_test,
  ] {
    assert!(!trace.is_empty());
    replay(&trace, ChannelBoundary::new(), RUNNING_SHUTDOWN_HOOK).unwrap();
  }
}

#[test]
fn coordinated_shutdown_system_rejects_a_run_that_leaves_the_system_running() {
  let traces: Traces = itf::from_str(include_str!("coordinated_shutdown_system_unwired_traces.json")).unwrap();
  assert_eq!(
    divergence(&traces.unwired_test),
    at(1, "runCustom", "actorAlive", "true", "false"),
    "the unwired run leaves the actor alive; the system's run ends it with the system"
  );
  assert_eq!(
    divergence(&traces.bug_registers_system_hook_when_jvm_hooks_off_test),
    at(0, "initBugRegistersSystemHookWhenJvmHooksOff", "systemHookRegistered", "true", "false"),
    "with jvm-shutdown-hooks off the system registers no hook of its own"
  );
  assert_eq!(
    divergence(&traces.bug_leaks_system_hook_on_termination_test),
    at(1, "terminateBugLeaksSystemHook", "systemHookRegistered", "true", "false"),
    "termination removes the system hook"
  );
  assert_eq!(
    divergence(&traces.bug_post_termination_extension_leaks_hook_test),
    at(2, "accessExtensionBugReRegistersSystemHook", "systemHookRegistered", "true", "false"),
    "the extension reached after termination registers no hook again"
  );
  assert_eq!(
    divergence(&traces.exit_process_bug_exits_when_off_test),
    at(1, "runCustomBugExitsWhenOff", "processExited", "true", "false"),
    "with exit-jvm off the run never exits the process"
  );
  assert_eq!(
    divergence(&traces.bug_cancel_user_hook_clears_during_shutdown_in_progress_test),
    at(3, "cancelUserHookBugClearsDuringShutdownInProgress", "userHookRegistered", "false", "true"),
    "a cancel the registry refuses keeps the user hook registered"
  );
  assert_eq!(
    divergence(&traces.bug_add_user_hook_admits_during_shutdown_in_progress_test),
    at(2, "addUserHookBugAdmitsDuringShutdownInProgress", "userHookRegistered", "true", "false"),
    "a user hook the registry refuses is not registered"
  );
  assert_eq!(
    divergence(&traces.bug_discard_user_hook_leaves_registered_test),
    at(2, "discardUserHookBugLeavesRegistered", "userHookRegistered", "true", "false"),
    "a discarded user hook is no longer registered"
  );
}
