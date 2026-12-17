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
//! `specs/coordinated_shutdown_system.qnt` in an isolated integration-test
//! binary (#549).
//!
//! Because `CoordinatedShutdown` tracks an active process shutdown hook in a
//! process-wide flag, these replays run in their own binary so the flag cannot
//! leak into non-hook replays.

use std::any::Any;
use std::collections::BTreeMap;
use std::mem;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Once};
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::coordinated_shutdown::{
  ActorSystemTerminateReason, CoordinatedShutdown, CoordinatedShutdownConfig, CoordinatedShutdownId,
  CoordinatedShutdownSettings, Reason, UnknownReason,
};
use fraktor_actor_kernel::kernel::actor::actor_system::{ActorSystem, ShutdownHooksSettings};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::executor::ShardBoundary;
use fraktor_actor_kernel::kernel::message::Envelope;
use fraktor_actor_port::shutdown_hook::{ShutdownHookError, ShutdownHookId, ShutdownHooks};
use fraktor_actor_port::ProcessExit;
use serde::Deserialize;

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
  run_by_shutdown_hook: bool,
  jvm_shutdown_hooks: bool,
  exit_process: bool,
  running_shutdown_hook: bool,
  exit_code: i64,
  reason: ModelReason,
  terminated: bool,
  process_exited: bool,
  exited_code: i64,
  run_done: bool,
  system_hook_registered: bool,
  user_hook_registered: bool,
}

#[derive(Deserialize)]
struct Step {
  action: String,
  system: SystemState,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct Traces {
  exit_process_skipped_when_hook_running_test: Vec<Step>,
  exit_process_immediate_while_hook_running_test: Vec<Step>,
  exit_process_bug_exits_during_hook_test: Vec<Step>,
}

#[derive(Debug, Eq, PartialEq)]
struct Observed {
  reason: ModelReason,
  terminated: bool,
  process_exited: bool,
  exited_code: i64,
  run_done: bool,
  hooks_count: usize,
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

type HookFn = Box<dyn FnOnce() + Send + 'static>;

struct ReplayShutdownHooks {
  next_id: AtomicU64,
  hooks: Mutex<BTreeMap<ShutdownHookId, HookFn>>,
}

impl ReplayShutdownHooks {
  fn new() -> Self {
    Self { next_id: AtomicU64::new(1), hooks: Mutex::new(BTreeMap::new()) }
  }

  fn count(&self) -> usize {
    self.hooks.lock().unwrap().len()
  }

  fn take_all(&self) -> Vec<HookFn> {
    mem::take(&mut *self.hooks.lock().unwrap()).into_values().collect()
  }
}

impl ShutdownHooks for ReplayShutdownHooks {
  fn add_hook(&self, _name: &str, hook: HookFn) -> Result<ShutdownHookId, ShutdownHookError> {
    let id = ShutdownHookId::new(self.next_id.fetch_add(1, Ordering::AcqRel));
    self.hooks.lock().unwrap().insert(id, hook);
    Ok(id)
  }

  fn remove_hook(&self, id: ShutdownHookId) -> Result<bool, ShutdownHookError> {
    Ok(self.hooks.lock().unwrap().remove(&id).is_some())
  }
}

#[derive(Default)]
struct RecordingExit {
  code: Mutex<Option<i32>>,
}

impl RecordingExit {
  fn observed(&self) -> (bool, i64) {
    match *self.code.lock().unwrap() {
      | Some(code) => (true, i64::from(code)),
      | None => (false, 0),
    }
  }
}

impl ProcessExit for RecordingExit {
  fn exit(&self, exit_code: i32) {
    *self.code.lock().unwrap() = Some(exit_code);
  }
}

struct ReplayBoundary {
  inner: ChannelBoundary,
  hooks: Arc<ReplayShutdownHooks>,
  exit: Arc<RecordingExit>,
}

impl ShardBoundary for ReplayBoundary {
  fn shutdown_hooks(&self) -> Option<Arc<dyn ShutdownHooks>> {
    Some(Arc::clone(&self.hooks) as Arc<dyn ShutdownHooks>)
  }

  fn process_exit(&self) -> Option<Arc<dyn ProcessExit>> {
    Some(Arc::clone(&self.exit) as Arc<dyn ProcessExit>)
  }

  fn post(&self, envelope: Envelope) {
    self.inner.post(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    self.inner.poll()
  }

  fn poll_within(&self, max: Duration) -> Option<Envelope> {
    self.inner.poll_within(max)
  }

  fn has_pending(&self) -> bool {
    self.inner.has_pending()
  }

  fn close(&self) {
    self.inner.close();
  }
}

/// Fires a real `CoordinatedShutdown` system shutdown hook once in this
/// isolated test process so the process-wide `runningJvmHook` flag is active.
fn activate_running_jvm_hook() {
  static ACTIVATED: Once = Once::new();
  ACTIVATED.call_once(|| {
    let hooks = Arc::new(ReplayShutdownHooks::new());
    let exit = Arc::new(RecordingExit::default());
    let settings = CoordinatedShutdownSettings::try_from(CoordinatedShutdownConfig {
      run_by_shutdown_hook: true,
      ..CoordinatedShutdownConfig::default()
    })
    .unwrap();
    let setup = ActorSystemSetup::empty().with_setup(settings).with_setup(ShutdownHooksSettings::new(true));
    let boundary =
      Arc::new(ReplayBoundary { inner: ChannelBoundary::new(), hooks: Arc::clone(&hooks), exit: Arc::clone(&exit) });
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
  });
}

fn reason_of(co: &CoordinatedShutdown) -> ModelReason {
  match co.shutdown_reason() {
    | None => ModelReason::Unset,
    | Some(reason) if (&*reason as &dyn Any).is::<ActorSystemTerminateReason>() => ModelReason::Terminate,
    | Some(reason) if (&*reason as &dyn Any).is::<CustomReason>() => ModelReason::Custom,
    | Some(reason) => panic!("the replay starts no run with {reason:?}"),
  }
}

fn observe(
  system: &ActorSystem,
  co: &CoordinatedShutdown,
  hooks: &ReplayShutdownHooks,
  exit: &RecordingExit,
) -> Observed {
  let reason = reason_of(co);
  let run_done = reason != ModelReason::Unset && co.run(UnknownReason).is_completed();
  let (process_exited, exited_code) = exit.observed();
  Observed {
    reason,
    terminated: system.when_terminated().is_completed(),
    process_exited,
    exited_code,
    run_done,
    hooks_count: hooks.count(),
  }
}

fn model_hooks_count(state: &SystemState) -> usize {
  usize::from(state.system_hook_registered) + usize::from(state.user_hook_registered)
}

fn replay(steps: &[Step]) -> Result<(), Difference> {
  activate_running_jvm_hook();
  let first = steps[0].system;
  assert!(first.running_shutdown_hook, "isolated hook-exit replay expects runningShutdownHook = true");
  let config = CoordinatedShutdownConfig {
    run_by_actor_system_terminate: first.run_by_terminate,
    terminate_actor_system: first.terminate_actor_system,
    run_by_shutdown_hook: first.run_by_shutdown_hook,
    exit_process: first.exit_process,
    exit_code: i32::try_from(first.exit_code).expect("model exit code fits i32"),
    ..CoordinatedShutdownConfig::default()
  };
  let settings = CoordinatedShutdownSettings::try_from(config).expect("hook-exit scenario config is valid");
  let hooks = Arc::new(ReplayShutdownHooks::new());
  let exit = Arc::new(RecordingExit::default());
  let setup =
    ActorSystemSetup::empty().with_setup(settings).with_setup(ShutdownHooksSettings::new(first.jvm_shutdown_hooks));
  let boundary =
    Arc::new(ReplayBoundary { inner: ChannelBoundary::new(), hooks: Arc::clone(&hooks), exit: Arc::clone(&exit) });
  let mut system = ActorSystem::with_setup("coordinatedShutdownHookExit", boundary, setup);
  let co = system.register_extension(&CoordinatedShutdownId).expect("the extension is created");
  for step in steps {
    match step.action.as_str() {
      | "initExitHookRunning" | "initExitImmediateHookRunning" => {},
      | "runCustom" | "runCustomBugExitsDuringHook" => drop(co.run(CustomReason)),
      | action => panic!("unrecognized action {action}"),
    }
    system.run_until_idle();
    let model = Observed {
      reason: step.system.reason,
      terminated: step.system.terminated,
      process_exited: step.system.process_exited,
      exited_code: step.system.exited_code,
      run_done: step.system.run_done,
      hooks_count: model_hooks_count(&step.system),
    };
    let actual = observe(&system, &co, &hooks, &exit);
    if actual != model {
      return Err(Difference { action: step.action.clone(), model, actual });
    }
  }
  Ok(())
}

#[test]
fn coordinated_shutdown_hook_exit_replays_hook_running_scenarios() {
  let traces: Traces = itf::from_str(include_str!("coordinated_shutdown_system_traces.json")).unwrap();
  for trace in
    [traces.exit_process_skipped_when_hook_running_test, traces.exit_process_immediate_while_hook_running_test]
  {
    assert!(!trace.is_empty());
    replay(&trace).unwrap();
  }
}

#[test]
fn coordinated_shutdown_hook_exit_rejects_exit_during_hook() {
  let traces: Traces = itf::from_str(include_str!("coordinated_shutdown_system_unwired_traces.json")).unwrap();
  let diff = replay(&traces.exit_process_bug_exits_during_hook_test).unwrap_err();
  assert_eq!(diff.action, "runCustomBugExitsDuringHook");
  assert!(diff.model.process_exited);
  assert_eq!(diff.model.exited_code, 42);
  assert!(!diff.actual.process_exited);
  assert_eq!(diff.actual.exited_code, 0);
  assert!(diff.actual.terminated);
  assert_eq!(diff.actual.hooks_count, 1);
}
