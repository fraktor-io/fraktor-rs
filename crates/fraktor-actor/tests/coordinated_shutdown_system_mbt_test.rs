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
//! actor system (#1261, #47, #144, #390).

use std::any::Any;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::coordinated_shutdown::{
  ActorSystemTerminateReason, CoordinatedShutdown, CoordinatedShutdownConfig, CoordinatedShutdownId,
  CoordinatedShutdownSettings, Reason, UnknownReason,
};
use fraktor_actor_kernel::kernel::actor::actor_system::{ActorSystem, ShutdownHooksSettings};
use fraktor_actor_kernel::kernel::actor::scheduler::Cancellable;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::executor::ShardBoundary;
use fraktor_actor_kernel::kernel::message::{Envelope, Message};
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
  exit_code: i64,
  config_rejected: bool,
  waits_for_actor: bool,
  reason: ModelReason,
  terminated: bool,
  process_exited: bool,
  exited_code: i64,
  run_done: bool,
  system_hook_registered: bool,
  user_hook_registered: bool,
  extension_accessed_after_termination: bool,
  reentry_observed: bool,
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

/// What the replay reads of the system after each step, in the model's terms.
#[derive(Debug, Eq, PartialEq)]
struct Observed {
  reason: ModelReason,
  terminated: bool,
  process_exited: bool,
  exited_code: i64,
  run_done: bool,
  hooks_count: usize,
  extension_accessed_after_termination: bool,
  reentry_observed: bool,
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
  in_progress: AtomicBool,
  reenter_target: Mutex<Option<Weak<CoordinatedShutdown>>>,
  reentry_observed: AtomicBool,
  hooks: Mutex<BTreeMap<ShutdownHookId, HookFn>>,
}

impl ReplayShutdownHooks {
  fn new() -> Self {
    Self {
      next_id: AtomicU64::new(1),
      in_progress: AtomicBool::new(false),
      reenter_target: Mutex::new(None),
      reentry_observed: AtomicBool::new(false),
      hooks: Mutex::new(BTreeMap::new()),
    }
  }

  fn count(&self) -> usize {
    self.hooks.lock().unwrap().len()
  }

  fn discard_all(&self) {
    self.hooks.lock().unwrap().clear();
  }

  fn maybe_reenter(&self) {
    if let Some(co) = self.reenter_target.lock().unwrap().as_ref().and_then(Weak::upgrade) {
      drop(co.shutdown_reason());
      self.reentry_observed.store(true, Ordering::Release);
    }
  }
}

impl ShutdownHooks for ReplayShutdownHooks {
  fn add_hook(&self, _name: &str, hook: HookFn) -> Result<ShutdownHookId, ShutdownHookError> {
    if self.in_progress.load(Ordering::Acquire) {
      return Err(ShutdownHookError::ShutdownInProgress);
    }
    let id = ShutdownHookId::new(self.next_id.fetch_add(1, Ordering::AcqRel));
    self.hooks.lock().unwrap().insert(id, hook);
    self.maybe_reenter();
    Ok(id)
  }

  fn remove_hook(&self, id: ShutdownHookId) -> Result<bool, ShutdownHookError> {
    if self.in_progress.load(Ordering::Acquire) {
      return Err(ShutdownHookError::ShutdownInProgress);
    }
    Ok(self.hooks.lock().unwrap().remove(&id).is_some())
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

fn reason_of(co: &CoordinatedShutdown) -> ModelReason {
  match co.shutdown_reason() {
    | None => ModelReason::Unset,
    | Some(reason) if (&*reason as &dyn Any).is::<ActorSystemTerminateReason>() => ModelReason::Terminate,
    | Some(reason) if (&*reason as &dyn Any).is::<CustomReason>() => ModelReason::Custom,
    | Some(reason) => panic!("the replay starts no run with {reason:?}"),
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

fn observe(
  system: &ActorSystem,
  co: &CoordinatedShutdown,
  hooks: &ReplayShutdownHooks,
  exit: &RecordingExit,
  extension_accessed_after_termination: bool,
) -> Observed {
  let reason = reason_of(co);
  // A run that has started answers its completion to a later call without
  // starting another.
  let run_done = reason != ModelReason::Unset && co.run(UnknownReason).is_completed();
  let (process_exited, exited_code) = exit.observed();
  Observed {
    reason,
    terminated: system.when_terminated().is_completed(),
    process_exited,
    exited_code,
    run_done,
    hooks_count: hooks.count(),
    extension_accessed_after_termination,
    reentry_observed: hooks.reentry_observed.load(Ordering::Acquire),
  }
}

fn model_hooks_count(state: &SystemState) -> usize {
  usize::from(state.system_hook_registered) + usize::from(state.user_hook_registered)
}

fn replay(steps: &[Step]) -> Result<(), Difference> {
  let first = steps[0].system;
  let config = CoordinatedShutdownConfig {
    run_by_actor_system_terminate: first.run_by_terminate,
    terminate_actor_system: first.terminate_actor_system,
    run_by_shutdown_hook: first.run_by_shutdown_hook,
    exit_process: first.exit_process,
    exit_code: i32::try_from(first.exit_code).expect("model exit code fits i32"),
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
  let hooks = Arc::new(ReplayShutdownHooks::new());
  let exit = Arc::new(RecordingExit::default());
  let setup =
    ActorSystemSetup::empty().with_setup(settings).with_setup(ShutdownHooksSettings::new(first.jvm_shutdown_hooks));
  let boundary =
    Arc::new(ReplayBoundary { inner: ChannelBoundary::new(), hooks: Arc::clone(&hooks), exit: Arc::clone(&exit) });
  let mut system = ActorSystem::with_setup("coordinatedShutdownSystem", boundary, setup);
  let co = system.register_extension(&CoordinatedShutdownId).expect("the extension is created");
  let actor = system.function_ref("watched", |_: Option<&ActorRef>, _: Message| {});
  if first.waits_for_actor {
    co.add_actor_termination_task("before-actor-system-terminate", "watched", &actor, None).unwrap();
  }
  let mut user_hook: Option<Arc<dyn Cancellable>> = None;
  let mut extension_accessed_after_termination = false;
  for step in steps {
    match step.action.as_str() {
      | "initWaiting"
      | "initNoTask"
      | "initNotRunByTerminate"
      | "initNoTerminateWaiting"
      | "initNoTerminateNoTask"
      | "initConflictingConfig"
      | "initHookOffTerminateOff"
      | "initHookOnTerminateOff"
      | "initHookOnTerminateOn"
      | "initHookOnJvmHooksOff"
      | "initExitAfterTerminate"
      | "initExitImmediate"
      | "initUnwired"
      | "initBugRegistersSystemHookWhenJvmHooksOff"
      | "idle" => {},
      | "terminate" | "terminateBugLeaksSystemHook" => drop(system.terminate()),
      | "runCustom" => drop(co.run(CustomReason)),
      | "runCustomBugExitsWhenOff" => drop(co.run(CustomReason)),
      | "stopActor" => system.stop(&actor),
      | "beginShutdownInProgress" => {
        hooks.in_progress.store(true, Ordering::Release);
      },
      | "endShutdownInProgress" => {
        hooks.in_progress.store(false, Ordering::Release);
      },
      | "addUserHook" | "addUserHookBugAdmitsDuringShutdownInProgress" => {
        let handle = co.add_cancellable_jvm_shutdown_hook(|| {});
        if !handle.is_cancelled() {
          user_hook = Some(handle);
        }
      },
      | "reenterAddUserHook" => {
        *hooks.reenter_target.lock().unwrap() = Some(Arc::downgrade(&co));
        let handle = co.add_cancellable_jvm_shutdown_hook(|| {});
        *hooks.reenter_target.lock().unwrap() = None;
        if !handle.is_cancelled() {
          user_hook = Some(handle);
        }
      },
      | "cancelUserHook" | "cancelUserHookBugClearsDuringShutdownInProgress" => {
        if let Some(handle) = user_hook.as_ref() {
          if handle.cancel() {
            user_hook = None;
          }
        }
      },
      | "discardUserHook" | "discardUserHookBugLeavesRegistered" => {
        hooks.discard_all();
        user_hook = None;
      },
      | "accessExtensionAfterTermination" | "accessExtensionBugReRegistersSystemHook" => {
        system.register_extension(&CoordinatedShutdownId).expect("extension accessible after termination");
        extension_accessed_after_termination = true;
      },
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
      extension_accessed_after_termination: step.system.extension_accessed_after_termination,
      reentry_observed: step.system.reentry_observed,
    };
    let actual = observe(&system, &co, &hooks, &exit, extension_accessed_after_termination);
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

  let diff1 = replay(&traces.bug_registers_system_hook_when_jvm_hooks_off_test).unwrap_err();
  assert_eq!(diff1.action, "initBugRegistersSystemHookWhenJvmHooksOff");
  assert_eq!(diff1.model.hooks_count, 1);
  assert_eq!(diff1.actual.hooks_count, 0);

  let diff2 = replay(&traces.bug_leaks_system_hook_on_termination_test).unwrap_err();
  assert_eq!(diff2.action, "terminateBugLeaksSystemHook");
  assert_eq!(diff2.model.hooks_count, 1);
  assert_eq!(diff2.actual.hooks_count, 0);

  let diff3 = replay(&traces.bug_post_termination_extension_leaks_hook_test).unwrap_err();
  assert_eq!(diff3.action, "accessExtensionBugReRegistersSystemHook");
  assert_eq!(diff3.model.hooks_count, 1);
  assert_eq!(diff3.actual.hooks_count, 0);
  let exit_diff = replay(&traces.exit_process_bug_exits_when_off_test).unwrap_err();
  assert_eq!(exit_diff.action, "runCustomBugExitsWhenOff");
  assert!(exit_diff.model.process_exited);
  assert!(!exit_diff.actual.process_exited);

  let diff4 = replay(&traces.bug_cancel_user_hook_clears_during_shutdown_in_progress_test).unwrap_err();
  assert_eq!(diff4.action, "cancelUserHookBugClearsDuringShutdownInProgress");
  assert_eq!(diff4.model.hooks_count, 0);
  assert_eq!(diff4.actual.hooks_count, 1);

  let diff5 = replay(&traces.bug_add_user_hook_admits_during_shutdown_in_progress_test).unwrap_err();
  assert_eq!(diff5.action, "addUserHookBugAdmitsDuringShutdownInProgress");
  assert_eq!(diff5.model.hooks_count, 1);
  assert_eq!(diff5.actual.hooks_count, 0);

  let diff6 = replay(&traces.bug_discard_user_hook_leaves_registered_test).unwrap_err();
  assert_eq!(diff6.action, "discardUserHookBugLeavesRegistered");
  assert_eq!(diff6.model.hooks_count, 1);
  assert_eq!(diff6.actual.hooks_count, 0);
}
