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

//! Replays a run of `../kernel/specs/interface/coordinated_shutdown_system_contract.qnt` on an actor system
//! and compares every field of the spec's `system` record after every step.
//!
//! The record is read with `deny_unknown_fields`, so a field the spec adds
//! fails the replay until it is observed here. Every field but `mode` is
//! compared: `mode` names which implementation the model describes (`Wired`,
//! or the `Unwired` negative control), and a run of the unwired model must be
//! caught where its behaviour departs, not at its first state.
//!
//! The configuration fields are read back from the settings the system was
//! built with, `waitClock` from the linked execution host and `timeoutFirst`
//! from the `actor-system-terminate` phase timeout. The hook fields are read
//! from the replay's shutdown hook registry, which tells the hook the
//! extension registered for itself from the one the replay's own
//! `add_cancellable_jvm_shutdown_hook` call registered. `runningShutdownHook`
//! is whether the binary has invoked a system shutdown hook, which sets the
//! process-wide flag `CoordinatedShutdown` reads.

use std::any::Any;
use std::collections::{BTreeMap, BTreeSet};
use std::mem::take;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::coordinated_shutdown::{
  settings::{CoordinatedShutdownConfig, CoordinatedShutdownSettings},
  ActorSystemTerminateReason, CoordinatedShutdown, CoordinatedShutdownId, Reason, UnknownReason,
};
use fraktor_actor_kernel::kernel::actor::actor_system::{
  configuration::ShutdownHooksSettings, termination::TerminationFuture, ActorSystem,
};
use fraktor_actor_kernel::kernel::actor::scheduler::Cancellable;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::executor::ShardBoundary;
use fraktor_actor_kernel::kernel::message::{Envelope, Message};
use fraktor_actor_port::shutdown_hook::{ShutdownHookError, ShutdownHookId, ShutdownHooks};
use fraktor_actor_port::{execution_host, ProcessExit};
use serde::Deserialize;

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
pub(crate) enum ModelReason {
  #[serde(rename = "NoReason")]
  Unset,
  #[serde(rename = "TerminateReason")]
  Terminate,
  #[serde(rename = "CustomReason")]
  Custom,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
pub(crate) enum ModelMode {
  Wired,
  Unwired,
}

/// The spec's `System` record, field for field.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct SystemState {
  mode: ModelMode,
  run_by_terminate: bool,
  terminate_actor_system: bool,
  run_by_shutdown_hook: bool,
  jvm_shutdown_hooks: bool,
  exit_process: bool,
  running_shutdown_hook: bool,
  exit_code: i64,
  wait_clock: bool,
  timeout_first: bool,
  config_rejected: bool,
  waits_for_actor: bool,
  actor_alive: bool,
  reason: ModelReason,
  terminated: bool,
  direct_terminated: bool,
  process_exited: bool,
  exited_code: i64,
  exited_before_termination: bool,
  run_done: bool,
  system_hook_registered: bool,
  user_hook_registered: bool,
  extension_accessed_after_termination: bool,
  shutdown_in_progress: bool,
  reentry_observed: bool,
  user_hook_cancelled_while_in_progress: bool,
  user_hook_admitted_while_in_progress: bool,
  discarded_user_hook_leaked: bool,
}

impl SystemState {
  /// Every compared field, under the spec's name, in the record's order.
  fn compared(&self) -> [(&'static str, String); 27] {
    [
      ("runByTerminate", self.run_by_terminate.to_string()),
      ("terminateActorSystem", self.terminate_actor_system.to_string()),
      ("runByShutdownHook", self.run_by_shutdown_hook.to_string()),
      ("jvmShutdownHooks", self.jvm_shutdown_hooks.to_string()),
      ("exitProcess", self.exit_process.to_string()),
      ("runningShutdownHook", self.running_shutdown_hook.to_string()),
      ("exitCode", self.exit_code.to_string()),
      ("waitClock", self.wait_clock.to_string()),
      ("timeoutFirst", self.timeout_first.to_string()),
      ("configRejected", self.config_rejected.to_string()),
      ("waitsForActor", self.waits_for_actor.to_string()),
      ("actorAlive", self.actor_alive.to_string()),
      ("reason", format!("{:?}", self.reason)),
      ("terminated", self.terminated.to_string()),
      ("directTerminated", self.direct_terminated.to_string()),
      ("processExited", self.process_exited.to_string()),
      ("exitedCode", self.exited_code.to_string()),
      ("exitedBeforeTermination", self.exited_before_termination.to_string()),
      ("runDone", self.run_done.to_string()),
      ("systemHookRegistered", self.system_hook_registered.to_string()),
      ("userHookRegistered", self.user_hook_registered.to_string()),
      ("extensionAccessedAfterTermination", self.extension_accessed_after_termination.to_string()),
      ("shutdownInProgress", self.shutdown_in_progress.to_string()),
      ("reentryObserved", self.reentry_observed.to_string()),
      ("userHookCancelledWhileInProgress", self.user_hook_cancelled_while_in_progress.to_string()),
      ("userHookAdmittedWhileInProgress", self.user_hook_admitted_while_in_progress.to_string()),
      ("discardedUserHookLeaked", self.discarded_user_hook_leaked.to_string()),
    ]
  }
}

#[derive(Deserialize)]
pub(crate) struct Step {
  action: String,
  system: SystemState,
}

/// The first field of the first step where the system departs from the model.
#[derive(Debug)]
pub(crate) struct Difference {
  pub(crate) step: usize,
  pub(crate) action: String,
  pub(crate) field: &'static str,
  pub(crate) expected: String,
  pub(crate) actual: String,
}

fn first_difference(step: usize, action: &str, model: &SystemState, actual: &SystemState) -> Option<Difference> {
  model
    .compared()
    .into_iter()
    .zip(actual.compared())
    .find(|(expected, observed)| expected.1 != observed.1)
    .map(|((field, expected), (_, actual))| Difference { step, action: String::from(action), field, expected, actual })
}

#[derive(Debug)]
pub(crate) struct CustomReason;

impl Reason for CustomReason {}

type HookFn = Box<dyn FnOnce() + Send + 'static>;

/// The platform's shutdown hook registry, which can refuse while the process
/// is shutting down and can discard the hooks it holds.
pub(crate) struct ReplayShutdownHooks {
  next_id: AtomicU64,
  in_progress: AtomicBool,
  adding_user_hook: AtomicBool,
  reenter_target: Mutex<Option<Weak<CoordinatedShutdown>>>,
  reentry_observed: AtomicBool,
  hooks: Mutex<BTreeMap<ShutdownHookId, HookFn>>,
  user_hooks: Mutex<BTreeSet<ShutdownHookId>>,
}

impl ReplayShutdownHooks {
  pub(crate) fn new() -> Self {
    Self {
      next_id: AtomicU64::new(1),
      in_progress: AtomicBool::new(false),
      adding_user_hook: AtomicBool::new(false),
      reenter_target: Mutex::new(None),
      reentry_observed: AtomicBool::new(false),
      hooks: Mutex::new(BTreeMap::new()),
      user_hooks: Mutex::new(BTreeSet::new()),
    }
  }

  /// Takes every registered hook out of the registry, to invoke them.
  pub(crate) fn take_all(&self) -> Vec<HookFn> {
    let hooks = take(&mut *self.hooks.lock().unwrap());
    hooks.into_values().collect()
  }

  /// Whether a hook the extension registered for itself, and one the replay
  /// registered, are in the registry.
  fn registered(&self) -> (bool, bool) {
    let user_hooks = self.user_hooks.lock().unwrap();
    let hooks = self.hooks.lock().unwrap();
    (hooks.keys().any(|id| !user_hooks.contains(id)), hooks.keys().any(|id| user_hooks.contains(id)))
  }

  fn add_user_hook(&self, co: &CoordinatedShutdown) -> Arc<dyn Cancellable> {
    self.adding_user_hook.store(true, Ordering::Release);
    let handle = co.add_cancellable_jvm_shutdown_hook(|| {});
    self.adding_user_hook.store(false, Ordering::Release);
    handle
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
    if self.adding_user_hook.load(Ordering::Acquire) {
      self.user_hooks.lock().unwrap().insert(id);
    }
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

/// Records the exit code and whether the system had terminated when it came.
#[derive(Default)]
pub(crate) struct RecordingExit {
  when_terminated: OnceLock<TerminationFuture>,
  exit: Mutex<Option<(i32, bool)>>,
}

impl ProcessExit for RecordingExit {
  fn exit(&self, exit_code: i32) {
    let terminated = self.when_terminated.get().is_some_and(TerminationFuture::is_completed);
    *self.exit.lock().unwrap() = Some((exit_code, terminated));
  }
}

pub(crate) struct ReplayBoundary {
  inner: ChannelBoundary,
  hooks: Arc<ReplayShutdownHooks>,
  exit: Arc<RecordingExit>,
}

impl ReplayBoundary {
  pub(crate) fn new(inner: ChannelBoundary, hooks: Arc<ReplayShutdownHooks>, exit: Arc<RecordingExit>) -> Self {
    Self { inner, hooks, exit }
  }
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

  fn monotonic_time(&self) -> Option<Duration> {
    self.inner.monotonic_time()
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

/// A system built from the first state of a run, and what the replay's own
/// calls returned so far.
struct Replay {
  settings: CoordinatedShutdownSettings,
  hooks_settings: ShutdownHooksSettings,
  hooks: Arc<ReplayShutdownHooks>,
  exit: Arc<RecordingExit>,
  system: ActorSystem,
  co: Arc<CoordinatedShutdown>,
  actor: ActorRef,
  waits_for_actor: bool,
  user_hook: Option<Arc<dyn Cancellable>>,
  direct_terminated: bool,
  extension_accessed_after_termination: bool,
  cancelled_while_in_progress: bool,
  admitted_while_in_progress: bool,
  discarded_hook_leaked: bool,
}

impl Replay {
  fn new(inner: ChannelBoundary, settings: CoordinatedShutdownSettings, first: &SystemState) -> Self {
    let hooks = Arc::new(ReplayShutdownHooks::new());
    let exit = Arc::new(RecordingExit::default());
    let hooks_settings = ShutdownHooksSettings::new(first.jvm_shutdown_hooks);
    let setup = ActorSystemSetup::empty().with_setup(settings.clone()).with_setup(hooks_settings);
    let boundary = Arc::new(ReplayBoundary::new(inner, Arc::clone(&hooks), Arc::clone(&exit)));
    let mut system = ActorSystem::with_setup("coordinatedShutdownSystem", boundary, setup);
    assert!(exit.when_terminated.set(system.when_terminated()).is_ok(), "the replay sets the future once");
    let co = system.register_extension(&CoordinatedShutdownId).expect("the extension is created");
    let actor = system.function_ref("watched", |_: Option<&ActorRef>, _: Message| {});
    let waits_for_actor = first.waits_for_actor
      && co.add_actor_termination_task("before-actor-system-terminate", "watched", &actor, None).is_ok();
    Self {
      settings,
      hooks_settings,
      hooks,
      exit,
      system,
      co,
      actor,
      waits_for_actor,
      user_hook: None,
      direct_terminated: false,
      extension_accessed_after_termination: false,
      cancelled_while_in_progress: false,
      admitted_while_in_progress: false,
      discarded_hook_leaked: false,
    }
  }

  fn take(&mut self, action: &str) {
    let in_progress = self.hooks.in_progress.load(Ordering::Acquire);
    match action {
      | "idle" => {},
      | action if action.starts_with("init") => {},
      | "terminate" | "terminateBugLeaksSystemHook" => {
        drop(self.system.terminate());
        self.system.run_until_idle();
        self.direct_terminated |=
          self.system.when_terminated().is_completed() && reason_of(&self.co) != ModelReason::Terminate;
      },
      | "runCustom" | "runCustomBugExitsWhenOff" | "runCustomBugExitsDuringHook" => drop(self.co.run(CustomReason)),
      | "stopActor" => self.system.stop(&self.actor),
      | "beginShutdownInProgress" => self.hooks.in_progress.store(true, Ordering::Release),
      | "endShutdownInProgress" => self.hooks.in_progress.store(false, Ordering::Release),
      | "addUserHook" | "addUserHookBugAdmitsDuringShutdownInProgress" => {
        let handle = self.hooks.add_user_hook(&self.co);
        if !handle.is_cancelled() {
          self.admitted_while_in_progress |= in_progress;
          self.user_hook = Some(handle);
        }
      },
      | "reenterAddUserHook" => {
        *self.hooks.reenter_target.lock().unwrap() = Some(Arc::downgrade(&self.co));
        let handle = self.hooks.add_user_hook(&self.co);
        *self.hooks.reenter_target.lock().unwrap() = None;
        if !handle.is_cancelled() {
          self.user_hook = Some(handle);
        }
      },
      | "cancelUserHook" | "cancelUserHookBugClearsDuringShutdownInProgress" => {
        if self.user_hook.as_ref().is_some_and(|handle| handle.cancel()) {
          self.cancelled_while_in_progress |= in_progress;
          self.user_hook = None;
        }
      },
      | "discardUserHook" | "discardUserHookBugLeavesRegistered" => {
        drop(self.hooks.take_all());
        self.user_hook = None;
        self.discarded_hook_leaked |= self.hooks.registered().1;
      },
      | "accessExtensionAfterTermination" | "accessExtensionBugReRegistersSystemHook" => {
        let terminated = self.system.when_terminated().is_completed();
        let accessed = self.system.register_extension(&CoordinatedShutdownId).is_ok();
        self.extension_accessed_after_termination |= terminated && accessed;
      },
      | action => panic!("unrecognized action {action}"),
    }
    self.system.run_until_idle();
  }

  fn observe(&self, running_shutdown_hook: bool) -> SystemState {
    let reason = reason_of(&self.co);
    // A run that has started answers its completion to a later call without
    // starting another.
    let run_done = reason != ModelReason::Unset && self.co.run(UnknownReason).is_completed();
    let terminated = self.system.when_terminated().is_completed();
    let exit = *self.exit.exit.lock().unwrap();
    let (system_hook_registered, user_hook_registered) = self.hooks.registered();
    let settings = &self.settings;
    SystemState {
      mode: ModelMode::Wired,
      run_by_terminate: settings.run_by_actor_system_terminate(),
      terminate_actor_system: settings.terminate_actor_system(None),
      run_by_shutdown_hook: settings.run_by_shutdown_hook(),
      jvm_shutdown_hooks: self.hooks_settings.jvm_shutdown_hooks(),
      exit_process: settings.exit_process(None),
      running_shutdown_hook,
      exit_code: i64::from(settings.exit_code(None)),
      wait_clock: execution_host().wait_time().is_some(),
      timeout_first: self.co.timeout("actor-system-terminate").is_ok_and(|timeout| timeout == Duration::ZERO),
      config_rejected: false,
      waits_for_actor: self.waits_for_actor,
      actor_alive: !self.actor.is_terminated(),
      reason,
      terminated,
      direct_terminated: self.direct_terminated,
      process_exited: exit.is_some(),
      exited_code: exit.map_or(0, |(code, _)| i64::from(code)),
      // The exit came before the termination the run went on to complete.
      exited_before_termination: terminated && exit.is_some_and(|(_, terminated_then)| !terminated_then),
      run_done,
      system_hook_registered,
      user_hook_registered,
      extension_accessed_after_termination: self.extension_accessed_after_termination,
      shutdown_in_progress: self.hooks.in_progress.load(Ordering::Acquire),
      reentry_observed: self.hooks.reentry_observed.load(Ordering::Acquire),
      user_hook_cancelled_while_in_progress: self.cancelled_while_in_progress,
      user_hook_admitted_while_in_progress: self.admitted_while_in_progress,
      discarded_user_hook_leaked: self.discarded_hook_leaked,
    }
  }
}

/// The state of a run whose configuration the settings refused: no system,
/// so the configuration fields are the ones the replay passed.
fn rejected(config: &CoordinatedShutdownConfig, jvm_shutdown_hooks: bool) -> SystemState {
  SystemState {
    mode: ModelMode::Wired,
    run_by_terminate: config.run_by_actor_system_terminate,
    terminate_actor_system: config.terminate_actor_system,
    run_by_shutdown_hook: config.run_by_shutdown_hook,
    jvm_shutdown_hooks,
    exit_process: config.exit_process,
    running_shutdown_hook: false,
    exit_code: i64::from(config.exit_code),
    wait_clock: execution_host().wait_time().is_some(),
    timeout_first: false,
    config_rejected: true,
    waits_for_actor: false,
    actor_alive: false,
    reason: ModelReason::Unset,
    terminated: false,
    direct_terminated: false,
    process_exited: false,
    exited_code: 0,
    exited_before_termination: false,
    run_done: false,
    system_hook_registered: false,
    user_hook_registered: false,
    extension_accessed_after_termination: false,
    shutdown_in_progress: false,
    reentry_observed: false,
    user_hook_cancelled_while_in_progress: false,
    user_hook_admitted_while_in_progress: false,
    discarded_user_hook_leaked: false,
  }
}

/// Replays `steps` on a system whose boundary forwards to `inner`, with
/// `running_shutdown_hook` whether this binary has invoked a system shutdown
/// hook, and returns the first difference.
pub(crate) fn replay(steps: &[Step], inner: ChannelBoundary, running_shutdown_hook: bool) -> Result<(), Difference> {
  let first = steps[0].system;
  let config = CoordinatedShutdownConfig {
    run_by_actor_system_terminate: first.run_by_terminate,
    terminate_actor_system: first.terminate_actor_system,
    run_by_shutdown_hook: first.run_by_shutdown_hook,
    exit_process: first.exit_process,
    exit_code: i32::try_from(first.exit_code).expect("model exit code fits i32"),
    ..CoordinatedShutdownConfig::default()
  };
  let mut replay =
    CoordinatedShutdownSettings::try_from(config.clone()).ok().map(|settings| Replay::new(inner, settings, &first));
  for (index, step) in steps.iter().enumerate() {
    let actual = match replay.as_mut() {
      | Some(replay) => {
        replay.take(&step.action);
        replay.observe(running_shutdown_hook)
      },
      | None => SystemState { running_shutdown_hook, ..rejected(&config, first.jvm_shutdown_hooks) },
    };
    if let Some(difference) = first_difference(index, &step.action, &step.system, &actual) {
      return Err(difference);
    }
  }
  Ok(())
}
