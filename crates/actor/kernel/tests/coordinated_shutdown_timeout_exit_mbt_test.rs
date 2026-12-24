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

//! Replays the timeout exit runs of `specs/coordinated_shutdown_system.qnt`
//! on an actor system, on a host with a wait clock and on one without (#144).
//!
//! The binary links its own host, whose wait clock each replay switches on or
//! off before it creates its system; the replays hold one lock, so no other
//! replay reads the clock meanwhile.

use std::any::Any;
use std::collections::hash_map::RandomState;
use std::collections::{BTreeSet, VecDeque};
use std::hash::{BuildHasher, Hasher};
use std::panic::{self, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::coordinated_shutdown::{
  CoordinatedShutdownConfig, CoordinatedShutdownId, CoordinatedShutdownSettings, Reason, ShutdownPhaseConfig,
  UnknownReason,
};
use fraktor_actor_kernel::kernel::actor::actor_system::{
  configuration::ShutdownHooksSettings, termination::TerminationFuture, ActorSystem,
};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::executor::ShardBoundary;
use fraktor_actor_kernel::kernel::message::{Envelope, Message};
use fraktor_actor_port::shutdown_hook::{ShutdownHookError, ShutdownHookId, ShutdownHooks};
use fraktor_actor_port::thread::{NoThread, ThreadSpawner};
use fraktor_actor_port::{
  define_execution_host, DeadlineDecision, DeadlineJob, DeadlineTimer, ExecutionHost, PanicPayload, ProcessExit,
};
use serde::Deserialize;

/// A host whose wait clock a replay switches on or off explicitly.
struct ReplayHost {
  wait_clock: AtomicBool,
  /// Whether the logger's ask of the system being created may still reserve
  /// its deadline.
  logger_ask: AtomicBool,
}

static HOST: ReplayHost = ReplayHost { wait_clock: AtomicBool::new(true), logger_ask: AtomicBool::new(false) };
static NEXT_CONTEXT: AtomicUsize = AtomicUsize::new(1);
static WAIT_CLOCK_ORIGIN: OnceLock<Instant> = OnceLock::new();
static REPLAYS: Mutex<()> = Mutex::new(());
const TERMINATE_PHASE: &str = "actor-system-terminate";

thread_local! {
  static CONTEXT: usize = NEXT_CONTEXT.fetch_add(1, Ordering::Relaxed);
}

impl ExecutionHost for ReplayHost {
  fn catch(&self, body: &mut dyn FnMut()) -> Result<(), PanicPayload> {
    panic::catch_unwind(AssertUnwindSafe(body))
  }

  fn resume(&self, payload: PanicPayload) -> ! {
    panic::resume_unwind(payload)
  }

  fn context_id(&self) -> Option<usize> {
    Some(CONTEXT.with(|id| *id))
  }

  fn wait_time(&self) -> Option<Duration> {
    self.wait_clock.load(Ordering::Acquire).then(|| WAIT_CLOCK_ORIGIN.get_or_init(Instant::now).elapsed())
  }

  fn random_u64(&self) -> u64 {
    RandomState::new().build_hasher().finish()
  }
}

impl DeadlineTimer for ReplayHost {
  /// A system asks its logger once with a timeout while it is created, which
  /// reserves a deadline when the ask starts (#2408). The logger answers, so
  /// that deadline never comes. Nothing else in a replay may reserve one.
  fn schedule_after(&self, _delay: Duration, _decide: DeadlineDecision) -> DeadlineJob {
    assert!(
      self.logger_ask.swap(false, Ordering::AcqRel),
      "the timeout exit replays schedule no ask deadline but the starting logger's"
    );
    Box::new(|| {})
  }
}

define_execution_host!(HOST, deadlines);

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum ModelReason {
  #[serde(rename = "NoReason")]
  Unset,
  #[serde(rename = "CustomReason")]
  Custom,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum ModelMode {
  Wired,
}

/// The spec's `System` record, field for field; a field the spec adds fails
/// the replay until it is observed here.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Model {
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

impl Model {
  /// Every field but `mode`, which names the implementation the model
  /// describes, under the spec's name and in the record's order.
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
struct Step {
  action: String,
  system: Model,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Traces {
  // The timeout waiter exists only with `blocking-api`.
  #[cfg(feature = "blocking-api")]
  #[serde(default)]
  exit_process_on_phase_timeout_test: Vec<Step>,
  exit_process_waits_without_wait_clock_test: Vec<Step>,
}

/// The first field of the first step where the system departs from the model.
type Difference = (usize, String, &'static str, String, String);

#[derive(Debug)]
struct CustomReason;

impl Reason for CustomReason {}

/// The platform's shutdown hook registry; the replay registers no hook of
/// its own, so every hook in it is the one the extension registered.
#[derive(Default)]
struct ReplayShutdownHooks {
  next_id: AtomicU64,
  hooks: Mutex<BTreeSet<ShutdownHookId>>,
}

impl ShutdownHooks for ReplayShutdownHooks {
  fn add_hook(
    &self,
    _name: &str,
    _hook: Box<dyn FnOnce() + Send + 'static>,
  ) -> Result<ShutdownHookId, ShutdownHookError> {
    let id = ShutdownHookId::new(self.next_id.fetch_add(1, Ordering::AcqRel) + 1);
    self.hooks.lock().unwrap().insert(id);
    Ok(id)
  }

  fn remove_hook(&self, id: ShutdownHookId) -> Result<bool, ShutdownHookError> {
    Ok(self.hooks.lock().unwrap().remove(&id))
  }
}

/// Records the exit code and whether the system had terminated when it came.
#[derive(Default)]
struct OrderedProcessExit {
  when_terminated: OnceLock<TerminationFuture>,
  exit: Mutex<Option<(i32, bool)>>,
}

impl ProcessExit for OrderedProcessExit {
  fn exit(&self, exit_code: i32) {
    let terminated = self.when_terminated.get().is_some_and(TerminationFuture::is_completed);
    *self.exit.lock().unwrap() = Some((exit_code, !terminated));
  }
}

/// Runs each thread's task on the caller, before the caller goes on.
struct InlineThreads;

impl ThreadSpawner for InlineThreads {
  fn spawn(&self, _name: &str, task: Box<dyn FnOnce() + Send>) -> Result<(), NoThread> {
    task();
    Ok(())
  }
}

struct ReplayBoundary {
  queue: Mutex<VecDeque<Envelope>>,
  hooks: Arc<ReplayShutdownHooks>,
  exit: Arc<OrderedProcessExit>,
}

impl ShardBoundary for ReplayBoundary {
  fn thread_spawner(&self) -> Option<Arc<dyn ThreadSpawner>> {
    Some(Arc::new(InlineThreads))
  }

  fn shutdown_hooks(&self) -> Option<Arc<dyn ShutdownHooks>> {
    Some(Arc::clone(&self.hooks) as Arc<dyn ShutdownHooks>)
  }

  fn process_exit(&self) -> Option<Arc<dyn ProcessExit>> {
    Some(Arc::clone(&self.exit) as Arc<dyn ProcessExit>)
  }

  fn post(&self, envelope: Envelope) {
    self.queue.lock().unwrap().push_back(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    self.queue.lock().unwrap().pop_front()
  }

  fn poll_within(&self, _max: Duration) -> Option<Envelope> {
    self.poll()
  }

  fn has_pending(&self) -> bool {
    !self.queue.lock().unwrap().is_empty()
  }

  fn close(&self) {
    self.queue.lock().unwrap().clear();
  }
}

/// Replays a run with the host's wait clock set as the model's, and returns
/// the first field of the first step whose state departs from the model.
fn replay(steps: &[Step]) -> Result<(), Difference> {
  let first = steps[0].system;
  HOST.wait_clock.store(first.wait_clock, Ordering::Release);
  let mut config = CoordinatedShutdownConfig {
    exit_process: true,
    exit_code: i32::try_from(first.exit_code).unwrap(),
    ..CoordinatedShutdownConfig::default()
  };
  if first.timeout_first {
    let phase = ShutdownPhaseConfig {
      depends_on: BTreeSet::new(),
      timeout: Some(Duration::ZERO),
      recover: Some(true),
      enabled: Some(true),
    };
    config.phases.insert(String::from(TERMINATE_PHASE), phase);
  }
  let settings = CoordinatedShutdownSettings::try_from(config).unwrap();
  let hooks_settings = ShutdownHooksSettings::new(first.jvm_shutdown_hooks);
  let hooks = Arc::new(ReplayShutdownHooks::default());
  let exit = Arc::new(OrderedProcessExit::default());
  let boundary =
    ReplayBoundary { queue: Mutex::new(VecDeque::new()), hooks: Arc::clone(&hooks), exit: Arc::clone(&exit) };
  let setup = ActorSystemSetup::empty().with_setup(settings.clone()).with_setup(hooks_settings);
  HOST.logger_ask.store(true, Ordering::Release);
  let mut system = ActorSystem::with_setup("timeoutExitReplay", Arc::new(boundary), setup);
  HOST.logger_ask.store(false, Ordering::Release);
  assert!(exit.when_terminated.set(system.when_terminated()).is_ok());
  let co = system.register_extension(&CoordinatedShutdownId).unwrap();
  let actor = system.function_ref("watched", |_: Option<&ActorRef>, _: Message| {});
  for (index, step) in steps.iter().enumerate() {
    match step.action.as_str() {
      | "runCustom" => drop(co.run(CustomReason)),
      | action if action.starts_with("init") => {},
      | action => panic!("unrecognized action {action}"),
    }
    system.run_until_idle();
    let recorded = *exit.exit.lock().unwrap();
    let reason = match co.shutdown_reason() {
      | None => ModelReason::Unset,
      | Some(reason) if (&*reason as &dyn Any).is::<CustomReason>() => ModelReason::Custom,
      | Some(reason) => panic!("the replay starts no run with {reason:?}"),
    };
    let actual = Model {
      mode: ModelMode::Wired,
      run_by_terminate: settings.run_by_actor_system_terminate(),
      terminate_actor_system: settings.terminate_actor_system(None),
      run_by_shutdown_hook: settings.run_by_shutdown_hook(),
      jvm_shutdown_hooks: hooks_settings.jvm_shutdown_hooks(),
      exit_process: settings.exit_process(None),
      // This binary invokes no system shutdown hook.
      running_shutdown_hook: false,
      exit_code: i64::from(settings.exit_code(None)),
      wait_clock: HOST.wait_time().is_some(),
      timeout_first: co.timeout(TERMINATE_PHASE).is_ok_and(|timeout| timeout == Duration::ZERO),
      config_rejected: false,
      // The replay adds no actor termination task.
      waits_for_actor: false,
      actor_alive: !actor.is_terminated(),
      reason,
      terminated: system.when_terminated().is_completed(),
      // The replay never terminates the system directly.
      direct_terminated: false,
      process_exited: recorded.is_some(),
      exited_code: recorded.map_or(0, |(code, _)| i64::from(code)),
      exited_before_termination: recorded.is_some_and(|(_, before)| before),
      run_done: reason != ModelReason::Unset && co.run(UnknownReason).is_completed(),
      system_hook_registered: !hooks.hooks.lock().unwrap().is_empty(),
      // The replay registers no user hook, reaches no extension after
      // termination, and never reports the process shutting down.
      user_hook_registered: false,
      extension_accessed_after_termination: false,
      shutdown_in_progress: false,
      reentry_observed: false,
      user_hook_cancelled_while_in_progress: false,
      user_hook_admitted_while_in_progress: false,
      discarded_user_hook_leaked: false,
    };
    let differing =
      step.system.compared().into_iter().zip(actual.compared()).find(|(model, observed)| model.1 != observed.1);
    if let Some(((field, expected), (_, observed))) = differing {
      return Err((index, step.action.clone(), field, expected, observed));
    }
  }
  Ok(())
}

#[test]
fn timeout_exit_replays_with_and_without_a_wait_clock() {
  let _replays = REPLAYS.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
  let traces: Traces =
    itf::from_str(include_str!("../../bundle/tests/coordinated_shutdown_system_traces.json")).unwrap();
  #[cfg(feature = "blocking-api")]
  replay(&traces.exit_process_on_phase_timeout_test).unwrap();
  replay(&traces.exit_process_waits_without_wait_clock_test).unwrap();
}

#[test]
fn timeout_exit_replay_rejects_a_waiter_that_ignores_the_wait_clock() {
  let _replays = REPLAYS.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
  let traces: Traces =
    itf::from_str(include_str!("../../bundle/tests/coordinated_shutdown_system_ignores_wait_clock_traces.json"))
      .unwrap();
  let difference = replay(&traces.exit_process_waits_without_wait_clock_test).unwrap_err();
  assert_eq!(
    difference,
    (1, String::from("runCustom"), "exitedBeforeTermination", String::from("true"), String::from("false")),
    "the mutant's waiter exits before termination without a wait clock; the system's does not"
  );
}
