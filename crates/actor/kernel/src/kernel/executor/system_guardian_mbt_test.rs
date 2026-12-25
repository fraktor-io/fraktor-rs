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

//! Real-path `quint-connect` MBT replaying `specs/impl/system_guardian_impl.qnt`
//! against a real [`Executor`] whose `/`, `/user`, and `/system` guardians run
//! as actors with mailboxes on `pekko.actor.internal-dispatcher` (#2446, #2543, #2656).

use alloc::{borrow::ToOwned, format, string::String, vec::Vec};
use core::cell::RefCell;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::rc::Rc;

use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig, TestConfig},
  Config as DriverConfig, Driver, Result as ReplayResult, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize, Deserializer};

use super::pooled_ticket_test::{executor_under, HeldPool};
use super::*;
use crate::kernel::actor::dead_letter::DeadLetter;
use crate::kernel::actor::system_guardian::{RegisterTerminationHook, TerminationHook, TerminationHookDone};
use crate::kernel::actor::UnhandledMessage;
use crate::kernel::dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID};
use crate::kernel::event::{EventClass, EventStream};
use crate::kernel::executor::FunctionBoundary;
use crate::kernel::tests::{ChannelBoundary, StdLockFactory};

const SPEC: &str = "../../crates/actor/kernel/specs/impl/system_guardian_impl.qnt";
const SEED: &str = "0x2446";

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct ModelState {
  phase: String,
  user_stopped: bool,
  hook_registered: bool,
  hook_notified: bool,
  function_ref: String,
  child_actor: String,
  ordinary_queued: usize,
  system_pending: bool,
  system_overtaken: bool,
  system_stopping: bool,
  system_stopped: bool,
  down: bool,
  late_function_ref_accepted: bool,
}

impl ModelState {
  fn diff(&self, real: &Self) -> String {
    let mut diffs = Vec::new();
    if self.user_stopped != real.user_stopped {
      diffs.push(format!("user_stopped={} (model {})", real.user_stopped, self.user_stopped));
    }
    if self.hook_notified != real.hook_notified {
      diffs.push(format!("hook_notified={} (model {})", real.hook_notified, self.hook_notified));
    }
    if self.function_ref != real.function_ref {
      diffs.push(format!("function_ref={} (model {})", real.function_ref, self.function_ref));
    }
    if self.child_actor != real.child_actor {
      diffs.push(format!("child_actor={} (model {})", real.child_actor, self.child_actor));
    }
    if self.system_overtaken != real.system_overtaken {
      diffs.push(format!("system_overtaken={} (model {})", real.system_overtaken, self.system_overtaken));
    }
    if self.system_stopped != real.system_stopped {
      diffs.push(format!("system_stopped={} (model {})", real.system_stopped, self.system_stopped));
    }
    if self.down != real.down {
      diffs.push(format!("down={} (model {})", real.down, self.down));
    }
    if self.late_function_ref_accepted != real.late_function_ref_accepted {
      diffs.push(format!(
        "late_function_ref_accepted={} (model {})",
        real.late_function_ref_accepted, self.late_function_ref_accepted
      ));
    }
    diffs.join(", ")
  }
}

/// Marker ordinary message sent to `/system` to verify `Terminate` overtakes it.
struct OrdinaryMarker;

enum HookOrder {
  Register,
  Answer,
}

struct HookActor {
  system_guardian: ActorRef,
  notified: Arc<AtomicBool>,
}

impl Actor for HookActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<TerminationHook>() {
      self.notified.store(true, Ordering::SeqCst);
    } else if let Some(order) = message.downcast_ref::<HookOrder>() {
      match order {
        | HookOrder::Register => context.tell(&self.system_guardian, RegisterTerminationHook),
        | HookOrder::Answer => context.tell(&self.system_guardian, TerminationHookDone),
      }
    }
    Ok(())
  }
}

struct ChildActor;

impl Actor for ChildActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

struct Scene {
  system: Arc<Executor>,
  pool: HeldPool,
  internal_pool: HeldPool,
  actor_pool: HeldPool,
  child: Option<ActorRef>,
  hook: Option<ActorRef>,
  hook_notified: Arc<AtomicBool>,
  function_ref: Option<Option<ActorRef>>,
  late_fn_accepted: bool,
  ordinary_unhandled: Arc<AtomicUsize>,
  ordinary_dead: Arc<AtomicUsize>,
  ordinary_queued: usize,
  user_stopped: bool,
  system_stopping: bool,
  system_overtaken: bool,
  has_child: bool,
}

impl Scene {
  fn new(has_child: bool) -> Self {
    let (pool, internal_pool, actor_pool) = (HeldPool::default(), HeldPool::default(), HeldPool::default());
    let dispatchers = Dispatchers::with_defaults()
      .with_executor(DEFAULT_DISPATCHER_ID, Arc::new(pool.clone()), Throughput::new(5))
      .with_executor(INTERNAL_DISPATCHER_ID, Arc::new(internal_pool.clone()), Throughput::new(5))
      .with_executor("actor", Arc::new(actor_pool.clone()), Throughput::new(5));
    let locks: Arc<dyn LockFactory> = Arc::new(StdLockFactory);
    let system = executor_under(None, "SystemGuardianMbt", &Arc::new(ChannelBoundary::new()), dispatchers, locks);

    let ordinary_unhandled = Arc::new(AtomicUsize::new(0));
    let ordinary_dead = Arc::new(AtomicUsize::new(0));
    let u = Arc::clone(&ordinary_unhandled);
    let d = Arc::clone(&ordinary_dead);
    let listener = next_actor_ref(
      system.root.with_child("mbt-events"),
      Arc::new(FunctionBoundary::new(Arc::new(move |_: &ActorRef, event: Message| {
        if let Some(unhandled) = event.downcast_ref::<UnhandledMessage>() {
          if unhandled.message().is::<OrdinaryMarker>() {
            u.fetch_add(1, Ordering::SeqCst);
          }
        } else if let Some(dead) = event.downcast_ref::<DeadLetter>() {
          if dead.message().is::<OrdinaryMarker>() {
            d.fetch_add(1, Ordering::SeqCst);
          }
        }
      }))),
    );
    let weak_system = WeakActorSystem::new(
      "SystemGuardianMbt".to_owned(),
      Arc::downgrade(&system),
      Arc::downgrade(&system.boundary),
      system.dead_letters_weak(),
      system.scheduler_weak(),
      system.default_task_executor_weak(),
    );
    let stream = EventStream::new(weak_system, false);
    stream.subscribe(Some(listener.clone()), EventClass::of::<UnhandledMessage>());
    stream.subscribe(Some(listener), EventClass::of::<DeadLetter>());
    system.set_dead_letter_bus(stream.downgrade());
    system.set_event_stream(stream);

    // Drain guardian startup (`Create` + `Watch`).
    while internal_pool.run_next() || pool.run_next() {}

    let child = if has_child {
      let actor = system.try_spawn_system_actor(Props::new(|| ChildActor).with_dispatcher("actor"), "child").unwrap();
      while internal_pool.run_next() || actor_pool.run_next() || pool.run_next() {}
      Some(actor)
    } else {
      None
    };

    Self {
      system,
      pool,
      internal_pool,
      actor_pool,
      child,
      hook: None,
      hook_notified: Arc::new(AtomicBool::new(false)),
      function_ref: None,
      late_fn_accepted: false,
      ordinary_unhandled,
      ordinary_dead,
      ordinary_queued: 0,
      user_stopped: false,
      system_stopping: false,
      system_overtaken: false,
      has_child,
    }
  }

  fn drain_guardians_and_default(&self) {
    while self.internal_pool.run_next() || self.pool.run_next() {}
  }

  fn register_hook(&mut self) {
    let sys_ref = self.system.system_guardian.clone();
    let notified = Arc::clone(&self.hook_notified);
    let hook = self
      .system
      .try_spawn_system_actor(
        Props::new(move || HookActor { system_guardian: sys_ref.clone(), notified: Arc::clone(&notified) }),
        "hookA",
      )
      .expect("spawn hookA");
    self.drain_guardians_and_default();
    hook.tell(HookOrder::Register, hook.no_sender());
    self.drain_guardians_and_default();
    self.ordinary_queued = 0;
    self.hook = Some(hook);
  }

  fn register_function_ref(&mut self) {
    let was_stopping = self.system_stopping;
    let res = catch_unwind(AssertUnwindSafe(|| Executor::lend(&self.system, |s| s.function_ref("fn", |_, _| {}))));
    match res {
      | Ok(fn_ref) => {
        if was_stopping {
          self.late_fn_accepted = true;
        }
        self.function_ref = Some(Some(fn_ref));
      },
      | Err(payload) => {
        assert_eq!(
          payload.downcast_ref::<String>().map(String::as_str),
          Some("cannot create children while terminating or terminated")
        );
        self.function_ref = Some(None);
      },
    }
  }

  fn queue_ordinary(&mut self) {
    self.system.system_guardian.tell(OrdinaryMarker, self.system.dead_letters.as_ref().clone());
    self.ordinary_queued += 1;
  }

  fn stop_user(&mut self) {
    let user = self.system.user_guardian().clone();
    Executor::lend(&self.system, |s| s.stop(&user));
    self.user_stopped = true;
    self.ordinary_queued = 0;
    if self.hook.is_some() {
      self.drain_guardians_and_default();
    } else {
      self.system_stopping = true;
      if self.has_child {
        self.drain_guardians_and_default();
      }
    }
  }

  fn stop_system(&mut self) {
    let sys = self.system.system_guardian.clone();
    Executor::lend(&self.system, |s| s.stop(&sys));
    self.system_stopping = true;
    self.hook = None;
    if self.has_child {
      self.drain_guardians_and_default();
    }
  }

  fn answer_hook(&mut self) {
    if let Some(hook) = self.hook.take() {
      hook.tell(HookOrder::Answer, hook.no_sender());
      self.system_stopping = true;
      self.ordinary_queued = 0;
      if self.has_child {
        self.drain_guardians_and_default();
      }
    }
  }

  fn stop_hook(&mut self) {
    if let Some(hook) = self.hook.take() {
      Executor::lend(&self.system, |s| s.stop(&hook));
      self.ordinary_queued = 0;
      if self.user_stopped {
        self.system_stopping = true;
        if self.has_child {
          self.drain_guardians_and_default();
        }
      } else {
        self.drain_guardians_and_default();
      }
    }
  }

  fn process_child_stop(&mut self) {
    while self.actor_pool.run_next() {}
  }

  fn process_system_mailbox(&mut self) {
    let unhandled_before = self.ordinary_unhandled.load(Ordering::SeqCst);
    let dead_before = self.ordinary_dead.load(Ordering::SeqCst);
    let queued = self.ordinary_queued;
    while self.internal_pool.run_next() || self.pool.run_next() || self.actor_pool.run_next() {}
    if queued > 0 {
      let unhandled_delta = self.ordinary_unhandled.load(Ordering::SeqCst) - unhandled_before;
      let dead_delta = self.ordinary_dead.load(Ordering::SeqCst) - dead_before;
      if unhandled_delta == 0 && dead_delta >= queued {
        self.system_overtaken = true;
      }
      self.ordinary_queued = 0;
    }
  }

  fn observe(&self) -> ModelState {
    let sys_stopped = self.system.system_guardian.mailbox_is_closed();
    let down = self.system.is_terminated() && self.system.termination_completed();
    let child_actor = match &self.child {
      | None => "Gone",
      | Some(actor) if !self.system.is_live(actor) => "Gone",
      | Some(_) if self.system_stopping => "Stopping",
      | Some(_) => "Running",
    };
    let function_ref = match &self.function_ref {
      | None => "Absent",
      | Some(None) => "Refused",
      | Some(Some(r)) if r.function_ref_state().is_some_and(|st| st.is_live()) => "Listed",
      | Some(Some(_)) => "Ended",
    };
    let phase = if self.system_stopping || sys_stopped {
      "Stopped"
    } else if self.user_stopped && self.hook.is_some() {
      "Terminating"
    } else {
      "Running"
    };
    ModelState {
      phase: phase.to_owned(),
      user_stopped: self.user_stopped,
      hook_registered: self.hook.is_some(),
      hook_notified: self.hook_notified.load(Ordering::SeqCst),
      function_ref: function_ref.to_owned(),
      child_actor: child_actor.to_owned(),
      ordinary_queued: self.ordinary_queued,
      system_pending: self.system_stopping && !sys_stopped,
      system_overtaken: self.system_overtaken,
      system_stopping: self.system_stopping,
      system_stopped: sys_stopped,
      down,
      late_function_ref_accepted: self.late_fn_accepted,
    }
  }
}

#[derive(Clone, Debug, Default)]
struct Trail(Rc<RefCell<Option<(String, String)>>>);

#[derive(Debug)]
struct Compared {
  model: Option<ModelState>,
  trail: Option<Trail>,
  action: Option<String>,
}

impl<'de> Deserialize<'de> for Compared {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
    ModelState::deserialize(deserializer).map(|model| Self { model: Some(model), trail: None, action: None })
  }
}

impl PartialEq for Compared {
  fn eq(&self, other: &Self) -> bool {
    let (model, real) = if self.trail.is_some() { (other, self) } else { (self, other) };
    if let (Some(m), Some(r), Some(trail)) = (&model.model, &real.model, &real.trail) {
      let diff = m.diff(r);
      if !diff.is_empty() {
        let mut slot = trail.0.borrow_mut();
        if slot.is_none() {
          *slot = Some((real.action.clone().unwrap_or_default(), diff));
        }
      }
    }
    true
  }
}

struct Replay {
  scene: Option<Scene>,
  trail: Trail,
  last_action: String,
}

fn pick<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> T {
  let value = step.nondet_pick(name).unwrap_or_else(|| panic!("{} missing `{name}`", step.action_taken()));
  T::deserialize(value.clone()).expect("decode nondet pick")
}

impl ReplayDriver for Replay {
  type State = Compared;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig { state: &["now"], nondet: &["input"] })
  }

  fn step(&mut self, step: &dyn StepView) -> ReplayResult {
    self.last_action = step.action_taken().to_owned();
    match step.action_taken() {
      | "Init" => {
        let has_child = pick::<bool>(step, "hasChild");
        self.scene = Some(Scene::new(has_child));
      },
      | "RegisterHook" => self.scene.as_mut().unwrap().register_hook(),
      | "RegisterFunctionRef" => self.scene.as_mut().unwrap().register_function_ref(),
      | "QueueOrdinary" => self.scene.as_mut().unwrap().queue_ordinary(),
      | "StopUser" => self.scene.as_mut().unwrap().stop_user(),
      | "StopSystem" => self.scene.as_mut().unwrap().stop_system(),
      | "AnswerHook" => self.scene.as_mut().unwrap().answer_hook(),
      | "StopHook" => self.scene.as_mut().unwrap().stop_hook(),
      | "ProcessChildStop" => self.scene.as_mut().unwrap().process_child_stop(),
      | "ProcessSystemMailbox" => self.scene.as_mut().unwrap().process_system_mailbox(),
      | "Idle" => {},
      | other => panic!("unexpected system_guardian_impl action: {other}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> ReplayResult<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for Replay {
  type State = Compared;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> ReplayResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Replay> for Compared {
  fn from_driver(replay: &Replay) -> ReplayResult<Self> {
    Ok(Self {
      model: replay.scene.as_ref().map(Scene::observe),
      trail: Some(replay.trail.clone()),
      action: Some(replay.last_action.clone()),
    })
  }
}

fn replay_named(run: &str) -> Option<(String, String)> {
  let trail = Trail::default();
  let replay = Replay { scene: None, trail: trail.clone(), last_action: String::new() };
  let config = Config {
    test_name: format!("system_guardian_impl::{run}"),
    gen_config: TestConfig {
      spec: SPEC.to_owned(),
      main: Some("system_guardian_impl".to_owned()),
      test: run.to_owned(),
      max_samples: Some(1),
      seed: SEED.to_owned(),
    },
  };
  {
    if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, replay)
    } else {
      run_test(replay, config)
    }
  }
  .unwrap_or_else(|err| panic!("system_guardian_impl::{run} failed: {err:#}"));
  let diff = trail.0.borrow().clone();
  diff
}

#[test]
#[ignore = "quint-connect MBT"]
fn system_guardian_matches_quint_spec() {
  for run in [
    "stopOfAnEmptyUserGuardianEndsTheSystemTest",
    "stopOfAnEmptySystemGuardianEndsTheSystemTest",
    "functionThatComesAfterTheStopIsRefusedTest",
    "functionRefClosesBeforeSystemEndsTest",
    "hooksDelayStopUntilAllDoneTest",
    "systemMessageOvertakesOrdinaryInGuardianMailboxTest",
  ] {
    assert_eq!(replay_named(run), None, "{run} diverged from real system");
  }

  let trail = Trail::default();
  let replay = Replay { scene: None, trail: trail.clone(), last_action: String::new() };
  let config = Config {
    test_name: "system_guardian_impl::walks".to_owned(),
    gen_config: RunConfig {
      spec: SPEC.to_owned(),
      main: Some("system_guardian_impl".to_owned()),
      init: None,
      step: None,
      max_samples: Some(64),
      max_steps: Some(10),
      seed: SEED.to_owned(),
    },
  };
  {
    if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, replay)
    } else {
      run_test(replay, config)
    }
  }
  .unwrap_or_else(|err| panic!("system_guardian_impl walks failed: {err:#}"));
  assert_eq!(trail.0.borrow().clone(), None, "random walks diverged");
}

#[test]
#[ignore = "quint-connect MBT"]
fn system_guardian_rejects_mutants() {
  for (run, expected_action, expected_fragment) in [
    ("bugLateFunctionRefAcceptedTest", "RegisterFunctionRef", "function_ref=Refused (model Listed)"),
    ("bugHookNotNotifiedTest", "StopUser", "hook_notified=true (model false)"),
    ("bugSystemStopsWhileHookPendingTest", "StopUser", "down=false (model true)"),
    ("bugOrdinaryOvertakesSystemMessageTest", "ProcessSystemMailbox", "system_overtaken=true (model false)"),
  ] {
    let (action, diff) = replay_named(run).unwrap_or_else(|| panic!("{run} must diverge from real system"));
    assert_eq!(action, expected_action, "{run} diverged at {action}: {diff}");
    assert!(diff.contains(expected_fragment), "{run} diff did not contain `{expected_fragment}`: {diff}");
  }
}
