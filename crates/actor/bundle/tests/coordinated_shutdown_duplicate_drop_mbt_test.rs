// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays the named runs and negative-control mutant of
//! `../kernel/specs/interface/coordinated_shutdown_duplicate_drop_contract.qnt` on a real `ActorSystem`
//! (#867).

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::coordinated_shutdown::{
  settings::{CoordinatedShutdownConfig, CoordinatedShutdownSettings},
  CoordinatedShutdown, CoordinatedShutdownId,
};
use fraktor_actor_kernel::kernel::actor::actor_system::{configuration::ShutdownHooksSettings, ActorSystem};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::executor::ShardBoundary;
use fraktor_actor_kernel::kernel::message::Envelope;
use fraktor_actor_port::shutdown_hook::{ShutdownHookError, ShutdownHookId, ShutdownHooks};
use serde::Deserialize;

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
enum ModelCandidateState {
  #[serde(rename = "Absent")]
  Absent,
  #[serde(rename = "Published")]
  Published,
  #[serde(rename = "Dropped")]
  Dropped,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
struct RaceState {
  jvm_shutdown_hooks: bool,
  run_by_shutdown_hook: bool,
  winner: ModelCandidateState,
  loser: ModelCandidateState,
  winner_system_hook_registered: bool,
  loser_system_hook_registered: bool,
  user_hook_registered: bool,
  system_hooks_added: i64,
  system_hooks_removed: i64,
  terminated: bool,
}

#[derive(Deserialize)]
struct Step {
  action: String,
  state: RaceState,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct Traces {
  duplicate_candidate_race_cancels_loser_hook_test: Vec<Step>,
  duplicate_candidate_race_preserves_user_hook_test: Vec<Step>,
  drop_published_without_termination_cancels_only_system_hook_test: Vec<Step>,
  hooks_disabled_skips_system_hook_registration_test: Vec<Step>,
  run_by_hook_off_skips_system_hook_registration_test: Vec<Step>,
}

#[derive(Debug, Eq, PartialEq)]
struct Observed {
  raced: bool,
  terminated: bool,
  user_hook_registered: bool,
  system_hooks_added: i64,
  system_hooks_removed: i64,
  active_hooks: usize,
}

#[derive(Debug)]
struct Difference {
  action: String,
  model: Observed,
  actual: Observed,
}

type HookFn = Box<dyn FnOnce() + Send + 'static>;

struct RacingShutdownHooks {
  next_id: AtomicU64,
  hooks: Mutex<BTreeMap<ShutdownHookId, HookFn>>,
  race_system: Mutex<Option<Arc<ActorSystem>>>,
  raced: AtomicBool,
  recording_user_hook: AtomicBool,
  user_hook_id: Mutex<Option<ShutdownHookId>>,
  system_hooks_added: AtomicUsize,
  system_hooks_removed: AtomicUsize,
}

impl RacingShutdownHooks {
  fn new() -> Self {
    Self {
      next_id: AtomicU64::new(1),
      hooks: Mutex::new(BTreeMap::new()),
      race_system: Mutex::new(None),
      raced: AtomicBool::new(false),
      recording_user_hook: AtomicBool::new(false),
      user_hook_id: Mutex::new(None),
      system_hooks_added: AtomicUsize::new(0),
      system_hooks_removed: AtomicUsize::new(0),
    }
  }

  fn register_pre_existing_user_hook(&self) {
    let id = ShutdownHookId::new(self.next_id.fetch_add(1, Ordering::AcqRel));
    self.hooks.lock().unwrap().insert(id, Box::new(|| {}));
    *self.user_hook_id.lock().unwrap() = Some(id);
  }

  fn active_hooks(&self) -> usize {
    self.hooks.lock().unwrap().len()
  }

  fn has_user_hook(&self) -> bool {
    self.user_hook_id.lock().unwrap().is_some()
  }
}

impl ShutdownHooks for RacingShutdownHooks {
  fn add_hook(&self, _name: &str, hook: HookFn) -> Result<ShutdownHookId, ShutdownHookError> {
    let id = ShutdownHookId::new(self.next_id.fetch_add(1, Ordering::AcqRel));
    self.hooks.lock().unwrap().insert(id, hook);
    if self.recording_user_hook.load(Ordering::Acquire) {
      *self.user_hook_id.lock().unwrap() = Some(id);
      return Ok(id);
    }
    self.system_hooks_added.fetch_add(1, Ordering::AcqRel);
    if !self.raced.load(Ordering::Acquire) {
      let target = self.race_system.lock().unwrap().take();
      if let Some(target) = target {
        self.raced.store(true, Ordering::Release);
        drop(target.terminate());
      }
    }
    Ok(id)
  }

  fn remove_hook(&self, id: ShutdownHookId) -> Result<bool, ShutdownHookError> {
    let removed = self.hooks.lock().unwrap().remove(&id).is_some();
    if removed {
      let mut user_slot = self.user_hook_id.lock().unwrap();
      if *user_slot == Some(id) {
        *user_slot = None;
      } else {
        self.system_hooks_removed.fetch_add(1, Ordering::AcqRel);
      }
    }
    Ok(removed)
  }
}

struct ReplayBoundary {
  inner: ChannelBoundary,
  hooks: Arc<RacingShutdownHooks>,
}

impl ShardBoundary for ReplayBoundary {
  fn shutdown_hooks(&self) -> Option<Arc<dyn ShutdownHooks>> {
    Some(Arc::clone(&self.hooks) as Arc<dyn ShutdownHooks>)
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

fn model_observed(state: &RaceState) -> Observed {
  let active_hooks = usize::from(state.winner_system_hook_registered)
    + usize::from(state.loser_system_hook_registered)
    + usize::from(state.user_hook_registered);
  Observed {
    raced: state.loser == ModelCandidateState::Dropped,
    terminated: state.terminated,
    user_hook_registered: state.user_hook_registered,
    system_hooks_added: state.system_hooks_added,
    system_hooks_removed: state.system_hooks_removed,
    active_hooks,
  }
}

fn observe(system: Option<&Arc<ActorSystem>>, hooks: &RacingShutdownHooks) -> Observed {
  Observed {
    raced: hooks.raced.load(Ordering::Acquire),
    terminated: system.is_some_and(|sys| sys.when_terminated().is_completed()),
    user_hook_registered: hooks.has_user_hook(),
    system_hooks_added: i64::try_from(hooks.system_hooks_added.load(Ordering::Acquire))
      .expect("added hook count fits i64"),
    system_hooks_removed: i64::try_from(hooks.system_hooks_removed.load(Ordering::Acquire))
      .expect("removed hook count fits i64"),
    active_hooks: hooks.active_hooks(),
  }
}

fn replay(steps: &[Step]) -> Result<(), Difference> {
  let first = steps[0].state;
  let config = CoordinatedShutdownConfig {
    run_by_shutdown_hook: first.run_by_shutdown_hook,
    ..CoordinatedShutdownConfig::default()
  };
  let settings = CoordinatedShutdownSettings::try_from(config).expect("valid shutdown settings");
  let hooks = Arc::new(RacingShutdownHooks::new());
  if first.user_hook_registered {
    hooks.register_pre_existing_user_hook();
  }
  let setup =
    ActorSystemSetup::empty().with_setup(settings).with_setup(ShutdownHooksSettings::new(first.jvm_shutdown_hooks));
  let boundary = Arc::new(ReplayBoundary { inner: ChannelBoundary::new(), hooks: Arc::clone(&hooks) });
  let mut system: Option<Arc<ActorSystem>> =
    Some(Arc::new(ActorSystem::with_setup("coordinatedShutdownDuplicateDrop", boundary, setup)));
  let mut co: Option<Arc<CoordinatedShutdown>> = None;

  for step in steps {
    match step.action.as_str() {
      | "initHooksOn" | "initHooksOnWithUserHook" | "initJvmHooksOff" | "initRunByHookOff" | "idle" => {},
      | "racePublish" => {
        let sys = system.as_ref().expect("system alive for racePublish");
        *hooks.race_system.lock().unwrap() = Some(Arc::clone(sys));
        drop(sys.terminate());
      },
      | "publishSingle" => {
        let sys = system.as_mut().expect("system alive for publishSingle");
        let exclusive = Arc::get_mut(sys).expect("single owner before race");
        let registered = exclusive.register_extension(&CoordinatedShutdownId).expect("extension created");
        co = Some(registered);
      },
      | "addUserHook" => {
        let published = co.as_ref().expect("published extension before addUserHook");
        hooks.recording_user_hook.store(true, Ordering::Release);
        published.add_jvm_shutdown_hook(|| {});
        hooks.recording_user_hook.store(false, Ordering::Release);
      },
      | "completeTermination" => {
        let sys = system.as_ref().expect("system alive for completeTermination");
        if !hooks.raced.load(Ordering::Acquire) {
          drop(sys.terminate());
        }
        sys.downgrade().run_until_idle();
      },
      | "dropPublishedWithoutTermination" => {
        let weak_co = co.as_ref().map(Arc::downgrade);
        drop(co.take());
        drop(system.take());
        assert!(
          weak_co.as_ref().is_some_and(|weak| weak.upgrade().is_none()),
          "CoordinatedShutdown must be released while registry retains surviving user hook"
        );
      },
      | action => panic!("unrecognized action {action}"),
    }

    let model = model_observed(&step.state);
    let actual = observe(system.as_ref(), &hooks);
    if actual != model {
      return Err(Difference { action: step.action.clone(), model, actual });
    }
  }
  Ok(())
}

#[test]
fn coordinated_shutdown_duplicate_drop_replays_positive_runs() {
  let traces: Traces = itf::from_str(include_str!("coordinated_shutdown_duplicate_drop_traces.json")).unwrap();
  for trace in [
    traces.duplicate_candidate_race_cancels_loser_hook_test,
    traces.duplicate_candidate_race_preserves_user_hook_test,
    traces.drop_published_without_termination_cancels_only_system_hook_test,
    traces.hooks_disabled_skips_system_hook_registration_test,
    traces.run_by_hook_off_skips_system_hook_registration_test,
  ] {
    assert!(!trace.is_empty());
    replay(&trace).unwrap();
  }
}

#[test]
fn coordinated_shutdown_duplicate_drop_rejects_missing_drop_cleanup_mutant() {
  let traces: Traces =
    itf::from_str(include_str!("coordinated_shutdown_duplicate_drop_no_drop_cleanup_traces.json")).unwrap();

  let race_diff = replay(&traces.duplicate_candidate_race_cancels_loser_hook_test).unwrap_err();
  assert_eq!(race_diff.action, "racePublish");
  assert_eq!(race_diff.model.system_hooks_removed, 0);
  assert_eq!(race_diff.actual.system_hooks_removed, 1);
  assert_eq!(race_diff.model.active_hooks, 2);
  assert_eq!(race_diff.actual.active_hooks, 1);

  let user_hook_diff = replay(&traces.duplicate_candidate_race_preserves_user_hook_test).unwrap_err();
  assert_eq!(user_hook_diff.action, "racePublish");
  assert_eq!(user_hook_diff.model.system_hooks_removed, 0);
  assert_eq!(user_hook_diff.actual.system_hooks_removed, 1);
  assert_eq!(user_hook_diff.model.active_hooks, 3);
  assert_eq!(user_hook_diff.actual.active_hooks, 2);
}
