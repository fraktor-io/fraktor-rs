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

//! Replays runs of `specs/post_restart_supervision.qnt` on a parent and its
//! child (#739).
//!
//! The traces come from `tests/post_restart_supervision_traces.json`, written
//! by `scripts/quint_run_fixtures.py`; each state keeps the action that led to
//! it. The run's actions script the system: each `parentHandles(choice)` is
//! the next answer of the parent's decider (`Default` is the default decider,
//! `InlinePanic` panics in the decider), and each `runRecreate(ok, prePanics)`
//! says whether the next restart's `pre_restart` panics and its `post_restart`
//! fails. `receiveFailure` and `receiveUserMessage` are the inputs: the child
//! is told a message it fails on, or one it answers. The rest
//! (`handleResume`, `handleTerminate`) is the system's own work.
//!
//! The replay compares the model with the system before each input and at the
//! end of the run: the instances whose `pre_restart`, `post_restart`, and
//! final `post_stop` ran, the current instance (0 once the child has ended),
//! whether the child ran a user message, how many times it ended, and how many
//! times the parent's decider was asked. It also compares the parent's record
//! of the child's restart requests, sampled during `post_stop` for a child
//! that is about to be removed from that record.
//!
//! Replayed are the runs from `init` whose failures the parent decides at
//! once. Not replayed are the runs that leave a failure undecided while the
//! child goes on (`aCauselessResumeForAFatalInstanceOnlyUnsuspendsTest`; the
//! real parent decides each failure as it arrives), and the runs from
//! `initG2`, `initWithOldFailure`, and `initWithoutInstance`, whose starting
//! states this replay does not build.
//!
//! Each broken mode must first differ at the action and on the observation
//! that the mode changes.

use alloc::{collections::VecDeque, string::String, vec::Vec};
use core::sync::atomic::{AtomicUsize, Ordering};

use serde::{de::IgnoredAny, Deserialize};

use super::super::SharedTables;
use super::{system_guardian_deciding_with, with_catcher};
use crate::kernel::{
  actor::actor_ref::ActorRef,
  actor::actor_system::ActorSystem,
  actor::supervision::{Directive, FailureCause, SupervisorStrategy},
  actor::{Actor, ActorContext, Props},
  message::Message,
  sync::{Arc, Weak},
};

use crate::kernel::actor::supervision;
use crate::kernel::actor::supervision::ActorError;
use alloc::vec;
#[cfg(test)]
use std::sync::Mutex;
#[derive(Debug, Deserialize)]
struct Step {
  action: String,
  w: World,
}

#[derive(Debug, Deserialize)]
struct World {
  child: ModelChild,
  parent: ModelParent,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ModelChild {
  instance: i64,
  pre_hooks: Vec<i64>,
  post_hooks: Vec<i64>,
  stop_hooks: Vec<i64>,
  ran_user_message: bool,
  terminated: i64,
  restart_requests: u32,
}

#[derive(Debug, Deserialize)]
struct ModelParent {
  decisions: Vec<IgnoredAny>,
}

// Written by scripts/quint_run_fixtures.py. A mutant's fixture holds only
// some of the runs.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", default)]
#[derive(Default)]
struct Traces {
  the_default_parent_stops_the_installed_instance_test: Vec<Step>,
  custom_restart_uses_the_same_uid_and_skips_the_failed_instance_hook_test: Vec<Step>,
  retry_budget_exhaustion_stops_the_current_instance_test: Vec<Step>,
  fatal_survives_success_and_next_receive_failure_test: Vec<Step>,
  pre_restart_panic_does_not_set_fatal_test: Vec<Step>,
  inline_panic_resumes_fatal_child_with_the_child_failure_as_cause_test: Vec<Step>,
  caused_resume_for_a_nonfatal_instance_only_unsuspends_test: Vec<Step>,
}

impl Traces {
  fn load(text: &str) -> Self {
    itf::from_str(text).expect("decode the post restart supervision traces")
  }

  fn runs(self) -> Vec<(&'static str, Vec<Step>)> {
    [
      ("theDefaultParentStopsTheInstalledInstanceTest", self.the_default_parent_stops_the_installed_instance_test),
      (
        "customRestartUsesTheSameUidAndSkipsTheFailedInstanceHookTest",
        self.custom_restart_uses_the_same_uid_and_skips_the_failed_instance_hook_test,
      ),
      (
        "retryBudgetExhaustionStopsTheCurrentInstanceTest",
        self.retry_budget_exhaustion_stops_the_current_instance_test,
      ),
      ("fatalSurvivesSuccessAndNextReceiveFailureTest", self.fatal_survives_success_and_next_receive_failure_test),
      ("preRestartPanicDoesNotSetFatalTest", self.pre_restart_panic_does_not_set_fatal_test),
      (
        "inlinePanicResumesFatalChildWithTheChildFailureAsCauseTest",
        self.inline_panic_resumes_fatal_child_with_the_child_failure_as_cause_test,
      ),
      (
        "causedResumeForANonfatalInstanceOnlyUnsuspendsTest",
        self.caused_resume_for_a_nonfatal_instance_only_unsuspends_test,
      ),
    ]
    .into_iter()
    .filter(|(_, steps)| !steps.is_empty())
    .collect()
  }
}

/// What the replay compares.
struct Observed {
  instance: i64,
  pre_hooks: Vec<i64>,
  post_hooks: Vec<i64>,
  stop_hooks: Vec<i64>,
  ran_user_message: bool,
  terminated: i64,
  decisions: usize,
  restart_requests: Option<u32>,
}

#[derive(Debug, PartialEq, Eq)]
struct Rejection<'a> {
  index: usize,
  action: &'a str,
  difference: Difference,
}

#[derive(Debug, PartialEq, Eq)]
enum Difference {
  Instance(Values<i64>),
  PreHooks(Values<Vec<i64>>),
  PostHooks(Values<Vec<i64>>),
  StopHooks(Values<Vec<i64>>),
  RanUserMessage(Values<bool>),
  Terminated(Values<i64>),
  Decisions(Values<usize>),
  RestartRequests(Values<Option<u32>>),
}

#[derive(Debug, PartialEq, Eq)]
struct Values<T> {
  model: T,
  system: T,
}

impl<T: PartialEq> Values<T> {
  fn different(model: T, system: T) -> Option<Self> {
    (model != system).then_some(Self { model, system })
  }
}

impl Observed {
  fn of_model(world: &World) -> Self {
    let child = &world.child;
    Self {
      instance: child.instance,
      pre_hooks: child.pre_hooks.clone(),
      post_hooks: child.post_hooks.clone(),
      stop_hooks: child.stop_hooks.clone(),
      ran_user_message: child.ran_user_message,
      terminated: child.terminated,
      decisions: world.parent.decisions.len(),
      restart_requests: Some(child.restart_requests),
    }
  }

  fn first_difference(self, system: Self) -> Option<Difference> {
    Values::different(self.instance, system.instance)
      .map(Difference::Instance)
      .or_else(|| Values::different(self.pre_hooks, system.pre_hooks).map(Difference::PreHooks))
      .or_else(|| Values::different(self.post_hooks, system.post_hooks).map(Difference::PostHooks))
      .or_else(|| Values::different(self.stop_hooks, system.stop_hooks).map(Difference::StopHooks))
      .or_else(|| Values::different(self.ran_user_message, system.ran_user_message).map(Difference::RanUserMessage))
      .or_else(|| Values::different(self.terminated, system.terminated).map(Difference::Terminated))
      .or_else(|| Values::different(self.decisions, system.decisions).map(Difference::Decisions))
      .or_else(|| Values::different(self.restart_requests, system.restart_requests).map(Difference::RestartRequests))
  }
}

#[derive(Clone, Copy, Debug)]
enum Choice {
  Default,
  CustomRestart,
  CustomStop,
  InlinePanic,
}

/// What the run's actions script, and what the child and the parent record.
#[derive(Default)]
struct Script {
  choices: VecDeque<Choice>,
  // (ok, prePanics) of each restart, in order.
  restarts: VecDeque<(bool, bool)>,
  pre_hooks: Vec<i64>,
  post_hooks: Vec<i64>,
  stop_hooks: Vec<i64>,
  ran_user_message: bool,
  decisions: usize,
  restart_requests_at_stop: Option<u32>,
}

type Shared = Arc<Mutex<Script>>;

impl Script {
  fn of(run: &str, steps: &[Step]) -> Self {
    let mut script = Self::default();
    for step in steps {
      match step.action.as_str() {
        | "parentHandles(Default)" => script.choices.push_back(Choice::Default),
        | "parentHandles(CustomRestart)" => script.choices.push_back(Choice::CustomRestart),
        | "parentHandles(CustomStop)" => script.choices.push_back(Choice::CustomStop),
        | "parentHandles(InlinePanic)" => script.choices.push_back(Choice::InlinePanic),
        | "runRecreate(true, false)" => script.restarts.push_back((true, false)),
        | "runRecreate(false, false)" => script.restarts.push_back((false, false)),
        | "runRecreate(true, true)" => script.restarts.push_back((true, true)),
        | "init" | "receiveFailure" | "receiveUserMessage" | "handleResume" | "handleTerminate" => {},
        | other => panic!("{run}: the replay does not know the action {other}"),
      }
    }
    script
  }
}

fn is_input(action: &str) -> bool {
  matches!(action, "receiveFailure" | "receiveUserMessage")
}

/// The child of the model: fails on `fail`, answers `ping`, and records its
/// hooks by its instance number.
struct Child {
  instance: i64,
  shared: Shared,
  tables: Weak<SharedTables>,
  parent: ActorRef,
}

impl Actor for Child {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    assert!(message != "fail", "receive failed");
    self.shared.lock().unwrap().ran_user_message = true;
    Ok(())
  }

  fn pre_restart(
    &mut self,
    _context: &mut ActorContext<'_>,
    _reason: &supervision::FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    let panics = {
      let mut script = self.shared.lock().unwrap();
      script.pre_hooks.push(self.instance);
      script.restarts.front().is_some_and(|&(_, pre_panics)| pre_panics)
    };
    assert!(!panics, "pre_restart failed");
    Ok(())
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    let ok = {
      let mut script = self.shared.lock().unwrap();
      script.post_hooks.push(self.instance);
      script.restarts.pop_front().is_none_or(|(ok, _)| ok)
    };
    assert!(ok, "post_restart failed");
    Ok(())
  }

  fn post_stop_with_context(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    // The parent's child record is still present when the final hook runs.
    let requests =
      self.tables.upgrade().and_then(|tables| restart_requests(&tables, &self.parent, &context.self_ref()));
    let mut script = self.shared.lock().unwrap();
    script.stop_hooks.push(self.instance);
    script.restart_requests_at_stop = requests;
    Ok(())
  }
}

fn restart_requests(tables: &SharedTables, parent: &ActorRef, child: &ActorRef) -> Option<u32> {
  tables.with_parent_entry(parent, |entry| entry.child_record(child).map(|record| record.history.count())).flatten()
}

/// The strategy of the parent: its decider answers from the script.
fn scripted_strategy(shared: &Shared) -> SupervisorStrategy {
  let decider = {
    let shared = shared.clone();
    move |child: &ActorRef, failure: &FailureCause| {
      let choice = {
        let mut script = shared.lock().unwrap();
        script.decisions += 1;
        script.choices.pop_front()
      };
      match choice {
        | Some(Choice::Default) => SupervisorStrategy::default_decider(child, failure),
        | Some(Choice::CustomRestart) => Directive::Restart,
        | Some(Choice::CustomStop) | None => Directive::Stop,
        | Some(Choice::InlinePanic) => panic!("the decider panicked"),
      }
    }
  };
  SupervisorStrategy::one_for_one(3).with_decider(decider)
}

fn spawn_child(system: &ActorSystem, parent: &ActorRef, shared: &Shared, creations: &Arc<AtomicUsize>) -> ActorRef {
  system.downgrade().spawn_child(
    parent,
    Props::new({
      let (shared, creations) = (shared.clone(), creations.clone());
      let tables = system.executor_for_test().self_shared();
      let parent = parent.clone();
      move || Child {
        instance: i64::try_from(creations.fetch_add(1, Ordering::SeqCst) + 1).expect("a small instance number"),
        shared: shared.clone(),
        tables: tables.clone(),
        parent: parent.clone(),
      }
    }),
    Some("child"),
    SupervisorStrategy::default_strategy(),
  )
}

fn observe(
  system: &ActorSystem,
  parent: &ActorRef,
  child: &ActorRef,
  shared: &Shared,
  creations: &AtomicUsize,
) -> Observed {
  let terminated = system.is_actor_terminated(child);
  let requests = restart_requests(system.executor_for_test(), parent, child);
  let script = shared.lock().unwrap();
  Observed {
    instance: if terminated {
      0
    } else {
      i64::try_from(creations.load(Ordering::SeqCst)).expect("a small instance number")
    },
    pre_hooks: script.pre_hooks.clone(),
    post_hooks: script.post_hooks.clone(),
    stop_hooks: script.stop_hooks.clone(),
    ran_user_message: script.ran_user_message,
    terminated: i64::from(terminated),
    decisions: script.decisions,
    restart_requests: if terminated { script.restart_requests_at_stop } else { requests },
  }
}

/// Replays one run and returns the first observation that differs.
fn replay<'a>(run: &str, steps: &'a [Step]) -> Result<(), Rejection<'a>> {
  let mut system = with_catcher(run);
  let shared: Shared = Arc::new(Mutex::new(Script::of(run, steps)));
  let creations = Arc::new(AtomicUsize::new(0));
  // The guardian decides in the run of the child, so a decider that panics
  // is the model's `InlinePanic`.
  let parent = system_guardian_deciding_with(system.executor_for_test(), scripted_strategy(&shared));
  let child = spawn_child(&system, &parent, &shared, &creations);
  system.run_until_idle();

  for (index, step) in steps.iter().enumerate() {
    match step.action.as_str() {
      | "receiveFailure" => child.tell("fail", child.clone()),
      | "receiveUserMessage" => child.tell("ping", child.clone()),
      | "init"
      | "parentHandles(Default)"
      | "parentHandles(CustomRestart)"
      | "parentHandles(CustomStop)"
      | "parentHandles(InlinePanic)"
      | "runRecreate(true, false)"
      | "runRecreate(false, false)"
      | "runRecreate(true, true)"
      | "handleResume"
      | "handleTerminate" => {},
      | other => panic!("{run}: the replay does not know the action {other}"),
    }
    if is_input(&step.action) {
      system.run_until_idle();
    }
    if steps.get(index + 1).is_some_and(|next| !is_input(&next.action)) {
      continue;
    }
    let observed = observe(&system, &parent, &child, &shared, &creations);
    if let Some(difference) = Observed::of_model(&step.w).first_difference(observed) {
      return Err(Rejection { index, action: &step.action, difference });
    }
  }
  Ok(())
}

#[test]
fn post_restart_supervision_runs_replay_on_the_system() {
  let runs = Traces::load(include_str!("../../../../../bundle/tests/post_restart_supervision_traces.json")).runs();
  assert_eq!(runs.len(), 7, "every replayed run is in the fixture");
  for (run, steps) in runs {
    replay(run, &steps).unwrap_or_else(|rejection| panic!("{run}: {rejection:?}"));
  }
}

fn assert_rejects_mode(mode: &str, fixture: &str, expected: &[(&str, &Rejection<'_>)]) {
  let runs = Traces::load(fixture).runs();
  assert_eq!(runs.len(), expected.len(), "the fixture for {mode} has the expected runs");
  for ((run, steps), &(expected_run, expected_rejection)) in runs.into_iter().zip(expected) {
    assert_eq!(run, expected_run, "run in the fixture for {mode}");
    let Err(rejection) = replay(run, &steps) else {
      panic!("the system replays {run} in the broken mode {mode}");
    };
    assert_eq!(&rejection, expected_rejection, "{mode} in {run}");
  }
}

#[test]
fn post_restart_supervision_replay_rejects_each_broken_mode() {
  let extra_pre_restart = Rejection {
    index: 9,
    action: "runRecreate(true, false)",
    difference: Difference::PreHooks(Values { model: vec![1, 3], system: vec![1] }),
  };
  let fatal_restart = [("fatalSurvivesSuccessAndNextReceiveFailureTest", &extra_pre_restart)];
  assert_rejects_mode(
    "ClearsFatalOnSuccess",
    include_str!("../../../../../bundle/tests/post_restart_supervision_clears_fatal_traces.json"),
    &fatal_restart,
  );
  assert_rejects_mode(
    "OverwritesFatalOnFailure",
    include_str!("../../../../../bundle/tests/post_restart_supervision_overwrites_fatal_traces.json"),
    &fatal_restart,
  );
  assert_rejects_mode(
    "SkipsFinalHook",
    include_str!("../../../../../bundle/tests/post_restart_supervision_skips_final_hook_traces.json"),
    &[
      (
        "theDefaultParentStopsTheInstalledInstanceTest",
        &Rejection {
          index: 5,
          action: "handleTerminate",
          difference: Difference::StopHooks(Values { model: Vec::new(), system: vec![2] }),
        },
      ),
      (
        "retryBudgetExhaustionStopsTheCurrentInstanceTest",
        &Rejection {
          index: 9,
          action: "handleTerminate",
          difference: Difference::StopHooks(Values { model: Vec::new(), system: vec![4] }),
        },
      ),
    ],
  );
  assert_rejects_mode(
    "ResumesFatalWithoutRestart",
    include_str!("../../../../../bundle/tests/post_restart_supervision_resumes_fatal_without_restart_traces.json"),
    &[(
      "inlinePanicResumesFatalChildWithTheChildFailureAsCauseTest",
      &Rejection { index: 5, action: "handleResume", difference: Difference::Instance(Values { model: 2, system: 3 }) },
    )],
  );
  assert_rejects_mode(
    "OmitsRefusedRetry",
    include_str!("../../../../../bundle/tests/post_restart_supervision_omits_refused_retry_traces.json"),
    &[(
      "retryBudgetExhaustionStopsTheCurrentInstanceTest",
      &Rejection {
        index: 9,
        action: "handleTerminate",
        difference: Difference::RestartRequests(Values { model: Some(3), system: Some(4) }),
      },
    )],
  );
}
