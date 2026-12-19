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

//! Replays runs of `specs/restart_pending_child.qnt` on a parent whose restart
//! waits for its one live child (#1413).
//!
//! The traces come from `tests/restart_pending_child_traces.json`, written by
//! `xtask quint-fixtures restart_pending_child`. `failParent` fails the parent
//! and runs one mailbox task at a time until its restart waits for the child,
//! whose `Terminate` stays queued. `sendProbe` tells the parent a probe and,
//! once the child has gone, runs the system until idle. `stopParent` asks the
//! waiting parent to stop, and `releaseChild` runs the system until idle.
//! After every step the replay compares the model with the system.

use alloc::{string::String, vec::Vec};
use core::sync::atomic::{AtomicI64, Ordering};
#[cfg(test)]
use std::sync::Mutex;

use serde::Deserialize;

use super::{dead_letters_of, entries, run_one_task, with_catcher};
use crate::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::ActorSystem,
    supervision::{ActorError, FailureCause, SupervisorStrategy},
    Actor, ActorContext, Props,
  },
  message::Message,
  sync::Arc,
};

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
enum Phase {
  Running,
  PendingRestart,
  Stopped,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
enum Action {
  Init,
  FailParent,
  SendProbe,
  StopParent,
  ReleaseChild,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct World {
  phase: Phase,
  child_alive: bool,
  instances: i64,
  post_restarts: i64,
  to_failed: i64,
  to_replacement: i64,
  dead_probes: i64,
}

#[derive(Debug, Deserialize)]
struct Step {
  action: Action,
  w: World,
}

// A mutant's fixture holds only the run it changes.
#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct Traces {
  replacement_starts_once_after_the_held_child_test: Vec<Step>,
  stop_while_the_restart_is_pending_starts_no_replacement_test: Vec<Step>,
}

impl Traces {
  fn load(text: &str) -> Vec<(&'static str, Vec<Step>)> {
    let traces: Self = itf::from_str(text).expect("decode the restart pending child traces");
    [
      ("replacementStartsOnceAfterTheHeldChildTest", traces.replacement_starts_once_after_the_held_child_test),
      (
        "stopWhileTheRestartIsPendingStartsNoReplacementTest",
        traces.stop_while_the_restart_is_pending_starts_no_replacement_test,
      ),
    ]
    .into_iter()
    .filter(|(_, steps)| !steps.is_empty())
    .collect()
  }
}

#[derive(Default)]
struct Record {
  post_restarts: i64,
  to_failed: i64,
  to_replacement: i64,
}

// Fails on `boom` and counts each probe by the instance that took it. The
// first instance is the one that fails.
struct Parent {
  instance: i64,
  record: Arc<Mutex<Record>>,
}

impl Actor for Parent {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    assert!(message != "boom", "the parent fails");
    let mut record = self.record.lock().unwrap();
    if self.instance == 1 {
      record.to_failed += 1;
    } else {
      record.to_replacement += 1;
    }
    Ok(())
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    self.record.lock().unwrap().post_restarts += 1;
    Ok(())
  }
}

struct Replay {
  system: ActorSystem,
  parent: ActorRef,
  child: ActorRef,
  instances: Arc<AtomicI64>,
  record: Arc<Mutex<Record>>,
  dead: Arc<Mutex<Vec<String>>>,
}

impl Replay {
  fn new(run: &str) -> Self {
    let mut system = with_catcher(run);
    let dead = dead_letters_of(&mut system);
    let instances = Arc::new(AtomicI64::new(0));
    let record = Arc::new(Mutex::new(Record::default()));
    let guardian = system.actor_of(Props::empty());
    let props = Props::new({
      let (instances, record) = (Arc::clone(&instances), Arc::clone(&record));
      move || Parent { instance: instances.fetch_add(1, Ordering::SeqCst) + 1, record: Arc::clone(&record) }
    });
    let spawner = system.downgrade();
    let parent = spawner.spawn_child(&guardian, props, Some("parent"), SupervisorStrategy::default_strategy());
    let child = spawner.spawn_child(&parent, Props::empty(), Some("child"), SupervisorStrategy::default_strategy());
    system.run_until_idle();
    Self { system, parent, child, instances, record, dead }
  }

  fn restart_is_pending(&self) -> bool {
    self.system.executor_for_test().with_parent_entry(&self.parent, |entry| entry.waits_for_children()) == Some(true)
  }

  fn hold_the_child_until_the_restart_is_pending(&mut self) {
    for _ in 0..16 {
      if self.restart_is_pending() || !run_one_task(&self.system) {
        return;
      }
    }
  }

  fn apply(&mut self, action: Action) {
    match action {
      | Action::Init => {},
      | Action::FailParent => {
        self.parent.tell("boom", self.parent.clone());
        self.hold_the_child_until_the_restart_is_pending();
      },
      | Action::SendProbe => {
        self.parent.tell("probe", self.parent.clone());
        if self.system.is_actor_terminated(&self.child) {
          self.system.run_until_idle();
        }
      },
      | Action::StopParent => self.system.stop(&self.parent),
      | Action::ReleaseChild => self.system.run_until_idle(),
    }
  }

  fn observe(&self) -> World {
    let phase = if self.system.is_actor_terminated(&self.parent) {
      Phase::Stopped
    } else if self.restart_is_pending() {
      Phase::PendingRestart
    } else {
      Phase::Running
    };
    let record = self.record.lock().unwrap();
    let dead_probes = entries(&self.dead).iter().filter(|letter| letter.as_str() == "probe").count();
    World {
      phase,
      child_alive: !self.system.is_actor_terminated(&self.child),
      instances: self.instances.load(Ordering::SeqCst),
      post_restarts: record.post_restarts,
      to_failed: record.to_failed,
      to_replacement: record.to_replacement,
      dead_probes: i64::try_from(dead_probes).expect("a small count"),
    }
  }
}

#[derive(Debug, PartialEq, Eq)]
struct Diverged {
  run: &'static str,
  index: usize,
  action: Action,
  model: World,
  system: World,
}

fn replay(run: &'static str, steps: &[Step]) -> Option<Diverged> {
  let mut replay = Replay::new(run);
  for (index, step) in steps.iter().enumerate() {
    replay.apply(step.action);
    let system = replay.observe();
    if system != step.w {
      return Some(Diverged { run, index, action: step.action, model: step.w, system });
    }
  }
  None
}

fn only_divergence(fixture: &str) -> Diverged {
  let mut runs = Traces::load(fixture);
  assert_eq!(runs.len(), 1, "a mutant's fixture holds one run");
  let (run, steps) = runs.remove(0);
  replay(run, &steps).expect("the system departs from the broken model")
}

#[test]
fn restart_pending_child_runs_replay_on_the_system() {
  let runs = Traces::load(include_str!("../../../../../fraktor-actor/tests/restart_pending_child_traces.json"));
  assert_eq!(runs.len(), 2, "every run is in the fixture");
  for (run, steps) in runs {
    assert_eq!(replay(run, &steps), None, "{run}");
  }
}

#[test]
fn restart_pending_child_replay_rejects_each_broken_mode() {
  let early = only_divergence(include_str!(
    "../../../../../fraktor-actor/tests/restart_pending_child_early_replacement_traces.json"
  ));
  assert_eq!(
    (early.run, early.index, early.action, early.model.instances, early.system.instances),
    ("replacementStartsOnceAfterTheHeldChildTest", 1, Action::FailParent, 2, 1)
  );

  let double = only_divergence(include_str!(
    "../../../../../fraktor-actor/tests/restart_pending_child_double_replacement_traces.json"
  ));
  assert_eq!(
    (double.run, double.index, double.action, double.model.instances, double.system.instances),
    ("replacementStartsOnceAfterTheHeldChildTest", 3, Action::ReleaseChild, 3, 2)
  );

  let restarted =
    only_divergence(include_str!("../../../../../fraktor-actor/tests/restart_pending_child_stop_restarts_traces.json"));
  assert_eq!(
    (restarted.run, restarted.index, restarted.action, restarted.model.phase, restarted.system.phase),
    ("stopWhileTheRestartIsPendingStartsNoReplacementTest", 4, Action::ReleaseChild, Phase::Running, Phase::Stopped)
  );

  let duplicated = only_divergence(include_str!(
    "../../../../../fraktor-actor/tests/restart_pending_child_duplicate_probe_traces.json"
  ));
  assert_eq!(
    (
      duplicated.run,
      duplicated.index,
      duplicated.action,
      duplicated.model.to_replacement,
      duplicated.system.to_replacement
    ),
    ("replacementStartsOnceAfterTheHeldChildTest", 3, Action::ReleaseChild, 2, 1)
  );

  let misdelivered = only_divergence(include_str!(
    "../../../../../fraktor-actor/tests/restart_pending_child_probe_to_failed_instance_traces.json"
  ));
  assert_eq!(
    (
      misdelivered.run,
      misdelivered.index,
      misdelivered.action,
      misdelivered.model.to_failed,
      misdelivered.system.to_failed
    ),
    ("replacementStartsOnceAfterTheHeldChildTest", 2, Action::SendProbe, 1, 0)
  );
}
