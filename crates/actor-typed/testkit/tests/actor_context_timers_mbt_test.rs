// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays the runs of
//! `crates/actor-typed/kernel/specs/interface/actor_context_timers_contract.qnt` on a real
//! `BehaviorTestKit` (#1335), once as the test kit's own actor and once as a
//! child of it (#1989). The fixtures come from
//! `scripts/quint_fixtures/actor_context_timers.py`.

use std::{
  collections::BTreeMap,
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
  timer::{TimerKey, TimerMode, TimerScheduler},
};
use fraktor_testkit_typed::behavior_test_kit::{
  effect::{Effect, TimerScheduled},
  BehaviorTestKit, TestInbox,
};
use serde::Deserialize;

#[derive(Clone, Debug, PartialEq, Eq)]
enum Command {
  StartTimer(String, u8),
  CancelTimer(String),
  CancelAll,
  IsActive(String, ActorRef<bool>),
  ScheduleOnce(ActorRef<String>),
  Fired,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  active_count: u32,
  delivered_count: u32,
  effects: Vec<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Row {
  action: String,
  phase: u8,
  last_key: String,
  last_mode: u8,
  #[serde(flatten)]
  state: Observed,
}

#[derive(Debug)]
struct Diverged {
  step: String,
  model: Observed,
  actual: Observed,
}

/// The test kit the run reads: the one of the actor itself, or the one of the
/// actor as a child of another test kit.
enum Kit {
  Root(BehaviorTestKit<Command>),
  Child(BehaviorTestKit<()>, ActorRef<Command>),
}

impl Kit {
  fn get(&mut self) -> &mut BehaviorTestKit<Command> {
    match self {
      | Self::Root(testkit) => testkit,
      | Self::Child(parent, child) => parent.child_test_kit(child),
    }
  }
}

struct Harness {
  as_child: bool,
  started_timers: Vec<(String, u8)>,
  kit: Option<Kit>,
  target_inbox: TestInbox<String>,
  delivered_count: Arc<Mutex<u32>>,
  latest_timers: BTreeMap<String, TimerScheduled<Command>>,
  recorded_effects: Vec<String>,
}

fn start_timer(timers: &TimerScheduler<Command>, key: &str, mode: u8) {
  let timer_key = TimerKey::new(key.to_owned());
  let delay = Duration::from_millis(10);
  let started = match mode {
    | 1 => timers.start_single_timer(timer_key, Command::Fired, delay),
    | 2 => timers.start_timer_with_fixed_delay(timer_key, Command::Fired, delay),
    | 3 => timers.start_timer_at_fixed_rate(timer_key, Command::Fired, delay),
    | other => panic!("unknown timer mode: {other}"),
  };
  started.expect("the scheduler takes the timer");
}

impl Harness {
  fn new(as_child: bool) -> Self {
    Self {
      as_child,
      started_timers: Vec::new(),
      kit: None,
      target_inbox: TestInbox::new(),
      delivered_count: Arc::new(Mutex::new(0_u32)),
      latest_timers: BTreeMap::new(),
      recorded_effects: Vec::new(),
    }
  }

  /// The behavior of the run: it starts the timers of the run's start with
  /// the scheduler `with_timers` gives it, which it then uses for every
  /// command, and answers `IsActive` with a scheduler it takes at that time.
  fn behavior(&self) -> Behavior<Command> {
    let started_timers = self.started_timers.clone();
    let delivered_for_actor = Arc::clone(&self.delivered_count);
    Behaviors::with_timers(move |timers| {
      for (key, mode) in &started_timers {
        start_timer(&timers, key, *mode);
      }
      let delivered = Arc::clone(&delivered_for_actor);
      Behaviors::receive(move |context, command| {
        match command {
          | Command::StartTimer(key, mode) => start_timer(&timers, &key, mode),
          | Command::CancelTimer(key) => {
            timers.cancel(TimerKey::new(key));
          },
          | Command::CancelAll => {
            timers.cancel_all();
          },
          | Command::IsActive(key, reply_to) => {
            reply_to.tell(context.timer_scheduler().is_timer_active(TimerKey::new(key)));
          },
          | Command::ScheduleOnce(target) => {
            let _ = context.schedule_once(Duration::from_millis(5), &target, "once".to_owned());
          },
          | Command::Fired => {
            *delivered.lock().unwrap() += 1;
          },
        }
        Behaviors::same()
      })
    })
  }

  fn take_over(&mut self) {
    let behavior = self.behavior();
    let kit = if self.as_child {
      let slot: Arc<Mutex<Option<ActorRef<Command>>>> = Arc::new(Mutex::new(None));
      let slot_in = Arc::clone(&slot);
      let parent = BehaviorTestKit::new(Behaviors::setup(move |context| {
        *slot_in.lock().unwrap() = Some(context.spawn(behavior.clone(), "child"));
        Behaviors::ignore::<()>()
      }));
      let child = slot.lock().unwrap().clone().expect("the child was spawned");
      Kit::Child(parent, child)
    } else {
      Kit::Root(BehaviorTestKit::new(behavior))
    };
    self.kit = Some(kit);
  }

  fn testkit(&mut self) -> &mut BehaviorTestKit<Command> {
    self.kit.as_mut().expect("the test kit took the actor over").get()
  }

  fn key_name(key: &TimerKey) -> String {
    if key == &TimerKey::new("k1".to_owned()) {
      "k1".to_owned()
    } else if key == &TimerKey::new("k2".to_owned()) {
      "k2".to_owned()
    } else {
      panic!("unexpected timer key: {key:?}");
    }
  }

  fn drain_effects(&mut self) {
    for effect in self.testkit().retrieve_all_effects() {
      match effect {
        | Effect::TimerScheduled(timer) => {
          let key = Self::key_name(timer.key());
          let mode = match timer.mode() {
            | TimerMode::SingleMode => "single",
            | TimerMode::FixedDelayMode | TimerMode::FixedDelayModeWithInitialDelay(_) => "fixedDelay",
            | TimerMode::FixedRateMode | TimerMode::FixedRateModeWithInitialDelay(_) => "fixedRate",
          };
          let tag = format!("TimerScheduled:{key}:{mode}:{}", timer.overriding());
          self.recorded_effects.push(tag);
          self.latest_timers.insert(key, timer);
        },
        | Effect::TimerCancelled(key) => {
          let name = Self::key_name(&key);
          self.recorded_effects.push(format!("TimerCancelled:{name}"));
        },
        | Effect::Scheduled(_) => {
          self.recorded_effects.push("Scheduled".to_owned());
        },
        | other => panic!("unexpected effect: {other:?}"),
      }
    }
  }

  fn is_active(&mut self, key: &str) -> bool {
    let reply = TestInbox::<bool>::new();
    self.testkit().run(Command::IsActive(key.to_owned(), reply.actor_ref().clone()));
    reply.receive_message()
  }

  fn observe(&mut self) -> Observed {
    let active_count = u32::from(self.is_active("k1")) + u32::from(self.is_active("k2"));
    let delivered_count = *self.delivered_count.lock().unwrap();
    Observed { active_count, delivered_count, effects: self.recorded_effects.clone() }
  }

  fn step(&mut self, row: &Row) {
    if row.action == "init" {
      return;
    }
    if row.phase == 0 {
      assert!(row.action.starts_with("startTimer"), "unexpected action while the actor starts: {}", row.action);
      self.started_timers.push((row.last_key.clone(), row.last_mode));
    } else if row.action == "takeOver" {
      self.take_over();
      self.drain_effects();
    } else if row.action.starts_with("startTimer") {
      self.testkit().run(Command::StartTimer(row.last_key.clone(), row.last_mode));
      self.drain_effects();
    } else if row.action.starts_with("sendTimer") {
      if let Some(timer) = self.latest_timers.get(&row.last_key).cloned() {
        timer.send();
        while self.testkit().self_inbox().has_messages() {
          self.testkit().run_one();
        }
      }
      self.drain_effects();
    } else if row.action.starts_with("cancelTimer") {
      self.testkit().run(Command::CancelTimer(row.last_key.clone()));
      self.drain_effects();
    } else if row.action == "cancelAllTimers" {
      self.testkit().run(Command::CancelAll);
      self.drain_effects();
    } else if row.action == "scheduleOnce" {
      let target = self.target_inbox.actor_ref().clone();
      self.testkit().run(Command::ScheduleOnce(target));
      self.drain_effects();
    } else {
      panic!("unexpected action in trace: {}", row.action);
    }
  }
}

fn replay(rows: &[Row], as_child: bool) -> Result<(), Diverged> {
  let mut harness = Harness::new(as_child);
  for (index, row) in rows.iter().enumerate() {
    harness.step(row);
    if row.phase == 0 {
      // The actor exists once the test kit takes it over.
      continue;
    }
    let actual = harness.observe();
    if actual != row.state {
      return Err(Diverged { step: format!("step {index} ({})", row.action), model: row.state.clone(), actual });
    }
  }
  Ok(())
}

fn runs(json: &str) -> BTreeMap<String, Vec<Row>> {
  serde_json::from_str(json).expect("valid trace fixture json")
}

#[test]
fn actor_context_timers_replays_the_selected_runs() {
  let runs = runs(include_str!("actor_context_timers_traces.json"));
  assert!(!runs.is_empty());
  for (name, rows) in runs {
    for as_child in [false, true] {
      if let Err(diverged) = replay(&rows, as_child) {
        panic!(
          "run {name} (as_child={as_child}) diverged at {}: model={:?}, actual={:?}",
          diverged.step, diverged.model, diverged.actual
        );
      }
    }
  }
}

/// Replays each run of a mutant and requires it to diverge first at the step
/// the mutant changes, so a diverging step elsewhere does not count.
fn assert_rejected_at(json: &str, mutant: &str, expected: &[(&str, &str)]) {
  let runs = runs(json);
  let names: Vec<&str> = expected.iter().map(|(run, _)| *run).collect();
  assert_eq!(runs.keys().map(String::as_str).collect::<Vec<_>>(), names);
  for (run, step) in expected {
    for as_child in [false, true] {
      match replay(&runs[*run], as_child) {
        | Ok(()) => {
          panic!("mutant run {run} ({mutant}, as_child={as_child}) must diverge from the real BehaviorTestKit")
        },
        | Err(diverged) => {
          assert_eq!(diverged.step, *step, "mutant run {run} ({mutant}, as_child={as_child}) diverged elsewhere")
        },
      }
    }
  }
}

#[test]
fn actor_context_timers_rejects_single_timer_staying_active() {
  // A single timer is no longer active once it has sent; the mutant keeps it.
  assert_rejected_at(
    include_str!("actor_context_timers_single_timer_stays_active_traces.json"),
    "single_timer_stays_active",
    &[("singleTimerDeactivatesOnSendTest", "step 3 (sendTimer(\"k1\"))")],
  );
}

#[test]
fn actor_context_timers_rejects_cancelling_inactive_emitting_effect() {
  // Cancelling a key with no active timer records nothing; the mutant records a
  // `TimerCancelled`.
  assert_rejected_at(
    include_str!("actor_context_timers_cancel_inactive_emits_effect_traces.json"),
    "cancel_inactive_emits_effect",
    &[("cancelInactiveIsNoopTest", "step 2 (cancelTimer(\"k1\"))")],
  );
}

#[test]
fn actor_context_timers_rejects_a_take_over_resetting_the_active_timers() {
  // The timers the actor started while it started stay active for the test
  // kit (#1989); the mutant empties the table at the take-over.
  assert_rejected_at(
    include_str!("actor_context_timers_take_over_resets_active_timers_traces.json"),
    "take_over_resets_active_timers",
    &[("timersCarryOverTheTakeOverTest", "step 2 (takeOver)")],
  );
}

#[test]
fn actor_context_timers_rejects_losing_the_records_of_the_start_scheduler() {
  // The scheduler the actor took while it started keeps recording into the
  // test kit after the take-over (#1989); the mutant loses those records.
  assert_rejected_at(
    include_str!("actor_context_timers_start_scheduler_loses_records_after_take_over_traces.json"),
    "start_scheduler_loses_records_after_take_over",
    &[("timersCarryOverTheTakeOverTest", "step 3 (startTimer(\"k2\", 1))")],
  );
}
