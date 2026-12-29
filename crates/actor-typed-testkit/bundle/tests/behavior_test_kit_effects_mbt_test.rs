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

//! Replays `specs/interface/behavior_test_kit_effects_contract.qnt` against a real
//! `BehaviorTestKit` (#1301): each step sends the behavior under test one
//! command, then drains the effects the stubbed context recorded and compares
//! their count and the kind, name and overriding flag of the last one with the
//! model, as Pekko's `EffectfulActorContext` records them.

use std::{
  collections::BTreeMap,
  convert::Infallible,
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
  timer::TimerKey,
};
use fraktor_testkit_typed::behavior_test_kit::{effect::Effect, BehaviorTestKit, TestInbox};
use serde::Deserialize;
use serde_json::from_str;

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  emitted: usize,
  last_kind: String,
  last_name: String,
  overriding: bool,
}

#[derive(Deserialize)]
struct Row {
  action: String,
  #[serde(flatten)]
  state: Observed,
}

#[derive(Debug, PartialEq, Eq)]
struct Diverged {
  index: usize,
  action: String,
  model: Observed,
  actual: Observed,
}

#[derive(Clone, Debug, PartialEq)]
enum Command {
  Spawn(String),
  SpawnAnonymous,
  Stop(String),
  Watch(String),
  Unwatch(String),
  SetReceiveTimeout,
  CancelReceiveTimeout,
  ScheduleOnce,
  StartTimer(String),
  CancelTimer(String),
  CancelAllTimers,
  Timeout,
}

type Children = Arc<Mutex<BTreeMap<String, ActorRef<Infallible>>>>;

fn child() -> Behavior<Infallible> {
  Behaviors::receive(|_, message: Infallible| match message {})
}

fn under_test(children: Children, schedule_target: ActorRef<u32>) -> Behavior<Command> {
  Behaviors::with_timers(move |timers| {
    let children = Arc::clone(&children);
    let schedule_target = schedule_target.clone();
    Behaviors::receive(move |context, command: Command| {
      let named = |name: &str| children.lock().unwrap().get(name).cloned().expect("the model names a live child");
      match command {
        | Command::Spawn(name) => {
          let child = context.spawn(child(), &name);
          children.lock().unwrap().insert(name, child);
        },
        | Command::SpawnAnonymous => {
          context.spawn_anonymous(child());
        },
        | Command::Stop(name) => {
          let child = named(&name);
          context.stop(&child);
          children.lock().unwrap().remove(&name);
        },
        | Command::Watch(name) => context.watch(&named(&name)),
        | Command::Unwatch(name) => context.unwatch(&named(&name)),
        | Command::SetReceiveTimeout => context.set_receive_timeout(Duration::from_secs(1), Command::Timeout),
        | Command::CancelReceiveTimeout => context.cancel_receive_timeout(),
        | Command::ScheduleOnce => {
          context.schedule_once(Duration::from_secs(1), &schedule_target, 7);
        },
        | Command::StartTimer(key) => timers
          .start_single_timer(key, Command::Timeout, Duration::from_secs(1))
          .expect("the scheduler takes the timer"),
        | Command::CancelTimer(key) => timers.cancel(key),
        | Command::CancelAllTimers => timers.cancel_all(),
        | Command::Timeout => {},
      }
      Behaviors::same()
    })
  })
}

struct Replay {
  kit: BehaviorTestKit<Command>,
  children: Children,
  _schedule_target: TestInbox<u32>,
}

fn argument(action: &str) -> String {
  action.split('"').nth(1).unwrap_or_else(|| panic!("{action}: no quoted argument")).to_owned()
}

fn key_name(key: &TimerKey) -> String {
  ["k1", "k2"]
    .into_iter()
    .find(|name| *key == TimerKey::from(*name))
    .unwrap_or_else(|| panic!("unknown timer key {key:?}"))
    .to_owned()
}

impl Replay {
  fn new() -> Self {
    let children: Children = Arc::new(Mutex::new(BTreeMap::new()));
    let schedule_target = TestInbox::new();
    let kit = BehaviorTestKit::new(under_test(Arc::clone(&children), schedule_target.actor_ref().clone()));
    Self { kit, children, _schedule_target: schedule_target }
  }

  fn command(action: &str) -> Option<Command> {
    let name = action.split('(').next().unwrap_or(action);
    Some(match name {
      | "init" => return None,
      | "spawn" => Command::Spawn(argument(action)),
      | "spawnAnonymous" => Command::SpawnAnonymous,
      | "stop" => Command::Stop(argument(action)),
      | "watch" => Command::Watch(argument(action)),
      | "unwatch" => Command::Unwatch(argument(action)),
      | "setReceiveTimeout" => Command::SetReceiveTimeout,
      | "cancelReceiveTimeout" => Command::CancelReceiveTimeout,
      | "scheduleOnce" => Command::ScheduleOnce,
      | "startTimer" => Command::StartTimer(argument(action)),
      | "cancelTimer" => Command::CancelTimer(argument(action)),
      | "cancelAllTimers" => Command::CancelAllTimers,
      | other => panic!("unknown action {other}"),
    })
  }

  fn child_name(&self, reference: &ActorRef<Infallible>) -> String {
    let children = self.children.lock().unwrap();
    children
      .iter()
      .find(|(_, child)| *child == reference)
      .map(|(name, _)| name.clone())
      .unwrap_or_else(|| panic!("an effect names an unknown child {reference:?}"))
  }

  fn step(&mut self, action: &str) -> Observed {
    if let Some(command) = Self::command(action) {
      self.kit.run(command);
    }
    let effects = self.kit.retrieve_all_effects();
    let (last_kind, last_name, overriding) = match effects.last() {
      | None => ("none".to_owned(), String::new(), false),
      | Some(effect) => self.describe(effect),
    };
    Observed { emitted: effects.len(), last_kind, last_name, overriding }
  }

  fn describe(&self, effect: &Effect<Command>) -> (String, String, bool) {
    match effect {
      | Effect::Spawned(spawned) => ("Spawned".to_owned(), spawned.child_name().to_owned(), false),
      | Effect::SpawnedAnonymous(_) => ("SpawnedAnonymous".to_owned(), String::new(), false),
      | Effect::Stopped(name) => ("Stopped".to_owned(), name.clone(), false),
      | Effect::Watched(reference) => ("Watched".to_owned(), self.child_name(reference), false),
      | Effect::Unwatched(reference) => ("Unwatched".to_owned(), self.child_name(reference), false),
      | Effect::ReceiveTimeoutSet(_) => ("ReceiveTimeoutSet".to_owned(), String::new(), false),
      | Effect::ReceiveTimeoutCancelled => ("ReceiveTimeoutCancelled".to_owned(), String::new(), false),
      | Effect::Scheduled(_) => ("Scheduled".to_owned(), String::new(), false),
      | Effect::TimerScheduled(timer) => ("TimerScheduled".to_owned(), key_name(timer.key()), timer.overriding()),
      | Effect::TimerCancelled(key) => ("TimerCancelled".to_owned(), key_name(key), false),
      | other => panic!("the model records no effect like {other:?}"),
    }
  }
}

fn runs(json: &str) -> BTreeMap<String, Vec<Row>> {
  let runs: BTreeMap<String, Vec<Row>> = from_str(json).expect("the Quint fixture decodes");
  assert!(!runs.is_empty(), "Quint fixture has no runs");
  assert!(runs.values().all(|rows| rows.len() > 1), "Quint fixture contains a run with no transitions");
  runs
}

fn replay(rows: &[Row]) -> Result<(), Box<Diverged>> {
  let mut runner = Replay::new();
  for (index, row) in rows.iter().enumerate() {
    let mut actual = runner.step(&row.action);
    // cancelAll of several keys names no single key in the model.
    if actual.emitted > 1 && row.state.last_name.is_empty() {
      actual.last_name.clear();
    }
    if actual != row.state {
      return Err(Box::new(Diverged { index, action: row.action.clone(), model: row.state.clone(), actual }));
    }
  }
  Ok(())
}

fn assert_rejected(json: &str, positive: &str, steps: &[&str]) {
  let positive_runs = runs(positive);
  for (run, rows) in runs(json) {
    let positive_rows = positive_runs.get(&run).unwrap_or_else(|| panic!("{run}: missing original run"));
    assert_eq!(rows.len(), positive_rows.len(), "{run}: trace length changed");
    let (index, original) = rows
      .iter()
      .zip(positive_rows)
      .enumerate()
      .find(|(_, (mutant, original))| mutant.state != original.state)
      .map(|(index, (_, original))| (index, original))
      .unwrap_or_else(|| panic!("{run}: mutant trace matches original"));
    assert!(steps.contains(&original.action.as_str()), "{run}: mutant first differs at {}", original.action);
    let Err(divergence) = replay(&rows) else {
      panic!("{run}: the real BehaviorTestKit matched the mutant trace");
    };
    assert_eq!(
      *divergence,
      Diverged {
        index,
        action: original.action.clone(),
        model: rows[index].state.clone(),
        actual: original.state.clone()
      },
      "{run}: unexpected replay divergence"
    );
  }
}

#[test]
fn behavior_test_kit_effects_replays_positive_runs() {
  for (run, rows) in runs(include_str!("behavior_test_kit_effects_traces.json")) {
    if let Err(diverged) = replay(&rows) {
      panic!("{run}: {diverged:?}");
    }
  }
}

#[test]
fn behavior_test_kit_effects_rejects_recording_an_inactive_cancel() {
  assert_rejected(
    include_str!("behavior_test_kit_effects_cancel_inactive_records_traces.json"),
    include_str!("behavior_test_kit_effects_traces.json"),
    &["cancelTimer(\"k1\")"],
  );
}

#[test]
fn behavior_test_kit_effects_rejects_a_restart_that_does_not_override() {
  assert_rejected(
    include_str!("behavior_test_kit_effects_restart_not_overriding_traces.json"),
    include_str!("behavior_test_kit_effects_traces.json"),
    &["startTimer(\"k1\")"],
  );
}

#[test]
fn behavior_test_kit_effects_rejects_one_cancel_for_all_keys() {
  assert_rejected(
    include_str!("behavior_test_kit_effects_cancel_all_records_one_traces.json"),
    include_str!("behavior_test_kit_effects_traces.json"),
    &["cancelAllTimers"],
  );
}
