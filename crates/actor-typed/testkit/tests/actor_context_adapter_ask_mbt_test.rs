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
//! `crates/actor-typed/kernel/specs/interface/actor_context_adapter_ask_contract.qnt` on a real
//! `BehaviorTestKit` (#1334). The fixtures come from
//! `scripts/quint_fixtures/actor_context_adapter_ask.py`.

use std::{
  collections::BTreeMap,
  error::Error,
  panic::{self, AssertUnwindSafe},
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
};
use fraktor_testkit_typed::behavior_test_kit::{
  effect::{AskInitiated, Effect},
  BehaviorTestKit, TestInbox,
};
use serde::Deserialize;

#[derive(Clone, Debug, PartialEq, Eq)]
struct MsgA;

#[derive(Clone, Debug, PartialEq, Eq)]
struct MsgB;

#[derive(Clone, Debug)]
struct AskReq {
  _reply_to: ActorRef<u32>,
}

#[derive(Clone, Debug)]
enum Command {
  RegisterA(u32, ActorRef<ActorRef<MsgA>>),
  RegisterB(u32, ActorRef<ActorRef<MsgB>>),
  SpawnNamed,
  SpawnAnon,
  AskPositive(ActorRef<AskReq>),
  AskZero(ActorRef<AskReq>),
  Adapted(u32),
  AskDone,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  shared_ref_created: bool,
  last_adapted: u32,
  ask_count: u32,
  completed_asks: u32,
  rejected_zero_timeouts: u32,
  rejected_double_completions: u32,
  effects: Vec<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Row {
  action: String,
  last_class: String,
  last_ask_id: usize,
  #[serde(flatten)]
  state: Observed,
}

#[derive(Debug)]
struct Diverged {
  step: String,
  model: Observed,
  actual: Observed,
}

struct SharedState {
  last_adapted: u32,
  completed_asks: u32,
}

struct Harness {
  testkit: BehaviorTestKit<Command>,
  target_inbox: TestInbox<AskReq>,
  shared: Arc<Mutex<SharedState>>,
  adapter_a_ref: Option<ActorRef<MsgA>>,
  adapter_b_ref: Option<ActorRef<MsgB>>,
  shared_ref_path: Option<String>,
  next_fn_id: u32,
  ask_effects: Vec<AskInitiated<Command>>,
  recorded_effects: Vec<String>,
  rejected_zero_timeouts: u32,
  rejected_double_completions: u32,
}

impl Harness {
  fn new() -> Self {
    let shared = Arc::new(Mutex::new(SharedState { last_adapted: 0, completed_asks: 0 }));
    let shared_for_actor = Arc::clone(&shared);
    let behavior: Behavior<Command> = Behaviors::receive(move |context, command| {
      match command {
        | Command::RegisterA(fn_id, reply_to) => {
          let r = context.message_adapter(move |_: MsgA| Command::Adapted(fn_id));
          reply_to.tell(r);
        },
        | Command::RegisterB(fn_id, reply_to) => {
          let r = context.message_adapter(move |_: MsgB| Command::Adapted(fn_id));
          reply_to.tell(r);
        },
        | Command::SpawnNamed => {
          let _ = context.spawn_message_adapter_named(|_: MsgA| Command::Adapted(0), "named");
        },
        | Command::SpawnAnon => {
          let _ = context.spawn_message_adapter(|_: MsgA| Command::Adapted(0));
        },
        | Command::AskPositive(target) => {
          context.ask(
            &target,
            Duration::from_secs(5),
            |reply_to: ActorRef<u32>| AskReq { _reply_to: reply_to },
            |res: Result<u32, Arc<dyn Error + Send + Sync>>| {
              let _ = res;
              Command::AskDone
            },
          );
        },
        | Command::AskZero(target) => {
          context.ask(
            &target,
            Duration::ZERO,
            |reply_to: ActorRef<u32>| AskReq { _reply_to: reply_to },
            |res: Result<u32, Arc<dyn Error + Send + Sync>>| {
              let _ = res;
              Command::AskDone
            },
          );
        },
        | Command::Adapted(fn_id) => {
          shared_for_actor.lock().unwrap().last_adapted = fn_id;
        },
        | Command::AskDone => {
          shared_for_actor.lock().unwrap().completed_asks += 1;
        },
      }
      Behaviors::same()
    });
    Self {
      testkit: BehaviorTestKit::new(behavior),
      target_inbox: TestInbox::new(),
      shared,
      adapter_a_ref: None,
      adapter_b_ref: None,
      shared_ref_path: None,
      next_fn_id: 1,
      ask_effects: Vec::new(),
      recorded_effects: Vec::new(),
      rejected_zero_timeouts: 0,
      rejected_double_completions: 0,
    }
  }

  fn record_shared_path(&mut self, path: String) {
    match &self.shared_ref_path {
      | Some(existing) => assert_eq!(existing, &path, "message_adapter must reuse the single shared adapter ref"),
      | None => self.shared_ref_path = Some(path),
    }
  }

  fn drain_effects(&mut self) {
    for effect in self.testkit.retrieve_all_effects() {
      match effect {
        | Effect::MessageAdapter(adapter) => {
          if adapter.is_for::<MsgA>() {
            self.recorded_effects.push("MessageAdapter:A".to_owned());
          } else if adapter.is_for::<MsgB>() {
            self.recorded_effects.push("MessageAdapter:B".to_owned());
          }
        },
        | Effect::SpawnedAdapter(_) => self.recorded_effects.push("SpawnedAdapter".to_owned()),
        | Effect::SpawnedAnonymousAdapter(_) => self.recorded_effects.push("SpawnedAnonymousAdapter".to_owned()),
        | Effect::AskInitiated(ask) => {
          self.recorded_effects.push("AskInitiated".to_owned());
          self.ask_effects.push(ask);
        },
        | other => panic!("unexpected effect: {other:?}"),
      }
    }
  }

  fn observe(&self) -> Observed {
    let shared = self.shared.lock().unwrap();
    Observed {
      shared_ref_created: self.shared_ref_path.is_some(),
      last_adapted: shared.last_adapted,
      ask_count: u32::try_from(self.ask_effects.len()).unwrap(),
      completed_asks: shared.completed_asks,
      rejected_zero_timeouts: self.rejected_zero_timeouts,
      rejected_double_completions: self.rejected_double_completions,
      effects: self.recorded_effects.clone(),
    }
  }

  fn step(&mut self, row: &Row) {
    if row.action == "init" {
      return;
    }
    if row.action.starts_with("registerMessageAdapter") {
      let fn_id = self.next_fn_id;
      self.next_fn_id += 1;
      match row.last_class.as_str() {
        | "A" => {
          let reply = TestInbox::<ActorRef<MsgA>>::new();
          self.testkit.run(Command::RegisterA(fn_id, reply.actor_ref().clone()));
          let adapter_ref = reply.receive_message();
          self.record_shared_path(adapter_ref.path().to_string());
          self.adapter_a_ref = Some(adapter_ref);
        },
        | "B" => {
          let reply = TestInbox::<ActorRef<MsgB>>::new();
          self.testkit.run(Command::RegisterB(fn_id, reply.actor_ref().clone()));
          let adapter_ref = reply.receive_message();
          self.record_shared_path(adapter_ref.path().to_string());
          self.adapter_b_ref = Some(adapter_ref);
        },
        | other => panic!("unknown class in trace: {other}"),
      }
      self.drain_effects();
    } else if row.action.starts_with("deliverViaAdapter") {
      match row.last_class.as_str() {
        | "A" => {
          self.adapter_a_ref.as_ref().expect("adapter A must be registered").tell(MsgA);
          self.testkit.run_one();
        },
        | "B" => {
          self.adapter_b_ref.as_ref().expect("adapter B must be registered").tell(MsgB);
          self.testkit.run_one();
        },
        | other => panic!("unknown class in trace: {other}"),
      }
      self.drain_effects();
    } else if row.action == "spawnNamedAdapter" {
      self.testkit.run(Command::SpawnNamed);
      self.drain_effects();
    } else if row.action == "spawnAnonymousAdapter" {
      self.testkit.run(Command::SpawnAnon);
      self.drain_effects();
    } else if row.action == "initiateAsk" {
      let target = self.target_inbox.actor_ref().clone();
      self.testkit.run(Command::AskPositive(target));
      self.drain_effects();
    } else if row.action == "rejectZeroTimeoutAsk" {
      let target = self.target_inbox.actor_ref().clone();
      let res = panic::catch_unwind(AssertUnwindSafe(|| {
        self.testkit.run(Command::AskZero(target));
      }));
      assert!(res.is_err(), "zero timeout ask must panic");
      self.rejected_zero_timeouts += 1;
      self.drain_effects();
    } else if row.action.starts_with("respondAsk") {
      let ask = self.ask_effects[row.last_ask_id - 1].clone();
      ask.respond_with(&mut self.testkit, 42_u32);
      self.drain_effects();
    } else if row.action.starts_with("timeoutAsk") {
      let ask = self.ask_effects[row.last_ask_id - 1].clone();
      ask.timeout(&mut self.testkit);
      self.drain_effects();
    } else if row.action.starts_with("rejectDoubleCompleteAsk") {
      let ask = self.ask_effects[row.last_ask_id - 1].clone();
      let res = panic::catch_unwind(AssertUnwindSafe(|| {
        ask.respond_with(&mut self.testkit, 99_u32);
      }));
      assert!(res.is_err(), "second completion of an ask must panic");
      self.rejected_double_completions += 1;
      self.drain_effects();
    } else {
      panic!("unexpected action in trace: {}", row.action);
    }
  }
}

fn replay(rows: &[Row]) -> Result<(), Diverged> {
  let mut harness = Harness::new();
  for (index, row) in rows.iter().enumerate() {
    harness.step(row);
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
fn actor_context_adapter_ask_replays_the_selected_runs() {
  let runs = runs(include_str!("actor_context_adapter_ask_traces.json"));
  assert!(!runs.is_empty());
  for (name, rows) in runs {
    if let Err(diverged) = replay(&rows) {
      panic!("run {name} diverged at {}: model={:?}, actual={:?}", diverged.step, diverged.model, diverged.actual);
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
    match replay(&runs[*run]) {
      | Ok(()) => panic!("mutant run {run} ({mutant}) must diverge from the real BehaviorTestKit"),
      | Err(diverged) => assert_eq!(diverged.step, *step, "mutant run {run} ({mutant}) diverged elsewhere"),
    }
  }
}

#[test]
fn actor_context_adapter_ask_rejects_keeping_first_adapter() {
  // Registering `A` again replaces the adapter; the mutant keeps the first one.
  // Which adapter is registered shows only when a message goes through it, so
  // the replay first differs at the delivery after the second registration.
  assert_rejected_at(
    include_str!("actor_context_adapter_ask_keeps_first_adapter_traces.json"),
    "keeps_first_adapter",
    &[("messageAdapterOverwriteTest", "step 4 (deliverViaAdapter(\"A\"))")],
  );
}

#[test]
fn actor_context_adapter_ask_rejects_allowing_double_complete() {
  // A second completion of an ask panics; the mutant counts it as completed.
  assert_rejected_at(
    include_str!("actor_context_adapter_ask_allows_double_complete_traces.json"),
    "allows_double_complete",
    &[
      ("askRespondAndRejectDoubleCompleteTest", "step 3 (rejectDoubleCompleteAsk(1))"),
      ("askTimeoutAndZeroTimeoutRejectedTest", "step 4 (rejectDoubleCompleteAsk(1))"),
    ],
  );
}
