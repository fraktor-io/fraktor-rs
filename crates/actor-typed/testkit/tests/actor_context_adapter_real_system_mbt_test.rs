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
//! `crates/actor-typed/kernel/specs/interface/actor_context_adapter_real_system_contract.qnt` on
//! a real `ActorTestKit` / `ActorContextAdapter` (#1942). The fixtures come
//! from `scripts/quint_fixtures/actor_context_adapter_real_system.py`.

use std::{
  any::{Any, TypeId},
  collections::BTreeMap,
  error::Error,
  sync::Arc,
  time::Duration,
};

use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
  eventstream::{DeadLetter, UnhandledMessage},
};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe};
use serde::Deserialize;

use std::any;
#[derive(Clone, Debug, PartialEq, Eq)]
struct MsgA;

#[derive(Clone, Debug, PartialEq, Eq)]
struct MsgB;

#[derive(Clone, Debug)]
struct AskReq {
  reply_to: ActorRef<u32>,
}

#[derive(Clone, Debug)]
enum Command {
  RegisterA(u32, ActorRef<ActorRef<Box<dyn Any + Send>>>),
  RegisterB(u32, ActorRef<ActorRef<Box<dyn Any + Send>>>),
  SpawnAdapter(u32, ActorRef<ActorRef<MsgA>>),
  StopAdapter(ActorRef<MsgA>, ActorRef<()>),
  Stop,
  AskLive { target: ActorRef<AskReq>, timeout: Duration },
  AskDead { target: ActorRef<AskReq> },
  AskZero { target: ActorRef<AskReq> },
  Adapted(u32),
  AskOutcome(AskEvent),
  Sync(ActorRef<()>),
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum AskEvent {
  Reply,
  Timeout,
  ImmediateFailure,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  actor_alive: bool,
  shared_ref_created: bool,
  spawned_adapter_alive: bool,
  last_adapted: u32,
  unhandled_count: u32,
  dead_letter_count: u32,
  ask_count: u32,
  delivered_replies: u32,
  delivered_timeouts: u32,
  zero_requests: u32,
  immediate_failures: u32,
  ignored_late_completions: u32,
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
  step: usize,
  action: String,
  model: Observed,
  actual: Observed,
}

struct Harness {
  kit: ActorTestKit,
  remote_kit: ActorTestKit,
  actor: ActorRef<Command>,
  adapted_probe: TestProbe<u32>,
  ask_event_probe: TestProbe<AskEvent>,
  ask_target_probe: TestProbe<AskReq>,
  remote_ask_target_probe: TestProbe<AskReq>,
  remote_dead_target: ActorRef<AskReq>,
  remote_dead_letter_probe: TestProbe<DeadLetter>,
  unhandled_probe: TestProbe<UnhandledMessage>,
  dead_letter_probe: TestProbe<DeadLetter>,
  shared_adapter_ref: Option<ActorRef<Box<dyn Any + Send>>>,
  shared_ref_path: Option<String>,
  spawned_adapter_ref: Option<ActorRef<MsgA>>,
  next_fn_id: u32,
  pending_reply_tos: Vec<ActorRef<u32>>,
  actor_alive: bool,
  last_adapted: u32,
  unhandled_count: u32,
  dead_letter_count: u32,
  ask_count: u32,
  delivered_replies: u32,
  delivered_timeouts: u32,
  zero_requests: u32,
  immediate_failures: u32,
  ignored_late_completions: u32,
}

impl Harness {
  fn new() -> Self {
    let kit = ActorTestKit::new("ActorContextAdapterRealSystemMbt");
    let remote_kit = ActorTestKit::new("ActorContextAdapterRealSystemRemoteMbt");
    let adapted_probe = kit.create_test_probe::<u32>();
    let ask_event_probe = kit.create_test_probe::<AskEvent>();
    let ask_target_probe = kit.create_test_probe::<AskReq>();
    let remote_ask_target_probe = remote_kit.create_test_probe::<AskReq>();
    let remote_dead_target = remote_kit.spawn(Behaviors::receive_message(|_msg: AskReq| Behaviors::stopped()));
    let remote_term = remote_kit.create_test_probe::<()>();
    remote_dead_target.tell(AskReq { reply_to: remote_kit.system().dead_letters() });
    remote_term.expect_terminated(&remote_dead_target);
    let remote_dead_letter_probe = remote_kit.create_dead_letter_probe();
    let unhandled_probe = kit.create_unhandled_message_probe();
    let dead_letter_probe = kit.create_dead_letter_probe();

    let adapted_ref = adapted_probe.actor_ref().clone();
    let ask_event_ref = ask_event_probe.actor_ref().clone();
    let behavior: Behavior<Command> = Behaviors::receive(move |context, command| {
      match command {
        | Command::RegisterA(fn_id, reply_to) => {
          let r = context.message_adapter_erased(
            TypeId::of::<MsgA>(),
            any::type_name::<MsgA>(),
            Arc::new(move |boxed: Box<dyn Any + Send>| {
              let _ = *boxed.downcast::<MsgA>().expect("MsgA");
              Command::Adapted(fn_id)
            }),
          );
          reply_to.tell(r);
        },
        | Command::RegisterB(fn_id, reply_to) => {
          let r = context.message_adapter_erased(
            TypeId::of::<MsgB>(),
            any::type_name::<MsgB>(),
            Arc::new(move |boxed: Box<dyn Any + Send>| {
              let _ = *boxed.downcast::<MsgB>().expect("MsgB");
              Command::Adapted(fn_id)
            }),
          );
          reply_to.tell(r);
        },
        | Command::SpawnAdapter(fn_id, reply_to) => {
          let adapter = context.spawn_message_adapter(move |_msg: MsgA| Command::Adapted(fn_id));
          reply_to.tell(adapter);
        },
        | Command::StopAdapter(adapter, reply_to) => {
          context.stop(&adapter);
          reply_to.tell(());
        },
        | Command::Stop => {
          return Behaviors::stopped();
        },
        | Command::AskLive { target, timeout } => {
          context.ask(
            &target,
            timeout,
            |reply_to: ActorRef<u32>| AskReq { reply_to },
            |res: Result<u32, Arc<dyn Error + Send + Sync>>| match res {
              | Ok(_) => Command::AskOutcome(AskEvent::Reply),
              | Err(_) => Command::AskOutcome(AskEvent::Timeout),
            },
          );
        },
        | Command::AskDead { target } => {
          context.ask(
            &target,
            Duration::from_millis(50),
            |reply_to: ActorRef<u32>| AskReq { reply_to },
            |res: Result<u32, Arc<dyn Error + Send + Sync>>| match res {
              | Ok(_) => Command::AskOutcome(AskEvent::Reply),
              | Err(_) => Command::AskOutcome(AskEvent::ImmediateFailure),
            },
          );
        },
        | Command::AskZero { target } => {
          context.ask(
            &target,
            Duration::ZERO,
            |reply_to: ActorRef<u32>| AskReq { reply_to },
            |res: Result<u32, Arc<dyn Error + Send + Sync>>| match res {
              | Ok(_) => Command::AskOutcome(AskEvent::Reply),
              | Err(_) => Command::AskOutcome(AskEvent::ImmediateFailure),
            },
          );
        },
        | Command::Adapted(fn_id) => {
          adapted_ref.tell(fn_id);
        },
        | Command::AskOutcome(ev) => {
          ask_event_ref.tell(ev);
        },
        | Command::Sync(reply_to) => {
          reply_to.tell(());
        },
      }
      Behaviors::same()
    });
    let actor = kit.spawn(behavior);
    Self {
      kit,
      remote_kit,
      actor,
      adapted_probe,
      ask_event_probe,
      ask_target_probe,
      remote_ask_target_probe,
      remote_dead_target,
      remote_dead_letter_probe,
      unhandled_probe,
      dead_letter_probe,
      shared_adapter_ref: None,
      shared_ref_path: None,
      spawned_adapter_ref: None,
      next_fn_id: 1,
      pending_reply_tos: Vec::new(),
      actor_alive: true,
      last_adapted: 0,
      unhandled_count: 0,
      dead_letter_count: 0,
      ask_count: 0,
      delivered_replies: 0,
      delivered_timeouts: 0,
      zero_requests: 0,
      immediate_failures: 0,
      ignored_late_completions: 0,
    }
  }

  fn sync_actor(&self) {
    let sync = self.kit.create_test_probe::<()>();
    self.actor.tell(Command::Sync(sync.actor_ref().clone()));
    sync.expect_message(());
  }

  fn record_shared_ref(&mut self, r: ActorRef<Box<dyn Any + Send>>) {
    let path = r.path().to_string();
    match &self.shared_ref_path {
      | Some(existing) => assert_eq!(existing, &path, "message_adapter must reuse the single shared ref"),
      | None => self.shared_ref_path = Some(path),
    }
    self.shared_adapter_ref = Some(r);
  }

  fn spawned_adapter_is_alive(&self) -> bool {
    self
      .spawned_adapter_ref
      .as_ref()
      .and_then(|adapter| adapter.classic_ref())
      .is_some_and(|classic| !classic.is_terminated())
  }

  fn observe(&self) -> Observed {
    Observed {
      actor_alive: self.actor_alive,
      shared_ref_created: self.shared_ref_path.is_some(),
      spawned_adapter_alive: self.spawned_adapter_is_alive(),
      last_adapted: self.last_adapted,
      unhandled_count: self.unhandled_count,
      dead_letter_count: self.dead_letter_count,
      ask_count: self.ask_count,
      delivered_replies: self.delivered_replies,
      delivered_timeouts: self.delivered_timeouts,
      zero_requests: self.zero_requests,
      immediate_failures: self.immediate_failures,
      ignored_late_completions: self.ignored_late_completions,
    }
  }

  fn step_adapter(&mut self, row: &Row) -> bool {
    if row.action.starts_with("registerAdapter") {
      let fn_id = self.next_fn_id;
      self.next_fn_id += 1;
      let reply = self.kit.create_test_probe::<ActorRef<Box<dyn Any + Send>>>();
      match row.last_class.as_str() {
        | "A" => self.actor.tell(Command::RegisterA(fn_id, reply.actor_ref().clone())),
        | "B" => self.actor.tell(Command::RegisterB(fn_id, reply.actor_ref().clone())),
        | other => panic!("unknown class: {other}"),
      }
      self.record_shared_ref(reply.receive_message());
      return true;
    }
    if row.action.starts_with("deliverRegistered") {
      let adapter_ref = self.shared_adapter_ref.as_ref().expect("shared adapter must exist");
      match row.last_class.as_str() {
        | "A" => adapter_ref.tell(Box::new(MsgA)),
        | "B" => adapter_ref.tell(Box::new(MsgB)),
        | other => panic!("unknown class: {other}"),
      }
      if !self.actor_alive {
        let _ = self.dead_letter_probe.receive_message();
        self.dead_letter_count += 1;
      } else if row.state.unhandled_count > self.unhandled_count {
        let _ = self.unhandled_probe.receive_message();
        self.unhandled_count += 1;
      } else {
        self.last_adapted = self.adapted_probe.receive_message();
      }
      return true;
    }
    if row.action == "spawnAdapter" {
      let fn_id = self.next_fn_id;
      self.next_fn_id += 1;
      let reply = self.kit.create_test_probe::<ActorRef<MsgA>>();
      self.actor.tell(Command::SpawnAdapter(fn_id, reply.actor_ref().clone()));
      self.spawned_adapter_ref = Some(reply.receive_message());
      return true;
    }
    if row.action == "stopAdapter" {
      let adapter = self.spawned_adapter_ref.as_ref().expect("spawned adapter must exist").clone();
      let ack = self.kit.create_test_probe::<()>();
      self.actor.tell(Command::StopAdapter(adapter, ack.actor_ref().clone()));
      ack.expect_message(());
      return true;
    }
    if row.action == "deliverSpawned" {
      let alive = self.spawned_adapter_is_alive();
      let adapter = self.spawned_adapter_ref.as_ref().expect("spawned adapter must exist");
      adapter.tell(MsgA);
      if !self.actor_alive || !alive {
        let _ = self.dead_letter_probe.receive_message();
        self.dead_letter_count += 1;
      } else {
        self.last_adapted = self.adapted_probe.receive_message();
      }
      return true;
    }
    false
  }

  fn step(&mut self, row: &Row, next_row: Option<&Row>) {
    if row.action == "init" || self.step_adapter(row) {
      return;
    }
    if row.action == "stopActor" {
      let term = self.kit.create_test_probe::<()>();
      self.actor.tell(Command::Stop);
      term.expect_terminated(&self.actor);
      self.actor_alive = false;
    } else if row.action == "askZeroTimeout" {
      let target = self.ask_target_probe.actor_ref().clone();
      self.actor.tell(Command::AskZero { target });
      self.ask_event_probe.expect_message(AskEvent::ImmediateFailure);
      self.immediate_failures += 1;
      let request = self.ask_target_probe.receive_message();
      assert_eq!(request.reply_to, self.kit.system().dead_letters::<u32>());
      self.zero_requests += 1;
      request.reply_to.tell(42);
      self.ask_target_probe.expect_no_message();
      self.ask_event_probe.expect_no_message();
    } else if row.action == "askTerminated" {
      let dead = self.kit.system().dead_letters::<AskReq>();
      self.actor.tell(Command::AskDead { target: dead });
      self.ask_event_probe.expect_message(AskEvent::ImmediateFailure);
      self.immediate_failures += 1;
      assert_request_is_dead(&self.dead_letter_probe, &self.kit, &row.action);
    } else if row.action == "askRemoteTerminated" {
      let dead = self.remote_dead_target.clone();
      self.actor.tell(Command::AskDead { target: dead });
      self.ask_event_probe.expect_message(AskEvent::ImmediateFailure);
      self.immediate_failures += 1;
      assert_request_is_dead(&self.remote_dead_letter_probe, &self.remote_kit, &row.action);
    } else if row.action == "askLive" || row.action == "askRemoteLive" {
      let remote = row.action == "askRemoteLive";
      let target = if remote {
        self.remote_ask_target_probe.actor_ref().clone()
      } else {
        self.ask_target_probe.actor_ref().clone()
      };
      let timeout = match next_row {
        | Some(next) if next.action.starts_with("timeoutAsk") => Duration::from_millis(20),
        | _ => Duration::from_secs(3),
      };
      self.actor.tell(Command::AskLive { target, timeout });
      if remote {
        self.sync_actor();
        let req = self.remote_ask_target_probe.receive_message();
        self.pending_reply_tos.push(req.reply_to);
      } else {
        let req = self.ask_target_probe.receive_message();
        self.pending_reply_tos.push(req.reply_to);
      }
      self.ask_count += 1;
    } else if row.action.starts_with("replyAsk") {
      let reply_to = &self.pending_reply_tos[row.last_ask_id - 1];
      reply_to.tell(42);
      self.ask_event_probe.expect_message(AskEvent::Reply);
      self.delivered_replies += 1;
    } else if row.action.starts_with("timeoutAsk") {
      self.ask_event_probe.expect_message(AskEvent::Timeout);
      self.delivered_timeouts += 1;
    } else if row.action.starts_with("ignoreLateCompletion") {
      let reply_to = &self.pending_reply_tos[row.last_ask_id - 1];
      reply_to.tell(99);
      self.sync_actor();
      self.ask_event_probe.expect_no_message();
      self.ignored_late_completions += 1;
    } else {
      panic!("unexpected action in trace: {}", row.action);
    }
  }
}

/// Checks that `kit` gets the request of an ask as a dead letter whose reply
/// goes to dead letters. The late replies of earlier steps come before it.
fn assert_request_is_dead(letters: &TestProbe<DeadLetter>, kit: &ActorTestKit, action: &str) {
  let reply_to = loop {
    let letter = letters.receive_message();
    if let Some(reply_to) = letter.with_message(|request: &AskReq| request.reply_to.clone()) {
      break reply_to;
    }
  };
  assert_eq!(reply_to, kit.system().dead_letters::<u32>(), "`{action}` sends its request");
}

fn replay(rows: &[Row]) -> Result<(), Diverged> {
  let mut harness = Harness::new();
  for (index, row) in rows.iter().enumerate() {
    let next = rows.get(index + 1);
    harness.step(row, next);
    let actual = harness.observe();
    if actual != row.state {
      return Err(Diverged { step: index, action: row.action.clone(), model: row.state.clone(), actual });
    }
  }
  Ok(())
}

fn runs(json: &str) -> BTreeMap<String, Vec<Row>> {
  serde_json::from_str(json).expect("valid trace fixture json")
}

#[test]
fn actor_context_adapter_real_system_replays_the_selected_runs() {
  let runs = runs(include_str!("actor_context_adapter_real_system_traces.json"));
  assert!(!runs.is_empty());
  for (name, rows) in runs {
    if let Err(diverged) = replay(&rows) {
      panic!(
        "run {name} diverged at step {} ({}): model={:?}, actual={:?}",
        diverged.step, diverged.action, diverged.model, diverged.actual
      );
    }
  }
}

#[test]
fn actor_context_adapter_real_system_rejects_keeping_first_adapter() {
  let runs = runs(include_str!("actor_context_adapter_real_system_keeps_first_adapter_traces.json"));
  for (name, rows) in runs {
    let diverged = replay(&rows)
      .expect_err(&format!("mutant run {name} (keeps_first_adapter) must diverge from real ActorContextAdapter"));
    assert_eq!(diverged.action, "deliverRegistered(\"A\")");
  }
}

#[test]
fn actor_context_adapter_real_system_rejects_delivering_late_completion() {
  let runs = runs(include_str!("actor_context_adapter_real_system_delivers_late_completion_traces.json"));
  for (name, rows) in runs {
    let diverged = replay(&rows)
      .expect_err(&format!("mutant run {name} (delivers_late_completion) must diverge from real ActorContextAdapter"));
    assert_eq!(diverged.action, "ignoreLateCompletion(1)");
  }
}

#[test]
fn actor_context_adapter_real_system_rejects_stop_adapter_keeps_adapting() {
  let runs = runs(include_str!("actor_context_adapter_real_system_stop_adapter_keeps_adapting_traces.json"));
  for (name, rows) in runs {
    let diverged = replay(&rows).expect_err(&format!(
      "mutant run {name} (stop_adapter_keeps_adapting) must diverge from real ActorContextAdapter"
    ));
    assert_eq!(diverged.action, "stopAdapter");
  }
}

#[test]
fn actor_context_adapter_real_system_rejects_remote_ask_fails_immediately() {
  let runs = runs(include_str!("actor_context_adapter_real_system_remote_ask_fails_immediately_traces.json"));
  for (name, rows) in runs {
    let diverged = replay(&rows).expect_err(&format!(
      "mutant run {name} (remote_ask_fails_immediately) must diverge from real ActorContextAdapter"
    ));
    assert_eq!(diverged.action, "askRemoteLive");
  }
}

#[test]
fn actor_context_adapter_real_system_rejects_omits_zero_request() {
  let runs = runs(include_str!("actor_context_adapter_real_system_omits_zero_request_traces.json"));
  let divergence = replay(&runs["askReplyTimeoutAndImmediateFailuresTest"]).expect_err("missing zero-timeout request");
  assert_eq!(divergence.action, "askZeroTimeout");
  assert_eq!(divergence.model.zero_requests, 0);
  assert_eq!(divergence.actual.zero_requests, 1);
  assert_eq!(divergence.actual.immediate_failures, 1);
}
