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

//! 1:1 MBT replay of `crates/actor/bundle/specs/interface/ask_timeout_diagnostic_contract.qnt` against a real
//! `ActorSystem` (`AskTimeoutException` target path, timeout milliseconds, and message type).

use core::{any::type_name, time::Duration};
use std::sync::{mpsc, Arc, Mutex};

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, supervision::ActorError, Actor, ActorContext, Props},
  message::Message,
  pattern::{AskError, AskFuture},
  timing::timeout::Timeout,
};
use fraktor_testkit::{fraktorspec::FraktorSpec, test_kit_extension::TestTimeFactor};
use serde::Deserialize;

const SHORT_TIMEOUT_BASE: Duration = Duration::from_millis(100);
const LONG_TIMEOUT_BASE: Duration = Duration::from_millis(250);
const AWAIT_GUARD_BASE: Duration = Duration::from_secs(3);

const ALPHA_NAME: &str = "silent-alpha";
const BETA_NAME: &str = "silent-beta";
const ALPHA_PATH_FRAGMENT: &str = "/user/silent-alpha";
const BETA_PATH_FRAGMENT: &str = "/user/silent-beta";

const PHASE_PENDING: i64 = 1;
const PHASE_TIMED_OUT: i64 = 2;
const PHASE_REPLIED: i64 = 3;

const NO_VALUE: i64 = 0;
const TARGET_ALPHA: i64 = 1;
const TARGET_BETA: i64 = 2;
const TIMEOUT_SHORT: i64 = 1;
const TIMEOUT_LONG: i64 = 2;
const MSG_TEXT: i64 = 1;
const MSG_INT: i64 = 2;

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Observation {
  phase: i64,
  req_target: i64,
  req_timeout: i64,
  req_message_type: i64,
  diag_target: i64,
  diag_timeout: i64,
  diag_message_type: i64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Step {
  action: String,
  phase: i64,
  req_target: i64,
  req_timeout: i64,
  req_message_type: i64,
  diag_target: i64,
  diag_timeout: i64,
  diag_message_type: i64,
}

impl Step {
  fn observation(&self) -> Observation {
    Observation {
      phase: self.phase,
      req_target: self.req_target,
      req_timeout: self.req_timeout,
      req_message_type: self.req_message_type,
      diag_target: self.diag_target,
      diag_timeout: self.diag_timeout,
      diag_message_type: self.diag_message_type,
    }
  }
}

#[derive(Debug)]
struct Mismatch {
  action: String,
  model: Observation,
  actual: Observation,
}

struct SilentCapturer {
  senders: Arc<Mutex<mpsc::Sender<ActorRef>>>,
}

impl Actor for SilentCapturer {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    if let Ok(tx) = self.senders.lock() {
      let _sent = tx.send(context.sender());
    }
    Ok(())
  }
}

struct Replay {
  spec: FraktorSpec,
  alpha: ActorRef,
  beta: ActorRef,
  sender_rx: mpsc::Receiver<ActorRef>,
  short_timeout: Duration,
  long_timeout: Duration,
  await_guard: Duration,
  active_target: Option<ActorRef>,
  active_future: Option<AskFuture>,
  obs: Observation,
}

impl Replay {
  fn new() -> Self {
    let factor = TestTimeFactor::from_env();
    let mut spec = FraktorSpec::new("AskTimeoutDiagnosticMbt");
    let (tx, sender_rx) = mpsc::channel();
    let shared_tx = Arc::new(Mutex::new(tx));
    let alpha_tx = shared_tx.clone();
    let alpha = spec
      .system_mut()
      .actor_of_named(Props::new(move || SilentCapturer { senders: alpha_tx.clone() }), ALPHA_NAME)
      .expect("spawn silent-alpha");
    let beta = spec
      .system_mut()
      .actor_of_named(Props::new(move || SilentCapturer { senders: shared_tx.clone() }), BETA_NAME)
      .expect("spawn silent-beta");
    Self {
      spec,
      alpha,
      beta,
      sender_rx,
      short_timeout: factor.dilated(SHORT_TIMEOUT_BASE),
      long_timeout: factor.dilated(LONG_TIMEOUT_BASE),
      await_guard: factor.dilated(AWAIT_GUARD_BASE),
      active_target: None,
      active_future: None,
      obs: Observation::default(),
    }
  }

  fn apply(&mut self, action: &str) {
    if action == "init" || action == "reset" {
      self.reset_state();
    } else if let Some(args) = action.strip_prefix("startAsk(").and_then(|s| s.strip_suffix(')')) {
      self.start_ask(args);
    } else if action == "expire" || action.starts_with("expireWith(") {
      self.expire();
    } else if action == "reply" {
      self.reply();
    } else {
      panic!("unexpected ask_timeout_diagnostic action: {action}");
    }
  }

  fn reset_state(&mut self) {
    self.active_target = None;
    self.active_future = None;
    while self.sender_rx.try_recv().is_ok() {}
    self.obs = Observation::default();
  }

  fn start_ask(&mut self, args: &str) {
    let parts: Vec<&str> = args.split(',').map(str::trim).collect();
    assert_eq!(parts.len(), 3, "startAsk expects 3 arguments: {args}");
    let (req_target, target_ref) = match parts[0] {
      | "targetAlpha" => (TARGET_ALPHA, self.alpha.clone()),
      | "targetBeta" => (TARGET_BETA, self.beta.clone()),
      | other => panic!("unexpected target arg: {other}"),
    };
    let (req_timeout, duration) = match parts[1] {
      | "shortTimeout" => (TIMEOUT_SHORT, self.short_timeout),
      | "longTimeout" => (TIMEOUT_LONG, self.long_timeout),
      | other => panic!("unexpected timeout arg: {other}"),
    };
    let timeout = Timeout::new(duration);
    let (req_message_type, future) = match parts[2] {
      | "textMessage" => (MSG_TEXT, target_ref.ask_with_timeout("noreply", timeout)),
      | "intMessage" => (MSG_INT, target_ref.ask_with_timeout(17_i32, timeout)),
      | other => panic!("unexpected message type arg: {other}"),
    };
    self.active_target = Some(target_ref);
    self.active_future = Some(future);
    self.obs = Observation {
      phase: PHASE_PENDING,
      req_target,
      req_timeout,
      req_message_type,
      diag_target: NO_VALUE,
      diag_timeout: NO_VALUE,
      diag_message_type: NO_VALUE,
    };
  }

  fn expire(&mut self) {
    let future = self.active_future.take().expect("expire requires an active ask");
    let message = match future.try_await_result(self.await_guard) {
      | Err(AskError::AskTimedOut(err)) => err.message().to_string(),
      | other => panic!("expected AskError::AskTimedOut, got {other:?}"),
    };
    self.obs.phase = PHASE_TIMED_OUT;
    self.obs.diag_target = parse_target_diagnostic(&message);
    self.obs.diag_timeout = parse_timeout_diagnostic(&message, self.short_timeout, self.long_timeout);
    self.obs.diag_message_type = parse_message_type_diagnostic(&message);
  }

  fn reply(&mut self) {
    let target = self.active_target.take().expect("reply requires an active target");
    let future = self.active_future.take().expect("reply requires an active ask");
    self.spec.system_mut().run_until_idle();
    let reply_to = self.sender_rx.recv_timeout(self.await_guard).expect("actor received ask message");
    reply_to.tell("reply", target);
    self.spec.system_mut().run_until_idle();
    let result = future.try_await_result(self.await_guard);
    assert!(result.is_ok(), "expected reply to complete ask, got {result:?}");
    self.obs.phase = PHASE_REPLIED;
    self.obs.diag_target = NO_VALUE;
    self.obs.diag_timeout = NO_VALUE;
    self.obs.diag_message_type = NO_VALUE;
  }

  fn terminate(mut self) {
    self.spec.terminate();
  }
}

fn parse_target_diagnostic(message: &str) -> i64 {
  let has_alpha = message.contains(ALPHA_PATH_FRAGMENT);
  let has_beta = message.contains(BETA_PATH_FRAGMENT);
  assert!(!(has_alpha && has_beta), "diagnostic must not contain both targets: {message}");
  if has_alpha {
    TARGET_ALPHA
  } else if has_beta {
    TARGET_BETA
  } else {
    NO_VALUE
  }
}

fn parse_timeout_diagnostic(message: &str, short_timeout: Duration, long_timeout: Duration) -> i64 {
  let short_marker = format!("[{} ms]", short_timeout.as_millis());
  let long_marker = format!("[{} ms]", long_timeout.as_millis());
  let has_short = message.contains(&short_marker);
  let has_long = message.contains(&long_marker);
  assert!(!(has_short && has_long), "diagnostic must not contain both timeouts: {message}");
  if has_short {
    TIMEOUT_SHORT
  } else if has_long {
    TIMEOUT_LONG
  } else {
    NO_VALUE
  }
}

fn parse_message_type_diagnostic(message: &str) -> i64 {
  let text_marker = format!("Message of type [{}]", type_name::<&str>());
  let int_marker = format!("Message of type [{}]", type_name::<i32>());
  let has_text = message.contains(&text_marker);
  let has_int = message.contains(&int_marker);
  assert!(!(has_text && has_int), "diagnostic must not contain both message types: {message}");
  if has_text {
    MSG_TEXT
  } else if has_int {
    MSG_INT
  } else {
    NO_VALUE
  }
}

fn replay_run(steps: &[Step]) -> Option<Mismatch> {
  let mut replay = Replay::new();
  let mut mismatch = None;
  for step in steps {
    replay.apply(&step.action);
    let expected = step.observation();
    if replay.obs != expected {
      mismatch = Some(Mismatch { action: step.action.clone(), model: expected, actual: replay.obs });
      break;
    }
  }
  replay.terminate();
  mismatch
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct PositiveTraces {
  target_diagnostic_distinguishes_targets_test: Vec<Step>,
  timeout_diagnostic_distinguishes_durations_test: Vec<Step>,
  message_type_diagnostic_distinguishes_types_test: Vec<Step>,
  replied_ask_has_no_timeout_diagnostic_test: Vec<Step>,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct MutantTraces {
  bug_drop_target_diagnostic_test: Vec<Step>,
  bug_wrong_target_diagnostic_test: Vec<Step>,
  bug_drop_timeout_diagnostic_test: Vec<Step>,
  bug_wrong_timeout_diagnostic_test: Vec<Step>,
  bug_drop_message_type_diagnostic_test: Vec<Step>,
  bug_wrong_message_type_diagnostic_test: Vec<Step>,
}

#[test]
fn ask_timeout_diagnostic_runs_replay() {
  let traces: PositiveTraces =
    itf::from_str(include_str!("ask_timeout_diagnostic_traces.json")).expect("valid positive trace fixture");
  let runs: [(&str, &[Step]); 4] = [
    ("targetDiagnosticDistinguishesTargetsTest", &traces.target_diagnostic_distinguishes_targets_test),
    ("timeoutDiagnosticDistinguishesDurationsTest", &traces.timeout_diagnostic_distinguishes_durations_test),
    ("messageTypeDiagnosticDistinguishesTypesTest", &traces.message_type_diagnostic_distinguishes_types_test),
    ("repliedAskHasNoTimeoutDiagnosticTest", &traces.replied_ask_has_no_timeout_diagnostic_test),
  ];
  for (name, steps) in runs {
    assert!(!steps.is_empty(), "positive run {name} must not be empty");
    if let Some(diff) = replay_run(steps) {
      panic!("positive run {name} diverged at {}: model={:?}, actual={:?}", diff.action, diff.model, diff.actual);
    }
  }
}

#[test]
fn ask_timeout_diagnostic_rejects_each_mutant() {
  type TracePicker = fn(&MutantTraces) -> &[Step];
  let expected_actual = Observation {
    phase: PHASE_TIMED_OUT,
    req_target: TARGET_ALPHA,
    req_timeout: TIMEOUT_SHORT,
    req_message_type: MSG_TEXT,
    diag_target: TARGET_ALPHA,
    diag_timeout: TIMEOUT_SHORT,
    diag_message_type: MSG_TEXT,
  };

  let mutants: [(&str, &str, TracePicker, &str, Observation); 6] = [
    (
      "drop_target",
      include_str!("ask_timeout_diagnostic_drop_target_traces.json"),
      |t| &t.bug_drop_target_diagnostic_test,
      "expireWith(noValue, shortTimeout, textMessage)",
      Observation { diag_target: NO_VALUE, ..expected_actual },
    ),
    (
      "wrong_target",
      include_str!("ask_timeout_diagnostic_wrong_target_traces.json"),
      |t| &t.bug_wrong_target_diagnostic_test,
      "expireWith(targetBeta, shortTimeout, textMessage)",
      Observation { diag_target: TARGET_BETA, ..expected_actual },
    ),
    (
      "drop_timeout",
      include_str!("ask_timeout_diagnostic_drop_timeout_traces.json"),
      |t| &t.bug_drop_timeout_diagnostic_test,
      "expireWith(targetAlpha, noValue, textMessage)",
      Observation { diag_timeout: NO_VALUE, ..expected_actual },
    ),
    (
      "wrong_timeout",
      include_str!("ask_timeout_diagnostic_wrong_timeout_traces.json"),
      |t| &t.bug_wrong_timeout_diagnostic_test,
      "expireWith(targetAlpha, longTimeout, textMessage)",
      Observation { diag_timeout: TIMEOUT_LONG, ..expected_actual },
    ),
    (
      "drop_message_type",
      include_str!("ask_timeout_diagnostic_drop_message_type_traces.json"),
      |t| &t.bug_drop_message_type_diagnostic_test,
      "expireWith(targetAlpha, shortTimeout, noValue)",
      Observation { diag_message_type: NO_VALUE, ..expected_actual },
    ),
    (
      "wrong_message_type",
      include_str!("ask_timeout_diagnostic_wrong_message_type_traces.json"),
      |t| &t.bug_wrong_message_type_diagnostic_test,
      "expireWith(targetAlpha, shortTimeout, intMessage)",
      Observation { diag_message_type: MSG_INT, ..expected_actual },
    ),
  ];

  for (name, json, pick, expected_action, expected_model) in mutants {
    let traces: MutantTraces = itf::from_str(json).expect("valid mutant trace fixture");
    let steps = pick(&traces);
    assert!(!steps.is_empty(), "mutant {name} trace must not be empty");
    let diff = replay_run(steps).unwrap_or_else(|| panic!("real runtime must reject mutant {name}"));
    assert_eq!(
      diff.action, expected_action,
      "mutant {name} must diverge at {expected_action}, diverged at {}",
      diff.action
    );
    assert_eq!(diff.model, expected_model, "mutant {name} model observation did not match expected mutant state");
    assert_eq!(
      diff.actual, expected_actual,
      "mutant {name} runtime observation did not match expected non-mutated state"
    );
  }
}
