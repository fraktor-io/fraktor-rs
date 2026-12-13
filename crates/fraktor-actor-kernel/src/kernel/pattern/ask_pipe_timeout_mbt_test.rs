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

//! Replays the runs of `specs/ask_pipe_timeout.qnt` against a real ask with a
//! deadline whose result is piped to two recipients, before and after it
//! replies or expires (#1455).
//!
//! The ask's clock and deadline timer are the manual ones, so `Expire` moves
//! the clock past the deadline and runs the timer's decision, and no step
//! depends on how long the others take. Nothing in the replay looks at the
//! ask itself: looking expires it on the looking thread, which would hide
//! whether the ask's own deadline fails the recipients piped to it. The
//! ask's result is read from one more recipient, piped to at the start. The
//! recipients live in an observer system, so they outlive the termination of
//! the asked recipient's system (#1452).

use alloc::format;
use alloc::string::ToString;
use alloc::vec::Vec;
use core::any::type_name;
use core::time::Duration;

use quint_connect::{
  runner::{run_test, Config as TestRunner, TestConfig},
  Config, Driver, Result, State, Step,
};
use serde::Deserialize;
use spin::Mutex;

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::{IllegalStateException, Status};
use crate::kernel::message::Message;
use crate::kernel::routing::AskTimeoutException;
use crate::kernel::sync::Arc;
use crate::kernel::tests::{
  advance_manual_clock, assert_rejects_run_mutants, manual_deadline, run_due_decisions, ChannelBoundary, RunMutant,
  MANUAL_ASK_TIMER,
};

use super::super::AskFuture;

const SPEC: &str = "../../crates/fraktor-actor/specs/ask_pipe_timeout.qnt";
const SEED: &str = "0x1455";
const RUNS: [&str; 9] = [
  "pipeThenExpireTest",
  "expireThenPipeTest",
  "replyThenExpireTest",
  "expireThenReplyTest",
  "terminateThenExpireTest",
  "expireThenTerminateTest",
  "pipeThenFailTest",
  "failThenPipeTest",
  "terminateThenFailTest",
];
/// The ask's timeout on the manual clock.
const TIMEOUT: Duration = Duration::from_secs(1);

/// The messages one piped recipient got, and whether it was piped to.
#[derive(Default)]
struct Recipient {
  piped: bool,
  received: Arc<Mutex<Vec<Message>>>,
}

impl Recipient {
  fn count(&self, pick: impl Fn(&Message) -> bool) -> usize {
    self.received.lock().iter().filter(|message| pick(message)).count()
  }

  fn observed(&self) -> Result<Piped> {
    let replies = self.count(|message| message.downcast_ref::<&str>() == Some(&"reply"));
    let failures = self.count(|message| is_timed_out_failure(message) || is_reply_failure(message));
    let total = self.received.lock().len();
    if replies + failures != total {
      return Err(IllegalStateException::new(format!("unexpected piped messages {:?}", self.received.lock())).into());
    }
    Ok(Piped { piped: self.piped, replies, failures })
  }
}

fn is_timed_out_failure(message: &Message) -> bool {
  message
    .downcast_ref::<Status>()
    .and_then(Status::cause)
    .is_some_and(|cause| cause.downcast_ref::<AskTimeoutException>().is_some())
}

fn is_reply_failure(message: &Message) -> bool {
  message
    .downcast_ref::<Status>()
    .and_then(Status::cause)
    .is_some_and(|cause| cause.downcast_ref::<IllegalStateException>().is_some())
}

struct Fixture {
  /// The system of the asked recipient, which `Terminate` ends.
  system: ActorSystem,
  /// The system of the recipients piped to.
  observer: ActorSystem,
  replier: Arc<Mutex<Option<ActorRef>>>,
  responder: ActorRef,
  future: AskFuture,
  /// The recipient piped to at the start, whose message is the ask's result.
  result: Arc<Mutex<Vec<Message>>>,
  first: Recipient,
  second: Recipient,
}

impl Fixture {
  fn start() -> Self {
    let mut system = ActorSystem::new("AskPipeTimeoutMBT", Arc::new(ChannelBoundary::new()));
    let mut observer = ActorSystem::new("AskPipeTimeoutMBTObserver", Arc::new(ChannelBoundary::new()));
    let replier = Arc::new(Mutex::new(None));
    let captured = replier.clone();
    let responder = system.function_ref("responder", move |sender: Option<&ActorRef>, _message: Message| {
      *captured.lock() = sender.cloned();
    });
    let deadline = manual_deadline(TIMEOUT, &responder, type_name::<&str>());
    let future = AskFuture::new(
      responder.start_ask_with("responder", deadline, MANUAL_ASK_TIMER, |replier| responder.tell("question", replier)),
    );
    let result = Arc::new(Mutex::new(Vec::new()));
    let recorded = result.clone();
    future.pipe_to(
      observer
        .function_ref("result", move |_sender: Option<&ActorRef>, message: Message| recorded.lock().push(message)),
    );
    system.run_until_idle();
    observer.run_until_idle();
    Self {
      system,
      observer,
      replier,
      responder,
      future,
      result,
      first: Recipient::default(),
      second: Recipient::default(),
    }
  }

  fn pipe(&mut self, second: bool) {
    let recipient = if second { &mut self.second } else { &mut self.first };
    let received = recipient.received.clone();
    let name = if second { "second" } else { "first" };
    let target = self
      .observer
      .function_ref(name, move |_sender: Option<&ActorRef>, message: Message| received.lock().push(message));
    recipient.piped = true;
    self.future.pipe_to(target);
  }

  fn step(&mut self, action: &str) -> Result {
    match action {
      | "PipeFirst" => self.pipe(false),
      | "PipeSecond" => self.pipe(true),
      | "Reply" => {
        let replier = self.replier.lock().clone();
        let replier = replier.ok_or_else(|| IllegalStateException::new("the question has no sender".into()))?;
        replier.tell("reply", self.responder.clone());
      },
      | "Fail" => {
        let replier = self.replier.lock().clone();
        let replier = replier.ok_or_else(|| IllegalStateException::new("the question has no sender".into()))?;
        replier.tell(Status::failure(IllegalStateException::new("failed".into())), self.responder.clone());
      },
      // Moves the clock past the deadline and runs the timer's decision, as
      // the deadline timer does at the deadline.
      | "Expire" => {
        advance_manual_clock(TIMEOUT);
        run_due_decisions();
      },
      | "Terminate" => drop(self.system.terminate()),
      | other => return Err(IllegalStateException::new(format!("unexpected ask action {other}")).into()),
    }
    if !self.system.is_terminated() {
      self.system.run_until_idle();
    }
    self.observer.run_until_idle();
    Ok(())
  }

  /// The ask's result, as the recipient piped to at the start got it.
  fn outcome(&self) -> Result<Outcome> {
    let result = self.result.lock();
    Ok(match result.as_slice() {
      | [] => Outcome::Pending,
      | [message] if message.downcast_ref::<&str>() == Some(&"reply") => Outcome::Replied,
      | [message] if is_reply_failure(message) => Outcome::Failed,
      | [message] if is_timed_out_failure(message) => Outcome::TimedOut,
      | other => return Err(IllegalStateException::new(format!("unexpected ask result {other:?}")).into()),
    })
  }
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Outcome {
  Pending,
  Replied,
  Failed,
  TimedOut,
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
struct Piped {
  piped: bool,
  replies: usize,
  failures: usize,
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct PipeState {
  outcome: Outcome,
  first: Piped,
  second: Piped,
  system_terminated: bool,
}

#[derive(Default)]
struct PipeDriver(Option<Fixture>);

impl Driver for PipeDriver {
  type State = PipeState;

  fn config() -> Config {
    Config { state: &["s"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &Step) -> Result {
    if step.action_taken == "Start" {
      self.0 = Some(Fixture::start());
      return Ok(());
    }
    self.0.as_mut().ok_or_else(|| IllegalStateException::new("trace has not started".into()))?.step(&step.action_taken)
  }
}

impl State<PipeDriver> for PipeState {
  fn from_driver(driver: &PipeDriver) -> Result<Self> {
    let fixture = driver.0.as_ref().ok_or_else(|| IllegalStateException::new("trace has not started".into()))?;
    let first = fixture.first.observed()?;
    let second = fixture.second.observed()?;
    Ok(Self { outcome: fixture.outcome()?, first, second, system_terminated: fixture.system.is_terminated() })
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn an_ask_pipes_its_reply_or_its_expiry_once_mbt() {
  let mut failures = Vec::new();
  for run in RUNS {
    let config = TestRunner {
      test_name: run.to_string(),
      gen_config: TestConfig {
        spec: SPEC.to_string(),
        main: None,
        test: run.to_string(),
        max_samples: Some(1),
        seed: SEED.to_string(),
      },
    };
    if let Err(error) = run_test(PipeDriver::default(), config) {
      failures.push(format!("{run}: {error:#}"));
    }
  }
  assert!(failures.is_empty(), "the real ask does not follow these runs:\n{}", failures.join("\n"));
}

// Negative controls (#853): each mutant breaks one rule of the model, and the
// real ask rejects the run it changes, at the first state that differs and on
// what the rule decides (#979). The first is the ask before #1452, and the
// next two are the ask before #1455.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn an_ask_rejects_each_mutant_of_its_pipe() {
  let failures: fn(&PipeState, &PipeState) -> bool =
    |model, rust| (model.first.failures, model.second.failures) != (rust.first.failures, rust.second.failures);
  let replies: fn(&PipeState, &PipeState) -> bool =
    |model, rust| (model.first.replies, model.second.replies) != (rust.first.replies, rust.second.replies);
  let mutants: [RunMutant<'_, PipeState>; 6] = [
    // #1452: the termination of the asked recipient's system leaves the
    // deadline running, so the pending ask still expires.
    RunMutant {
      name: "termination-keeps-deadline",
      from: "transition(if (s.systemTerminated) s else complete(s, TimedOut), Expire)",
      to: "transition(complete(s, TimedOut), Expire)",
      run: "terminateThenExpireTest",
      at: "Expire",
      differs: failures,
    },
    // #1455: the expiry drops the recipients piped to before it.
    RunMutant {
      name: "expiry-drops-the-piped",
      from: "else if (isFailureOutcome(outcome)) { ...p, failures: p.failures + 1 }\n    else p",
      to: "else p",
      run: "pipeThenExpireTest",
      at: "Expire",
      differs: failures,
    },
    // #1863: a pre-deadline Status.Failure drops the recipients piped to before it.
    RunMutant {
      name: "fail-drops-the-piped",
      from: "outcome == Failed or outcome == TimedOut",
      to: "outcome == TimedOut",
      run: "pipeThenFailTest",
      at: "Fail",
      differs: failures,
    },
    // #1455: a pipe after the expiry sends nothing.
    RunMutant {
      name: "pipe-after-expiry-silent",
      from: "else deliver({ ...p, piped: true }, outcome)",
      to: "else if (outcome == TimedOut) { ...p, piped: true }\n    else deliver({ ...p, piped: true }, outcome)",
      run: "expireThenPipeTest",
      at: "PipeFirst",
      differs: failures,
    },
    // A reply after the expiry is piped too.
    RunMutant {
      name: "reply-after-expiry-piped",
      from: "if (r.outcome != Pending) r",
      to: "if (r.outcome != Pending and outcome == TimedOut) r\n    else if (r.outcome != Pending) { ...r, first: if (r.first.piped) deliver(r.first, outcome) else r.first }",
      run: "expireThenReplyTest",
      at: "Reply",
      differs: replies,
    },
    // The deadline after a reply pipes a failure too.
    RunMutant {
      name: "expiry-after-reply-piped",
      from: "transition(if (s.systemTerminated) s else complete(s, TimedOut), Expire)",
      to: "transition(if (s.systemTerminated) s else if (s.outcome == Replied) { ...s, first: deliver(s.first, TimedOut) } else complete(s, TimedOut), Expire)",
      run: "replyThenExpireTest",
      at: "Expire",
      differs: failures,
    },
  ];
  assert_rejects_run_mutants(SPEC, SEED, &mutants, PipeDriver::default);
}
