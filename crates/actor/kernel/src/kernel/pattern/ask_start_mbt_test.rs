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

//! Replays the runs of `specs/ask_start.qnt` against a real ask: to a live
//! actor, a stopped one, an empty reference and dead letters, with a zero or
//! a positive timeout (#1299, #1300, #1301), through a selection before
//! and after its system terminates (#1646), and on behalf of a sender, whom
//! the failure names (#1304).

use crate::kernel::tests::dilated;
use alloc::format;
use alloc::string::ToString;
use alloc::vec::Vec;
use core::any::type_name;
use core::fmt;
use core::time::Duration;

use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config as TestRunner, TestConfig},
  Config, Driver, Result, State, Step,
};
use serde::Deserialize;
use spin::Mutex;

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_selection::ActorSelection;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::dead_letter::DeadLetter;
use crate::kernel::actor::error::IllegalStateException;
use crate::kernel::actor::scheduler::ScheduleError;
use crate::kernel::actor::Actor;
use crate::kernel::actor::ActorContext;
use crate::kernel::actor::Props;
use crate::kernel::event::EventClass;
use crate::kernel::message::Message;
use crate::kernel::pattern::{AskError, AskFuture, NonPositiveAskTimeoutError};
use crate::kernel::routing::AskTimeoutException;
use crate::kernel::sync::Arc;
use crate::kernel::tests::{assert_rejects_run_mutants, ChannelBoundary, RunMutant};
use crate::kernel::timing::timeout::Timeout;

use crate::kernel::actor::supervision::ActorError;
use core::result;
const SPEC: &str = "../../crates/actor/kernel/specs/interface/ask_start_contract.qnt";
const SEED: &str = "0x1299";
const RUNS: [&str; 16] = [
  "deadLettersFailAtOnceTest",
  "emptyReferenceFailsAtOnceTest",
  "stoppedRecipientFailsBeforeTheTimeoutIsCheckedTest",
  "zeroTimeoutIsNotSentTest",
  "positiveTimeoutExpiresTest",
  "positiveTimeoutRepliedTest",
  "selectionPositiveRepliedTest",
  "selectionAfterTerminationIsRefusedTest",
  "selectionZeroAfterTerminationIsNotSentTest",
  "namedSenderExpiresTest",
  "namedSenderDeadLettersFailAtOnceTest",
  "namedSenderZeroTimeoutIsNotSentTest",
  "namedSenderRepliedTest",
  "selectionNamedSenderExpiresTest",
  "selectionNamedSenderZeroIsNotSentTest",
  "selectionNamedSenderAfterTerminationIsRefusedTest",
];
const QUESTION: &str = "question";
/// Long enough that no step before `Expire` reaches the deadline on a slow
/// runner: the ask's deadline is read on the host's real wait clock.
const POSITIVE: Duration = Duration::from_secs(5);

/// What the live recipient saw: the questions it received and the sender of
/// the last one.
#[derive(Default)]
struct Received {
  questions: usize,
  sender: Option<ActorRef>,
}

struct Recipient(Arc<Mutex<Received>>);

impl Actor for Recipient {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    if message.downcast_ref::<&str>() == Some(&QUESTION) {
      let mut received = self.0.lock();
      received.questions += 1;
      received.sender = Some(context.sender());
    };
    Ok(())
  }
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum RecipientKind {
  Live,
  Stopped,
  Empty,
  DeadLetters,
}

struct Fixture {
  system: ActorSystem,
  kind: RecipientKind,
  recipient: ActorRef,
  received: Arc<Mutex<Received>>,
  dead_letters: Arc<Mutex<usize>>,
  future: Option<AskFuture>,
  /// The selection the ask went through, when it did not go to the
  /// recipient's handle.
  selection: Option<ActorSelection>,
  /// The sender the ask is made on behalf of, when the caller names one.
  sender: Option<ActorRef>,
}

impl Fixture {
  fn start(kind: RecipientKind) -> Result<Self> {
    let mut system = ActorSystem::new("AskStartMBT", Arc::new(ChannelBoundary::new()));
    let dead_letters = Arc::new(Mutex::new(0));
    let counted = dead_letters.clone();
    let listener = system.function_ref("dead-letters", move |_: Option<&ActorRef>, message: Message| {
      if message.downcast_ref::<DeadLetter>().is_some_and(|letter| letter.message().downcast_ref() == Some(&QUESTION)) {
        *counted.lock() += 1;
      }
    });
    if !system.event_stream().subscribe(Some(listener), EventClass::of::<DeadLetter>()) {
      return Err(IllegalStateException::new("the dead letter listener was not subscribed".into()).into());
    }
    let received = Arc::new(Mutex::new(Received::default()));
    let recipient = match kind {
      | RecipientKind::Live => system.actor_of({
        let received = received.clone();
        Props::new(move || Recipient(received.clone()))
      }),
      | RecipientKind::Empty => {
        let unknown = system.dead_letters().path().parent().with_child("user").with_child("unknown");
        system.resolve_actor_ref(&unknown)
      },
      | RecipientKind::DeadLetters => system.dead_letters(),
      | RecipientKind::Stopped => {
        return Err(IllegalStateException::new("a trace starts with a recipient that runs or never ran".into()).into());
      },
    };
    system.run_until_idle();
    Ok(Self { system, kind, recipient, received, dead_letters, future: None, selection: None, sender: None })
  }

  fn step(&mut self, action: &str) -> Result {
    match action {
      | "Stop" => {
        self.system.stop(&self.recipient);
        self.kind = RecipientKind::Stopped;
      },
      | "TerminateSystem" => {
        let terminated = self.system.terminate();
        self.system.run_until_idle();
        if terminated.try_await_result(dilated(POSITIVE)).is_err() {
          return Err(IllegalStateException::new("the system did not terminate cleanly".into()).into());
        }
      },
      | "NameSender" => self.sender = Some(self.system.actor_of(Props::empty())),
      | "AskZero" => self.ask(Duration::ZERO),
      | "AskPositive" => self.ask(dilated(POSITIVE)),
      | "SelectZero" => self.select(Duration::ZERO),
      | "SelectPositive" => self.select(dilated(POSITIVE)),
      | "Reply" => {
        let sender = self.received.lock().sender.clone();
        let sender = sender.ok_or_else(|| IllegalStateException::new("the question has no sender".into()))?;
        sender.tell("reply", self.recipient.clone());
      },
      | "Expire" => {
        let future = self.future.as_ref().ok_or_else(|| IllegalStateException::new("nothing was asked".into()))?;
        drop(future.try_await_result(dilated(POSITIVE * 3)));
      },
      | other => return Err(IllegalStateException::new(format!("unexpected ask action {other}")).into()),
    }
    self.system.run_until_idle();
    Ok(())
  }

  fn ask(&mut self, timeout: Duration) {
    let timeout = Timeout::new(timeout);
    self.future = Some(match &self.sender {
      | Some(sender) => self.recipient.ask_with_sender(QUESTION, timeout, sender),
      | None => self.recipient.ask_with_timeout(QUESTION, timeout),
    });
  }

  fn select(&mut self, timeout: Duration) {
    let selection = self.system.actor_selection(&self.recipient.path());
    let timeout = Timeout::new(timeout);
    self.future = Some(match &self.sender {
      | Some(sender) => selection.ask_with_sender(QUESTION, timeout, sender),
      | None => selection.ask_with_timeout(QUESTION, timeout),
    });
    self.selection = Some(selection);
  }

  /// The outcome of the ask, and whether its failure names a sender: the
  /// failure is compared with the one that names the fixture's sender and
  /// with the one that names none.
  fn outcome(&self) -> Result<(Outcome, bool)> {
    let Some(future) = &self.future else {
      return Ok((Outcome::NotAsked, false));
    };
    let asked: &dyn fmt::Display = match &self.selection {
      | Some(selection) => selection,
      | None => &self.recipient,
    };
    let message_type = type_name::<&str>();
    let named = |sender: Option<&ActorRef>| {
      (
        AskTimeoutException::recipient_terminated(asked, message_type, sender),
        AskTimeoutException::timed_out(asked, dilated(POSITIVE), message_type, sender),
        NonPositiveAskTimeoutError::new(asked, message_type, sender),
      )
    };
    let (terminated, timed_out, not_sent) = named(None);
    let (terminated_from, timed_out_from, not_sent_from) = named(self.sender.as_ref());
    let refused = ScheduleError::SchedulerShutDown("cannot enqueue after timer shutdown".into());
    Ok(match future.try_await_result(Duration::ZERO) {
      | Err(AskError::WaitTimedOut) => (Outcome::Pending, false),
      | Ok(message) if message.downcast_ref::<&str>() == Some(&"reply") => (Outcome::Replied, false),
      | Err(AskError::AskTimedOut(cause)) if cause == terminated => (Outcome::RecipientTerminated, false),
      | Err(AskError::AskTimedOut(cause)) if cause == terminated_from => (Outcome::RecipientTerminated, true),
      | Err(AskError::AskTimedOut(cause)) if cause == timed_out => (Outcome::TimedOut, false),
      | Err(AskError::AskTimedOut(cause)) if cause == timed_out_from => (Outcome::TimedOut, true),
      | Err(AskError::Failed(cause)) if cause.downcast_ref::<NonPositiveAskTimeoutError>() == Some(&not_sent) => {
        (Outcome::NotSent, false)
      },
      | Err(AskError::Failed(cause)) if cause.downcast_ref::<NonPositiveAskTimeoutError>() == Some(&not_sent_from) => {
        (Outcome::NotSent, true)
      },
      | Err(AskError::Failed(cause)) if cause.downcast_ref::<ScheduleError>() == Some(&refused) => {
        (Outcome::Refused, false)
      },
      | other => return Err(IllegalStateException::new(format!("unexpected ask result {other:?}")).into()),
    })
  }
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Asker {
  NoSender,
  Named,
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Outcome {
  NotAsked,
  Pending,
  Replied,
  RecipientTerminated,
  NotSent,
  TimedOut,
  Refused,
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct AskState {
  recipient: RecipientKind,
  system_terminated: bool,
  asker: Asker,
  outcome: Outcome,
  failure_names_sender: bool,
  delivered: usize,
  dead_letters: usize,
}

#[derive(Default)]
struct AskStartDriver(Option<Fixture>);

impl ReplayDriver for AskStartDriver {
  type State = AskState;

  fn config() -> ReplayConfig {
    ReplayConfig::from(Config { state: &["s"], nondet: &["lastAction"] })
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    let kind = match step.action_taken() {
      | "InitLive" => RecipientKind::Live,
      | "InitEmpty" => RecipientKind::Empty,
      | "InitDeadLetters" => RecipientKind::DeadLetters,
      | action => {
        let fixture = self.0.as_mut().ok_or_else(|| IllegalStateException::new("trace has not started".into()))?;
        return fixture.step(action);
      },
    };
    self.0 = Some(Fixture::start(kind)?);
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for AskStartDriver {
  type State = AskState;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<AskStartDriver> for AskState {
  fn from_driver(driver: &AskStartDriver) -> Result<Self> {
    let fixture = driver.0.as_ref().ok_or_else(|| IllegalStateException::new("trace has not started".into()))?;
    let recipient = match fixture.kind {
      | RecipientKind::Live if fixture.recipient.is_terminated() => RecipientKind::Stopped,
      | kind => kind,
    };
    let (outcome, failure_names_sender) = fixture.outcome()?;
    Ok(Self {
      recipient,
      system_terminated: fixture.system.is_terminated(),
      asker: if fixture.sender.is_some() { Asker::Named } else { Asker::NoSender },
      outcome,
      failure_names_sender,
      delivered: fixture.received.lock().questions,
      dead_letters: *fixture.dead_letters.lock(),
    })
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn an_ask_decides_at_once_for_a_terminated_recipient_and_a_zero_timeout_mbt() {
  let mut failures = Vec::new();
  for run in RUNS {
    let config = TestRunner {
      test_name: run.to_string(),
      gen_config: TestConfig {
        spec: SPEC.to_string(),
        main: Some("ask_start".to_string()),
        test: run.to_string(),
        max_samples: Some(1),
        seed: SEED.to_string(),
      },
    };
    let replay_result = if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, AskStartDriver::default())
    } else {
      run_test(AskStartDriver::default(), config)
    };
    if let Err(error) = replay_result {
      failures.push(format!("{run}: {error:#}"));
    }
  }
  assert!(failures.is_empty(), "the real ask does not follow these runs:\n{}", failures.join("\n"));
}

// Negative controls (#853): each mutant is the ask before #1299, #1300 or #1646, and
// the real ask rejects the run it changes, at the first state that differs and
// on the outcome the rule decides (#979).
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn an_ask_rejects_each_mutant_of_its_start() {
  let waits_for_the_deadline = "{ ...r, outcome: RecipientTerminated, deadLetters: r.deadLetters + 1 }";
  let waits = "{ ...r, outcome: Pending, deadLetters: r.deadLetters + 1 }";
  let differs: fn(&AskState, &AskState) -> bool = |model, rust| model.outcome != rust.outcome;
  let names: fn(&AskState, &AskState) -> bool = |model, rust| model.failure_names_sender != rust.failure_names_sender;
  let mutants: [RunMutant<'_, AskState>; 8] = [
    // #1299: an ask to dead letters waits for its deadline.
    RunMutant {
      name: "dead-letters-wait",
      from: waits_for_the_deadline,
      to: waits,
      run: "deadLettersFailAtOnceTest",
      at: "AskPositive",
      differs,
    },
    // #1299: an ask to an empty reference waits for its deadline.
    RunMutant {
      name: "empty-reference-waits",
      from: waits_for_the_deadline,
      to: waits,
      run: "emptyReferenceFailsAtOnceTest",
      at: "AskPositive",
      differs,
    },
    // #1299: a stopped recipient is not looked at before the timeout.
    RunMutant {
      name: "stopped-recipient-checked-after-the-timeout",
      from: "else if (r.recipient != Live) { ...r, outcome: RecipientTerminated, deadLetters: r.deadLetters + 1 }\n    else if (timeout != Positive) { ...r, outcome: NotSent }",
      to: "else if (timeout != Positive) { ...r, outcome: NotSent }\n    else if (r.recipient != Live) { ...r, outcome: RecipientTerminated, deadLetters: r.deadLetters + 1 }",
      run: "stoppedRecipientFailsBeforeTheTimeoutIsCheckedTest",
      at: "AskZero",
      differs,
    },
    // #1300: a zero timeout sends the question and times out.
    RunMutant {
      name: "zero-timeout-sends",
      from: "else if (r.recipient != Live) { ...r, outcome: RecipientTerminated, deadLetters: r.deadLetters + 1 }\n    else if (timeout != Positive) { ...r, outcome: NotSent }",
      to: "else if (r.recipient != Live) { ...r, outcome: RecipientTerminated, deadLetters: r.deadLetters + 1 }\n    else if (timeout != Positive) { ...r, outcome: TimedOut, delivered: r.delivered + 1 }",
      run: "zeroTimeoutIsNotSentTest",
      at: "AskZero",
      differs,
    },
    // #1646: a selection ask after its system terminated sends nothing and
    // stays pending until its deadline.
    RunMutant {
      name: "selection-after-termination-waits",
      from: "else if (r.systemTerminated) { ...r, outcome: Refused }",
      to: "else if (r.systemTerminated) { ...r, outcome: Pending }",
      run: "selectionAfterTerminationIsRefusedTest",
      at: "SelectPositive",
      differs,
    },
    // #1304: no failure names the sender the ask was made on behalf of.
    RunMutant {
      name: "sender-never-named",
      from: "pure def namesSender(r: AskState): bool = r.asker == Named and namingOutcomes.contains(r.outcome)",
      to: "pure def namesSender(r: AskState): bool = false",
      run: "namedSenderExpiresTest",
      at: "Expire",
      differs: names,
    },
    // #1304: the failure of an ask to a terminated recipient drops the sender.
    RunMutant {
      name: "terminated-recipient-drops-sender",
      from: "val namingOutcomes: Set[Outcome] = Set(RecipientTerminated, NotSent, UnsupportedRecipient, TimedOut)",
      to: "val namingOutcomes: Set[Outcome] = Set(NotSent, UnsupportedRecipient, TimedOut)",
      run: "namedSenderDeadLettersFailAtOnceTest",
      at: "AskPositive",
      differs: names,
    },
    // #1304: the failure of an ask with a zero timeout drops the sender.
    RunMutant {
      name: "zero-timeout-drops-sender",
      from: "val namingOutcomes: Set[Outcome] = Set(RecipientTerminated, NotSent, UnsupportedRecipient, TimedOut)",
      to: "val namingOutcomes: Set[Outcome] = Set(RecipientTerminated, UnsupportedRecipient, TimedOut)",
      run: "selectionNamedSenderZeroIsNotSentTest",
      at: "SelectZero",
      differs: names,
    },
  ];
  assert_rejects_run_mutants(SPEC, SEED, &mutants, AskStartDriver::default);
}
