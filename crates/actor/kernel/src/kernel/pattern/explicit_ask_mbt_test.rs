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

//! Replays the runs of `specs/interface/explicit_ask_contract.qnt` against the real explicit ask
//! (`ask_with_reply_to`) of an actor reference and of a selection (#1776),
//! and against the explicit ask on behalf of a sender
//! (`ask_with_reply_to_and_sender`), whose failures name the sender (#1304).
//! The runs of an actor reference from no sender also go through the ask that
//! sends an envelope around the question (`ask_with_reply_to_in_envelope`).

use alloc::boxed::Box;
use alloc::format;
use alloc::string::{String, ToString};
use alloc::vec::Vec;
use core::any::{type_name, Any};
use core::fmt;
use core::result::Result as ActorResult;
use core::time::Duration;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::thread;

use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config as TestRunner, TestConfig},
  Config, Driver, Result, State, Step,
};
use serde::Deserialize;
use spin::Mutex;

use crate::kernel::actor::actor_path::ActorPath;
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_selection::ActorSelection;
use crate::kernel::actor::actor_system::configuration::SchedulerSettings;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::dead_letter::DeadLetter;
use crate::kernel::actor::error::IllegalStateError;
use crate::kernel::actor::scheduler::ScheduleError;
use crate::kernel::actor::setup::ActorSystemSetup;
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::actor::Actor;
use crate::kernel::actor::ActorContext;
use crate::kernel::actor::Props;
use crate::kernel::actor::Status;
use crate::kernel::event::EventClass;
use crate::kernel::executor::ShardBoundary;
use crate::kernel::message::Message;
use crate::kernel::pattern::{AskError, AskFuture, NonPositiveAskTimeoutError};
use crate::kernel::routing::AskTimeoutError;
use crate::kernel::sync::Arc;
use crate::kernel::tests::{assert_rejects_run_mutants, dilated, ChannelBoundary, RunMutant};
use crate::kernel::timing::timeout::Timeout;
use fraktor_actor_port::supervision::FailureCatcher;
use fraktor_actor_port::thread::{NoThread, ThreadSpawner};
use fraktor_actor_port::WakeSignal;

const SPEC: &str = "../../crates/actor/kernel/specs/interface/explicit_ask_contract.qnt";
const SEED: &str = "0x1776";
const RUNS: [&str; 22] = [
  "refRepliedTest",
  "selectionRepliedTest",
  "lateReplyGoesToDeadLettersTest",
  "statusFailureFailsTest",
  "stoppedRecipientGetsTheQuestionForDeadLettersTest",
  "zeroTimeoutBuildsForDeadLettersTest",
  "selectionZeroBuildsForDeadLettersTest",
  "expiryNamesTheBuiltQuestionTest",
  "reentrantReplyCompletesBeforeTheQuestionTest",
  "reentrantReplyAfterTheDeadlineIsADeadLetterTest",
  "slowFactoryTimesOutUnnamedTest",
  "panickingFactoryLeavesAddressForSchedulerTest",
  "selectionAfterTerminationSkipsTheFactoryTest",
  "namedSenderExpiryNamesItTest",
  "namedSenderSlowFactoryNamesItTest",
  "selectionNamedSenderExpiryNamesItTest",
  "selectionSlowFactoryTimesOutUnnamedTest",
  "selectionNamedSenderSlowFactoryNamesItTest",
  "namedSenderStoppedRecipientNamesItTest",
  "namedSenderZeroTimeoutNamesItTest",
  "selectionNamedSenderZeroNamesItTest",
  "namedSenderReplyNamesNoOneTest",
];
/// The runs that ask an actor reference from no sender, which is what an ask with an envelope does.
const ENVELOPED_RUNS: [&str; 10] = [
  "refRepliedTest",
  "lateReplyGoesToDeadLettersTest",
  "statusFailureFailsTest",
  "stoppedRecipientGetsTheQuestionForDeadLettersTest",
  "zeroTimeoutBuildsForDeadLettersTest",
  "expiryNamesTheBuiltQuestionTest",
  "reentrantReplyCompletesBeforeTheQuestionTest",
  "reentrantReplyAfterTheDeadlineIsADeadLetterTest",
  "slowFactoryTimesOutUnnamedTest",
  "panickingFactoryLeavesAddressForSchedulerTest",
];
/// Long enough that no step before `Expire` reaches the deadline on a slow
/// runner: the ask's deadline is read on the host's real wait clock.
const POSITIVE: Duration = Duration::from_secs(3);
/// The timeout of the ask whose factory outlives it: the factory waits
/// three times as long before it replies.
const LATE: Duration = Duration::from_millis(50);
const REPLY: &str = "reply";
const EARLY: &str = "early";
const REFUSED: &str = "refused by the recipient";

/// Scales `duration` by `FRAKTOR_TEST_TIME_FACTOR`, as CI slows the runner's
/// clock down.
/// The question, carrying the address the answer goes to.
struct Request {
  reply_to: ActorRef,
}

/// The message that carries a question, whose type no failure may name.
struct Envelope(Request);

/// Returns the question that `message` is, or the one in its envelope if the question has to be in one.
fn question_of(message: &Message, enveloped: bool) -> Option<&Request> {
  if enveloped {
    return message.downcast_ref::<Envelope>().map(|Envelope(request)| request);
  }
  message.downcast_ref::<Request>()
}

/// What the recipient saw: the questions it received and the address the
/// last one carried.
#[derive(Default)]
struct Received {
  questions: usize,
  reply_to: Option<ActorRef>,
}

struct Recipient {
  received: Arc<Mutex<Received>>,
  enveloped: bool,
}

impl Actor for Recipient {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> ActorResult<(), ActorError> {
    if let Some(request) = question_of(&message, self.enveloped) {
      let mut received = self.received.lock();
      received.questions += 1;
      received.reply_to = Some(request.reply_to.clone());
    };
    Ok(())
  }
}

/// What the factories saw: how often one ran and the path of the address it
/// was given. The path only, so the fixture does not keep the address alive.
#[derive(Default)]
struct Built {
  calls: usize,
  path: Option<ActorPath>,
}

struct Fixture {
  system: ActorSystem,
  recipient: ActorRef,
  received: Arc<Mutex<Received>>,
  built: Arc<Mutex<Built>>,
  dead_letters: Arc<Mutex<usize>>,
  future: Option<AskFuture>,
  selection: Option<ActorSelection>,
  panicked: bool,
  /// The timeout of the last ask.
  timeout: Duration,
  /// The address a panicking factory kept before it panicked.
  kept: Arc<Mutex<Option<ActorRef>>>,
  /// The sender the ask is made on behalf of, when the caller names one.
  sender: Option<ActorRef>,
  /// Whether the question goes out in an envelope.
  enveloped: bool,
}

struct StdThreadSpawner;

impl ThreadSpawner for StdThreadSpawner {
  fn spawn(&self, name: &str, body: Box<dyn FnOnce() + Send>) -> ActorResult<(), NoThread> {
    thread::Builder::new()
      .name(String::from(name))
      .spawn(body)
      .map(|_| ())
      .map_err(|error| NoThread::new(Box::new(error)))
  }
}

struct ThreadedBoundary(ChannelBoundary);

impl ShardBoundary for ThreadedBoundary {
  fn failure_catcher(&self) -> Option<Arc<dyn FailureCatcher>> {
    self.0.failure_catcher()
  }

  fn exit_on_fatal_error(&self) {
    self.0.exit_on_fatal_error();
  }

  fn monotonic_time(&self) -> Option<Duration> {
    self.0.monotonic_time()
  }

  fn thread_spawner(&self) -> Option<Arc<dyn ThreadSpawner>> {
    Some(Arc::new(StdThreadSpawner))
  }

  fn wake_signal(&self) -> Option<Arc<dyn WakeSignal>> {
    self.0.wake_signal()
  }

  fn close(&self) {
    self.0.close();
  }
}

impl Fixture {
  fn start(enveloped: bool) -> Result<Self> {
    let setup = ActorSystemSetup::empty().with_setup(SchedulerSettings::new(Duration::from_millis(10)));
    let mut system =
      ActorSystem::with_setup("ExplicitAskMBT", Arc::new(ThreadedBoundary(ChannelBoundary::new())), setup);
    let dead_letters = Arc::new(Mutex::new(0));
    let counted = dead_letters.clone();
    let listener = system.function_ref("dead-letters", move |_: Option<&ActorRef>, message: Message| {
      if let Some(letter) = message.downcast_ref::<DeadLetter>() {
        let text = letter.message().downcast_ref::<&str>();
        if question_of(letter.message(), enveloped).is_some() || text == Some(&REPLY) || text == Some(&EARLY) {
          *counted.lock() += 1;
        }
      }
    });
    if !system.event_stream().subscribe(Some(listener), EventClass::of::<DeadLetter>()) {
      return Err(IllegalStateError::new("the dead letter listener was not subscribed".into()).into());
    }
    let received = Arc::new(Mutex::new(Received::default()));
    let recipient = system.actor_of({
      let received = received.clone();
      Props::new(move || Recipient { received: received.clone(), enveloped })
    });
    system.run_until_idle();
    Ok(Self {
      system,
      recipient,
      received,
      built: Arc::new(Mutex::new(Built::default())),
      dead_letters,
      future: None,
      selection: None,
      panicked: false,
      timeout: dilated(POSITIVE),
      kept: Arc::new(Mutex::new(None)),
      sender: None,
      enveloped,
    })
  }

  /// Asks the recipient with `factory`, on behalf of the fixture's sender
  /// when it names one.
  fn ask_ref(&self, factory: impl FnOnce(ActorRef) -> Request, timeout: Duration) -> AskFuture {
    match &self.sender {
      | None if self.enveloped => {
        let envelope = |request| Message::new(Envelope(request));
        self.recipient.ask_with_reply_to_in_envelope(factory, envelope, Timeout::new(timeout))
      },
      | Some(sender) => self.recipient.ask_with_reply_to_and_sender(factory, Timeout::new(timeout), sender),
      | None => self.recipient.ask_with_reply_to(factory, Timeout::new(timeout)),
    }
  }

  /// Asks a selection of the recipient with `factory`, on behalf of the
  /// fixture's sender when it names one.
  fn ask_selection<M: Any + Send + Sync>(
    &mut self,
    factory: impl FnOnce(ActorRef) -> M,
    timeout: Duration,
  ) -> AskFuture {
    let selection = self.system.actor_selection(&self.recipient.path());
    let future = match &self.sender {
      | Some(sender) => selection.ask_with_reply_to_and_sender(factory, Timeout::new(timeout), sender),
      | None => selection.ask_with_reply_to(factory, Timeout::new(timeout)),
    };
    self.selection = Some(selection);
    future
  }

  /// A factory that outlives `timeout` before it builds the question.
  fn slow_factory(&self, timeout: Duration) -> impl FnOnce(ActorRef) -> Request {
    let factory = self.factory();
    move |reply_to: ActorRef| {
      thread::sleep(timeout * 3);
      factory(reply_to)
    }
  }

  fn factory(&self) -> impl FnOnce(ActorRef) -> Request {
    let built = self.built.clone();
    move |reply_to| {
      let mut seen = built.lock();
      seen.calls += 1;
      seen.path = Some(reply_to.path());
      drop(seen);
      Request { reply_to }
    }
  }

  fn step(&mut self, action: &str) -> Result {
    match action {
      | "Stop" => self.system.stop(&self.recipient),
      | "TerminateSystem" => {
        let terminated = self.system.terminate();
        self.system.run_until_idle();
        if terminated.try_await_result(dilated(POSITIVE)).is_err() {
          return Err(IllegalStateError::new("the system did not terminate cleanly".into()).into());
        }
      },
      | "NameSender" => self.sender = Some(self.system.actor_of(Props::empty())),
      | "AskZero" => self.ask(Duration::ZERO),
      | "AskPositive" => self.ask(dilated(POSITIVE)),
      | "AskReentrant" => {
        let factory = self.factory();
        let future = self.ask_ref(
          move |reply_to: ActorRef| {
            reply_to.tell(EARLY, reply_to.clone());
            factory(reply_to)
          },
          dilated(POSITIVE),
        );
        self.future = Some(future);
      },
      | "AskReentrantLate" => {
        let factory = self.factory();
        let timeout = dilated(LATE);
        let future = self.ask_ref(
          move |reply_to: ActorRef| {
            thread::sleep(timeout * 3);
            reply_to.tell(EARLY, reply_to.clone());
            factory(reply_to)
          },
          timeout,
        );
        self.timeout = timeout;
        self.future = Some(future);
      },
      | "AskSlowFactory" => {
        let timeout = dilated(LATE);
        self.future = Some(self.ask_ref(self.slow_factory(timeout), timeout));
        self.timeout = timeout;
      },
      | "SelectSlowFactory" => {
        let timeout = dilated(LATE);
        let factory = self.slow_factory(timeout);
        self.future = Some(self.ask_selection(factory, timeout));
        self.timeout = timeout;
      },
      | "AskPanicking" => {
        let built = self.built.clone();
        let kept = self.kept.clone();
        let result = catch_unwind(AssertUnwindSafe(|| {
          self.ask_ref(
            move |reply_to: ActorRef| -> Request {
              let mut seen = built.lock();
              seen.calls += 1;
              seen.path = Some(reply_to.path());
              drop(seen);
              *kept.lock() = Some(reply_to);
              panic!("the factory fails")
            },
            dilated(POSITIVE),
          )
        }));
        if result.is_ok() {
          return Err(IllegalStateError::new("the panicking factory returned".into()).into());
        }
        self.panicked = true;
      },
      | "SelectZero" => self.select(Duration::ZERO),
      | "SelectPositive" => self.select(dilated(POSITIVE)),
      | "Reply" => self.reply_to()?.tell(REPLY, self.recipient.clone()),
      | "ReplyFailure" => {
        self.reply_to()?.tell(Status::failure(AskTimeoutError::new(REFUSED)), self.recipient.clone());
      },
      | "Expire" => {
        let future = self.future.as_ref().ok_or_else(|| IllegalStateError::new("nothing was asked".into()))?;
        drop(future.try_await_result(dilated(POSITIVE * 3)));
      },
      | other => return Err(IllegalStateError::new(format!("unexpected explicit ask action {other}")).into()),
    }
    self.system.run_until_idle();
    Ok(())
  }

  fn ask(&mut self, timeout: Duration) {
    self.timeout = timeout;
    self.future = Some(self.ask_ref(self.factory(), timeout));
  }

  fn select(&mut self, timeout: Duration) {
    self.timeout = timeout;
    let factory = self.factory();
    self.future = Some(self.ask_selection(factory, timeout));
  }

  fn reply_to(&self) -> Result<ActorRef> {
    let reply_to = self.received.lock().reply_to.clone();
    Ok(reply_to.ok_or_else(|| IllegalStateError::new("the question carried no address".into()))?)
  }

  fn built_for(&self) -> Result<BuiltFor> {
    let Some(path) = self.built.lock().path.clone() else {
      return Ok(BuiltFor::NotBuilt);
    };
    if path == self.system.dead_letters().path() {
      return Ok(BuiltFor::DeadLettersAddress);
    }
    if path.to_string_without_address().contains("/temp/") {
      return Ok(BuiltFor::TempAddress);
    }
    Err(IllegalStateError::new(format!("the factory got an unexpected address {path}")).into())
  }

  fn temp_open(&self) -> Result<bool> {
    if self.built_for()? != BuiltFor::TempAddress {
      return Ok(false);
    }
    let path = self.built.lock().path.clone().ok_or_else(|| IllegalStateError::new("no address".into()))?;
    Ok(self.recipient.actor_tree().and_then(|tree| tree.temp_actor(path.name())).is_some())
  }

  /// The outcome of the ask, and whether its failure names a sender: the
  /// failure is compared with the one that names the fixture's sender and
  /// with the one that names none.
  fn outcome(&self) -> Result<(Outcome, bool)> {
    if self.panicked {
      return Ok((Outcome::FactoryPanicked, false));
    }
    let Some(future) = &self.future else {
      return Ok((Outcome::NotAsked, false));
    };
    let asked: &dyn fmt::Display = match &self.selection {
      | Some(selection) => selection,
      | None => &self.recipient,
    };
    let message_type = type_name::<Request>();
    let refused = AskTimeoutError::new(REFUSED);
    let result = future.try_await_result(Duration::ZERO);
    let failures = |sender: Option<&ActorRef>| {
      let timed_out = |question_type| AskTimeoutError::timed_out(asked, self.timeout, question_type, sender);
      match &result {
        | Err(AskError::AskTimedOut(cause))
          if *cause == AskTimeoutError::recipient_terminated(asked, message_type, sender) =>
        {
          Some(Outcome::RecipientTerminated)
        },
        | Err(AskError::AskTimedOut(cause)) if *cause == timed_out(message_type) => Some(Outcome::TimedOut),
        | Err(AskError::AskTimedOut(cause)) if *cause == timed_out("unknown") => Some(Outcome::TimedOutUnnamed),
        | Err(AskError::Failed(cause))
          if cause.downcast_ref::<NonPositiveAskTimeoutError>()
            == Some(&NonPositiveAskTimeoutError::new(asked, message_type, sender)) =>
        {
          Some(Outcome::NotSent)
        },
        | _ => None,
      }
    };
    if let Some(outcome) = failures(None) {
      return Ok((outcome, false));
    }
    if let Some(outcome) = self.sender.as_ref().and_then(|sender| failures(Some(sender))) {
      return Ok((outcome, true));
    }
    Ok((
      match result {
        | Err(AskError::WaitTimedOut) => Outcome::Pending,
        | Ok(message) if message.downcast_ref::<&str>() == Some(&REPLY) => Outcome::Replied,
        | Ok(message) if message.downcast_ref::<&str>() == Some(&EARLY) => Outcome::RepliedInFactory,
        | Err(AskError::Failed(cause)) if cause.downcast_ref::<AskTimeoutError>() == Some(&refused) => Outcome::Failed,
        | Err(AskError::Failed(cause)) if cause.downcast_ref::<ScheduleError>().is_some() => Outcome::Refused,
        | other => return Err(IllegalStateError::new(format!("unexpected explicit ask result {other:?}")).into()),
      },
      false,
    ))
  }
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum RecipientKind {
  Live,
  Stopped,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Asker {
  NoSender,
  Named,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum BuiltFor {
  NotBuilt,
  DeadLettersAddress,
  TempAddress,
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Outcome {
  NotAsked,
  Pending,
  Replied,
  RepliedInFactory,
  Failed,
  RecipientTerminated,
  NotSent,
  TimedOut,
  TimedOutUnnamed,
  Refused,
  FactoryPanicked,
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct ExplicitAskState {
  recipient: RecipientKind,
  system_terminated: bool,
  asker: Asker,
  outcome: Outcome,
  failure_names_sender: bool,
  built_for: BuiltFor,
  factory_calls: usize,
  temp_open: bool,
  delivered: usize,
  dead_letters: usize,
}

#[derive(Default)]
struct ExplicitAskDriver {
  fixture: Option<Fixture>,
  enveloped: bool,
}

impl ExplicitAskDriver {
  /// Replays the asks with an envelope around the question.
  fn enveloped() -> Self {
    Self { fixture: None, enveloped: true }
  }
}

impl ReplayDriver for ExplicitAskDriver {
  type State = ExplicitAskState;

  fn config() -> ReplayConfig {
    ReplayConfig::from(Config { state: &["s"], nondet: &["lastAction"] })
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    if step.action_taken() == "InitLive" {
      self.fixture = Some(Fixture::start(self.enveloped)?);
      return Ok(());
    }
    let fixture = self.fixture.as_mut().ok_or_else(|| IllegalStateError::new("trace has not started".into()))?;
    fixture.step(step.action_taken())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for ExplicitAskDriver {
  type State = ExplicitAskState;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<ExplicitAskDriver> for ExplicitAskState {
  fn from_driver(driver: &ExplicitAskDriver) -> Result<Self> {
    let fixture = driver.fixture.as_ref().ok_or_else(|| IllegalStateError::new("trace has not started".into()))?;
    let recipient = if fixture.recipient.is_terminated() { RecipientKind::Stopped } else { RecipientKind::Live };
    let (outcome, failure_names_sender) = fixture.outcome()?;
    let built_for = fixture.built_for()?;
    let temp_open = fixture.temp_open()?;
    let factory_calls = fixture.built.lock().calls;
    let delivered = fixture.received.lock().questions;
    let dead_letters = *fixture.dead_letters.lock();
    Ok(Self {
      recipient,
      system_terminated: fixture.system.is_terminated(),
      asker: if fixture.sender.is_some() { Asker::Named } else { Asker::NoSender },
      outcome,
      failure_names_sender,
      built_for,
      factory_calls,
      temp_open,
      delivered,
      dead_letters,
    })
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn an_explicit_ask_follows_the_runs_of_its_spec_mbt() {
  let mut failures = Vec::new();
  let plain = RUNS.map(|run| (run, ExplicitAskDriver::default as fn() -> ExplicitAskDriver));
  let enveloped = ENVELOPED_RUNS.map(|run| (run, ExplicitAskDriver::enveloped as fn() -> ExplicitAskDriver));
  for (run, driver) in plain.into_iter().chain(enveloped) {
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
    let replay_result = if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver())
    } else {
      run_test(driver(), config)
    };
    if let Err(error) = replay_result {
      failures.push(format!("{run}: {error:#}"));
    }
  }
  assert!(failures.is_empty(), "the real explicit ask does not follow these runs:\n{}", failures.join("\n"));
}

// Negative controls: each mutant is a broken explicit ask, and the real ask
// rejects the run it changes at the step the defect shows in.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn an_explicit_ask_rejects_each_mutant_of_its_spec() {
  let outcome: fn(&ExplicitAskState, &ExplicitAskState) -> bool = |model, rust| model.outcome != rust.outcome;
  let built: fn(&ExplicitAskState, &ExplicitAskState) -> bool =
    |model, rust| model.built_for != rust.built_for || model.factory_calls != rust.factory_calls;
  let temp: fn(&ExplicitAskState, &ExplicitAskState) -> bool = |model, rust| model.temp_open != rust.temp_open;
  let delivered: fn(&ExplicitAskState, &ExplicitAskState) -> bool = |model, rust| model.delivered != rust.delivered;
  let names: fn(&ExplicitAskState, &ExplicitAskState) -> bool =
    |model, rust| model.failure_names_sender != rust.failure_names_sender;
  let mutants: [RunMutant<'_, ExplicitAskState>; 13] = [
    // A zero timeout hands the factory the temporary address.
    RunMutant {
      name: "zero-timeout-builds-for-the-temporary-address",
      from: "deadLetters: r.deadLetters + 1 }\n    else if (not(positive)) { ...builtForDeadLetters(r), outcome: NotSent }",
      to: "deadLetters: r.deadLetters + 1 }\n    else if (not(positive)) { ...started(r), outcome: NotSent, tempOpen: false }",
      run: "zeroTimeoutBuildsForDeadLettersTest",
      at: "AskZero",
      differs: built,
    },
    // A terminated recipient is told without building the question.
    RunMutant {
      name: "terminated-recipient-skips-the-factory",
      from: "if (r.recipient != Live) { ...builtForDeadLetters(r), outcome: RecipientTerminated",
      to: "if (r.recipient != Live) { ...r, outcome: RecipientTerminated",
      run: "stoppedRecipientGetsTheQuestionForDeadLettersTest",
      at: "AskZero",
      differs: built,
    },
    // The timeout is checked before the recipient's termination.
    RunMutant {
      name: "zero-timeout-checked-before-termination",
      from: "if (r.recipient != Live) { ...builtForDeadLetters(r), outcome: RecipientTerminated, deadLetters: r.deadLetters + 1 }\n    else if (not(positive)) { ...builtForDeadLetters(r), outcome: NotSent }",
      to: "if (not(positive)) { ...builtForDeadLetters(r), outcome: NotSent }\n    else if (r.recipient != Live) { ...builtForDeadLetters(r), outcome: RecipientTerminated, deadLetters: r.deadLetters + 1 }",
      run: "stoppedRecipientGetsTheQuestionForDeadLettersTest",
      at: "AskZero",
      differs: outcome,
    },
    // The question is sent before its type is named in the deadline.
    RunMutant {
      name: "question-sent-unnamed",
      from: "factoryCalls: r.factoryCalls + 1, named: true, tempOpen: true",
      to: "factoryCalls: r.factoryCalls + 1, named: false, tempOpen: true",
      run: "expiryNamesTheBuiltQuestionTest",
      at: "Expire",
      differs: outcome,
    },
    // #2475: a panicking factory closes the temporary address on unwind
    // instead of leaving it to the scheduler's timeout (AskSupport.scala L411-416).
    RunMutant {
      name: "panicking-factory-closes-the-address",
      from: "{ ...r, outcome: FactoryPanicked, builtFor: TempAddress, factoryCalls: r.factoryCalls + 1, tempOpen: true }",
      to: "{ ...r, outcome: FactoryPanicked, builtFor: TempAddress, factoryCalls: r.factoryCalls + 1, tempOpen: false }",
      run: "panickingFactoryLeavesAddressForSchedulerTest",
      at: "AskPanicking",
      differs: temp,
    },
    // A reply sent from inside the factory drops the question.
    RunMutant {
      name: "reentrant-reply-drops-the-question",
      from: "pure def askReentrant(r: AskState): AskState =\n    { ...started(r), outcome: RepliedInFactory, tempOpen: false, delivered: r.delivered + 1 }",
      to: "pure def askReentrant(r: AskState): AskState =\n    { ...started(r), outcome: RepliedInFactory, tempOpen: false }",
      run: "reentrantReplyCompletesBeforeTheQuestionTest",
      at: "AskReentrant",
      differs: delivered,
    },
    // #2408: the deadline is reserved only by a look at the ask, so a reply the
    // factory sends long after the deadline completes the ask.
    RunMutant {
      name: "late-reply-in-the-factory-wins",
      from: "{ ...askSlowFactory(r), deadLetters: r.deadLetters + 1 }",
      to: "{ ...started(r), outcome: RepliedInFactory, tempOpen: false, delivered: r.delivered + 1 }",
      run: "reentrantReplyAfterTheDeadlineIsADeadLetterTest",
      at: "AskReentrantLate",
      differs: outcome,
    },
    // A question built after the deadline still names its type.
    RunMutant {
      name: "slow-factory-names-the-question",
      from: "outcome: TimedOutUnnamed, named: false,",
      to: "outcome: TimedOut, named: true,",
      run: "slowFactoryTimesOutUnnamedTest",
      at: "AskSlowFactory",
      differs: outcome,
    },
    // A selection refused by a stopped scheduler still builds the question.
    RunMutant {
      name: "refused-selection-calls-the-factory",
      from: "else if (r.systemTerminated) { ...r, outcome: Refused }",
      to: "else if (r.systemTerminated) { ...r, outcome: Refused, builtFor: TempAddress, factoryCalls: r.factoryCalls + 1 }",
      run: "selectionAfterTerminationSkipsTheFactoryTest",
      at: "SelectPositive",
      differs: built,
    },
    // #1304: no failure names the sender the explicit ask was made on behalf of.
    RunMutant {
      name: "sender-never-named",
      from: "pure def namesSender(r: AskState): bool = r.asker == Named and namingOutcomes.contains(r.outcome)",
      to: "pure def namesSender(r: AskState): bool = false",
      run: "selectionNamedSenderZeroNamesItTest",
      at: "SelectZero",
      differs: names,
    },
    // #1304: the deadline renamed after the factory returned drops the sender.
    RunMutant {
      name: "renamed-deadline-drops-sender",
      from: "Set(RecipientTerminated, NotSent, TimedOut, TimedOutUnnamed, UnsupportedRecipient)",
      to: "Set(RecipientTerminated, NotSent, TimedOutUnnamed, UnsupportedRecipient)",
      run: "namedSenderExpiryNamesItTest",
      at: "Expire",
      differs: names,
    },
    // #1304: the deadline that passed during the factory drops the sender.
    RunMutant {
      name: "unnamed-deadline-drops-sender",
      from: "Set(RecipientTerminated, NotSent, TimedOut, TimedOutUnnamed, UnsupportedRecipient)",
      to: "Set(RecipientTerminated, NotSent, TimedOut, UnsupportedRecipient)",
      run: "selectionNamedSenderSlowFactoryNamesItTest",
      at: "SelectSlowFactory",
      differs: names,
    },
    // #1304: the failure for a terminated recipient drops the sender.
    RunMutant {
      name: "terminated-recipient-drops-sender",
      from: "Set(RecipientTerminated, NotSent, TimedOut, TimedOutUnnamed, UnsupportedRecipient)",
      to: "Set(NotSent, TimedOut, TimedOutUnnamed, UnsupportedRecipient)",
      run: "namedSenderStoppedRecipientNamesItTest",
      at: "AskPositive",
      differs: names,
    },
  ];
  assert_rejects_run_mutants(SPEC, SEED, &mutants, ExplicitAskDriver::default);
  // The first eight change runs of an actor reference that is asked from no sender.
  assert_rejects_run_mutants(SPEC, SEED, &mutants[..8], ExplicitAskDriver::enveloped);
}
