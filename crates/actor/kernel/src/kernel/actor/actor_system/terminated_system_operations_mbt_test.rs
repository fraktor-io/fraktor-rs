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

//! Replays the runs of `specs/terminated_system_operations.qnt` against a
//! real system: each operation once while the system runs and once after it
//! terminated. A second system watches the first one's event stream, so the
//! dead letters the terminated system publishes are still counted.

use crate::kernel::tests::dilated;
use alloc::format;
use alloc::string::{String, ToString};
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
use crate::kernel::actor::actor_selection::ResolveOneError;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::dead_letter::DeadLetter;
use crate::kernel::actor::error::IllegalStateException;
use crate::kernel::actor::scheduler::{InlineTaskExecutor, ScheduleError};
use crate::kernel::actor::Actor;
use crate::kernel::actor::ActorContext;
use crate::kernel::actor::Props;
use crate::kernel::event::EventClass;
use crate::kernel::message::Message;
use crate::kernel::pattern::{AskError, AskFuture};
use crate::kernel::routing::AskTimeoutException;
use crate::kernel::sync::Arc;
use crate::kernel::tests::{assert_rejects_run_mutants, ChannelBoundary, RunMutant};
use crate::kernel::timing::timeout::Timeout;

use crate::kernel::actor::supervision::ActorError;
use core::result;
const SPEC: &str = "../../crates/actor/kernel/specs/interface/terminated_system_operations_contract.qnt";
const SEED: &str = "0x1646";
/// Every run of `terminated_system_operations.qnt`; the real system follows
/// all of them.
const RUNS: [&str; 12] = [
  "tellsBeforeTerminationTest",
  "asksBeforeTerminationTest",
  "askSelectionAfterTerminationIsRefusedTest",
  "startsBeforeTerminationAreAcceptedTest",
  "registerOnTerminationAfterTerminationIsRejectedTest",
  "actorOfAfterTerminationIsRejectedTest",
  "scheduleOnceAfterTerminationIsRejectedTest",
  "tellStoppedAfterTerminationPublishesTest",
  "tellDeadLettersAfterTerminationPublishesTest",
  "tellSelectionAfterTerminationPublishesTest",
  "askRefAfterTerminationFailsAtOnceTest",
  "resolveOneAfterTerminationIsRefusedTest",
];
const MARKERS: [&str; 4] = ["tell-stopped", "tell-dead-letters", "tell-selection", "question"];
/// Long enough that no ask reaches its deadline while a run replays.
const POSITIVE: Duration = Duration::from_secs(5);

struct Counting(Arc<Mutex<usize>>);

impl Actor for Counting {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> result::Result<(), ActorError> {
    if message.downcast_ref::<&str>().is_some_and(|text| MARKERS.contains(text)) {
      *self.0.lock() += 1;
    };
    Ok(())
  }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Outcome {
  Idle,
  Delivered,
  DeadLetter,
  Dropped,
  Pending,
  RecipientTerminated,
  Refused,
  Resolved,
  NotFound,
  Accepted,
  Rejected,
}

struct Fixture {
  system: ActorSystem,
  observer: ActorSystem,
  alive: ActorRef,
  stopped: ActorRef,
  received: Arc<Mutex<usize>>,
  dead_letters: Arc<Mutex<usize>>,
  outcome: Outcome,
}

impl Fixture {
  fn start() -> Result<Self> {
    let mut system = ActorSystem::new("TerminatedOpsMBT", Arc::new(ChannelBoundary::new()));
    let mut observer = ActorSystem::new("TerminatedOpsObserver", Arc::new(ChannelBoundary::new()));
    let dead_letters = Arc::new(Mutex::new(0));
    let counted = dead_letters.clone();
    let listener = observer.function_ref("dead-letters", move |_: Option<&ActorRef>, message: Message| {
      let marked =
        message.downcast_ref::<DeadLetter>().and_then(|letter| letter.message().downcast_ref::<&str>().copied());
      if marked.is_some_and(|text| MARKERS.contains(&text)) {
        *counted.lock() += 1;
      }
    });
    if !system.event_stream().subscribe(Some(listener), EventClass::of::<DeadLetter>()) {
      return Err(IllegalStateException::new("the dead letter listener was not subscribed".into()).into());
    }
    let received = Arc::new(Mutex::new(0));
    let alive = system.actor_of({
      let received = received.clone();
      Props::new(move || Counting(received.clone()))
    });
    let stopped = system.actor_of(Props::new(|| Counting(Arc::new(Mutex::new(0)))));
    system.run_until_idle();
    system.stop(&stopped);
    system.run_until_idle();
    Ok(Self { system, observer, alive, stopped, received, dead_letters, outcome: Outcome::Idle })
  }

  fn settle(&mut self) {
    self.system.run_until_idle();
    self.observer.run_until_idle();
  }

  fn step(&mut self, action: &str) -> Result {
    if action == "Terminate" {
      let terminated = self.system.terminate();
      self.settle();
      if terminated.try_await_result(dilated(POSITIVE)).is_err() {
        return Err(IllegalStateException::new("the system did not terminate cleanly".into()).into());
      }
      self.outcome = Outcome::Idle;
      return Ok(());
    }
    let letters = *self.dead_letters.lock();
    let received = *self.received.lock();
    self.outcome = match action {
      | "TellStopped" => self.tell(&self.stopped.clone(), "tell-stopped", letters, received),
      | "TellDeadLetters" => self.tell(&self.system.dead_letters(), "tell-dead-letters", letters, received),
      | "TellSelection" => {
        self.system.actor_selection(&self.alive.path()).tell("tell-selection", self.observer.dead_letters());
        self.settle();
        self.told(letters, received)
      },
      | "AskRef" => {
        let future = self.alive.ask_with_timeout("question", Timeout::new(dilated(POSITIVE)));
        self.settle();
        ask_outcome(&future, &self.alive)?
      },
      | "AskSelection" => {
        let selection = self.system.actor_selection(&self.alive.path());
        let future = selection.ask_with_timeout("question", Timeout::new(dilated(POSITIVE)));
        self.settle();
        ask_outcome(&future, &selection)?
      },
      | "ResolveOne" => {
        let future = self.system.actor_selection(&self.alive.path()).resolve_one(Timeout::new(dilated(POSITIVE)));
        self.settle();
        match future.try_await_result(dilated(POSITIVE)) {
          | Ok(_) => Outcome::Resolved,
          | Err(ResolveOneError::Refused(ScheduleError::SchedulerShutDown(_))) => Outcome::Refused,
          | Err(_) => Outcome::NotFound,
        }
      },
      | "RegisterOnTermination" => match self.system.register_on_termination(|| {}) {
        | Ok(()) => Outcome::Accepted,
        | Err(_) => Outcome::Rejected,
      },
      | "ActorOf" => match self.system.try_actor_of(Props::new(|| Counting(Arc::new(Mutex::new(0)))), None) {
        | Ok(_) => Outcome::Accepted,
        | Err(_) => Outcome::Rejected,
      },
      | "ScheduleOnce" => {
        let scheduled = self.system.scheduler().schedule_once_message(
          Duration::from_secs(60),
          self.alive.clone(),
          Message::new("tick"),
          self.system.dead_letters(),
          Arc::new(InlineTaskExecutor::new()),
        );
        match scheduled {
          | Ok(cancellable) => {
            cancellable.cancel();
            Outcome::Accepted
          },
          | Err(ScheduleError::SchedulerShutDown(_)) => Outcome::Rejected,
          | Err(other) => {
            return Err(IllegalStateException::new(format!("unexpected schedule error {other:?}")).into())
          },
        }
      },
      | other => return Err(IllegalStateException::new(format!("unexpected action {other}")).into()),
    };
    self.settle();
    Ok(())
  }

  fn tell(&mut self, target: &ActorRef, marker: &'static str, letters: usize, received: usize) -> Outcome {
    target.tell(marker, self.observer.dead_letters());
    self.settle();
    self.told(letters, received)
  }

  fn told(&self, letters: usize, received: usize) -> Outcome {
    if *self.dead_letters.lock() > letters {
      Outcome::DeadLetter
    } else if *self.received.lock() > received {
      Outcome::Delivered
    } else {
      Outcome::Dropped
    }
  }
}

fn ask_outcome(future: &AskFuture, asked: &dyn fmt::Display) -> Result<Outcome> {
  let terminated = AskTimeoutException::recipient_terminated(asked, type_name::<&str>(), None);
  let refused = ScheduleError::SchedulerShutDown("cannot enqueue after timer shutdown".into());
  Ok(match future.try_await_result(Duration::ZERO) {
    | Err(AskError::WaitTimedOut) => Outcome::Pending,
    | Err(AskError::AskTimedOut(cause)) if cause == terminated => Outcome::RecipientTerminated,
    | Err(AskError::Failed(cause)) if cause.downcast_ref::<ScheduleError>() == Some(&refused) => Outcome::Refused,
    | other => return Err(IllegalStateException::new(format!("unexpected ask result {other:?}")).into()),
  })
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct SystemState {
  terminated: bool,
  outcome: Outcome,
  dead_letters: usize,
}

#[derive(Default)]
struct TerminatedOperationsDriver(Option<Fixture>);

impl ReplayDriver for TerminatedOperationsDriver {
  type State = SystemState;

  fn config() -> ReplayConfig {
    ReplayConfig::from(Config { state: &["s"], nondet: &["lastOp"] })
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    if step.action_taken() == "Init" || step.action_taken() == "init" {
      self.0 = Some(Fixture::start()?);
      return Ok(());
    }
    let fixture = self.0.as_mut().ok_or_else(|| IllegalStateException::new("trace has not started".into()))?;
    fixture.step(step.action_taken())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for TerminatedOperationsDriver {
  type State = SystemState;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

impl State<TerminatedOperationsDriver> for SystemState {
  fn from_driver(driver: &TerminatedOperationsDriver) -> Result<Self> {
    let fixture = driver.0.as_ref().ok_or_else(|| IllegalStateException::new("trace has not started".into()))?;
    Ok(Self {
      terminated: fixture.system.is_terminated(),
      outcome: fixture.outcome.clone(),
      dead_letters: *fixture.dead_letters.lock(),
    })
  }
}

/// Replays each of `runs` and returns the ones the real system does not
/// follow, with the reason.
fn replay(runs: &[&str]) -> Vec<String> {
  let mut failures = Vec::new();
  for run in runs {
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
      ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, TerminatedOperationsDriver::default())
    } else {
      run_test(TerminatedOperationsDriver::default(), config)
    };
    if let Err(error) = replay_result {
      failures.push(format!("{run}: {error:#}"));
    }
  }
  failures
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn operations_on_a_terminated_system_follow_pekko_mbt() {
  let failures = replay(&RUNS);
  assert!(failures.is_empty(), "the real system does not follow these runs:\n{}", failures.join("\n"));
}

// Negative controls (#853): each mutant is the system before #1299 or #1646,
// or one that accepts work after its termination, and the real system rejects
// the run it changes on the outcome.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn a_terminated_system_rejects_each_mutant_of_its_operations() {
  fn terminated(outcome: Outcome, dead_letters: usize) -> SystemState {
    SystemState { terminated: true, outcome, dead_letters }
  }

  let mutants: [RunMutant<'_, SystemState>; 3] = [
    // #1299: an ask to a recipient of a terminated system waits for its deadline.
    RunMutant {
      name: "ask-ref-after-termination-waits",
      from: "{ if (terminated) (RecipientTerminated, 1) else (Pending, 0) }",
      to: "{ if (terminated) (Pending, 1) else (Pending, 0) }",
      run: "askRefAfterTerminationFailsAtOnceTest",
      at: "AskRef",
      differs: |model, rust| {
        *model == terminated(Outcome::Pending, 1) && *rust == terminated(Outcome::RecipientTerminated, 1)
      },
    },
    // #1646: a selection ask after its system terminated waits for its deadline.
    RunMutant {
      name: "ask-selection-after-termination-waits",
      from: "else if (op == AskSelection) { if (terminated) (Refused, 0) else (Pending, 0) }",
      to: "else if (op == AskSelection) { if (terminated) (Pending, 0) else (Pending, 0) }",
      run: "askSelectionAfterTerminationIsRefusedTest",
      at: "AskSelection",
      differs: |model, rust| *model == terminated(Outcome::Pending, 0) && *rust == terminated(Outcome::Refused, 0),
    },
    // A terminated system that still accepts a termination callback.
    RunMutant {
      name: "register-on-termination-after-termination-accepted",
      from: "else if (terminated) (Rejected, 0)",
      to: "else if (terminated) (Accepted, 0)",
      run: "registerOnTerminationAfterTerminationIsRejectedTest",
      at: "RegisterOnTermination",
      differs: |model, rust| *model == terminated(Outcome::Accepted, 0) && *rust == terminated(Outcome::Rejected, 0),
    },
  ];
  assert_rejects_run_mutants(SPEC, SEED, &mutants, TerminatedOperationsDriver::default);
}
