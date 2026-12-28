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

//! Replays the answers of a journal actor to writes that overlap (#2587).

use std::time::Duration;

use fraktor_actor_kernel::kernel::{message::Message, pattern::circuit_breaker::config::CircuitBreakerSettings};
use fraktor_persistence_kernel::journal::{
  protocol::{NonPersistentRepr, PersistentEnvelope, WriteMessages, WriteResponse},
  JournalSettings,
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use super::{
  held_journal::HeldJournal,
  journal_world::{write_of, JournalWorld},
};
use crate::mbt_support_test::{assert_rejects_mutants, pick, replay_mbt, Mutant};

const SPEC: &str = "specs/interface/persistence_journal_writes_contract.qnt";
/// `MAX_FAILURES` of the model.
const MAX_FAILURES: u32 = 2;
const CALL_TIMEOUT: Duration = Duration::from_secs(10);
/// No replay takes that long, because the model has no breaker that closes again.
const RESET_TIMEOUT: Duration = Duration::from_secs(3600);

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
struct Response {
  how: String,
  number: u64,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
struct Answers {
  called: Vec<u64>,
  received: Vec<Response>,
}

/// A journal actor with the number of the next request.
#[derive(Default)]
struct Writes {
  world: Option<JournalWorld>,
  next: u64,
  answers: Answers,
}

impl Writes {
  fn start(ordered: bool) -> Self {
    let breaker = CircuitBreakerSettings::new(MAX_FAILURES, CALL_TIMEOUT, RESET_TIMEOUT);
    let settings = JournalSettings::new().with_circuit_breaker(breaker).with_write_response_global_order(ordered);
    Self { world: Some(JournalWorld::new(HeldJournal::holding_writes(), settings)), ..Self::default() }
  }

  fn world(&mut self) -> &mut JournalWorld {
    self.world.as_mut().expect("a run begins with its start")
  }

  fn write(&mut self, deferred: bool, bypass: bool) {
    let number = self.next;
    self.next += 1;
    let message = if deferred {
      PersistentEnvelope::NonPersistent(NonPersistentRepr { payload: Message::new(number), sender: None })
    } else {
      write_of(&number.to_string(), 1)
    };
    let world = self.world();
    world.tell(WriteMessages::new(vec![message], world.listener(), 1).with_bypass_circuit_breaker(bypass));
  }

  fn finish(&mut self, number: u64, succeeds: bool) {
    let held = &self.world().held;
    let call = held.calls().iter().position(|about| *about == number).expect("a call of the plugin");
    held.end(call, succeeds);
  }

  /// Lets the actor answer. Each request gets one response for itself and one for its message.
  fn settle(&mut self) {
    let messages = self.world().settle();
    self.answers.called = self.world().held.calls();
    for responses in messages.chunks(2) {
      let responses: Vec<&WriteResponse> =
        responses.iter().map(|response| response.downcast_ref().expect("a response to a write")).collect();
      let (how, number) = match responses[..] {
        | [WriteResponse::WriteMessagesSuccessful, WriteResponse::WriteMessageSuccess { persistent, .. }] => {
          ("done", persistent.persistence_id.parse().expect("the number of a request"))
        },
        | [WriteResponse::WriteMessagesFailed { write_count: 1, .. }, WriteResponse::WriteMessageFailure { message, .. }] => {
          ("failed", message.persistence_id.parse().expect("the number of a request"))
        },
        | [WriteResponse::WriteMessagesSuccessful, WriteResponse::LoopMessageSuccess { message, .. }] => {
          ("done", *message.downcast_ref().expect("the number of a request"))
        },
        | _ => panic!("the responses do not belong together"),
      };
      self.answers.received.push(Response { how: how.into(), number });
    }
  }
}

impl ReplayDriver for Writes {
  type State = Answers;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &[], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    match step.action_taken() {
      | "Init" => *self = Self::start(pick(step, "ordered")),
      | "Write" => self.write(pick(step, "deferred"), pick(step, "bypass")),
      | "Finish" => self.finish(pick(step, "number"), pick(step, "succeeds")),
      | "PassCallTimeout" => self.world().pass(CALL_TIMEOUT + Duration::from_secs(1)),
      | other => panic!("unknown action {other}"),
    }
    self.settle();
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.answers.clone())
  }
}

impl Driver for Writes {
  type State = Answers;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Writes> for Answers {
  fn from_driver(driver: &Writes) -> QuintResult<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn a_journal_answers_overlapping_writes_as_the_model_says() {
  let runs = [
    ("responsesKeepTheirOrderTest", 5),
    ("responsesComeAsTheyEndTest", 5),
    ("deferredMessageWaitsForItsTurnTest", 4),
    ("bypassingWriteEndsInTimeTest", 5),
    ("lateEndIsIgnoredTest", 6),
    ("openBreakerLetsOnlyBypassingWritesThroughTest", 7),
  ];
  replay_mbt(SPEC, &runs, Writes::default);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn overlapping_writes_leave_each_broken_model_where_it_differs() {
  let mutants = [
    Mutant {
      name: "BugNoResequencing",
      run: "responsesKeepTheirOrderTest",
      edits: &[("if (journal.ordered) resequence", "if (false) resequence")],
      violates: ("inRequestOrder", "write"),
      diverges: r#"responsesKeepTheirOrderTest step 3 Finish.received: expected [{"how":"done","number":1}], got []"#,
    },
    Mutant {
      name: "BugBypassWithoutLimit",
      run: "bypassingWriteEndsInTimeTest",
      edits: &[(
        "if (number < before.writes.length()) end(before, number, false) else before",
        "if (number < before.writes.length() and not(before.writes[number].bypass)) end(before, number, false) else before",
      )],
      violates: ("everyWriteEndsInTime", "passCallTimeout"),
      diverges: r#"bypassingWriteEndsInTimeTest step 4 PassCallTimeout.received: expected [], got [{"how":"failed","number":0},{"how":"done","number":1}]"#,
    },
    Mutant {
      name: "BugLateEndAnswersAgain",
      run: "lateEndIsIgnoredTest",
      edits: &[(
        "if (journal.writes[number].how != \"open\") journal",
        "if (journal.writes[number].how == \"done\") journal",
      )],
      violates: ("answeredOnce", "passCallTimeout"),
      diverges: r#"lateEndIsIgnoredTest step 5 Finish.received: expected [{"how":"done","number":1},{"how":"failed","number":0},{"how":"done","number":0}], got [{"how":"done","number":1},{"how":"failed","number":0}]"#,
    },
    Mutant {
      name: "BugOpenBreakerHoldsBypass",
      run: "openBreakerLetsOnlyBypassingWritesThroughTest",
      edits: &[
        ("not(deferred) and (bypass or not(isOpen(journal)))", "not(deferred) and not(isOpen(journal))"),
        ("    .then(finish(3, true))\n", ""),
      ],
      violates: ("bypassReachesThePlugin", "write"),
      diverges: "openBreakerLetsOnlyBypassingWritesThroughTest step 5 Write.called: expected [0,1], got [0,1,3]",
    },
  ];
  assert_rejects_mutants(SPEC, &mutants, Writes::default);
}
