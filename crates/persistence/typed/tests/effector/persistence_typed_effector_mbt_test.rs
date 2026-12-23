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

//! Replays `persistence_typed_effector.qnt` against an aggregate, its hidden store actor, and a
//! journal in a real actor system.

use fraktor_actor_typed::{actor_ref::ActorRef, adapter::typed::TypedActorRefOps};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;
use quint_connect::{Config, Driver, Result, State, Step};
use serde::{Deserialize, Serialize};

use crate::{
  aggregate_fixture::{
    lost_commands, recovering, run_until_idle, Answer, Command, Entry, HeldJournal, Kind, Log, Lost,
  },
  mbt_support_test::{assert_rejects_mutants, pick, replay_mbt, Mutant},
};

const SPEC: &str = "specs/persistence_typed_effector.qnt";

#[derive(Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  log: Vec<Entry>,
  journal: Vec<u64>,
  dropped: usize,
  dead_letters: usize,
  stopped: bool,
}

struct Effector {
  kit: ActorTestKit,
  aggregate: ActorRef<Command>,
  journal: HeldJournal,
  log: Log,
  lost: Lost,
  sent: u64,
}

impl Effector {
  fn start() -> Self {
    let kit = ActorTestKit::new("PersistenceTypedEffectorMbt");
    let (journal, log) = (HeldJournal::default(), Log::default());
    let lost = lost_commands(&kit);
    let aggregate = kit.spawn(recovering(&journal, &log));
    run_until_idle(&kit);
    Self { kit, aggregate, journal, log, lost, sent: 0 }
  }

  fn send(&mut self, kind: &str) {
    let kind = match kind {
      | "Read" => Kind::Read,
      | "Persist" => Kind::Persist,
      | "Chain" => Kind::Chain,
      | "Stop" => Kind::Stop,
      | other => panic!("unknown command {other}"),
    };
    self.sent += 1;
    self.aggregate.tell(Command::new(kind, self.sent));
  }
}

impl Driver for Effector {
  type State = Observed;

  fn config() -> Config {
    Config { state: &[], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &Step) -> Result {
    match step.action_taken.as_str() {
      | "Init" => {},
      | "Send" => self.send(&pick::<String>(step, "kind")),
      | "Recover" | "Store" => self.journal.answer(Answer::Accept),
      | "Reject" => self.journal.answer(Answer::Reject),
      | "FailRecovery" | "Fail" => self.journal.answer(Answer::Fail),
      | "Crash" => self.journal.answer(Answer::Panic),
      | other => panic!("unknown stimulus {other}"),
    }
    run_until_idle(&self.kit);
    Ok(())
  }
}

impl State<Effector> for Observed {
  fn from_driver(driver: &Effector) -> Result<Self> {
    let lost = driver.lost.lock().expect("lost");
    let aggregate = driver.aggregate.to_classic().expect("a classic reference");
    Ok(Self {
      log: driver.log.lock().expect("log").clone(),
      journal: driver.journal.stored_ids(),
      dropped: lost.iter().filter(|what| **what == "dropped").count(),
      dead_letters: lost.iter().filter(|what| **what == "dead letter").count(),
      stopped: driver.kit.system().classic().is_actor_terminated(&aggregate),
    })
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn effector_replays_all_runs() {
  let runs = [
    ("waitDuringRecoveryTest", 6),
    ("waitDuringWriteTest", 7),
    ("chainTest", 6),
    ("overflowTest", 7),
    ("rejectTest", 6),
    ("failTest", 5),
    ("crashTest", 5),
    ("failRecoveryTest", 3),
    ("stopWhileWaitingTest", 8),
    ("stopDuringRecoveryTest", 4),
  ];
  replay_mbt(SPEC, &runs, Effector::start);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn effector_rejects_broken_traces() {
  let mutants = [
    Mutant {
      name: "BugFireTwice",
      run: "chainTest",
      edits: &[(
        "log: a.log.append({ what: \"fired\", id: a.writing.id }),",
        "log: a.log.concat([{ what: \"fired\", id: a.writing.id }, { what: \"fired\", id: a.writing.id }]),",
      )],
      violates: ("firesOncePerEvent", "store"),
      diverges: "chainTest step 4 Store.log: expected [{\"id\":1,\"what\":\"handled\"},{\"id\":1,\"what\":\"fired\"},{\"id\":1,\"what\":\"fired\"}], got [{\"id\":1,\"what\":\"handled\"},{\"id\":1,\"what\":\"fired\"}]",
    },
    Mutant {
      name: "BugFireAfterFailure",
      run: "rejectTest",
      edits: &[(
        "phase: \"Failed\",",
        "phase: \"Failed\", log: a.log.append({ what: \"fired\", id: a.writing.id }),",
      )],
      violates: ("firesOncePerEvent", "failRecovery"),
      diverges: "rejectTest step 4 Reject.log: expected [{\"id\":1,\"what\":\"handled\"},{\"id\":1,\"what\":\"fired\"}], got [{\"id\":1,\"what\":\"handled\"}]",
    },
    Mutant {
      name: "BugHandleDuringWrite",
      run: "chainTest",
      edits: &[(
        "{ ...aggregate, waiting: aggregate.waiting.append(c) }",
        "{ ...aggregate, log: aggregate.log.append({ what: \"handled\", id: c.id }) }",
      )],
      violates: ("writesAreNotInterleaved", "store"),
      diverges: "chainTest step 3 Send.log: expected [{\"id\":1,\"what\":\"handled\"},{\"id\":2,\"what\":\"handled\"}], got [{\"id\":1,\"what\":\"handled\"}]",
    },
    Mutant {
      name: "BugHandleNewestFirst",
      run: "overflowTest",
      edits: &[(
        "{ ...aggregate, waiting: aggregate.waiting.append(c) }",
        "{ ...aggregate, waiting: [c].concat(aggregate.waiting) }",
      )],
      violates: ("handledInOrder", "recover"),
      diverges: "overflowTest step 5 Recover.log: expected [{\"id\":3,\"what\":\"handled\"},{\"id\":2,\"what\":\"handled\"},{\"id\":1,\"what\":\"handled\"}], got [{\"id\":1,\"what\":\"handled\"},{\"id\":2,\"what\":\"handled\"},{\"id\":3,\"what\":\"handled\"}]",
    },
    Mutant {
      name: "BugDropSilently",
      run: "overflowTest",
      edits: &[("if (waits and not(fits)) 1 else 0", "0")],
      violates: ("eachCommandHasOneFate", "send"),
      diverges: "overflowTest step 4 Send.dropped: expected 0, got 1",
    },
    Mutant {
      name: "BugForgetWaiting",
      run: "chainTest",
      edits: &[("else drain({ ...fired, phase: \"Ready\" })", "else { ...fired, phase: \"Ready\" }")],
      violates: ("readyLeavesNothingWaiting", "store"),
      diverges: "chainTest step 5 Store.log: expected [{\"id\":1,\"what\":\"handled\"},{\"id\":1,\"what\":\"fired\"},{\"id\":1,\"what\":\"fired\"}], got [{\"id\":1,\"what\":\"handled\"},{\"id\":1,\"what\":\"fired\"},{\"id\":1,\"what\":\"fired\"},{\"id\":2,\"what\":\"handled\"}]",
    },
    Mutant {
      name: "BugReportWaitingAfterFailure",
      run: "rejectTest",
      edits: &[(
        "cleared: a.cleared + a.waiting.length(),",
        "deadLetters: a.deadLetters + a.waiting.length(),",
      )],
      violates: ("failureReportsNothing", "failRecovery"),
      diverges: "rejectTest step 4 Reject.deadLetters: expected 1, got 0",
    },
    Mutant {
      name: "BugReportAllWaitingAfterStop",
      run: "stopWhileWaitingTest",
      edits: &[("else { ...acc, cleared: acc.cleared + 1 })", "else { ...acc, deadLetters: acc.deadLetters + 1 })")],
      violates: ("stopReportsOne", "recover"),
      diverges: "stopWhileWaitingTest step 6 Store.deadLetters: expected 2, got 1",
    },
    Mutant {
      name: "BugClearOldestAfterStop",
      run: "stopDuringRecoveryTest",
      edits: &[(
        "{ ...acc, deadLetters: acc.deadLetters + 1 }",
        "{ ...acc, cleared: acc.cleared + 1 }",
      )],
      violates: ("stopReportsOne", "recover"),
      diverges: "stopDuringRecoveryTest step 3 Recover.deadLetters: expected 0, got 1",
    },
  ];
  assert_rejects_mutants(SPEC, &mutants, Effector::start);
}
