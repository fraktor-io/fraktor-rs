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

//! Replays the effector, signal and stash contracts against an aggregate and a journal in a real actor system.

use fraktor_actor_typed_kernel::{actor_ref::ActorRef, adapter::typed::TypedActorRefOps};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver as ItfReplayDriver, StepView};
use quint_connect::{Config, Driver, Result, State, Step};
use serde::{Deserialize, Serialize};

use crate::{
  aggregate_fixture::{
    lost_commands, recovering_in, run_until_idle, start_watched, supervised, test_kit_with_journal, Answer, Command,
    Entry, HeldJournal, Kind, Log, Lost, Reaction, TestKit, Watched,
  },
  mbt_support_test::{assert_rejects_mutants, pick, replay_mbt, Mutant, ReplayDriver},
  signals_driver::SignalsDriver,
};

const SPEC: &str = "specs/interface/persistence_typed_effector_contract.qnt";
const SIGNALS_SPEC: &str = "specs/interface/persistence_typed_effector_signals_contract.qnt";
const STASH_SPEC: &str = "specs/interface/persistence_typed_effector_stash_contract.qnt";

#[derive(Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  log: Vec<Entry>,
  journal: Vec<u64>,
  held: Vec<u64>,
  dropped: usize,
  dead_letters: usize,
  unhandled: usize,
  stopped: bool,
}

struct Effector {
  kit: TestKit,
  aggregate: ActorRef<Command>,
  journal: HeldJournal,
  log: Log,
  lost: Lost,
  sent: u64,
  /// The actors that the aggregate watches, two for each reaction, and how many of them ended.
  watched: Watched,
  ended: usize,
}

impl Effector {
  fn start() -> Self {
    let (journal, log) = (HeldJournal::default(), Log::default());
    let kit = test_kit_with_journal("PersistenceTypedEffectorMbt", &journal);
    let lost = lost_commands(&kit);
    let reactions = [Reaction::Note, Reaction::Stop, Reaction::Switch, Reaction::Ignore];
    let watched = start_watched(&kit, &[reactions, reactions].concat());
    let aggregate = kit.spawn(recovering_in(&log, &watched, supervised));
    run_until_idle(&kit);
    Self { kit, aggregate, journal, log, lost, sent: 0, watched, ended: 0 }
  }

  /// Ends a watched actor to which the aggregate reacts with `kind`.
  fn signal(&mut self, kind: &str) {
    let reaction = match kind {
      | "Note" => Reaction::Note,
      | "Stop" => Reaction::Stop,
      | "Switch" => Reaction::Switch,
      | "Ignore" => Reaction::Ignore,
      | other => panic!("unknown reaction {other}"),
    };
    let half = self.watched.len() / 2;
    let pair = &self.watched[half * self.ended..];
    let (actor, _) = pair.iter().find(|(_, of)| *of == reaction).expect("a watched actor");
    actor.tell(());
    self.ended += 1;
  }

  fn send(&mut self, kind: &str) {
    self.sent += 1;
    self.aggregate.tell(command(kind, self.sent));
  }
}

/// The command `id` of a kind of the model.
pub(crate) fn command(kind: &str, id: u64) -> Command {
  let kind = match kind {
    | "Read" => Kind::Read,
    | "Persist" => Kind::Persist,
    | "Chain" => Kind::Chain,
    | "Stop" => Kind::Stop,
    | "FailRestart" => Kind::FailRestart,
    | "FailResume" => Kind::FailResume,
    | "PersistFail" => Kind::PersistThenFail,
    | "StashRead" => Kind::StashRead,
    | "StashPersist" => Kind::StashPersist,
    | "StashAgain" => Kind::StashAgain,
    | "StashUnstash" => Kind::StashUnstash,
    | "StashUnstashOne" => Kind::StashUnstashOne,
    | "UnstashAll" => Kind::UnstashAll,
    | "UnstashTwo" => Kind::UnstashTwo,
    | other => panic!("unknown command {other}"),
  };
  Command::new(kind, id)
}

impl ItfReplayDriver for Effector {
  type State = Observed;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &[], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    match step.action_taken() {
      | "Init" => {},
      | "Send" => self.send(&pick::<String>(step, "kind")),
      | "Signal" => self.signal(&pick::<String>(step, "kind")),
      | "Recover" | "Store" => self.journal.answer(Answer::Accept),
      | "Reject" => self.journal.answer(Answer::Reject),
      | "FailRecovery" | "Fail" => self.journal.answer(Answer::Fail),
      | "FailStored" => self.journal.answer(Answer::FailStored),
      | "Crash" => self.journal.answer(Answer::Panic),
      | other => panic!("unknown stimulus {other}"),
    }
    run_until_idle(&self.kit);
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    let lost = self.lost.lock().expect("lost");
    let aggregate = self.aggregate.to_classic().expect("a classic reference");
    Ok(Observed {
      log: self.log.entries.lock().expect("log").clone(),
      journal: self.journal.stored_ids(),
      held: self.log.held.lock().expect("held").clone(),
      dropped: lost.iter().filter(|what| **what == "dropped").count(),
      dead_letters: lost.iter().filter(|what| **what == "dead letter").count(),
      unhandled: lost.iter().filter(|what| **what == "unhandled").count(),
      stopped: self.kit.system().classic().is_actor_terminated(&aggregate),
    })
  }
}

impl Driver for Effector {
  type State = Observed;

  fn config() -> Config {
    <Self as ItfReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ItfReplayDriver::step(self, step)
  }
}

impl ReplayDriver for Effector {}

impl State<Effector> for Observed {
  fn from_driver(driver: &Effector) -> Result<Self> {
    driver.observe_state()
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
    ("failAfterStoringTest", 5),
    ("crashTest", 5),
    ("failRecoveryTest", 3),
    ("stopWhileWaitingTest", 8),
    ("stopDuringRecoveryTest", 4),
    ("restartInsideTest", 6),
    ("restartInsideAfterWaitingTest", 6),
    ("resumeInsideTest", 6),
    ("callbackFailureTest", 5),
  ];
  replay_mbt(SPEC, &runs, Effector::start);
}

/// A continuation that fires twice for one stored event.
pub(crate) fn fire_twice() -> Mutant<'static> {
  Mutant {
    name: "BugFireTwice",
    run: "chainTest",
    edits: &[(
      "log: a.log.append({ what: \"fired\", id: a.writing.id }),",
      "log: a.log.concat([{ what: \"fired\", id: a.writing.id }, { what: \"fired\", id: a.writing.id }]),",
    )],
    violates: ("firesOncePerEvent", "store"),
    diverges: "chainTest step 4 Store.log: expected [{\"id\":1,\"what\":\"handled\"},{\"id\":1,\"what\":\"fired\"},{\"id\":1,\"what\":\"fired\"}], got [{\"id\":1,\"what\":\"handled\"},{\"id\":1,\"what\":\"fired\"}]",
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn effector_rejects_broken_traces() {
  let mutants = [
    fire_twice(),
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
      name: "BugFireAfterStoringFailure",
      run: "failAfterStoringTest",
      edits: &[(
        "journal: a.journal.append(a.writing.id), unconfirmed: a.writing.id",
        "journal: a.journal.append(a.writing.id), unconfirmed: a.writing.id,\n      log: a.log.append({ what: \"fired\", id: a.writing.id })",
      )],
      violates: ("firesOncePerEvent", "failAfterStoring"),
      diverges: "failAfterStoringTest step 4 FailStored.log: expected [{\"id\":1,\"what\":\"handled\"},{\"id\":1,\"what\":\"fired\"}], got [{\"id\":1,\"what\":\"handled\"}]",
    },
    Mutant {
      name: "BugHandleDuringWrite",
      run: "chainTest",
      edits: &[(
        "{ ...a, waiting: a.waiting.append(c) }",
        "{ ...a, log: a.log.append({ what: \"handled\", id: c.id }) }",
      )],
      violates: ("writesAreNotInterleaved", "store"),
      diverges: "chainTest step 3 Send.log: expected [{\"id\":1,\"what\":\"handled\"},{\"id\":2,\"what\":\"handled\"}], got [{\"id\":1,\"what\":\"handled\"}]",
    },
    Mutant {
      name: "BugHandleNewestFirst",
      run: "overflowTest",
      edits: &[(
        "{ ...a, waiting: a.waiting.append(c) }",
        "{ ...a, waiting: [c].concat(a.waiting) }",
      )],
      violates: ("handledInOrder", "recover"),
      diverges: "overflowTest step 5 Recover.log: expected [{\"id\":3,\"what\":\"handled\"},{\"id\":2,\"what\":\"handled\"},{\"id\":1,\"what\":\"handled\"}], got [{\"id\":1,\"what\":\"handled\"},{\"id\":2,\"what\":\"handled\"},{\"id\":3,\"what\":\"handled\"}]",
    },
    Mutant {
      name: "BugDropSilently",
      run: "overflowTest",
      edits: &[("if (drops(a)) 1 else 0", "0")],
      violates: ("eachCommandHasOneFate", "send"),
      diverges: "overflowTest step 4 Send.dropped: expected 0, got 1",
    },
    Mutant {
      name: "BugForgetWaiting",
      run: "chainTest",
      edits: &[("(unstashes(a) or a.waiting != [])", "unstashes(a)")],
      violates: ("readyLeavesNothingWaiting", "recover"),
      diverges: "chainTest step 5 Store.held: expected [], got [1,1]",
    },
    Mutant {
      name: "BugReportWaitingAfterFailure",
      run: "rejectTest",
      edits: &[(
        "waiting: [],\n    cleared: a.cleared + a.waiting.length(),",
        "waiting: [],\n    deadLetters: a.deadLetters + a.waiting.length(),",
      )],
      violates: ("failureReportsNothing", "failRecovery"),
      diverges: "rejectTest step 4 Reject.deadLetters: expected 1, got 0",
    },
    Mutant {
      name: "BugReportAllWaitingAfterStop",
      run: "stopWhileWaitingTest",
      edits: &[(
        "deadLetters: a.deadLetters + 1, cleared: a.cleared + a.waiting.length() - 1 }",
        "deadLetters: a.deadLetters + a.waiting.length() }",
      )],
      violates: ("stopReportsOne", "recover"),
      diverges: "stopWhileWaitingTest step 6 Store.deadLetters: expected 2, got 1",
    },
    Mutant {
      name: "BugClearOldestAfterStop",
      run: "stopDuringRecoveryTest",
      edits: &[(
        "deadLetters: a.deadLetters + 1, cleared: a.cleared + a.waiting.length() - 1 }",
        "cleared: a.cleared + a.waiting.length() }",
      )],
      violates: ("stopReportsOne", "recover"),
      diverges: "stopDuringRecoveryTest step 3 Recover.deadLetters: expected 0, got 1",
    },
    Mutant {
      name: "BugRestartWithRecoveredState",
      run: "restartInsideTest",
      edits: &[(
        "if (c.kind == \"FailRestart\") { ...handled, phase: \"Ready\" }",
        "if (c.kind == \"FailRestart\") { ...handled, phase: \"Ready\", state: [] }",
      )],
      violates: ("stateHasStoredEvents", "send"),
      diverges: "restartInsideTest step 5 Send.held: expected [], got [1]",
    },
    Mutant {
      name: "BugResumeForgetsState",
      run: "resumeInsideTest",
      edits: &[(
        "{ ...handled, phase: \"Ready\" } else handled",
        "{ ...handled, phase: \"Ready\" }\n    else if (c.kind == \"FailResume\") { ...handled, state: [] } else handled",
      )],
      violates: ("stateHasStoredEvents", "send"),
      diverges: "resumeInsideTest step 5 Send.held: expected [], got [1]",
    },
    Mutant {
      name: "BugResumeAfterFailedCallback",
      run: "callbackFailureTest",
      edits: &[(
        "if (a.writing.kind == \"PersistFail\") { ...applied, phase: \"Ready\" }",
        "if (a.writing.kind == \"PersistFail\") { ...fired, phase: \"Ready\" }",
      )],
      violates: ("stateHasStoredEvents", "store"),
      diverges: "callbackFailureTest step 4 Store.held: expected [], got [1]",
    },
  ];
  assert_rejects_mutants(SPEC, &mutants, Effector::start);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn effector_with_signals_replays_all_runs() {
  let runs = [
    ("signalDuringWriteTest", 6),
    ("stopBySignalDuringWriteTest", 9),
    ("stopRequestDuringWriteTest", 4),
    ("stopBySignalWhenReadyTest", 3),
    ("unhandledTerminationTest", 5),
    ("switchBySignalTest", 3),
    ("switchBySignalDuringWriteTest", 5),
    ("recoveryFailureNotifiesHandlerFirstTest", 2),
    ("recoveryFailureHandlerErrorLoggedNotReplacingCauseTest", 2),
    ("rejectedWriteNotifiesHandlerBeforeFailureTest", 4),
    ("failedWriteNotifiesHandlerBeforeFailureTest", 4),
    ("writeHandlerErrorReplacesRejectedErrorTest", 4),
    ("writeHandlerErrorReplacesFailedErrorTest", 4),
    ("noHandlerFailsIdenticallyTest", 4),
    ("signalDuringRecoveryDeliveredBeforeCompletionAndFailureTest", 3),
    ("signalDuringRecoveryThenFailRecoveryTest", 3),
    ("unhandledTerminationDuringRecoveryDeathPactTest", 2),
    ("actorSignalErrorDuringRecoveryTest", 3),
    ("resumeFailedBatchTest", 4),
    ("resumeRejectedBatchTest", 4),
    ("restartFailedWriteTest", 6),
    ("restartRejectedWriteTest", 6),
  ];
  replay_mbt(SIGNALS_SPEC, &runs, SignalsDriver::default);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn effector_with_signals_rejects_broken_traces() {
  let mutants = [
    Mutant {
      name: "BugSignalWaits",
      run: "signalDuringWriteTest",
      edits: &[("else { ...s, log: s.log.append(entry(Noted)) }", "else if (s.phase == Persisting) s else { ...s, log: s.log.append(entry(Noted)) }")],
      violates: ("signalsAreHandledAtOnce", "signal"),
      diverges: "signalDuringWriteTest step 4 Signal.log: expected [{\"id\":0,\"what\":\"noted\"},{\"id\":1,\"what\":\"handled\"}], got [{\"id\":0,\"what\":\"noted\"},{\"id\":1,\"what\":\"handled\"},{\"id\":0,\"what\":\"noted\"}]",
    },
    Mutant {
      name: "BugIgnoreTerminationDuringWrite",
      run: "unhandledTerminationTest",
      edits: &[("if (reaction == Ignore) failed(s, DeathPact)", "if (reaction == Ignore) (if (s.phase == Persisting) s else failed(s, DeathPact))")],
      violates: ("signalsAreHandledAtOnce", "signal"),
      diverges: "unhandledTerminationTest step 4 Signal.failure: expected \"NoFailure\", got \"DeathPact\"",
    },
    Mutant {
      name: "BugAcceptBehaviorOfSignal",
      run: "switchBySignalDuringWriteTest",
      edits: &[("failed({ ...s, log: s.log.append(entry(Switched)) }, ChangedBySignal)", "{ ...s, log: s.log.append(entry(Switched)) }")],
      violates: ("signalsKeepTheBehavior", "signal"),
      diverges: "switchBySignalDuringWriteTest step 4 Signal.failure: expected \"NoFailure\", got \"ChangedBySignal\"",
    },
    Mutant {
      name: "BugStopCutsWriteOff",
      run: "stopRequestDuringWriteTest",
      edits: &[("phase: if (s.phase == Ready) Stopped else s.phase", "phase: Stopped")],
      violates: ("stopFollowsTheWrite", "signal"),
      diverges: "stopRequestDuringWriteTest step 3 Signal.phase: expected \"Stopped\", got \"Persisting\"",
    },
    Mutant {
      name: "BugForgetStop",
      run: "stopBySignalDuringWriteTest",
      edits: &[("else if (s.stopAfter > 0) { ...done, phase: Stopped }", "else if (false) done")],
      violates: ("stopIsKept", "store"),
      diverges: "stopBySignalDuringWriteTest step 8 Store.phase: expected \"Ready\", got \"Stopped\"",
    },
    Mutant {
      name: "BugWaitAfterStop",
      run: "stopBySignalDuringWriteTest",
      edits: &[("if (refuses(s)) { ...s, unhandled: s.unhandled + 1 }", "if (refuses(s)) { ...s, waiting: s.waiting.append(s.sent) }")],
      violates: ("stopIsKept", "send"),
      diverges: "stopBySignalDuringWriteTest step 5 Send.unhandled: expected 0, got 1",
    },
    Mutant {
      name: "BugFailBeforeRecoverySignal",
      run: "recoveryFailureNotifiesHandlerFirstTest",
      edits: &[("if (s.mode == NoHandler) s else {", "if (s.mode != FailOnRecoverySignal) s else {")],
      violates: ("failureSignalsPrecededFailure", "failRecovery"),
      diverges: "recoveryFailureNotifiesHandlerFirstTest step 1 FailRecovery.failureSignalsDelivered: expected 0, got 1",
    },
    Mutant {
      name: "BugFailBeforeWriteSignal",
      run: "rejectedWriteNotifiesHandlerBeforeFailureTest",
      edits: &[("if (s.mode == NoHandler) failed(s, cause)", "if (s.mode == NoHandler or (rejected and s.mode == ObserveOnly)) failed(s, cause)")],
      violates: ("failureSignalsPrecededFailure", "reject"),
      diverges: "rejectedWriteNotifiesHandlerBeforeFailureTest step 3 Reject.failureSignalsDelivered: expected 0, got 1",
    },
    Mutant {
      name: "BugReplaceRecoveryErrorWithHandlerError",
      run: "recoveryFailureHandlerErrorLoggedNotReplacingCauseTest",
      edits: &[("handlerErrorLogged: true }, RecoveryCause)", "handlerErrorLogged: true }, HandlerReplaced)")],
      violates: ("recoveryHandlerErrorNeverReplacesCause", "failRecovery"),
      diverges: "recoveryFailureHandlerErrorLoggedNotReplacingCauseTest step 1 FailRecovery.failure: expected \"HandlerReplaced\", got \"RecoveryCause\"",
    },
    Mutant {
      name: "BugSwallowWriteHandlerError",
      run: "writeHandlerErrorReplacesFailedErrorTest",
      edits: &[("entry(PersistHandlerFailed)) }, HandlerReplaced)", "entry(PersistHandlerFailed)) }, if (rejected) HandlerReplaced else PersistFailed)")],
      violates: ("writeHandlerErrorReplacesCause", "failWrite"),
      diverges: "writeHandlerErrorReplacesFailedErrorTest step 3 FailWrite.failure: expected \"PersistFailed\", got \"HandlerReplaced\"",
    },
    Mutant {
      name: "BugDeferSignalDuringRecovery",
      run: "signalDuringRecoveryThenFailRecoveryTest",
      edits: &[("else { ...s, log: s.log.append(entry(RecoverySignal)) }", "else s")],
      violates: ("recoverySignalsImmediate", "signal"),
      diverges: "signalDuringRecoveryThenFailRecoveryTest step 1 Signal.log: expected [], got [{\"id\":0,\"what\":\"recoverysignal\"}]",
    },
    Mutant {
      name: "BugIgnoreTerminationDuringRecovery",
      run: "unhandledTerminationDuringRecoveryDeathPactTest",
      edits: &[("if (reaction == Ignore or s.mode == NoHandler) failed(s, DeathPact)", "if (reaction == Ignore or s.mode == NoHandler) s")],
      violates: ("recoverySignalsImmediate", "signal"),
      diverges: "unhandledTerminationDuringRecoveryDeathPactTest step 1 Signal.failure: expected \"NoFailure\", got \"DeathPact\"",
    },
    Mutant {
      name: "BugDuplicateBatchFailureSignal",
      run: "resumeFailedBatchTest",
      edits: &[("entry(signalKind)), failureSignalsDelivered: 1", "entry(signalKind)), failureSignalsDelivered: if (rejected) 1 else s.writingBatchSize")],
      violates: ("failureSignalDeliveredOnce", "failWrite"),
      diverges: "resumeFailedBatchTest step 3 FailWrite.failureSignalsDelivered: expected 2, got 1",
    },
    Mutant {
      name: "BugClearStashOnRestart",
      run: "restartFailedWriteTest",
      edits: &[("{ ...notified, phase: BackingOff }", "{ ...notified, phase: BackingOff, waiting: [] }")],
      violates: ("restartKeepsWaiting", "restart"),
      diverges: "restartFailedWriteTest step 5 Restart.log: expected [{\"id\":1,\"what\":\"handled\"},{\"id\":0,\"what\":\"persistfailedsignal\"}], got [{\"id\":1,\"what\":\"handled\"},{\"id\":0,\"what\":\"persistfailedsignal\"},{\"id\":2,\"what\":\"handled\"}]",
    },
  ];
  assert_rejects_mutants(SIGNALS_SPEC, &mutants, SignalsDriver::default);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn effector_with_stash_replays_all_runs() {
  let runs = [
    ("unstashWaitsForWriteTest", 6),
    ("unstashBeforeWaitingTest", 8),
    ("unstashTakesOnceTest", 6),
    ("unstashDuringUnstashTest", 7),
    ("unstashAgainBeforeTheEndTest", 6),
    ("unstashInsideUnstashTest", 6),
    ("stopAfterUnstashTest", 7),
    ("failedWriteOfUnstashTest", 7),
  ];
  replay_mbt(STASH_SPEC, &runs, Effector::start);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn effector_with_stash_rejects_broken_traces() {
  let mutants = [
    Mutant {
      name: "BugUnstashDuringWrite",
      run: "unstashWaitsForWriteTest",
      edits: &[
        ("canTake(a: Aggregate): bool = a.phase == \"Ready\"", "canTake(a: Aggregate): bool =\n    (a.phase == \"Ready\" or (a.phase == \"Persisting\" and unstashes(a) and a.kept.head().kind == \"Read\"))"),
        ("(c.kind == \"Stop\") \"Stopped\" else \"Ready\"", "(c.kind == \"Stop\") \"Stopped\" else a.phase"),
        ("writing: c,", "writing: if (a.phase == \"Persisting\") a.writing else c,"),
      ],
      violates: ("writesAreNotInterleaved", "store"),
      diverges: "unstashWaitsForWriteTest step 4 Send.log: expected [{\"id\":1,\"what\":\"stashed\"},{\"id\":2,\"what\":\"stashed\"},{\"id\":3,\"what\":\"opened\"},{\"id\":1,\"what\":\"unstashed\"},{\"id\":2,\"what\":\"unstashed\"}], got [{\"id\":1,\"what\":\"stashed\"},{\"id\":2,\"what\":\"stashed\"},{\"id\":3,\"what\":\"opened\"},{\"id\":1,\"what\":\"unstashed\"}]",
    },
    Mutant {
      name: "BugForgetUnstash",
      run: "unstashWaitsForWriteTest",
      edits: &[("else { ...applied, phase: \"Ready\" }", "else { ...applied, phase: \"Ready\", unstashing: 0 }")],
      violates: ("unstashTakesAll", "store"),
      diverges: "unstashWaitsForWriteTest step 5 Store.held: expected [], got [1]",
    },
    Mutant {
      name: "BugTakeStashedAgain",
      run: "unstashTakesOnceTest",
      edits: &[("        else a.unstashing,\n      phase:", "        else if (STASHES.contains(c.kind) and a.unstashing > 0) a.unstashing + 1\n        else a.unstashing,\n      phase:")],
      violates: ("unstashTakesOnce", "send"),
      diverges: "unstashTakesOnceTest step 4 Send.log: expected [{\"id\":1,\"what\":\"stashed\"},{\"id\":2,\"what\":\"stashed\"},{\"id\":3,\"what\":\"opened\"},{\"id\":1,\"what\":\"stashed\"},{\"id\":2,\"what\":\"unstashed\"},{\"id\":1,\"what\":\"stashed\"}], got [{\"id\":1,\"what\":\"stashed\"},{\"id\":2,\"what\":\"stashed\"},{\"id\":3,\"what\":\"opened\"},{\"id\":1,\"what\":\"stashed\"},{\"id\":2,\"what\":\"unstashed\"}]",
    },
    Mutant {
      name: "BugWaitingBeforeUnstashed",
      run: "unstashBeforeWaitingTest",
      edits: &[("a.inside + a.unstashing > 0 and a.kept != []", "a.inside + a.unstashing > 0 and a.kept != [] and a.waiting == []")],
      violates: ("unstashedComesFirst", "recover"),
      diverges: "unstashBeforeWaitingTest step 6 Store.log: expected [{\"id\":1,\"what\":\"stashed\"},{\"id\":2,\"what\":\"stashed\"},{\"id\":3,\"what\":\"opened\"},{\"id\":1,\"what\":\"unstashed\"},{\"id\":1,\"what\":\"fired\"},{\"id\":4,\"what\":\"handled\"},{\"id\":2,\"what\":\"unstashed\"}], got [{\"id\":1,\"what\":\"stashed\"},{\"id\":2,\"what\":\"stashed\"},{\"id\":3,\"what\":\"opened\"},{\"id\":1,\"what\":\"unstashed\"},{\"id\":1,\"what\":\"fired\"},{\"id\":2,\"what\":\"unstashed\"}]",
    },
    Mutant {
      name: "BugWrapInTheStash",
      run: "unstashInsideUnstashTest",
      edits: &[("mark: \"\" }) else a.kept,", "mark: \"\" })\n        else if (UNSTASHES.contains(c.kind)) range(0, MAX_COMMANDS).foldl([], (acc, i) => if (i >= inStash) acc else acc.append(\n          if (c.kind == \"UnstashOne\") (if (i < 1) wrapped(a.kept[i], \"unstashed inside\") else a.kept[i])\n          else if (c.kind == \"UnstashAll\" or i < 2) wrapped(a.kept[i], \"unstashed\") else a.kept[i]))\n        else a.kept,"), ("if (unstashes(a)) wrapped(a.kept.head(), if (a.inside > 0) \"unstashed inside\" else \"unstashed\")", "if (unstashes(a)) a.kept.head()")],
      violates: ("unstashWrapsOnce", "send"),
      diverges: "unstashInsideUnstashTest step 5 Send.log: expected [{\"id\":1,\"what\":\"stashed\"},{\"id\":2,\"what\":\"stashed\"},{\"id\":3,\"what\":\"stashed\"},{\"id\":4,\"what\":\"opened some\"},{\"id\":1,\"what\":\"opened some\"},{\"id\":2,\"what\":\"wrapped again\"},{\"id\":3,\"what\":\"handled\"}], got [{\"id\":1,\"what\":\"stashed\"},{\"id\":2,\"what\":\"stashed\"},{\"id\":3,\"what\":\"stashed\"},{\"id\":4,\"what\":\"opened some\"},{\"id\":1,\"what\":\"opened some\"},{\"id\":2,\"what\":\"unstashed inside\"},{\"id\":3,\"what\":\"unstashed\"}]",
    },
    Mutant {
      name: "BugAddToUnstash",
      run: "unstashAgainBeforeTheEndTest",
      edits: &[("if (c.kind == \"UnstashAll\") inStash", "if (c.kind == \"UnstashAll\") a.unstashing + inStash")],
      violates: ("unstashTakesAll", "send"),
      diverges: "unstashAgainBeforeTheEndTest step 5 Send.log: expected [{\"id\":1,\"what\":\"stashed\"},{\"id\":2,\"what\":\"stashed\"},{\"id\":3,\"what\":\"stashed\"},{\"id\":4,\"what\":\"opened\"},{\"id\":1,\"what\":\"opened\"},{\"id\":2,\"what\":\"stashed\"},{\"id\":3,\"what\":\"unstashed\"},{\"id\":2,\"what\":\"stashed\"},{\"id\":2,\"what\":\"stashed\"}], got [{\"id\":1,\"what\":\"stashed\"},{\"id\":2,\"what\":\"stashed\"},{\"id\":3,\"what\":\"stashed\"},{\"id\":4,\"what\":\"opened\"},{\"id\":1,\"what\":\"opened\"},{\"id\":2,\"what\":\"stashed\"},{\"id\":3,\"what\":\"unstashed\"}]",
    },
  ];
  assert_rejects_mutants(STASH_SPEC, &mutants, Effector::start);
}
