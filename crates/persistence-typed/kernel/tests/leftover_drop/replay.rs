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

//! Replays `specs/boundary/persistent_leftover_drop_boundary.qnt` against real persistent actors whose
//! values all panic as they are dropped (#3933, #3906), or whose states do when a write or a recovery
//! replaces or refuses them (#3997), or whose replayed events do (#4016).

use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver as ItfReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as ReplayResult, State, Step};
use serde::{Deserialize, Serialize};

use super::stage::{Kind, Owner, Stage, Write};
use crate::mbt_support_test::{assert_rejects_mutants, pick, replay_cached, replay_mbt, Mutant, ReplayDriver};

const SPEC: &str = "specs/boundary/persistent_leftover_drop_boundary.qnt";

/// The runs, each with its number of states.
const RUNS: [(&str, usize); 44] = [
  ("eventRestartsAndStopsTest", 8),
  ("eventHandlerFailsTest", 8),
  ("eventStopsInWriteTest", 6),
  ("eventRestartsInWriteTest", 7),
  ("eventStopsInBackoffTest", 6),
  ("eventWriteFailsIntoBackoffTest", 7),
  ("stateRestartsAndStopsTest", 8),
  ("stateHandlerFailsTest", 8),
  ("stateStopsInWriteTest", 6),
  ("stateRestartsInWriteTest", 7),
  ("stateStopsInBackoffTest", 6),
  ("stateWriteFailsIntoBackoffTest", 7),
  ("eventGoesOnAfterWriteTest", 7),
  ("eventSavesSnapshotAfterWriteTest", 7),
  ("eventStopsInSnapshotTest", 8),
  ("eventLoadsSnapshotTest", 6),
  ("stateGoesOnAfterWriteTest", 7),
  ("stateLoadsStoredStateTest", 6),
  ("stateStopsBeforeLoadTest", 5),
  ("eventStopsWithUnstashesTest", 6),
  ("eventRestartsWithUnstashesTest", 7),
  ("eventBacksOffWithUnstashesTest", 7),
  ("eventLeavesUnstashesUnhandledTest", 6),
  ("eventQuitsWithUnstashesTest", 3),
  ("eventQuitsWithClearedStashTest", 3),
  ("stateStopsWithUnstashesTest", 6),
  ("stateRestartsWithUnstashesTest", 7),
  ("stateBacksOffWithUnstashesTest", 7),
  ("stateLeavesUnstashesUnhandledTest", 6),
  ("stateQuitsWithUnstashesTest", 3),
  ("stateQuitsWithClearedStashTest", 3),
  ("eventGoesOnWithUnstashesTest", 7),
  ("stateGoesOnWithUnstashesTest", 7),
  ("eventGoesOnDuringReadTest", 6),
  ("eventRestartsAfterRefusedWriteTest", 5),
  ("stateRestartsAfterRefusedWriteTest", 5),
  ("stateRefusesSecondWriteTest", 7),
  ("eventFailsToStartTest", 2),
  ("stateFailsToStartTest", 2),
  ("stateGoesOnAfterDeleteTest", 7),
  ("eventReplaysOneEventTest", 6),
  ("eventReplaysTwoEventsTest", 6),
  ("eventRefusesReplayedEventTest", 6),
  ("eventRefusesTwoReplayedEventsTest", 6),
];

/// What the store, the drops, the signals and the watchers have shown so far. The fields have the
/// names of the model.
#[derive(Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct Seen {
  continued: usize,
  handled: usize,
  asks_snapshot: bool,
  answered_reads: usize,
  dropped_commands: usize,
  dropped_writes: usize,
  dropped_tallies: usize,
  dropped_unstashes: usize,
  dropped_events: usize,
  handler_errors: usize,
  pre_restarts: usize,
  post_stops: usize,
  parent_told: usize,
  watcher_told: usize,
  errors: usize,
  asks_store: bool,
  others_run: bool,
}

impl Seen {
  const NOTHING: Self = Self {
    continued: 0,
    handled: 0,
    asks_snapshot: false,
    answered_reads: 0,
    dropped_commands: 0,
    dropped_writes: 0,
    dropped_tallies: 0,
    dropped_unstashes: 0,
    dropped_events: 0,
    handler_errors: 0,
    pre_restarts: 0,
    post_stops: 0,
    parent_told: 0,
    watcher_told: 0,
    errors: 0,
    asks_store: false,
    others_run: true,
  };

  fn of(stage: &Stage) -> Self {
    Self {
      continued: stage.continued(),
      handled: stage.handled(),
      asks_snapshot: stage.asks_snapshot(),
      answered_reads: stage.answered_reads(),
      dropped_commands: stage.notes.dropped(Owner::Command),
      dropped_writes: stage.notes.dropped(Owner::Write),
      dropped_tallies: stage.notes.dropped(Owner::State),
      dropped_unstashes: stage.notes.dropped(Owner::Unstash),
      dropped_events: stage.notes.dropped(Owner::Replayed),
      handler_errors: stage.handler_errors(),
      pre_restarts: stage.pre_restarts(),
      post_stops: stage.post_stops(),
      parent_told: stage.parent_told(),
      watcher_told: stage.watcher_told(),
      errors: stage.errors(),
      asks_store: stage.waits_for_store(),
      others_run: stage.others_run(),
    }
  }
}

/// Gives the inputs of the model to an actor, its parent and its store.
#[derive(Default)]
struct Aggregate(Option<Stage>);

impl Aggregate {
  fn stage(&self) -> &Stage {
    self.0.as_ref().expect("the run has started the actor")
  }

  /// The actor whose values panic from now on.
  fn armed(&self) -> &Stage {
    let stage = self.stage();
    stage.notes.arm();
    stage
  }
}

impl ItfReplayDriver for Aggregate {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> ReplayResult {
    match step.action_taken() {
      | "Init" => self.0 = None,
      | "Start" => {
        let kind = pick::<Kind>(step, "kind");
        self.0 = Some(if pick(step, "isStored") {
          Stage::stored(kind)
        } else {
          Stage::new(kind, pick(step, "keepsCommands"))
        });
      },
      | "StartWithEvents" => {
        self.0 = Some(Stage::with_stored_events(pick(step, "events"), pick(step, "isRefused")));
      },
      | "FailStart" => self.0 = Some(Stage::without_store(pick::<Kind>(step, "kind"))),
      | "Keep" => self.stage().keep_command(),
      | "FailNext" => self.stage().crash_later(),
      | "BeginWrite" => self.stage().begin_write(Write {
        takes_snapshot: pick(step, "takesSnapshot"),
        uses_unstashes: pick(step, "usesUnstashes"),
        deletes: pick(step, "deletes"),
      }),
      | "RefuseWrite" => self.stage().refuse_write(),
      | "WriteAgain" => self.stage().write_again(),
      | "Ask" => self.stage().ask_for_unstashes(pick(step, "isHandled")),
      | "Quit" => self.armed().quit(pick(step, "clearsStash")),
      | "Load" => self.stage().load(),
      | "Replay" => self.stage().replay(),
      | "ConfirmWrite" if pick(step, "isRead") => self.stage().confirm_write_during_a_read(),
      | "ConfirmWrite" => self.stage().confirm_write(),
      | "SaveSnapshot" => self.stage().save_snapshot(),
      | "Answer" => self.armed().succeed(),
      | "FailStore" => self.armed().fail(),
      | "Stop" => self.armed().stop(),
      | action => panic!("unknown action {action}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> ReplayResult<Seen> {
    Ok(self.0.as_ref().map_or(Seen::NOTHING, Seen::of))
  }
}

impl Driver for Aggregate {
  type State = Seen;

  fn config() -> Config {
    <Self as ItfReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> ReplayResult {
    ItfReplayDriver::step(self, step)
  }
}

impl ReplayDriver for Aggregate {}

impl State<Aggregate> for Seen {
  fn from_driver(driver: &Aggregate) -> ReplayResult<Self> {
    driver.observe_state()
  }
}

const MUTANTS: [Mutant<'static>; 37] = [
  Mutant {
    name: "BugSecondPanicAbortsRestart",
    run: "eventRestartsAndStopsTest",
    edits: &[("{ ...cleared, phase: Recovering,", "{ ...cleared, othersRun: s.waiting < 2, phase: Recovering,")],
    violates: ("systemGoesOnNow", "replay"),
    diverges: "eventRestartsAndStopsTest step 4 FailStore.othersRun: expected false, got true",
  },
  Mutant {
    name: "BugSecondPanicAbortsStop",
    run: "stateStopsInBackoffTest",
    edits: &[("parentTold: s.parentTold + 1,", "parentTold: if (s.waiting < 2) 1 else 0,")],
    violates: ("endIsToldNow", "stop"),
    diverges: "stateStopsInBackoffTest step 5 Stop.parentTold: expected 0, got 1",
  },
  Mutant {
    name: "BugPanicLeavesRest",
    run: "stateRestartsAndStopsTest",
    edits: &[("s.droppedCommands + s.waiting }", "s.droppedCommands + (if (s.waiting > 0) 1 else 0) }")],
    violates: ("everyCommandGoesOnceNow", "stop"),
    diverges: "stateRestartsAndStopsTest step 4 FailStore.droppedCommands: expected 1, got 2",
  },
  Mutant {
    name: "BugPanicSkipsPostStop",
    run: "eventStopsInWriteTest",
    edits: &[("(if (s.phase == BackingOff) 0 else 1)", "(if (s.phase == BackingOff or s.waiting > 0) 0 else 1)")],
    violates: ("postStopRunsOnceNow", "stop"),
    diverges: "eventStopsInWriteTest step 5 Stop.postStops: expected 0, got 1",
  },
  Mutant {
    name: "BugPanicEndsRestart",
    run: "stateHandlerFailsTest",
    edits: &[(
      "{ ...cleared, phase: Recovering,",
      "{ ...cleared, watcherTold: if (s.waiting > 0) 1 else 0, phase: Recovering,",
    )],
    violates: ("endIsToldNow", "replay"),
    diverges: "stateHandlerFailsTest step 5 Answer.watcherTold: expected 1, got 0",
  },
  Mutant {
    name: "BugBackoffDropsCommands",
    run: "eventStopsInBackoffTest",
    edits: &[("{ ...failed(s), phase: BackingOff,", "{ ...stashDropped(failed(s)), phase: BackingOff,")],
    violates: ("backoffKeepsCommandsNow", "failStore"),
    diverges: "eventStopsInBackoffTest step 4 FailStore.droppedCommands: expected 2, got 0",
  },
  Mutant {
    name: "BugPanicLeavesEvents",
    run: "eventRestartsInWriteTest",
    edits: &[("s.droppedWrites + valuesOfWrite(s.kind)", "s.droppedWrites + 1")],
    violates: ("everyWriteGoesWholeNow", "confirmAnyWrite"),
    diverges: "eventRestartsInWriteTest step 5 FailStore.droppedWrites: expected 1, got 3",
  },
  Mutant {
    name: "BugPanicLeavesState",
    run: "stateWriteFailsIntoBackoffTest",
    edits: &[("| Writing => STATES_OF_WRITE", "| Writing => 1")],
    violates: ("bothStatesGoNow", "stop"),
    diverges: "stateWriteFailsIntoBackoffTest step 5 FailStore.droppedTallies: expected 1, got 2",
  },
  Mutant {
    name: "BugPanicIsPublished",
    run: "eventRestartsAndStopsTest",
    edits: &[("endedInBackoff: s.phase == BackingOff,", "endedInBackoff: s.phase == BackingOff, errors: s.waiting,")],
    violates: ("noPanicIsAnErrorNow", "stop"),
    diverges: "eventRestartsAndStopsTest step 7 Stop.errors: expected 2, got 0",
  },
  Mutant {
    name: "BugPanicHidesFailure",
    run: "stateRestartsInWriteTest",
    edits: &[("preRestarts: s.preRestarts + 1 }", "preRestarts: s.preRestarts + (if (s.waiting > 0) 0 else 1) }")],
    violates: ("everyFailureIsSeenNow", "replay"),
    diverges: "stateRestartsInWriteTest step 5 FailStore.preRestarts: expected 0, got 1",
  },
  Mutant {
    name: "BugPanicSkipsCallback",
    run: "eventGoesOnAfterWriteTest",
    edits: &[("continued: s.continued + 1", "continued: s.continued")],
    violates: ("callbackRunsOnceNow", "confirmAnyWrite"),
    diverges: "eventGoesOnAfterWriteTest step 5 ConfirmWrite.continued: expected 0, got 1",
  },
  Mutant {
    name: "BugPanicSkipsStateCallback",
    run: "stateGoesOnAfterWriteTest",
    edits: &[("continued: s.continued + 1", "continued: s.continued + (if (s.kind == EventSourced) 1 else 0)")],
    violates: ("callbackRunsOnceNow", "confirmAnyWrite"),
    diverges: "stateGoesOnAfterWriteTest step 5 ConfirmWrite.continued: expected 0, got 1",
  },
  Mutant {
    name: "BugPanicSkipsDeleteCallback",
    run: "stateGoesOnAfterDeleteTest",
    edits: &[("continued: s.continued + 1", "continued: s.continued + (if (s.deletes) 0 else 1)")],
    violates: ("callbackRunsOnceNow", "confirmAnyWrite"),
    diverges: "stateGoesOnAfterDeleteTest step 5 ConfirmWrite.continued: expected 0, got 1",
  },
  Mutant {
    name: "BugPanicSkipsSnapshot",
    run: "eventSavesSnapshotAfterWriteTest",
    edits: &[("phase: Saving, asksSnapshot: true", "phase: Saving, asksSnapshot: false")],
    violates: ("snapshotIsAskedNow", "confirmAnyWrite"),
    diverges: "eventSavesSnapshotAfterWriteTest step 4 ConfirmWrite.asksSnapshot: expected false, got true",
  },
  Mutant {
    name: "BugPanicSkipsWaitingCommands",
    run: "eventGoesOnAfterWriteTest",
    edits: &[("handled: s.handled + s.waiting,", "handled: s.handled,")],
    violates: ("waitingCommandsFollowNow", "replay"),
    diverges: "eventGoesOnAfterWriteTest step 5 ConfirmWrite.handled: expected 0, got 2",
  },
  Mutant {
    name: "BugPanicFailsConfirmedWrite",
    run: "stateGoesOnAfterWriteTest",
    edits: &[(
      "isConfirmed: true, reads: reads,",
      "isConfirmed: true, preRestarts: state.preRestarts + 1, reads: reads,",
    )],
    violates: ("everyFailureIsSeenNow", "confirmAnyWrite"),
    diverges: "stateGoesOnAfterWriteTest step 5 ConfirmWrite.preRestarts: expected 1, got 0",
  },
  Mutant {
    name: "BugPanicFailsRecovery",
    run: "eventLoadsSnapshotTest",
    edits: &[(
      "{ ...stateReplaced(state), hasLoaded: true }",
      "{ ...stateReplaced(state), hasLoaded: true, preRestarts: state.preRestarts + 1 }",
    )],
    violates: ("everyFailureIsSeenNow", "load"),
    diverges: "eventLoadsSnapshotTest step 4 Load.preRestarts: expected 1, got 0",
  },
  Mutant {
    name: "BugSecondUnstashAbortsStop",
    run: "stateStopsWithUnstashesTest",
    edits: &[("watcherTold: s.watcherTold + 1,", "watcherTold: s.watcherTold + 1, othersRun: s.pending < 2,")],
    violates: ("systemGoesOnNow", "stop"),
    diverges: "stateStopsWithUnstashesTest step 5 Stop.othersRun: expected false, got true",
  },
  Mutant {
    name: "BugPanicLeavesUnstash",
    run: "eventRestartsWithUnstashesTest",
    edits: &[(
      "droppedUnstashes: s.droppedUnstashes + s.pending",
      "droppedUnstashes: s.droppedUnstashes + (if (s.pending > 0) 1 else 0)",
    )],
    violates: ("everyUnstashGoesOnceNow", "failStore"),
    diverges: "eventRestartsWithUnstashesTest step 5 FailStore.droppedUnstashes: expected 3, got 4",
  },
  Mutant {
    name: "BugBackoffKeepsUnstashes",
    run: "stateBacksOffWithUnstashesTest",
    edits: &[(
      "leftAlone: s.waiting }",
      "leftAlone: s.waiting, pending: s.pending, droppedUnstashes: s.droppedUnstashes }",
    )],
    violates: ("everyUnstashGoesOnceNow", "failStore"),
    diverges: "stateBacksOffWithUnstashesTest step 5 FailStore.droppedUnstashes: expected 0, got 2",
  },
  Mutant {
    name: "BugUnstashPanicIsPublished",
    run: "eventStopsWithUnstashesTest",
    edits: &[(
      "droppedUnstashes: s.droppedUnstashes + s.pending",
      "droppedUnstashes: s.droppedUnstashes + s.pending, errors: s.pending",
    )],
    violates: ("noPanicIsAnErrorNow", "failStore"),
    diverges: "eventStopsWithUnstashesTest step 5 Stop.errors: expected 2, got 0",
  },
  Mutant {
    name: "BugUnhandledUnstashesAbort",
    run: "eventLeavesUnstashesUnhandledTest",
    edits: &[(
      "pending: UNSTASHES_OF_ASK } else usedUp(state)",
      "pending: UNSTASHES_OF_ASK } else { ...usedUp(state), othersRun: false }",
    )],
    violates: ("systemGoesOnNow", "askAny"),
    diverges: "eventLeavesUnstashesUnhandledTest step 3 Ask.othersRun: expected false, got true",
  },
  Mutant {
    name: "BugUsedUnstashFailsActor",
    run: "stateRestartsWithUnstashesTest",
    edits: &[(
      "(if (usesUnstashes) usedUp(state) else state)",
      "(if (usesUnstashes) { ...usedUp(state), preRestarts: 1 } else state)",
    )],
    violates: ("everyFailureIsSeenNow", "beginAnyWrite"),
    diverges: "stateRestartsWithUnstashesTest step 2 BeginWrite.preRestarts: expected 1, got 0",
  },
  Mutant {
    name: "BugUnstashFailsQuit",
    run: "stateQuitsWithClearedStashTest",
    edits: &[(
      "{ ...stopped(usedUp(state)), asksStore: false }",
      "{ ...stopped(usedUp(state)), parentTold: if (clearsStash) 0 else 1, asksStore: false }",
    )],
    violates: ("endIsToldNow", "quitAny"),
    diverges: "stateQuitsWithClearedStashTest step 2 Quit.parentTold: expected 0, got 1",
  },
  Mutant {
    name: "BugPanicFailsStateRecovery",
    run: "stateLoadsStoredStateTest",
    edits: &[(
      "{ ...stateReplaced(state), hasLoaded: true }",
      "{ ...stateReplaced(state), hasLoaded: true, preRestarts: if (state.kind == StateSourced) 1 else 0 }",
    )],
    violates: ("everyFailureIsSeenNow", "load"),
    diverges: "stateLoadsStoredStateTest step 4 Load.preRestarts: expected 1, got 0",
  },
  Mutant {
    name: "BugPanicSkipsUnstashes",
    run: "eventGoesOnWithUnstashesTest",
    edits: &[("...unstashesDropped(valuesDropped(s)), continued", "...valuesDropped(s), continued")],
    violates: ("everyUnstashGoesOnceNow", "confirmAnyWrite"),
    diverges: "eventGoesOnWithUnstashesTest step 5 ConfirmWrite.droppedUnstashes: expected 0, got 2",
  },
  Mutant {
    name: "BugPanicEndsRead",
    run: "eventGoesOnDuringReadTest",
    edits: &[("answeredReads: reads }", "answeredReads: 0 }")],
    violates: ("everyReadIsAnsweredNow", "confirmAnyWrite"),
    diverges: "eventGoesOnDuringReadTest step 4 ConfirmWrite.answeredReads: expected 0, got 1",
  },
  Mutant {
    name: "BugRefusedWriteAborts",
    run: "eventRestartsAfterRefusedWriteTest",
    edits: &[(
      "take(RefuseWrite, restarted(stateRefused(state))),",
      "take(RefuseWrite, { ...restarted(stateRefused(state)), othersRun: state.kind != EventSourced }),",
    )],
    violates: ("systemGoesOnNow", "refuseWrite"),
    diverges: "eventRestartsAfterRefusedWriteTest step 2 RefuseWrite.othersRun: expected false, got true",
  },
  Mutant {
    name: "BugRefusedStateWriteAborts",
    run: "stateRestartsAfterRefusedWriteTest",
    edits: &[(
      "take(RefuseWrite, restarted(stateRefused(state))),",
      "take(RefuseWrite, { ...restarted(stateRefused(state)), othersRun: state.kind != StateSourced }),",
    )],
    violates: ("systemGoesOnNow", "refuseWrite"),
    diverges: "stateRestartsAfterRefusedWriteTest step 2 RefuseWrite.othersRun: expected false, got true",
  },
  Mutant {
    name: "BugPanicFailsSecondWrite",
    run: "stateRefusesSecondWriteTest",
    edits: &[(
      "take(WriteAgain, stateRefused(state)),",
      "take(WriteAgain, { ...stateRefused(state), preRestarts: 1 }),",
    )],
    violates: ("everyFailureIsSeenNow", "writeAgain"),
    diverges: "stateRefusesSecondWriteTest step 3 WriteAgain.preRestarts: expected 1, got 0",
  },
  Mutant {
    name: "BugPanicHidesFailedStart",
    run: "eventFailsToStartTest",
    edits: &[("failedToStart: true,", "failedToStart: true, errors: if (kind == EventSourced) 1 else 0,")],
    violates: ("noPanicIsAnErrorNow", "failAnyStart"),
    diverges: "eventFailsToStartTest step 1 FailStart.errors: expected 1, got 0",
  },
  Mutant {
    name: "BugPanicHidesFailedStateStart",
    run: "stateFailsToStartTest",
    edits: &[("failedToStart: true,", "failedToStart: true, errors: if (kind == StateSourced) 1 else 0,")],
    violates: ("noPanicIsAnErrorNow", "failAnyStart"),
    diverges: "stateFailsToStartTest step 1 FailStart.errors: expected 1, got 0",
  },
  Mutant {
    name: "BugPanicFailsReplay",
    run: "eventReplaysOneEventTest",
    edits: &[(
      "{ ...gone, asksStore: false, hasLoaded: true }",
      "{ ...gone, asksStore: false, hasLoaded: true, preRestarts: state.preRestarts + 1 }",
    )],
    violates: ("everyFailureIsSeenNow", "replay"),
    diverges: "eventReplaysOneEventTest step 4 Replay.preRestarts: expected 1, got 0",
  },
  Mutant {
    name: "BugSecondEventAbortsReplay",
    run: "eventReplaysTwoEventsTest",
    edits: &[(
      "{ ...gone, asksStore: false, hasLoaded: true }",
      "{ ...gone, asksStore: false, hasLoaded: true, othersRun: state.storedEvents < 2 }",
    )],
    violates: ("systemGoesOnNow", "replay"),
    diverges: "eventReplaysTwoEventsTest step 4 Replay.othersRun: expected false, got true",
  },
  Mutant {
    name: "BugPanicLeavesReplayedEvents",
    run: "eventRefusesTwoReplayedEventsTest",
    edits: &[("droppedEvents: s.droppedEvents + s.storedEvents", "droppedEvents: s.droppedEvents + 1")],
    violates: ("everyReplayedEventGoesOnceNow", "replay"),
    diverges: "eventRefusesTwoReplayedEventsTest step 3 Replay.droppedEvents: expected 1, got 2",
  },
  Mutant {
    name: "BugPanicHidesEventHandler",
    run: "eventRefusesReplayedEventTest",
    edits: &[("handlerErrors: state.handlerErrors + 1", "handlerErrors: state.handlerErrors")],
    violates: ("replayFailsByItsHandlerNow", "replay"),
    diverges: "eventRefusesReplayedEventTest step 4 Replay.handlerErrors: expected 0, got 1",
  },
  Mutant {
    name: "BugSecondEventAbortsRestart",
    run: "eventRefusesTwoReplayedEventsTest",
    edits: &[(
      "handlerErrors: state.handlerErrors + 1",
      "handlerErrors: state.handlerErrors + 1, othersRun: state.storedEvents < 2",
    )],
    violates: ("systemGoesOnNow", "replay"),
    diverges: "eventRefusesTwoReplayedEventsTest step 3 Replay.othersRun: expected false, got true",
  },
];

#[test]
#[ignore = "requires Quint or the registered trace cache"]
fn the_ends_of_an_aggregate_follow_the_spec() {
  replay_mbt(SPEC, &RUNS, Aggregate::default);
}

#[test]
#[ignore = "requires Quint or the registered trace cache"]
fn the_ends_of_an_aggregate_reject_broken_specs() {
  assert_rejects_mutants(SPEC, &MUTANTS, Aggregate::default);
}

/// The registered traces, which need no Quint.
#[test]
fn the_values_of_an_aggregate_follow_the_cached_walks() {
  for (run, states) in RUNS {
    assert_eq!(replay_cached(SPEC, run, Aggregate::default()), Ok(states), "{run}");
  }
}

#[test]
fn the_values_of_an_aggregate_reject_the_cached_broken_walks() {
  for Mutant { name, run, diverges, .. } in &MUTANTS {
    let divergence = diverges.strip_prefix(run).expect("the divergence starts with the run");
    let rejected = replay_cached(SPEC, &format!("mutant/{name}"), Aggregate::default());
    assert_eq!(rejected, Err(format!("mutant/{name}{divergence}")), "{name}");
  }
}
