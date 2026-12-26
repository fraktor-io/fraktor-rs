// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// spec-version: 0.2.0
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

// The turns that `FileJournal` gives to overlapping writes and deletes. One lock guards the set of the
// persistence IDs whose log is changing, and one condition variable tells every waiter that an ID has left
// the set. A waiter then looks for its own ID again.
//
// A held turn stands for a write or a delete that is in the middle of its file work. When it ends, each
// waiter of that log takes the turn after the other. Nothing can stop them in between, so a step ends when
// all of them have run.
//
// The journal actor of Pekko makes one change after the other (`LeveldbStore.scala:86-151`), so its store
// needs no turns. `JournalPort` lets callers without an actor overlap their calls (#3062).
//
// Pekko: no counterpart.
module file_journal_log_turn_impl {
  import file_journal_log_turn_rules as contract from "../boundary/file_journal_log_turn_rules"

  // fraktor-added: the persistence IDs of the model. Two of them share the condition variable.
  pure val IDS = Set("orders", "payments")

  // fraktor-added: bound of the calls that wait for one log.
  pure val MAX_WAITING = 3

  // fraktor-added: the log of one persistence ID.
  type Log = {
    // A change has the turn, and is not at its end.
    held: bool,
    waitingWrites: int,
    waitingDeletes: int,
  }

  // fraktor-added: the logs, the changes that have run, and the contract state that they have to keep.
  type State = {
    logs: str -> Log,
    // Each write stores one event, so this is also the number of the stored events.
    writesDone: int,
    deletesDone: int,
    seen: contract::Contract,
  }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: nobody changes a log.
  pure val initial: State = {
    logs: IDS.mapBy(_ => { held: false, waitingWrites: 0, waitingDeletes: 0 }),
    writesDone: 0,
    deletesDone: 0,
    seen: contract::initial,
  }

  // fraktor-added: the number of the calls that wait for `log`.
  pure def waiting(log: Log): int = log.waitingWrites + log.waitingDeletes

  // fraktor-added: the state in which the threads rest after a change of the log of `id`.
  pure def rested(s: State, id: str, log: Log, seen: contract::Contract): State =
    { ...s, logs: s.logs.set(id, log), seen: contract::rests(seen, log.held, waiting(log)) }

  // fraktor-added: a write runs to its end.
  pure def written(s: State, id: str): State = {
    val log = s.logs.get(id)
    rested({ ...s, writesDone: s.writesDone + 1 }, id, log, contract::runs(s.seen, log.held))
  }

  // fraktor-added: a delete runs to its end.
  pure def deleted(s: State, id: str): State = {
    val log = s.logs.get(id)
    rested({ ...s, deletesDone: s.deletesDone + 1 }, id, log, contract::runs(s.seen, log.held))
  }

  // fraktor-added: a write waits for the turn.
  pure def writeQueued(s: State, id: str): State = {
    val log = s.logs.get(id)
    rested(s, id, { ...log, waitingWrites: log.waitingWrites + 1 }, s.seen)
  }

  // fraktor-added: a delete waits for the turn.
  pure def deleteQueued(s: State, id: str): State = {
    val log = s.logs.get(id)
    rested(s, id, { ...log, waitingDeletes: log.waitingDeletes + 1 }, s.seen)
  }

  // fraktor-added: the turn ends, and the waiters of the log run one after the other.
  pure def turnEnded(s: State, id: str): State = {
    val log = s.logs.get(id)
    val done = {
      ...s,
      writesDone: s.writesDone + log.waitingWrites,
      deletesDone: s.deletesDone + log.waitingDeletes,
    }
    rested(done, id, { held: false, waitingWrites: 0, waitingDeletes: 0 }, s.seen)
  }

  // fraktor-added: nobody changes a log.
  action init: bool = state' = initial

  // fraktor-added: a change takes the turn of a free log and stays in its file work.
  action takeTurn(id: str): bool = all {
    not(state.logs.get(id).held),
    state' = rested(state, id, { ...state.logs.get(id), held: true }, state.seen),
  }

  // fraktor-added: a write of a free log runs at once, whatever the other log does.
  action writeRuns(id: str): bool = all {
    not(state.logs.get(id).held),
    state' = written(state, id),
  }

  // fraktor-added: a delete of a free log runs at once, whatever the other log does.
  action deleteRuns(id: str): bool = all {
    not(state.logs.get(id).held),
    state' = deleted(state, id),
  }

  // fraktor-added: a write of a log that is changing waits on its own thread.
  action writeWaits(id: str): bool = all {
    state.logs.get(id).held,
    waiting(state.logs.get(id)) < MAX_WAITING,
    state' = writeQueued(state, id),
  }

  // fraktor-added: a delete of a log that is changing waits on its own thread.
  action deleteWaits(id: str): bool = all {
    state.logs.get(id).held,
    waiting(state.logs.get(id)) < MAX_WAITING,
    state' = deleteQueued(state, id),
  }

  // fraktor-added: the change that has the turn returns, and wakes the waiters.
  action endTurn(id: str): bool = all {
    state.logs.get(id).held,
    state' = turnEnded(state, id),
  }

  // fraktor-added: the change that has the turn panics. Its turn ends in the unwinding, and wakes the waiters.
  action unwindTurn(id: str): bool = all {
    state.logs.get(id).held,
    state' = turnEnded(state, id),
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet id = IDS.oneOf()
    any {
      takeTurn(id),
      writeRuns(id),
      deleteRuns(id),
      writeWaits(id),
      deleteWaits(id),
      endTurn(id),
      unwindTurn(id),
    }
  }

  // fraktor-added: negative control, a write that runs next to the change that has the turn.
  action mutantWriteOverlaps(id: str): bool = all {
    state.logs.get(id).held,
    state' = written(state, id),
  }

  // fraktor-added: negative control, a delete that runs next to the change that has the turn.
  action mutantDeleteOverlaps(id: str): bool = all {
    state.logs.get(id).held,
    state' = deleted(state, id),
  }

  // fraktor-added: negative control, a turn that ends and wakes nobody.
  action mutantWakesNobody(id: str): bool = all {
    state.logs.get(id).held,
    waiting(state.logs.get(id)) > 0,
    state' = rested(state, id, { ...state.logs.get(id), held: false }, state.seen),
  }

  // fraktor-added: negative control, one turn for all logs. A write of a free log waits for the change of the other one.
  action mutantSharesTurn(id: str): bool = all {
    not(state.logs.get(id).held),
    IDS.exists(other => state.logs.get(other).held),
    state' = writeQueued(state, id),
  }

  // fraktor-added: the model with writes that overlap a change.
  action mutantWriteStep: bool = {
    nondet id = IDS.oneOf()
    any { takeTurn(id), deleteWaits(id), endTurn(id), mutantWriteOverlaps(id) }
  }

  // fraktor-added: the model with deletes that overlap a change.
  action mutantDeleteStep: bool = {
    nondet id = IDS.oneOf()
    any { takeTurn(id), writeWaits(id), endTurn(id), mutantDeleteOverlaps(id) }
  }

  // fraktor-added: the model with turns that wake nobody.
  action mutantWakeStep: bool = {
    nondet id = IDS.oneOf()
    any { takeTurn(id), writeWaits(id), deleteWaits(id), mutantWakesNobody(id) }
  }

  // fraktor-added: the model with one turn for all logs.
  action mutantSharedStep: bool = {
    nondet id = IDS.oneOf()
    any { takeTurn(id), writeWaits(id), endTurn(id), mutantSharesTurn(id) }
  }

  // fraktor-added: only a change that has the turn keeps others waiting.
  val waitersHaveAHolder: bool =
    IDS.forall(id => waiting(state.logs.get(id)) > 0 implies state.logs.get(id).held)

  // fraktor-added: the contract and the rule above.
  val invariant: bool = and {
    contract::contractHolds(state.seen),
    waitersHaveAHolder,
  }

  // fraktor-added: a write and a delete wait for the turn and run when it ends.
  run waitersRunWhenTheTurnEndsTest = init
    .then(takeTurn("orders")).then(writeWaits("orders")).then(deleteWaits("orders")).then(writeWaits("orders"))
    .expect(state.writesDone == 0 and state.deletesDone == 0 and invariant)
    .then(endTurn("orders"))
    .expect(state.writesDone == 2 and state.deletesDone == 1 and state.logs == initial.logs and invariant)

  // fraktor-added: a panic ends the turn as well.
  run waitersRunWhenTheTurnUnwindsTest = init
    .then(takeTurn("orders")).then(writeWaits("orders")).then(unwindTurn("orders"))
    .expect(state.writesDone == 1 and state.logs == initial.logs and invariant)

  // fraktor-added: the end of one turn wakes the waiters of both logs, and those of the other log wait again.
  run waitersOfTheOtherLogStayTest = init
    .then(takeTurn("orders")).then(takeTurn("payments"))
    .then(writeWaits("orders")).then(writeWaits("payments")).then(endTurn("payments"))
    .expect(state.writesDone == 1 and state.logs.get("orders").waitingWrites == 1 and invariant)
    .then(writeRuns("payments")).then(deleteRuns("payments")).then(endTurn("orders"))
    .expect(state.writesDone == 3 and state.deletesDone == 1 and state.logs == initial.logs and invariant)

  // fraktor-added: the negative control breaks the contract.
  run mutantWriteOverlapsTest = init.then(takeTurn("orders")).then(mutantWriteOverlaps("orders"))
    .expect(state.seen.overlapped and not(invariant))

  // fraktor-added: the negative control breaks the contract.
  run mutantDeleteOverlapsTest = init.then(takeTurn("orders")).then(mutantDeleteOverlaps("orders"))
    .expect(state.seen.overlapped and not(invariant))

  // fraktor-added: the negative control breaks the contract.
  run mutantWakesNobodyTest = init
    .then(takeTurn("orders")).then(writeWaits("orders")).then(mutantWakesNobody("orders"))
    .expect(state.seen.stranded and not(invariant))

  // fraktor-added: the negative control breaks the contract.
  run mutantSharesTurnTest = init.then(takeTurn("orders")).then(mutantSharesTurn("payments"))
    .expect(state.seen.stranded and not(invariant))
}
