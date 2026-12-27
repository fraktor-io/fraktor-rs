// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// How a journal and a snapshot store guard the calls of their plugin with a circuit breaker, from
// the first failure to the recovery: which calls reach the plugin, which are refused at once, and
// what becomes of the one call that tries the plugin again.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: persistence/src/main/resources/reference.conf:129-133, persistence/src/main/resources/reference.conf:190-194, persistence/src/main/scala/org/apache/pekko/persistence/journal/AsyncWriteJournal.scala:46-52, persistence/src/main/scala/org/apache/pekko/persistence/journal/AsyncWriteJournal.scala:219, persistence/src/main/scala/org/apache/pekko/persistence/journal/AsyncWriteJournal.scala:258, persistence/src/main/scala/org/apache/pekko/persistence/journal/AsyncWriteJournal.scala:349, persistence/src/main/scala/org/apache/pekko/persistence/journal/AsyncWriteJournal.scala:428, persistence/src/main/scala/org/apache/pekko/persistence/snapshot/SnapshotStore.scala:34-41, persistence/src/main/scala/org/apache/pekko/persistence/snapshot/SnapshotStore.scala:55, persistence/src/main/scala/org/apache/pekko/persistence/snapshot/SnapshotStore.scala:68, persistence/src/main/scala/org/apache/pekko/persistence/snapshot/SnapshotStore.scala:83, persistence/src/main/scala/org/apache/pekko/persistence/snapshot/SnapshotStore.scala:88, persistence/src/main/scala/org/apache/pekko/persistence/snapshot/SnapshotStore.scala:109, actor/src/main/scala/org/apache/pekko/pattern/CircuitBreaker.scala:804-855, actor/src/main/scala/org/apache/pekko/pattern/CircuitBreaker.scala:911-1069
// spec: actor-tests/src/test/scala/org/apache/pekko/pattern/CircuitBreakerSpec.scala:465-527, actor-tests/src/test/scala/org/apache/pekko/pattern/CircuitBreakerSpec.scala:531-645, actor-tests/src/test/scala/org/apache/pekko/pattern/CircuitBreakerSpec.scala:648-756
// Differences: none.
module persistence_plugin_breaker_contract {
  // The defaults of a journal, in seconds.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/resources/reference.conf:129-133
  pure val JOURNAL_LIMITS: Limits = { maxFailures: 10, callTimeout: 10, resetTimeout: 30 }

  // The defaults of a snapshot store, in seconds.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/resources/reference.conf:190-194
  pure val SNAPSHOT_STORE_LIMITS: Limits = { maxFailures: 5, callTimeout: 20, resetTimeout: 60 }

  // fraktor-added: every operation of both plugins.
  pure val OPERATIONS: Set[Operation] = Set(
    JournalWrite,
    JournalReplay,
    JournalBatchedReplay,
    JournalDelete,
    SnapshotLoad,
    SnapshotSave,
    SnapshotDelete,
    SnapshotDeleteMany,
  )

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/resources/reference.conf:129-133
  type Limits = { maxFailures: int, callTimeout: int, resetTimeout: int }

  // fraktor-added: the plugin that a run of the model is about. Each plugin actor has a breaker of its own.
  type Plugin = Journal | SnapshotStore

  // The calls that go through the breaker. A replay reads the highest sequence number.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/journal/AsyncWriteJournal.scala:219-428
  type Operation =
    | JournalWrite
    | JournalReplay
    | JournalBatchedReplay
    | JournalDelete
    | SnapshotLoad
    | SnapshotSave
    | SnapshotDelete
    | SnapshotDeleteMany

  // `Closed` counts the failures in a row, and `Open` the seconds that are left. `Probing` is
  // half-open with the one call that it lets through on its way.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/CircuitBreaker.scala:911-1069
  type Breaker = Closed(int) | Open(int) | HalfOpen | Probing

  // A call that the plugin has not ended, with the seconds until its timeout.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/CircuitBreaker.scala:804-855
  type Held = Nothing | Calling({ operation: Operation, probe: bool, left: int })

  // What the persistent actor gets. `FailedFast` has the remaining duration of the refusal.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/CircuitBreaker.scala:1084-1088
  type Answer = Unanswered | Succeeded | CallFailed | TimedOut | FailedFast(int)

  // `reached` is the number of calls that got to the plugin in the last step.
  // fraktor-added: one record for the breaker and for what the plugin and the persistent actor see.
  type State = { plugin: Plugin, breaker: Breaker, held: Held, reached: int, answer: Answer }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Start({ plugin: Plugin })
    | Call({ operation: Operation, succeeds: bool })
    | FailInARow({ operation: Operation, count: int })
    | Hold({ operation: Operation })
    | EndHeld({ succeeds: bool })
    | Wait({ seconds: int })

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // fraktor-added: the plugin that has `operation`.
  pure def pluginOf(operation: Operation): Plugin =
    if (Set(JournalWrite, JournalReplay, JournalBatchedReplay, JournalDelete).contains(operation)) Journal else SnapshotStore

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/resources/reference.conf:129-194
  pure def limitsOf(plugin: Plugin): Limits = match plugin {
    | Journal => JOURNAL_LIMITS
    | SnapshotStore => SNAPSHOT_STORE_LIMITS
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/CircuitBreaker.scala:911-1018
  pure def admits(breaker: Breaker): bool = match breaker {
    | Closed(_) => true
    | HalfOpen => true
    | Open(_) => false
    | Probing => false
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/CircuitBreaker.scala:967-973
  pure def whileCalling(breaker: Breaker): Breaker = if (breaker == HalfOpen) Probing else breaker

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/CircuitBreaker.scala:967-1030
  pure def refusal(breaker: Breaker): Answer = match breaker {
    | Open(left) => FailedFast(left)
    | Probing => FailedFast(0)
    | Closed(_) => Unanswered
    | HalfOpen => Unanswered
  }

  // The state in which a call began counts its end. A late end of a call from before the breaker
  // opened changes nothing.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/CircuitBreaker.scala:935-1044
  pure def afterFailure(breaker: Breaker, probe: bool, limits: Limits): Breaker =
    if (probe) Open(limits.resetTimeout)
    else match breaker {
      | Closed(failures) =>
          if (failures + 1 == limits.maxFailures) Open(limits.resetTimeout) else Closed(failures + 1)
      | Open(left) => Open(left)
      | HalfOpen => HalfOpen
      | Probing => Probing
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/CircuitBreaker.scala:927-1037
  pure def afterSuccess(breaker: Breaker, probe: bool): Breaker =
    if (probe) Closed(0)
    else match breaker {
      | Closed(_) => Closed(0)
      | Open(left) => Open(left)
      | HalfOpen => HalfOpen
      | Probing => Probing
    }

  // A failed save makes the store delete what it may have left, through the same breaker. In the
  // model this deletion always fails at once.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/snapshot/SnapshotStore.scala:80-84
  pure def cleanUp(s: State, operation: Operation): State =
    if (operation == SnapshotSave and admits(s.breaker)) {
      ...s,
      breaker: afterFailure(s.breaker, s.breaker == HalfOpen, limitsOf(s.plugin)),
      reached: s.reached + 1,
    } else s

  // The end of a call that has reached the plugin.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/CircuitBreaker.scala:804-855
  pure def ended(s: State, operation: Operation, probe: bool, answer: Answer): State =
    if (answer == Succeeded) { ...s, breaker: afterSuccess(s.breaker, probe), answer: answer }
    else cleanUp(
      { ...s, breaker: afterFailure(s.breaker, probe, limitsOf(s.plugin)), answer: answer },
      operation
    )

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/CircuitBreaker.scala:329-330
  pure def called(s: State, operation: Operation, succeeds: bool): State =
    if (admits(s.breaker)) {
      val reached = { ...s, breaker: whileCalling(s.breaker), reached: 1 }
      ended(reached, operation, s.breaker == HalfOpen, if (succeeds) Succeeded else CallFailed)
    } else { ...s, reached: 0, answer: refusal(s.breaker) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/CircuitBreaker.scala:329-330
  pure def holding(s: State, operation: Operation): State =
    if (admits(s.breaker)) {
      val left = limitsOf(s.plugin).callTimeout
      {
        ...s,
        breaker: whileCalling(s.breaker),
        held: Calling({ operation: operation, probe: s.breaker == HalfOpen, left: left }),
        reached: 1,
        answer: Unanswered,
      }
    } else { ...s, reached: 0, answer: refusal(s.breaker) }

  // fraktor-added: whether nothing falls due before `seconds` are over, and something is waited for.
  pure def nothingDueBefore(s: State, seconds: int): bool = {
    val opens = match s.breaker {
      | Open(left) => Set(left)
      | Closed(_) => Set()
      | HalfOpen => Set()
      | Probing => Set()
    }
    val ends = match s.held {
      | Calling(call) => Set(call.left)
      | Nothing => Set()
    }
    val due = opens.union(ends)
    due != Set() and due.forall(left => seconds <= left)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/CircuitBreaker.scala:1052-1056
  pure def aged(breaker: Breaker, seconds: int): Breaker = match breaker {
    | Open(left) => if (left == seconds) HalfOpen else Open(left - seconds)
    | Closed(failures) => Closed(failures)
    | HalfOpen => HalfOpen
    | Probing => Probing
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/CircuitBreaker.scala:837-1056
  pure def waited(s: State, seconds: int): State = {
    val later = { ...s, breaker: aged(s.breaker, seconds), reached: 0, answer: Unanswered }
    match s.held {
      | Nothing => later
      | Calling(call) =>
          if (call.left == seconds) ended({ ...later, held: Nothing }, call.operation, call.probe, TimedOut)
          else { ...later, held: Calling({ ...call, left: call.left - seconds }) }
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/snapshot/SnapshotStore.scala:34-41
  action start(plugin: Plugin): bool = all {
    state' = { plugin: plugin, breaker: Closed(0), held: Nothing, reached: 0, answer: Unanswered },
    lastAction' = Start({ plugin: plugin }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/snapshot/SnapshotStore.scala:34-41
  action init: bool = {
    nondet plugin = Set(Journal, SnapshotStore).oneOf()
    start(plugin)
  }

  // A call that the plugin ends at once.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/snapshot/SnapshotStore.scala:50-125
  action call(operation: Operation, succeeds: bool): bool = all {
    pluginOf(operation) == state.plugin,
    state' = called(state, operation, succeeds),
    lastAction' = Call({ operation: operation, succeeds: succeeds }),
  }

  // `count` calls that fail and leave the breaker closed.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/CircuitBreaker.scala:935
  action failInARow(operation: Operation, count: int): bool = all {
    pluginOf(operation) == state.plugin,
    operation != SnapshotSave,
    match state.breaker {
      | Closed(failures) => all {
          failures + count < limitsOf(state.plugin).maxFailures,
          state' = { ...state, breaker: Closed(failures + count), reached: count, answer: CallFailed },
        }
      | Open(_) => all { false, state' = state }
      | HalfOpen => all { false, state' = state }
      | Probing => all { false, state' = state }
    },
    lastAction' = FailInARow({ operation: operation, count: count }),
  }

  // A call that the plugin does not end yet.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/CircuitBreaker.scala:804-855
  action hold(operation: Operation): bool = all {
    pluginOf(operation) == state.plugin,
    state.held == Nothing,
    state' = holding(state, operation),
    lastAction' = Hold({ operation: operation }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/CircuitBreaker.scala:843-852
  action endHeld(succeeds: bool): bool = all {
    state.held != Nothing,
    state' = match state.held {
      | Calling(call) => {
          val answer = if (succeeds) Succeeded else CallFailed
          ended({ ...state, held: Nothing, reached: 0 }, call.operation, call.probe, answer)
        }
      | Nothing => state
    },
    lastAction' = EndHeld({ succeeds: succeeds }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/CircuitBreaker.scala:837-1056
  action wait(seconds: int): bool = all {
    nothingDueBefore(state, seconds),
    state' = waited(state, seconds),
    lastAction' = Wait({ seconds: seconds }),
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet operation = OPERATIONS.oneOf()
    nondet succeeds = Set(true, false).oneOf()
    nondet count = Set(2, 4, 9).oneOf()
    nondet seconds = Set(1, 10, 20, 30, 60).oneOf()
    any {
      call(operation, succeeds),
      failInARow(operation, count),
      hold(operation),
      endHeld(succeeds),
      wait(seconds),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/CircuitBreaker.scala:935
  val opensAtTheLimit: bool = match state.breaker {
    | Closed(failures) => 0 <= failures and failures < limitsOf(state.plugin).maxFailures
    | Open(_) => true
    | HalfOpen => true
    | Probing => true
  }

  // An open breaker is half-open as soon as its time is over.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/CircuitBreaker.scala:1052-1056
  val opensForAWhile: bool = match state.breaker {
    | Open(left) => 0 < left and left <= limitsOf(state.plugin).resetTimeout
    | Closed(_) => true
    | HalfOpen => true
    | Probing => true
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/CircuitBreaker.scala:967-973
  val oneProbe: bool = match state.held {
    | Calling(call) => call.probe == (state.breaker == Probing)
    | Nothing => state.breaker != Probing
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/CircuitBreaker.scala:837-841
  val callsEndInTime: bool = match state.held {
    | Calling(call) => 0 < call.left and call.left <= limitsOf(state.plugin).callTimeout
    | Nothing => true
  }

  // After a failure or a timeout a closed breaker has counted it, and each call of the same step.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/CircuitBreaker.scala:828-835
  val countsEveryFailure: bool = Set(CallFailed, TimedOut).contains(state.answer) implies match state.breaker {
    | Closed(failures) => 1 <= failures and state.reached <= failures
    | Open(_) => true
    | HalfOpen => false
    | Probing => false
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/CircuitBreaker.scala:967-1018
  val refusalsSkipThePlugin: bool = match state.answer {
    | FailedFast(_) => state.reached == 0 and not(admits(state.breaker))
    | Unanswered => true
    | Succeeded => true
    | CallFailed => true
    | TimedOut => true
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/CircuitBreaker.scala:911-1069
  val invariant: bool = and {
    opensAtTheLimit,
    opensForAWhile,
    oneProbe,
    callsEndInTime,
    countsEveryFailure,
    refusalsSkipThePlugin,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/pattern/CircuitBreakerSpec.scala:532-537
  run journalTriesAgainAfterTheResetTimeoutTest = start(Journal)
    .then(failInARow(JournalBatchedReplay, 9)).then(call(JournalBatchedReplay, false))
    .expect(state.breaker == Open(30) and invariant)
    .then(wait(30)).expect(state.breaker == HalfOpen and invariant)
    .then(call(JournalBatchedReplay, true)).expect(state.breaker == Closed(0) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/pattern/CircuitBreakerSpec.scala:626-635
  run journalLetsOneProbeThroughTest = start(Journal)
    .then(failInARow(JournalWrite, 9)).expect(state.breaker == Closed(9) and invariant)
    .then(call(JournalDelete, false)).expect(state.breaker == Open(30) and invariant)
    .then(call(JournalWrite, true)).expect(state.answer == FailedFast(30) and invariant)
    .then(wait(20)).then(call(JournalBatchedReplay, true)).expect(state.answer == FailedFast(10) and invariant)
    .then(wait(10)).then(hold(JournalWrite)).expect(state.breaker == Probing and state.reached == 1 and invariant)
    .then(call(JournalReplay, true)).expect(state.answer == FailedFast(0) and invariant)
    .then(endHeld(true)).expect(state.breaker == Closed(0) and state.answer == Succeeded and invariant)
    .then(failInARow(JournalReplay, 9)).then(call(JournalReplay, true))
    .expect(state.breaker == Closed(0) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/pattern/CircuitBreakerSpec.scala:551-557
  run journalOpensAgainAfterAFailedProbeTest = start(Journal)
    .then(failInARow(JournalReplay, 9)).then(call(JournalWrite, false))
    .then(wait(30)).then(call(JournalReplay, false))
    .expect(state.answer == CallFailed and state.breaker == Open(30) and invariant)
    .then(call(JournalWrite, true)).expect(state.answer == FailedFast(30) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/pattern/CircuitBreakerSpec.scala:612-624
  run journalOpensAgainAfterAProbeTimesOutTest = start(Journal)
    .then(failInARow(JournalDelete, 9)).then(call(JournalReplay, false))
    .then(wait(30)).then(hold(JournalDelete)).then(wait(10))
    .expect(state.answer == TimedOut and state.breaker == Open(30) and invariant)
    .then(wait(30)).then(call(JournalDelete, true)).expect(state.breaker == Closed(0) and invariant)

  // A call that began before the breaker opened does not close it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/CircuitBreaker.scala:1037
  run journalLateSuccessLeavesTheBreakerOpenTest = start(Journal)
    .then(hold(JournalWrite)).then(failInARow(JournalDelete, 9)).then(call(JournalReplay, false))
    .then(endHeld(true)).expect(state.answer == Succeeded and state.breaker == Open(30) and invariant)
    .then(call(JournalWrite, true)).expect(state.answer == FailedFast(30) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/pattern/CircuitBreakerSpec.scala:466-479
  run storeRefusesEveryCallUntilItRecoversTest = start(SnapshotStore)
    .then(failInARow(SnapshotDeleteMany, 4)).then(call(SnapshotLoad, false))
    .expect(state.breaker == Open(60) and invariant)
    .then(call(SnapshotSave, true)).expect(state.answer == FailedFast(60) and state.reached == 0 and invariant)
    .then(call(SnapshotDelete, true)).then(call(SnapshotDeleteMany, true)).then(call(SnapshotLoad, true))
    .expect(state.answer == FailedFast(60) and invariant)
    .then(wait(60)).then(call(SnapshotDeleteMany, false)).expect(state.breaker == Open(60) and invariant)
    .then(wait(60)).then(call(SnapshotLoad, true)).expect(state.breaker == Closed(0) and invariant)
    .then(call(SnapshotDelete, true)).expect(state.answer == Succeeded and invariant)

  // The deletion after a failed save counts as a call of its own, and an open breaker refuses it.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/snapshot/SnapshotStore.scala:80-84
  run storeCountsTheCleanupOfAFailedSaveTest = start(SnapshotStore)
    .then(call(SnapshotSave, false)).expect(state.reached == 2 and state.breaker == Closed(2) and invariant)
    .then(call(SnapshotSave, false)).expect(state.reached == 2 and state.breaker == Closed(4) and invariant)
    .then(call(SnapshotSave, false)).expect(state.reached == 1 and state.breaker == Open(60) and invariant)
    .then(call(SnapshotLoad, true)).expect(state.answer == FailedFast(60) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence/src/main/scala/org/apache/pekko/persistence/snapshot/SnapshotStore.scala:80-84
  run storeCleansUpAfterASaveTimesOutTest = start(SnapshotStore)
    .then(hold(SnapshotSave)).then(wait(20))
    .expect(state.answer == TimedOut and state.reached == 1 and state.breaker == Closed(2) and invariant)
    .then(failInARow(SnapshotDelete, 2)).then(hold(SnapshotSave)).then(wait(20))
    .expect(state.answer == TimedOut and state.reached == 0 and state.breaker == Open(60) and invariant)
    .then(wait(60)).then(call(SnapshotSave, false))
    .expect(state.reached == 1 and state.breaker == Open(60) and invariant)
    .then(wait(60)).then(call(SnapshotSave, true)).expect(state.breaker == Closed(0) and invariant)
}
