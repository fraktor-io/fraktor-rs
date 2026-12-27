// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// What the graph interpreter promises about a panic in the code of a stage, wherever it catches it.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:454-485, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:73-81
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/InterpreterSupervisionSpec.scala:38-48
// Differences: none.
module graph_interpreter_hoisted_catch_rules {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:365-371
  type Moment = Starting | PortEvent | Stopping

  // fraktor-added: one flag for each promise that can break.
  type Contract = {
    wrongLog: bool,
    skippedCleanup: bool,
    unfinished: bool,
    lostTail: bool,
    lostWork: bool,
    wrongChase: bool,
    hintEndedStage: bool,
    secondResume: bool,
  }

  // fraktor-added: nothing is broken before the graph starts.
  pure val initial: Contract = {
    wrongLog: false,
    skippedCleanup: false,
    unfinished: false,
    lostTail: false,
    lostWork: false,
    wrongChase: false,
    hintEndedStage: false,
    secondResume: false,
  }

  // A supervised function that stops its stage logs nothing. Everything else that escapes a stage is logged.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:73-81
  pure def isLogged(moment: Moment, isSupervisedStop: bool): bool = moment != PortEvent or not(isSupervisedStop)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:454-471
  pure def recordFailure(c: Contract, moment: Moment, isSupervisedStop: bool, hasLog: bool): Contract =
    { ...c, wrongLog: c.wrongLog or hasLog != isLogged(moment, isSupervisedStop) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:756-778
  pure def recordEnd(c: Contract, isStopped: bool, owed: int, cleanups: int): Contract =
    { ...c, unfinished: c.unfinished or not(isStopped), skippedCleanup: c.skippedCleanup or cleanups != owed }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/Ops.scala:2512-2516
  pure def recordTail(c: Contract, isEmitted: bool): Contract = { ...c, lostTail: c.lostTail or not(isEmitted) }

  // Every event that a batch ran counts, and every request reaches the source or still waits.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:476-484
  pure def recordBatch(c: Contract, handled: int, reported: int, requests: int, reached: int): Contract =
    { ...c, lostWork: c.lostWork or handled != reported or requests != reached }

  // Only a failure that reaches the interpreter aborts chasing. A supervised stop is a plain `failStage`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:473-484
  pure def recordChase(c: Contract, isSupervisedStop: bool, isAborted: bool): Contract =
    { ...c, wrongChase: c.wrongChase or isAborted == isSupervisedStop }

  // fraktor-added: the upper bound of an iterator is a hint, so its failure ends nothing.
  pure def recordHint(c: Contract, hasEnded: bool): Contract = { ...c, hintEndedStage: c.hintEndedStage or hasEnded }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:804-808
  pure def recordTurn(c: Contract, resumes: int): Contract = { ...c, secondResume: c.secondResume or resumes > 1 }

  // fraktor-added: no promise is broken.
  pure def contractHolds(c: Contract): bool = not(or {
    c.wrongLog, c.skippedCleanup, c.unfinished, c.lostTail, c.lostWork, c.wrongChase, c.hintEndedStage, c.secondResume,
  })
}
