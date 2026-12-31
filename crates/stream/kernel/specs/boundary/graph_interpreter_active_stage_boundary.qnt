// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// What `activeStage` of the graph interpreter promises between two calls: it names the stage that ran last, until that
// stage is released or the interpreter finishes. A panic that no stage caused is not blamed on the stage that it names:
// it goes to the caller. One at the end of a stage stays inside, because `finalizeStage` catches and logs it.
//
// An input of a stage is a run of that stage, also the drain of a stage actor that puts off its messages because events
// wait: `runAsyncInput` names the stage before it calls the drain. A signal of another island is not a run.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:394, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:509-515, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:583-607, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:646-727, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:801-823, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:859-868, stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:425-475, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:73-79
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterSpec.scala:318-350, stream-tests/src/test/scala/org/apache/pekko/stream/impl/GraphStageLogicSpec.scala:243-276, stream-tests/src/test/scala/org/apache/pekko/stream/FusingSpec.scala:351-385
// Differences: none.
module graph_interpreter_active_stage_rules {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:246
  type Active = NoStage | Source | Sink

  // fraktor-added: the stage that has to be named, the one that is, and a flag for a panic that went the wrong way.
  type Contract = { last: Active, named: Active, isMisled: bool }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:358-376
  pure val initial: Contract = { last: NoStage, named: NoStage, isMisled: false }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:646-727
  pure def ran(c: Contract, stage: Active, named: Active): Contract =
    { last: stage, named: named, isMisled: c.isMisled }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:73-79
  pure def signalled(c: Contract, named: Active): Contract = { last: c.last, named: named, isMisled: c.isMisled }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:821
  pure def released(c: Contract, stage: Active, named: Active): Contract =
    { last: if (c.last == stage) NoStage else c.last, named: named, isMisled: c.isMisled }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:394
  pure def finished(c: Contract, named: Active): Contract = { last: NoStage, named: named, isMisled: c.isMisled }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:509-515
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreter.scala:859-868
  pure def panickedOutside(c: Contract, endsAStage: bool, reachesTheCaller: bool): Contract =
    { ...c, isMisled: c.isMisled or reachesTheCaller == endsAStage }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/GraphInterpreterSpec.scala:337-350
  pure def contractHolds(c: Contract): bool = and { c.named == c.last, not(c.isMisled) }
}
