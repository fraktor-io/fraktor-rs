// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// Default blocking I/O dispatcher selection, attribute override, system alias resolution,
// and async-island isolation for blocking I/O stream stages.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/Stages.scala:28, stream/src/main/scala/org/apache/pekko/stream/impl/Stages.scala:143, stream/src/main/scala/org/apache/pekko/stream/impl/Stages.scala:145, stream/src/main/scala/org/apache/pekko/stream/impl/Stages.scala:147, stream/src/main/scala/org/apache/pekko/stream/impl/Stages.scala:174, stream/src/main/scala/org/apache/pekko/stream/impl/Stages.scala:176, stream/src/main/scala/org/apache/pekko/stream/Attributes.scala:833, stream/src/main/scala/org/apache/pekko/stream/impl/io/FileOutputStage.scala:48, stream/src/main/scala/org/apache/pekko/stream/impl/io/InputStreamSource.scala:49, stream/src/main/scala/org/apache/pekko/stream/impl/io/OutputStreamGraphStage.scala:39, stream/src/main/resources/reference.conf:35, actor/src/main/scala/org/apache/pekko/dispatch/Dispatchers.scala:121, actor/src/main/scala/org/apache/pekko/dispatch/Dispatchers.scala:172-182, actor/src/main/scala/org/apache/pekko/dispatch/Dispatchers.scala:191-194
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/io/FileSourceSpec.scala:278-303, stream-tests/src/test/scala/org/apache/pekko/stream/io/FileSinkSpec.scala:169-207, stream-tests/src/test/scala/org/apache/pekko/stream/io/InputStreamSourceSpec.scala:144-168
// Differences: none.
module blocking_io_dispatcher_contract {
  // fraktor-added: maximum runs executed in one trace.
  pure val MAX_RUNS = 6

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Stages.scala:143
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Stages.scala:145
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Stages.scala:147
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Stages.scala:174
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Stages.scala:176
  type Operator = NoOperator | FileSource | FileSink | InputStreamSource | OutputStreamSink | UnfoldResourceAsync

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/Attributes.scala:833
  type ConfiguredDispatcher = Unset | IoDispatcher | DefaultDispatcher

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/resources/reference.conf:35
  type ExecutionPool = NotRun | BlockingIoPool | DefaultPool | CustomIoPool

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatchers.scala:172-182
  type AliasTarget = BuiltinBlockingIo | CustomIo

  // fraktor-added: observable state after configuring or running a blocking I/O operator.
  type State = {
    aliasTarget: AliasTarget,
    operator: Operator,
    configured: ConfiguredDispatcher,
    pool: ExecutionPool,
    isAsync: bool,
    blockedRead: bool,
    emittedWhileBlocked: bool,
    runs: int,
  }

  // fraktor-added: driver action tag for quint-connect trace replay.
  type Action =
    | Init
    | SetCustomAlias
    | RunDefault({ op: Operator })
    | RunOverridden({ op: Operator })
    | RunBlockingIsolation
    | Idle
    | MutantUsesDefaultPool
    | MutantIgnoresOverride
    | MutantIgnoresAlias
    | MutantBlocksDownstream

  // fraktor-added: the single state record of the contract.
  var state: State

  // fraktor-added: records the last action taken for MBT replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/resources/reference.conf:35
  pure val initial: State = {
    aliasTarget: BuiltinBlockingIo,
    operator: NoOperator,
    configured: Unset,
    pool: NotRun,
    isAsync: false,
    blockedRead: false,
    emittedWhileBlocked: false,
    runs: 0,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/resources/reference.conf:35
  pure def poolForIoDispatcher(target: AliasTarget): ExecutionPool =
    match target {
      | BuiltinBlockingIo => BlockingIoPool
      | CustomIo => CustomIoPool
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Stages.scala:28
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Stages.scala:143
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Stages.scala:145
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Stages.scala:147
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Stages.scala:174
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Stages.scala:176
  pure def afterDefaultRun(s: State, op: Operator): State = {
    ...s,
    operator: op,
    configured: IoDispatcher,
    pool: poolForIoDispatcher(s.aliasTarget),
    isAsync: true,
    blockedRead: false,
    emittedWhileBlocked: false,
    runs: s.runs + 1,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/FileSourceSpec.scala:291-303
  pure def afterOverriddenRun(s: State, op: Operator): State = {
    ...s,
    operator: op,
    configured: DefaultDispatcher,
    pool: DefaultPool,
    isAsync: true,
    blockedRead: false,
    emittedWhileBlocked: false,
    runs: s.runs + 1,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/InputStreamSourceSpec.scala:144-168
  pure def afterBlockingIsolation(s: State): State = {
    ...s,
    operator: InputStreamSource,
    configured: IoDispatcher,
    pool: poolForIoDispatcher(s.aliasTarget),
    isAsync: true,
    blockedRead: true,
    emittedWhileBlocked: true,
    runs: s.runs + 1,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/resources/reference.conf:35
  action init: bool = all {
    state' = initial,
    lastAction' = Init,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatchers.scala:121
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatchers.scala:172-182
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatchers.scala:191-194
  // The alias is part of the settings a system starts with, and the first lookup caches it, so no run precedes it.
  action setCustomAlias: bool = all {
    state.aliasTarget == BuiltinBlockingIo,
    state.runs == 0,
    state' = { ...state, aliasTarget: CustomIo },
    lastAction' = SetCustomAlias,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Stages.scala:143
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Stages.scala:145
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Stages.scala:147
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Stages.scala:174
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Stages.scala:176
  action runDefault(op: Operator): bool = all {
    op != NoOperator,
    state.runs < MAX_RUNS,
    state' = afterDefaultRun(state, op),
    lastAction' = RunDefault({ op: op }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/FileSourceSpec.scala:291-303
  action runOverridden(op: Operator): bool = all {
    op != NoOperator,
    state.runs < MAX_RUNS,
    state' = afterOverriddenRun(state, op),
    lastAction' = RunOverridden({ op: op }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/InputStreamSourceSpec.scala:144-168
  action runBlockingIsolation: bool = all {
    state.runs < MAX_RUNS,
    state' = afterBlockingIsolation(state),
    lastAction' = RunBlockingIsolation,
  }

  // fraktor-added: terminal stutter once the trace has used up its runs, so that Apalache reports no deadlock there.
  action idle: bool = all {
    state.runs == MAX_RUNS,
    state' = state,
    lastAction' = Idle,
  }

  // fraktor-added: next-state relation over all valid contract actions.
  action step: bool = {
    nondet op = Set(FileSource, FileSink, InputStreamSource, OutputStreamSink, UnfoldResourceAsync).oneOf()
    any {
      setCustomAlias,
      runDefault(op),
      runOverridden(op),
      runBlockingIsolation,
      idle,
    }
  }

  // fraktor-added: negative control where a default blocking I/O stage runs on the default pool.
  action mutantUsesDefaultPool: bool = all {
    state.runs < MAX_RUNS,
    state' = {
      ...afterDefaultRun(state, FileSource),
      pool: DefaultPool,
    },
    lastAction' = MutantUsesDefaultPool,
  }

  // fraktor-added: negative control where an explicit dispatcher attribute fails to override IODispatcher.
  action mutantIgnoresOverride: bool = all {
    state.runs < MAX_RUNS,
    state' = {
      ...afterOverriddenRun(state, FileSink),
      pool: BlockingIoPool,
    },
    lastAction' = MutantIgnoresOverride,
  }

  // fraktor-added: negative control where a custom blocking-io-dispatcher alias is ignored.
  action mutantIgnoresAlias: bool = all {
    state.aliasTarget == CustomIo,
    state.runs < MAX_RUNS,
    state' = {
      ...afterDefaultRun(state, OutputStreamSink),
      pool: BlockingIoPool,
    },
    lastAction' = MutantIgnoresAlias,
  }

  // fraktor-added: negative control where a blocked InputStreamSource fails to emit ahead of blocking.
  action mutantBlocksDownstream: bool = all {
    state.runs < MAX_RUNS,
    state' = {
      ...afterBlockingIsolation(state),
      emittedWhileBlocked: false,
    },
    lastAction' = MutantBlocksDownstream,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/Attributes.scala:833
  val ioDispatcherUsesResolvedPool: bool =
    state.configured == IoDispatcher implies state.pool == poolForIoDispatcher(state.aliasTarget)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/FileSourceSpec.scala:291-303
  val overrideUsesDefaultPool: bool =
    state.configured == DefaultDispatcher implies state.pool == DefaultPool

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/Attributes.scala:86-92
  val runIsAsyncIsland: bool =
    state.runs > 0 implies state.isAsync

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/InputStreamSourceSpec.scala:144-168
  val blockingReadStillEmits: bool =
    state.blockedRead implies state.emittedWhileBlocked

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Stages.scala:28
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Stages.scala:143
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Stages.scala:145
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Stages.scala:147
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Stages.scala:174
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Stages.scala:176
  val invariant: bool = and {
    ioDispatcherUsesResolvedPool,
    overrideUsesDefaultPool,
    runIsAsyncIsland,
    blockingReadStillEmits,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/FileSourceSpec.scala:278-303
  run fileSourceDefaultAndOverrideTest = init
    .then(runDefault(FileSource))
    .expect(state.configured == IoDispatcher and state.pool == BlockingIoPool and state.isAsync and invariant)
    .then(runOverridden(FileSource))
    .expect(state.configured == DefaultDispatcher and state.pool == DefaultPool and state.isAsync and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/FileSinkSpec.scala:169-207
  run fileSinkDefaultAndOverrideTest = init
    .then(runDefault(FileSink))
    .expect(state.configured == IoDispatcher and state.pool == BlockingIoPool and state.isAsync and invariant)
    .then(runOverridden(FileSink))
    .expect(state.configured == DefaultDispatcher and state.pool == DefaultPool and state.isAsync and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/io/InputStreamSourceSpec.scala:144-168
  run inputStreamIsolationAndOverrideTest = init
    .then(runBlockingIsolation)
    .expect(state.pool == BlockingIoPool and state.emittedWhileBlocked and invariant)
    .then(runOverridden(InputStreamSource))
    .expect(state.pool == DefaultPool and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Stages.scala:147
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/Stages.scala:174
  run outputStreamAndUnfoldResourceDefaultTest = init
    .then(runDefault(OutputStreamSink))
    .expect(state.pool == BlockingIoPool and state.isAsync and invariant)
    .then(runOverridden(OutputStreamSink))
    .expect(state.pool == DefaultPool and invariant)
    .then(runDefault(UnfoldResourceAsync))
    .expect(state.pool == BlockingIoPool and state.isAsync and invariant)
    .then(runOverridden(UnfoldResourceAsync))
    .expect(state.pool == DefaultPool and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/resources/reference.conf:35
  run customAliasRedirectsIoDispatcherTest = init
    .then(setCustomAlias)
    .then(runDefault(FileSource))
    .expect(state.pool == CustomIoPool and invariant)
    .then(runDefault(OutputStreamSink))
    .expect(state.pool == CustomIoPool and invariant)
    .then(runOverridden(FileSource))
    .expect(state.pool == DefaultPool and invariant)

  // fraktor-added: mutant trace breaking ioDispatcherUsesResolvedPool.
  run mutantUsesDefaultPoolTest = init
    .then(mutantUsesDefaultPool)
    .expect(not(ioDispatcherUsesResolvedPool) and not(invariant))

  // fraktor-added: mutant trace breaking overrideUsesDefaultPool.
  run mutantIgnoresOverrideTest = init
    .then(mutantIgnoresOverride)
    .expect(not(overrideUsesDefaultPool) and not(invariant))

  // fraktor-added: mutant trace breaking ioDispatcherUsesResolvedPool under a custom alias.
  run mutantIgnoresAliasTest = init
    .then(setCustomAlias)
    .then(mutantIgnoresAlias)
    .expect(not(ioDispatcherUsesResolvedPool) and not(invariant))

  // fraktor-added: mutant trace breaking blockingReadStillEmits.
  run mutantBlocksDownstreamTest = init
    .then(mutantBlocksDownstream)
    .expect(not(blockingReadStillEmits) and not(invariant))

  // fraktor-added: the trace has used up its runs, and the last run stays as it was observed.
  run restsAfterTheLastRunTest = init
    .then(runDefault(FileSource))
    .then(runOverridden(FileSource))
    .then(runDefault(FileSink))
    .then(runOverridden(FileSink))
    .then(runDefault(OutputStreamSink))
    .then(runBlockingIsolation)
    .then(idle)
    .expect(state.runs == MAX_RUNS and state.pool == BlockingIoPool and state.emittedWhileBlocked and invariant)
}
