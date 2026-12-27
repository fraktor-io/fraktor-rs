// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// The materialization of a stream that decompresses gzip or deflate data (#3040). The flow keeps the
// limit of its output chunks without a look at it. Each materialization makes a parser of its own, whose
// output buffer has the length of the limit. A negative length is refused there: the materialization
// fails in the call itself, and no stream runs. The flow can be materialized again, with the same result.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/scaladsl/Compression.scala:62-109, stream/src/main/scala/org/apache/pekko/stream/impl/io/compression/DeflateDecompressorBase.scala:33-40, stream/src/main/scala/org/apache/pekko/stream/impl/io/compression/GzipDecompressor.scala:26-29, stream/src/main/scala/org/apache/pekko/stream/impl/io/compression/DeflateDecompressor.scala:23-29, stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala:526-597, stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala:739-754
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/io/compression/CoderSpec.scala:132-146, stream-tests/src/test/scala/org/apache/pekko/stream/io/compression/GzipSpec.scala:30-31, stream-tests/src/test/scala/org/apache/pekko/stream/io/compression/DeflateSpec.scala:29-30
// Differences: none.
//
// What the parser does with its input is the subject of `io_inflate_contract.qnt`.
module decoder_materialization_contract {
  // fraktor-added: the lowest limit that a caller can write, one below zero, zero, and two usual limits.
  pure val LIMITS: Set[int] = Set(-2147483648, -1, 0, 1, 65536)

  // fraktor-added: bound of the streams that run at the same time.
  pure val MAX_RUNNING: int = 2

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala:526-534
  // What the last materialization of the current flow gave to its caller.
  type Outcome = NotMaterialized | Started | InitializationFailed

  // fraktor-added: the flow at hand with its limit, and what its caller and the materializer show.
  type State = { built: bool, limit: int, outcome: Outcome, running: int }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: no flow yet.
  pure val initial: State = { built: false, limit: 0, outcome: NotMaterialized, running: 0 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/compression/DeflateDecompressorBase.scala:40
  // Whether an output buffer of the length `limit` can be made. An empty buffer can.
  pure def initializes(limit: int): bool = limit >= 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Compression.scala:62-109
  // A new flow. Its limit is not looked at.
  pure def builtWith(limit: int): State = { ...initial, built: true, limit: limit }

  // fraktor-added: starts each walk without a flow.
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Compression.scala:62-63
  // The limit is not looked at.
  action buildGzipDecompress: bool = {
    nondet limit = LIMITS.oneOf()
    all { state.running == 0, state' = builtWith(limit) }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Compression.scala:99-109
  // The limit is not looked at.
  action buildInflate: bool = {
    nondet limit = LIMITS.oneOf()
    all { state.running == 0, state' = builtWith(limit) }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/scaladsl/Compression.scala:108-109
  // The input has no zlib header. The limit is not looked at.
  action buildInflateNowrap: bool = {
    nondet limit = LIMITS.oneOf()
    all { state.running == 0, state' = builtWith(limit) }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala:585-591
  // The parser has its buffer, and the stream starts.
  action materialize: bool = all {
    state.built,
    initializes(state.limit),
    state.running < MAX_RUNNING,
    state' = { ...state, outcome: Started, running: state.running + 1 },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/compression/DeflateDecompressorBase.scala:40
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala:739-743
  // The parser fails while it is made. The failure leaves the materialization before anything starts.
  action failInitialization: bool = all {
    state.built,
    not(initializes(state.limit)),
    state' = { ...state, outcome: InitializationFailed },
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:2154-2157
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:1036-1038
  // The consumers of all running streams cancel, and the streams end.
  action cancelAll: bool = all {
    state.running > 0,
    state' = { ...state, running: 0 },
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    buildGzipDecompress, buildInflate, buildInflateNowrap, materialize, failInitialization, cancelAll,
  }

  // fraktor-added: negative control, the initialization accepts a negative limit and the stream starts.
  action mutantAcceptNegativeLimit: bool = all {
    state.built,
    not(initializes(state.limit)),
    state.running < MAX_RUNNING,
    state' = { ...state, outcome: Started, running: state.running + 1 },
  }

  // fraktor-added: negative control, the caller gets the failure although a stream has started.
  action mutantFailureLeavesStream: bool = all {
    state.built,
    not(initializes(state.limit)),
    state.running < MAX_RUNNING,
    state' = { ...state, outcome: InitializationFailed, running: state.running + 1 },
  }

  // fraktor-added: negative control, the initialization refuses the limit zero too.
  action mutantRefuseZeroLimit: bool = all {
    state.built,
    state.limit == 0,
    state.running == 0,
    state' = { ...state, outcome: InitializationFailed },
  }

  // fraktor-added: walks with one broken rule, which the negative controls replay.
  action mutantAcceptNegativeLimitStep: bool = any { step, mutantAcceptNegativeLimit }

  // fraktor-added: walks with one broken rule, which the negative controls replay.
  action mutantFailureLeavesStreamStep: bool = any { step, mutantFailureLeavesStream }

  // fraktor-added: walks with one broken rule, which the negative controls replay.
  action mutantRefuseZeroLimitStep: bool = any { step, mutantRefuseZeroLimit }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/compression/DeflateDecompressorBase.scala:40
  // The limit alone decides whether a materialization fails.
  val failsOnlyForNegativeLimit: bool = and {
    state.outcome == Started implies initializes(state.limit),
    state.outcome == InitializationFailed implies not(initializes(state.limit)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/PhasedFusingActorMaterializer.scala:585-591
  // A stream runs only after a materialization that succeeded.
  val runsOnlyAfterStart: bool = state.running > 0 implies state.outcome == Started

  // fraktor-added: conjunction of the observable guarantees.
  val invariant: bool = and {
    failsOnlyForNegativeLimit,
    runsOnlyAfterStart,
    not(state.built) implies state == initial,
    0 <= state.running,
    state.running <= MAX_RUNNING,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/compression/DeflateDecompressorBase.scala:40
  // Every materialization of the same flow fails.
  run negativeLimitFailsEachTimeTest = init
    .then(state' = builtWith(-1)).expect(state.outcome == NotMaterialized and invariant)
    .then(failInitialization).expect(state.outcome == InitializationFailed and state.running == 0)
    .then(failInitialization).expect(state.outcome == InitializationFailed and state.running == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/compression/DeflateDecompressorBase.scala:40
  // An empty buffer is no failure, and one flow gives several streams.
  run zeroLimitStartsTest = init
    .then(state' = builtWith(0)).then(materialize).then(materialize)
    .expect(state.outcome == Started and state.running == 2)
    .then(cancelAll).expect(state.running == 0 and invariant)

  // fraktor-added: a materialization with a negative limit cannot start a stream.
  run negativeLimitDoesNotStartTest = init.then(state' = builtWith(-2147483648)).then(materialize).fail()

  // fraktor-added: the invariant refuses an initialization that accepts a negative limit.
  run mutantAcceptNegativeLimitTest = init.then(state' = builtWith(-1)).then(mutantAcceptNegativeLimit)
    .expect(not(failsOnlyForNegativeLimit))

  // fraktor-added: the invariant refuses a stream that runs after a failed materialization.
  run mutantFailureLeavesStreamTest = init.then(state' = builtWith(-1)).then(mutantFailureLeavesStream)
    .expect(not(runsOnlyAfterStart))

  // fraktor-added: the invariant refuses an initialization that refuses the limit zero.
  run mutantRefuseZeroLimitTest = init.then(state' = builtWith(0)).then(mutantRefuseZeroLimit)
    .expect(not(failsOnlyForNegativeLimit))
}
