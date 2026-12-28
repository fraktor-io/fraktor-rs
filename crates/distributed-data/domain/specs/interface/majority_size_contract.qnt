// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// How many replicas a read or a write by majority needs: more than half of the nodes, plus the additional
// ones, at least the minimum cap, and never more than there are nodes.
//
// The sum is a 32-bit number. A caller that asks for too many additional nodes gets a negative sum, and then only
// the minimum cap counts.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: distributed-data/src/main/scala/org/apache/pekko/cluster/ddata/Replicator.scala:2618-2626
// spec: distributed-data/src/test/scala/org/apache/pekko/cluster/ddata/WriteAggregatorSpec.scala:265-305
// Differences: none.
module majority_size_contract {
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/test/scala/org/apache/pekko/cluster/ddata/WriteAggregatorSpec.scala:269-296
  pure val NODE_COUNTS = 0.to(12)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/test/scala/org/apache/pekko/cluster/ddata/WriteAggregatorSpec.scala:266-304
  pure val MIN_CAPS = Set(-1, 0, 5, 7, 10)

  // fraktor-added: the additional nodes of `WriteAggregatorSpec.scala:284-296`, a negative number, and numbers around the one that wraps.
  pure val ADDITIONALS = Set(-2, 0, 1, 2, 3, 2147483640, 2147483643, 2147483647)

  // fraktor-added: the highest 32-bit number.
  pure val HIGHEST = 2147483647

  // fraktor-added: how many 32-bit numbers there are.
  pure val RANGE = 4294967296

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/main/scala/org/apache/pekko/cluster/ddata/Replicator.scala:2622
  type Request = { nodes: int, minCap: int, additional: int }

  // fraktor-added: the last question and its answer.
  type State = { request: Request, size: int }

  // fraktor-added: the call that a replay makes. A mutant makes the same call and expects another answer.
  type Action =
    | Init
    | Calculate(Request)
    | MutantHalfIsEnough(Request)
    | MutantCapExceedsNodes(Request)
    | MutantAdditionalIsLost(Request)
    | MutantSumIsClamped(Request)

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the call for the replay.
  var lastAction: Action

  // fraktor-added: no node, and so no replica.
  pure val initial: State = { request: { nodes: 0, minCap: 0, additional: 0 }, size: 0 }

  // fraktor-added: the lower of two numbers.
  pure def lower(a: int, b: int): int = if (a <= b) a else b

  // fraktor-added: the higher of two numbers.
  pure def higher(a: int, b: int): int = if (a >= b) a else b

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/main/scala/org/apache/pekko/cluster/ddata/Replicator.scala:2623-2624
  pure def exactSum(request: Request): int = request.nodes / 2 + 1 + request.additional

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/main/scala/org/apache/pekko/cluster/ddata/Replicator.scala:2624
  pure def wrapped(n: int): int = if (n > HIGHEST) n - RANGE else n

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/main/scala/org/apache/pekko/cluster/ddata/Replicator.scala:2622-2625
  pure def majoritySize(request: Request): int =
    lower(request.nodes, higher(wrapped(exactSum(request)), request.minCap))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/main/scala/org/apache/pekko/cluster/ddata/Replicator.scala:402-409
  pure def isEnough(request: Request, replicas: int): bool = and {
    2 * (replicas - request.additional) > request.nodes,
    replicas >= request.minCap,
  }

  // fraktor-added: starts with the answer for no node.
  action init: bool = all { state' = initial, lastAction' = Init }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/main/scala/org/apache/pekko/cluster/ddata/Replicator.scala:2622-2625
  action calculate(request: Request): bool = all {
    state' = { request: request, size: majoritySize(request) },
    lastAction' = Calculate(request),
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet nodes = NODE_COUNTS.oneOf()
    nondet minCap = MIN_CAPS.oneOf()
    nondet additional = ADDITIONALS.oneOf()
    calculate({ nodes: nodes, minCap: minCap, additional: additional })
  }

  // fraktor-added: negative control, half of the nodes as a majority.
  action mutantHalfIsEnough(request: Request): bool = all {
    state' = {
      request: request,
      size: lower(request.nodes, higher(request.nodes / 2 + request.additional, request.minCap)),
    },
    lastAction' = MutantHalfIsEnough(request),
  }

  // fraktor-added: negative control, a cap that asks for more replicas than there are.
  action mutantCapExceedsNodes(request: Request): bool = all {
    state' = { request: request, size: higher(request.nodes / 2 + 1 + request.additional, request.minCap) },
    lastAction' = MutantCapExceedsNodes(request),
  }

  // fraktor-added: negative control, a majority without the additional nodes.
  action mutantAdditionalIsLost(request: Request): bool = all {
    state' = { request: request, size: lower(request.nodes, higher(request.nodes / 2 + 1, request.minCap)) },
    lastAction' = MutantAdditionalIsLost(request),
  }

  // fraktor-added: negative control, a sum that stops at the highest number.
  action mutantSumIsClamped(request: Request): bool = all {
    exactSum(request) > HIGHEST,
    state' = { request: request, size: lower(request.nodes, higher(HIGHEST, request.minCap)) },
    lastAction' = MutantSumIsClamped(request),
  }

  // fraktor-added: the answer is the least number of replicas that is enough, or all nodes if none is. After a wrap it is the cap.
  val invariant: bool = and {
    state.size <= state.request.nodes,
    exactSum(state.request) <= HIGHEST implies and {
      isEnough(state.request, state.size) or state.size == state.request.nodes,
      not(isEnough(state.request, state.size - 1)),
    },
    exactSum(state.request) > HIGHEST implies state.size == lower(state.request.nodes, state.request.minCap),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/test/scala/org/apache/pekko/cluster/ddata/WriteAggregatorSpec.scala:265-279
  run minCapTest = init
    .then(calculate({ nodes: 3, minCap: 5, additional: 0 })).expect(state.size == 3 and invariant)
    .then(calculate({ nodes: 5, minCap: 5, additional: 0 })).expect(state.size == 5 and invariant)
    .then(calculate({ nodes: 9, minCap: 5, additional: 0 })).expect(state.size == 5 and invariant)
    .then(calculate({ nodes: 10, minCap: 5, additional: 0 })).expect(state.size == 6 and invariant)
    .then(calculate({ nodes: 12, minCap: 5, additional: 0 })).expect(state.size == 7 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/test/scala/org/apache/pekko/cluster/ddata/WriteAggregatorSpec.scala:281-297
  run additionalTest = init
    .then(calculate({ nodes: 3, minCap: 0, additional: 1 })).expect(state.size == 3 and invariant)
    .then(calculate({ nodes: 5, minCap: 0, additional: 1 })).expect(state.size == 4 and invariant)
    .then(calculate({ nodes: 8, minCap: 0, additional: 2 })).expect(state.size == 7 and invariant)
    .then(calculate({ nodes: 11, minCap: 0, additional: 3 })).expect(state.size == 9 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/test/scala/org/apache/pekko/cluster/ddata/WriteAggregatorSpec.scala:299-305
  run additionalAndMinCapTest = init
    .then(calculate({ nodes: 9, minCap: 5, additional: 1 })).expect(state.size == 6 and invariant)
    .then(calculate({ nodes: 9, minCap: 7, additional: 1 })).expect(state.size == 7 and invariant)
    .then(calculate({ nodes: 9, minCap: 10, additional: 1 })).expect(state.size == 9 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f distributed-data/src/main/scala/org/apache/pekko/cluster/ddata/Replicator.scala:2622-2625
  run wrapTest = init
    .then(calculate({ nodes: 9, minCap: 0, additional: 2147483640 })).expect(state.size == 9 and invariant)
    .then(calculate({ nodes: 9, minCap: 0, additional: 2147483643 })).expect(state.size == 0 and invariant)
    .then(calculate({ nodes: 9, minCap: 5, additional: 2147483647 })).expect(state.size == 5 and invariant)
    .then(calculate({ nodes: 9, minCap: -1, additional: 2147483647 })).expect(state.size == -1 and invariant)
    .then(calculate({ nodes: 9, minCap: 0, additional: -2 })).expect(state.size == 3 and invariant)

  // fraktor-added: this negative control breaks the contract.
  run mutantHalfIsEnoughTest = init.then(mutantHalfIsEnough({ nodes: 4, minCap: 0, additional: 0 }))
    .expect(not(invariant))

  // fraktor-added: this negative control breaks the contract.
  run mutantCapExceedsNodesTest = init.then(mutantCapExceedsNodes({ nodes: 3, minCap: 5, additional: 0 }))
    .expect(not(invariant))

  // fraktor-added: this negative control breaks the contract.
  run mutantAdditionalIsLostTest = init.then(mutantAdditionalIsLost({ nodes: 5, minCap: 0, additional: 1 }))
    .expect(not(invariant))

  // fraktor-added: this negative control breaks the contract.
  run mutantSumIsClampedTest = init.then(mutantSumIsClamped({ nodes: 9, minCap: 5, additional: 2147483647 }))
    .expect(not(invariant))
}
