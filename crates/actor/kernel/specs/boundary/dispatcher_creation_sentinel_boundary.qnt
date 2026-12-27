// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// Two callers that ask a dispatcher for its executor while it is made, on a host that answers
// `Some(usize::MAX)` when it is asked for the calling context (#2456).
//
// That number names no context. So the callers cannot be told apart, and none of them may be
// blocked: a caller that finds a creation in flight makes an executor of its own. The first one
// installed is kept, and every other one is shut down unused. No caller is refused. A dispatcher
// that takes the number for a name finds the same name on both callers, and refuses the second one
// as if the factory of the first had called back.
//
// | spec | Rust |
// |---|---|
// | `firstAsks`, `secondAsks` | `LazyDispatcherExecutor::executor` on a thread of its own |
// | `factoryCallsBack` | the same call from inside the factory, on the thread of `first` |
// | `firstReturns`, `secondReturns` | `DispatcherExecutorFactory::create` returns |
//
// Rust-specific transitions (docs/guides/testing-and-verification.md 4.1): a call of the factory is
// in flight between any two other steps, and `factoryCallsBack` is the re-entry. A factory that
// panics and the end of a generation do not depend on the name of a context, and are in
// `dispatcher_creation_impl.qnt`, as is a host that names its contexts.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:52-53, actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:62-65
// spec: no counterpart.
// Differences: the `lazy val` blocks the second caller, and this host gives no name to block by
// (docs/pekko-differences/1513-no-wait-signal-creation.yaml).
module dispatcher_creation_sentinel_rules {
  // Where a call for the executor is. The host allows neither `Waiting` nor `Refused`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:52-53
  type Call = NotAsked | InFactory | Waiting | Got | Refused

  // `calls` counts the calls of the factory, and `shutdowns` the executors shut down.
  // fraktor-added: one record for the calls, the executor and the two counts.
  type Contract = { first: Call, second: Call, callBack: Call, isLive: bool, calls: int, shutdowns: int }

  // An actor is attached all along, so each call ends with the executor.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:52-53
  pure def noCallIsRefused(c: Contract): bool =
    Set(c.first, c.second, c.callBack).forall(call => call.in(Set(NotAsked, InFactory, Got)))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:62-65
  pure def allShareOneExecutor(c: Contract): bool = {
    val inFlight = (if (c.first == InFactory) 1 else 0) + (if (c.second == InFactory) 1 else 0)
    val returned = c.calls - inFlight
    and {
      Set(c.first, c.second, c.callBack).contains(Got) implies c.isLive,
      returned == c.shutdowns + (if (c.isLive) 1 else 0),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:52-53
  pure def contractHolds(c: Contract): bool = and { noCallIsRefused(c), allShareOneExecutor(c) }
}

module dispatcher_creation_sentinel_boundary {
  import dispatcher_creation_sentinel_rules.*

  // fraktor-added: the state of the contract, which the replay compares.
  type State = { first: Call, second: Call, callBack: Call, isLive: bool, calls: int, shutdowns: int }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:62-63
  pure val initial: State =
    { first: NotAsked, second: NotAsked, callBack: NotAsked, isLive: false, calls: 0, shutdowns: 0 }

  // The executor of a call of the factory that has returned: kept, or shut down unused.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:52-53
  pure def installed(s: State): State =
    if (s.isLive) { ...s, shutdowns: s.shutdowns + 1 } else { ...s, isLive: true }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:62-63
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:52-53
  action firstAsks: bool = all {
    state.first == NotAsked,
    state' = { ...state, first: InFactory, calls: state.calls + 1 },
  }

  // The callers are alike, so `second` asks only after `first`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:52-53
  action secondAsks: bool = all {
    state.first != NotAsked,
    state.second == NotAsked,
    state' =
      if (state.isLive) { ...state, second: Got }
      else { ...state, second: InFactory, calls: state.calls + 1 },
  }

  // The factory is not held a second time: its call back returns at once.
  // fraktor-added: the re-entry of the factory into its dispatcher.
  action factoryCallsBack: bool = all {
    state.first == InFactory,
    state.callBack == NotAsked,
    state' =
      if (state.isLive) { ...state, callBack: Got }
      else installed({ ...state, callBack: Got, calls: state.calls + 1 }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:52-53
  action firstReturns: bool = all {
    state.first == InFactory,
    state' = installed({ ...state, first: Got }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:52-53
  action secondReturns: bool = all {
    state.second == InFactory,
    state' = installed({ ...state, second: Got }),
  }

  // fraktor-added: every caller has its executor, and nothing is left to do.
  action rest: bool = all {
    state.first == Got,
    state.second == Got,
    state' = state,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { firstAsks, secondAsks, factoryCallsBack, firstReturns, secondReturns, rest }

  // fraktor-added: negative control, the second caller has the name of the first (before #2456).
  action mutantSecondIsRefused: bool = all {
    state.first == InFactory,
    state.second == NotAsked,
    not(state.isLive),
    state' = { ...state, second: Refused },
  }

  // fraktor-added: negative control, the call back has the name of the first (before #2456).
  action mutantCallBackIsRefused: bool = all {
    state.first == InFactory,
    state.callBack == NotAsked,
    not(state.isLive),
    state' = { ...state, callBack: Refused },
  }

  // fraktor-added: the walks of `mutantSecondIsRefused`.
  action mutantStepSecondIsRefused: bool = any { step, mutantSecondIsRefused }

  // fraktor-added: the walks of `mutantCallBackIsRefused`.
  action mutantStepCallBackIsRefused: bool = any { step, mutantCallBackIsRefused }

  // fraktor-added: every rule of the contract.
  val invariant: bool = contractHolds(state)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:52-53
  run secondCallerRacesTest = init
    .then(firstAsks).then(secondAsks).expect(state.second == InFactory and state.calls == 2 and invariant)
    .then(firstReturns).expect(state.first == Got and state.shutdowns == 0 and invariant)
    .then(secondReturns).expect(state.second == Got and state.shutdowns == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:52-53
  run secondCallerInstallsFirstTest = init
    .then(firstAsks).then(secondAsks).then(secondReturns).expect(state.second == Got and state.isLive and invariant)
    .then(firstReturns).expect(state.first == Got and state.shutdowns == 1 and invariant)

  // fraktor-added: the executor of the call back is kept, and the one of the factory is not.
  run callBackRacesTest = init
    .then(firstAsks).then(factoryCallsBack).expect(state.callBack == Got and state.calls == 2 and invariant)
    .then(secondAsks).expect(state.second == Got and state.calls == 2 and invariant)
    .then(firstReturns).expect(state.first == Got and state.shutdowns == 1 and invariant)
    .then(rest).expect(invariant)

  // fraktor-added: the negative control breaks the contract while the executor is made.
  run mutantSecondIsRefusedTest = init
    .then(firstAsks).then(mutantSecondIsRefused).expect(not(noCallIsRefused(state)))

  // fraktor-added: the negative control breaks the contract inside the factory.
  run mutantCallBackIsRefusedTest = init
    .then(firstAsks).then(mutantCallBackIsRefused).expect(not(noCallIsRefused(state)))
}
