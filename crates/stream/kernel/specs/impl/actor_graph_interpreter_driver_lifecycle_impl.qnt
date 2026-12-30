// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// spec-version: 0.2.0
//
// Synchronous boundary signal-hook installation and shell `post_stop` timer cleanup hidden
// inside hosted driver turns (subordinate to
// `crates/stream/kernel/specs/interface/actor_graph_interpreter_driver_contract.qnt`).
//
// - A subscriber can re-enter `request(0)` during `on_subscribe` before the materializer
//   installs boundary signal hooks; installing the hooks must still deliver the cancellation.
// - A stage's `post_stop` can schedule a timer before `GraphInterpreterShell::complete` or
//   `try_abort` finishes; cleanup clears those timers before shutdown returns.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:560-605, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:887-920, stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1986-1992
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreterSpec.scala:381-414
// Differences: fraktor splits `ActorOutputBoundary` hook installation and `StageTimerRegistry`
// cleanup into explicit synchronous steps inside `GraphInterpreterShell::complete` and `try_abort`.
module actor_graph_interpreter_driver_lifecycle_impl {
  import actor_graph_interpreter_driver_lifecycle_rules as contract from "../boundary/actor_graph_interpreter_driver_lifecycle_rules"

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:887-920
  type ShellLifecycle = Active | Stopping | Stopped

  // fraktor-added: synchronous boundary and shell lifecycle state alongside the contract state.
  type State = {
    cancelled: bool,
    errors: int,
    hooksInstalled: bool,
    notifications: int,
    shell: ShellLifecycle,
    aborted: bool,
    queued: int,
    stopped: bool,
    seen: contract::Contract,
  }

  // fraktor-added: the step that a replay plays.
  type Action =
    | Init
    | RequestZeroOnSubscribe
    | InstallHooks
    | PostStop({ abort: bool })
    | Shutdown

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the step for the replay.
  var lastAction: Action

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:560-566
  pure val initial: State = {
    cancelled: false,
    errors: 0,
    hooksInstalled: false,
    notifications: 0,
    shell: Active,
    aborted: false,
    queued: 0,
    stopped: false,
    seen: contract::initial,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:560-566
  action init: bool = all {
    state' = initial,
    lastAction' = Init,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:572-588
  action requestZeroOnSubscribe: bool = all {
    not(state.hooksInstalled),
    not(state.cancelled),
    state.shell == Active,
    state' = {
      ...state,
      cancelled: true,
      errors: state.errors + 1,
      seen: contract::onCancel(state.seen),
    },
    lastAction' = RequestZeroOnSubscribe,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:590-605
  action installHooks: bool = all {
    state.cancelled,
    not(state.hooksInstalled),
    state' = {
      ...state,
      hooksInstalled: true,
      notifications: if (state.cancelled) state.notifications + 1 else state.notifications,
      seen: contract::onInstallHooks(state.seen, state.cancelled),
    },
    lastAction' = InstallHooks,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1986-1992
  action postStop(abort: bool): bool = all {
    not(state.cancelled),
    state.shell == Active,
    state' = {
      ...state,
      shell: Stopping,
      aborted: abort,
      queued: state.queued + 1,
      stopped: false,
      seen: contract::onPostStop(state.seen),
    },
    lastAction' = PostStop({ abort: abort }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:887-920
  action shutdown: bool = all {
    state.shell == Stopping,
    state' = {
      ...state,
      shell: Stopped,
      stopped: true,
      queued: 0,
      seen: contract::onShutdown(state.seen, 0),
    },
    lastAction' = Shutdown,
  }

  // fraktor-added: stuttering once the scenario reaches its terminal state.
  action idle: bool = all {
    state.hooksInstalled or state.stopped,
    state' = state,
    lastAction' = lastAction,
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any {
    requestZeroOnSubscribe,
    installHooks,
    postStop(false),
    postStop(true),
    shutdown,
    idle,
  }

  // fraktor-added: negative control where hook installation skips terminal cancellation when an error occurred.
  action mutantSkipTerminalCancel: bool = all {
    state.cancelled,
    not(state.hooksInstalled),
    state' = {
      ...state,
      hooksInstalled: true,
      notifications: if (state.cancelled and state.errors == 0) state.notifications + 1 else state.notifications,
      seen: contract::onInstallHooks(state.seen, state.cancelled and state.errors == 0),
    },
    lastAction' = InstallHooks,
  }

  // fraktor-added: negative control where timers are cleared before post_stop rather than after, leaking the post_stop timer.
  action mutantClearBeforeStop: bool = all {
    state.shell == Stopping,
    state' = {
      ...state,
      shell: Stopped,
      stopped: true,
      queued: state.queued,
      seen: contract::onShutdown(state.seen, state.queued),
    },
    lastAction' = Shutdown,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:590-605
  val lateCancelDelivered: bool =
    (state.hooksInstalled and state.cancelled) implies state.notifications == 1

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1986-1992
  val noTimerAfterShutdown: bool = state.stopped implies state.queued == 0

  // fraktor-added: contract promise and lifecycle invariants.
  val invariant: bool = and {
    contract::contractHolds(state.seen),
    lateCancelDelivered,
    noTimerAfterShutdown,
    state.stopped iff state.shell == Stopped,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreter.scala:572-605
  run lateCancelTest = init
    .then(requestZeroOnSubscribe)
    .then(installHooks)
    .expect(state.errors == 1 and state.cancelled and state.hooksInstalled and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1986-1992
  run completeTimerTest = init
    .then(postStop(false))
    .then(shutdown)
    .expect(state.stopped and not(state.aborted) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream-tests/src/test/scala/org/apache/pekko/stream/impl/fusing/ActorGraphInterpreterSpec.scala:381-414
  run abortTimerTest = init
    .then(postStop(true))
    .then(shutdown)
    .expect(state.stopped and state.aborted and invariant)

  // fraktor-added: negative control breaking lateCancelDelivered on InstallHooks.
  run mutantSkipTerminalCancelTest = init
    .then(requestZeroOnSubscribe)
    .then(mutantSkipTerminalCancel)
    .expect(not(invariant))

  // fraktor-added: negative control breaking noTimerAfterShutdown on complete shutdown.
  run mutantClearBeforeStopCompleteTest = init
    .then(postStop(false))
    .then(mutantClearBeforeStop)
    .expect(not(invariant))

  // fraktor-added: negative control breaking noTimerAfterShutdown on abort shutdown.
  run mutantClearBeforeStopAbortTest = init
    .then(postStop(true))
    .then(mutantClearBeforeStop)
    .expect(not(invariant))
}
