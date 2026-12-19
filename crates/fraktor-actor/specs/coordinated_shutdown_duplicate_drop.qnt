// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// Dedicated specification of the CoordinatedShutdown duplicate extension-candidate
// publication race and Shared::drop system-hook cleanup (#867, follow-up to #390/#858).
//
// Models two concurrent callers constructing CoordinatedShutdown extension candidates
// before ExtensionRegistry publication (`ActorSystem::coordinated_shutdown`):
// - Each candidate registers its own system shutdown hook when both
//   `pekko.jvm-shutdown-hooks` and `run-by-jvm-shutdown-hook` are enabled.
// - ExtensionRegistry publication atomically selects one winner; the losing
//   candidate is dropped and its `Shared::drop` cancels only its own system hook.
// - Surviving user hooks in the ShutdownHooks registry remain untouched when a
//   losing candidate is dropped, when a published CoordinatedShutdown is dropped
//   without termination, or when system termination cleans up the winning hook.
module coordinated_shutdown_duplicate_drop {
  type CandidateState = Absent | Published | Dropped

  type RaceState = {
    jvmShutdownHooks: bool,
    runByShutdownHook: bool,
    winner: CandidateState,
    loser: CandidateState,
    winnerSystemHookRegistered: bool,
    loserSystemHookRegistered: bool,
    userHookRegistered: bool,
    systemHooksAdded: int,
    systemHooksRemoved: int,
    terminated: bool,
  }

  var state: RaceState

  pure def shouldRegisterSystemHook(jvmShutdownHooks: bool, runByShutdownHook: bool): bool =
    jvmShutdownHooks and runByShutdownHook

  pure def activeHooks(s: RaceState): int =
    (if (s.winnerSystemHookRegistered) 1 else 0)
      + (if (s.loserSystemHookRegistered) 1 else 0)
      + (if (s.userHookRegistered) 1 else 0)

  action initWith(
    jvmShutdownHooks: bool,
    runByShutdownHook: bool,
    preExistingUserHook: bool,
  ): bool =
    state' = {
      jvmShutdownHooks: jvmShutdownHooks,
      runByShutdownHook: runByShutdownHook,
      winner: Absent,
      loser: Absent,
      winnerSystemHookRegistered: false,
      loserSystemHookRegistered: false,
      userHookRegistered: preExistingUserHook,
      systemHooksAdded: 0,
      systemHooksRemoved: 0,
      terminated: false,
    }

  action initHooksOn = initWith(true, true, false)
  action initHooksOnWithUserHook = initWith(true, true, true)
  action initJvmHooksOff = initWith(false, true, false)
  action initRunByHookOff = initWith(true, false, false)

  action init = any {
    initHooksOn,
    initHooksOnWithUserHook,
    initJvmHooksOff,
    initRunByHookOff,
  }

  // Two concurrent callers construct separate CoordinatedShutdown candidates before
  // ExtensionRegistry publication. One candidate wins; the loser is dropped and
  // Shared::drop cancels only the loser's own system shutdown hook.
  action racePublish = all {
    state.winner == Absent,
    state.loser == Absent,
    not(state.terminated),
    val reg = shouldRegisterSystemHook(state.jvmShutdownHooks, state.runByShutdownHook)
    state' = {
      ...state,
      winner: Published,
      loser: Dropped,
      winnerSystemHookRegistered: reg,
      loserSystemHookRegistered: false,
      systemHooksAdded: state.systemHooksAdded + (if (reg) 2 else 0),
      systemHooksRemoved: state.systemHooksRemoved + (if (reg) 1 else 0),
    },
  }

  // A single caller publishes CoordinatedShutdown without a concurrent duplicate.
  action publishSingle = all {
    state.winner == Absent,
    state.loser == Absent,
    not(state.terminated),
    val reg = shouldRegisterSystemHook(state.jvmShutdownHooks, state.runByShutdownHook)
    state' = {
      ...state,
      winner: Published,
      winnerSystemHookRegistered: reg,
      systemHooksAdded: state.systemHooksAdded + (if (reg) 1 else 0),
    },
  }

  // Register a user shutdown hook on the published CoordinatedShutdown.
  action addUserHook = all {
    state.winner == Published,
    not(state.terminated),
    not(state.userHookRegistered),
    state' = { ...state, userHookRegistered: true },
  }

  // System termination completes and cleans up only the winning candidate's system hook.
  action completeTermination = all {
    state.winner == Published,
    not(state.terminated),
    state' = {
      ...state,
      terminated: true,
      winnerSystemHookRegistered: false,
      systemHooksRemoved: state.systemHooksRemoved + (if (state.winnerSystemHookRegistered) 1 else 0),
    },
  }

  // Dropping the ActorSystem and published CoordinatedShutdown without terminating
  // invokes Shared::drop to cancel only the system hook, preserving user hooks.
  action dropPublishedWithoutTermination = all {
    state.winner == Published,
    not(state.terminated),
    state' = {
      ...state,
      winner: Dropped,
      winnerSystemHookRegistered: false,
      systemHooksRemoved: state.systemHooksRemoved + (if (state.winnerSystemHookRegistered) 1 else 0),
    },
  }

  action idle = all {
    state.terminated or state.winner == Dropped,
    state' = state,
  }

  action step = any {
    racePublish,
    publishSingle,
    addUserHook,
    completeTermination,
    dropPublishedWithoutTermination,
    idle,
  }

  val droppedLoserNeverRetainsSystemHook =
    state.loser == Dropped implies not(state.loserSystemHookRegistered)

  val droppedWinnerNeverRetainsSystemHook =
    state.winner == Dropped implies not(state.winnerSystemHookRegistered)

  val terminatedSystemNeverRetainsWinnerHook =
    state.terminated implies not(state.winnerSystemHookRegistered)

  val disabledHooksNeverRegister =
    not(shouldRegisterSystemHook(state.jvmShutdownHooks, state.runByShutdownHook)) implies (
      not(state.winnerSystemHookRegistered)
        and not(state.loserSystemHookRegistered)
        and state.systemHooksAdded == 0
        and state.systemHooksRemoved == 0
    )

  val hookBookkeepingBalances =
    state.systemHooksAdded >= state.systemHooksRemoved
      and (state.systemHooksAdded - state.systemHooksRemoved)
        == (if (state.winnerSystemHookRegistered) 1 else 0)
          + (if (state.loserSystemHookRegistered) 1 else 0)

  val invariant = all {
    droppedLoserNeverRetainsSystemHook,
    droppedWinnerNeverRetainsSystemHook,
    terminatedSystemNeverRetainsWinnerHook,
    disabledHooksNeverRegister,
    hookBookkeepingBalances,
  }

  run duplicateCandidateRaceCancelsLoserHookTest =
    initHooksOn
      .then(racePublish)
      .expect(
        state.winner == Published
          and state.loser == Dropped
          and state.winnerSystemHookRegistered
          and not(state.loserSystemHookRegistered)
          and state.systemHooksAdded == 2
          and state.systemHooksRemoved == 1
          and activeHooks(state) == 1
          and invariant
      )
      .then(completeTermination)
      .expect(
        state.terminated
          and not(state.winnerSystemHookRegistered)
          and not(state.loserSystemHookRegistered)
          and state.systemHooksAdded == 2
          and state.systemHooksRemoved == 2
          and activeHooks(state) == 0
          and invariant
      )

  run duplicateCandidateRacePreservesUserHookTest =
    initHooksOnWithUserHook
      .then(racePublish)
      .expect(
        state.winner == Published
          and state.loser == Dropped
          and state.winnerSystemHookRegistered
          and not(state.loserSystemHookRegistered)
          and state.userHookRegistered
          and state.systemHooksAdded == 2
          and state.systemHooksRemoved == 1
          and activeHooks(state) == 2
          and invariant
      )
      .then(completeTermination)
      .expect(
        state.terminated
          and not(state.winnerSystemHookRegistered)
          and not(state.loserSystemHookRegistered)
          and state.userHookRegistered
          and state.systemHooksAdded == 2
          and state.systemHooksRemoved == 2
          and activeHooks(state) == 1
          and invariant
      )

  run dropPublishedWithoutTerminationCancelsOnlySystemHookTest =
    initHooksOn
      .then(publishSingle)
      .expect(
        state.winner == Published
          and state.winnerSystemHookRegistered
          and state.systemHooksAdded == 1
          and state.systemHooksRemoved == 0
          and activeHooks(state) == 1
          and invariant
      )
      .then(addUserHook)
      .expect(
        state.userHookRegistered
          and activeHooks(state) == 2
          and invariant
      )
      .then(dropPublishedWithoutTermination)
      .expect(
        state.winner == Dropped
          and not(state.winnerSystemHookRegistered)
          and state.userHookRegistered
          and state.systemHooksAdded == 1
          and state.systemHooksRemoved == 1
          and activeHooks(state) == 1
          and invariant
      )

  run hooksDisabledSkipsSystemHookRegistrationTest =
    initJvmHooksOff
      .then(publishSingle)
      .expect(
        state.winner == Published
          and not(state.winnerSystemHookRegistered)
          and state.systemHooksAdded == 0
          and state.systemHooksRemoved == 0
          and activeHooks(state) == 0
          and invariant
      )
      .then(completeTermination)
      .expect(
        state.terminated
          and state.systemHooksAdded == 0
          and state.systemHooksRemoved == 0
          and activeHooks(state) == 0
          and invariant
      )

  run runByHookOffSkipsSystemHookRegistrationTest =
    initRunByHookOff
      .then(publishSingle)
      .expect(
        state.winner == Published
          and not(state.winnerSystemHookRegistered)
          and state.systemHooksAdded == 0
          and state.systemHooksRemoved == 0
          and activeHooks(state) == 0
          and invariant
      )
      .then(completeTermination)
      .expect(
        state.terminated
          and state.systemHooksAdded == 0
          and state.systemHooksRemoved == 0
          and activeHooks(state) == 0
          and invariant
      )
}
