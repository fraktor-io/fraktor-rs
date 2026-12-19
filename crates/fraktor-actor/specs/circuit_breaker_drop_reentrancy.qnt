// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Rust-specific ownership and Drop reentrancy transitions for CircuitBreaker
// (EARS-CBR-005 and EARS-CBR-006):
// - WeakCircuitBreaker::upgrade succeeds iff at least one strong CircuitBreaker
//   owner remains, and an upgraded handle shares the breaker's failure count.
// - When cancelling the call timer releases the task during a synchronous call,
//   the failure judgment's Drop and any reentrant breaker.fail() complete
//   outside the lock before the synchronous call returns.
module circuit_breaker_drop_reentrancy {
  type State = {
    strongOwners: int,
    weakLive: bool,
    failureCount: int,
    retainedTasks: int,
    judgmentDrops: int,
    syncCallsCompleted: int,
  }

  var state: State

  action init = {
    state' = {
      strongOwners: 1,
      weakLive: true,
      failureCount: 0,
      retainedTasks: 0,
      judgmentDrops: 0,
      syncCallsCompleted: 0,
    }
  }

  action upgradeAndFail = all {
    state.strongOwners <= 3,
    if (state.strongOwners > 0) {
      state' = {
        ...state,
        strongOwners: state.strongOwners + 1,
        weakLive: true,
        failureCount: state.failureCount + 1,
      }
    } else {
      state' = {
        ...state,
        weakLive: false,
      }
    },
  }

  action dropStrongOwner = all {
    state.strongOwners > 0,
    val nextOwners = state.strongOwners - 1
    state' = {
      ...state,
      strongOwners: nextOwners,
      weakLive: nextOwners > 0,
    },
  }

  action syncCallCancelReleasesTask = all {
    state.strongOwners > 0,
    state.syncCallsCompleted < 2,
    state' = {
      ...state,
      failureCount: state.failureCount + 1,
      judgmentDrops: state.judgmentDrops + 1,
      syncCallsCompleted: state.syncCallsCompleted + 1,
    },
  }

  action syncCallCancelRetainsTask = all {
    state.strongOwners > 0,
    state.syncCallsCompleted < 2,
    state' = {
      ...state,
      retainedTasks: state.retainedTasks + 1,
      syncCallsCompleted: state.syncCallsCompleted + 1,
    },
  }

  action releaseRetainedTasks = all {
    state.retainedTasks > 0,
    val nextFailures =
      if (state.strongOwners > 0) state.failureCount + state.retainedTasks
      else state.failureCount
    state' = {
      ...state,
      retainedTasks: 0,
      judgmentDrops: state.judgmentDrops + state.retainedTasks,
      failureCount: nextFailures,
    },
  }

  action step = any {
    upgradeAndFail,
    dropStrongOwner,
    syncCallCancelReleasesTask,
    syncCallCancelRetainsTask,
    releaseRetainedTasks,
  }

  val expiredWeakNeverUpgrades = (state.strongOwners == 0) implies not(state.weakLive)

  val cancelReleaseDropsBeforeReturn =
    state.judgmentDrops + state.retainedTasks == state.syncCallsCompleted

  val invariant = all {
    expiredWeakNeverUpgrades,
    cancelReleaseDropsBeforeReturn,
  }

  run weakUpgradeExpiresAfterLastDropTest =
    init
      .then(upgradeAndFail)
      .then(dropStrongOwner)
      .then(dropStrongOwner)
      .then(upgradeAndFail)
      .expect(invariant and state.strongOwners == 0 and not(state.weakLive) and state.failureCount == 1)

  run syncCancelReleasesJudgmentBeforeReturnTest =
    init
      .then(syncCallCancelReleasesTask)
      .expect(invariant and state.judgmentDrops == 1 and state.failureCount == 1 and state.retainedTasks == 0)

  run syncCancelRetainsUntilSchedulerDropsTest =
    init
      .then(syncCallCancelRetainsTask)
      .then(releaseRetainedTasks)
      .expect(invariant and state.judgmentDrops == 1 and state.failureCount == 1 and state.retainedTasks == 0)

  run retainedTaskDroppedAfterLastOwnerSkipsReentrantFailTest =
    init
      .then(syncCallCancelRetainsTask)
      .then(dropStrongOwner)
      .then(releaseRetainedTasks)
      .expect(invariant and state.strongOwners == 0 and not(state.weakLive) and state.judgmentDrops == 1 and state.failureCount == 0)
}
