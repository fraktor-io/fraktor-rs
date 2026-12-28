// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// spec-version: 0.2.0
//
// `InMemoryLease` and `LeaseCoordinator` of the `coordination_lease_lifecycle` example. Two owners compete
// for one lease, which the coordinator can also take away from its holder.
//
// Pekko: no counterpart.
//
// Actions and what the replay calls:
// - `acquire`, `acquireWithCallback`, `release` -> the functions of `InMemoryLease`. The caller waits for
//   the answer, or drops the future without a poll.
// - `revoke` -> `LeaseCoordinator::revoke`
//
// Left out: leases with other names, which share nothing, and a coordinator whose lock is poisoned.
module coordination_lease_example_impl {
  import coordination_lease_example_rules as contract from "../boundary/coordination_lease_example_rules"

  // fraktor-added: the entry of the lease at the coordinator, `kept` being the callback in it, and the
  // contract state that it has to keep.
  type State = { holder: contract::Holder, kept: contract::Callback, seen: contract::Contract }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: the coordinator has no entry.
  pure val initial: State = { holder: contract::Nobody, kept: contract::NoCallback, seen: contract::initial }

  // fraktor-added: a free lease goes to `owner`. The holder keeps its lease, and its callback is replaced.
  pure def acquired(s: State, owner: contract::Holder, callback: contract::Callback, waits: bool): State =
    if (s.holder == contract::Nobody or s.holder == owner)
      { holder: owner, kept: callback, seen: contract::grants(s.seen, owner, callback, waits) }
    else { ...s, seen: contract::refuses(s.seen, owner, waits) }

  // fraktor-added: the entry goes when `owner` holds the lease, and stays otherwise. The answer is the same.
  pure def released(s: State, owner: contract::Holder, waits: bool): State = {
    holder: if (s.holder == owner) contract::Nobody else s.holder,
    kept: if (s.holder == owner) contract::NoCallback else s.kept,
    seen: contract::releases(s.seen, owner, waits),
  }

  // fraktor-added: the entry goes, and its callback is called.
  pure def revoked(s: State): State =
    { holder: contract::Nobody, kept: contract::NoCallback, seen: contract::loses(s.seen, s.kept) }

  // fraktor-added: start of every walk.
  action init: bool = state' = initial

  // fraktor-added: an owner acquires the lease, again or for the first time.
  action acquire: bool = {
    nondet owner = Set(contract::Owner1, contract::Owner2).oneOf()
    nondet waits = Set(true, false).oneOf()
    state' = acquired(state, owner, contract::NoCallback, waits)
  }

  // fraktor-added: an owner acquires the lease and wants to know when it loses it.
  action acquireWithCallback: bool = {
    nondet owner = Set(contract::Owner1, contract::Owner2).oneOf()
    nondet callback = Set(contract::CallbackA, contract::CallbackB).oneOf()
    nondet waits = Set(true, false).oneOf()
    state' = acquired(state, owner, callback, waits)
  }

  // fraktor-added: an owner releases the lease, whether it holds it or not.
  action release: bool = {
    nondet owner = Set(contract::Owner1, contract::Owner2).oneOf()
    nondet waits = Set(true, false).oneOf()
    state' = released(state, owner, waits)
  }

  // fraktor-added: the coordinator takes the lease away, if anyone holds it.
  action revoke: bool = state' = revoked(state)

  // fraktor-added: next-state relation of the model.
  action step: bool = any { acquire, acquireWithCallback, release, revoke }

  // fraktor-added: negative control, the second owner gets the lease of the first one.
  action mutantStealsLease: bool = all {
    state.holder == contract::Owner1,
    state' = {
      ...state,
      holder: contract::Owner2,
      seen: contract::grants(state.seen, contract::Owner2, state.kept, true),
    },
  }

  // fraktor-added: next-state relation with `mutantStealsLease`.
  action mutantStealsLeaseStep: bool = any { acquire, mutantStealsLease }

  // fraktor-added: negative control, a holder that acquires again keeps its old callback.
  action mutantKeepsOldCallback: bool = all {
    state.holder == contract::Owner1,
    state.kept == contract::CallbackA,
    state' = { ...state, seen: contract::grants(state.seen, contract::Owner1, contract::CallbackB, true) },
  }

  // fraktor-added: next-state relation with `mutantKeepsOldCallback`.
  action mutantKeepsOldCallbackStep: bool = any { acquireWithCallback, mutantKeepsOldCallback }

  // fraktor-added: negative control, an owner that does not hold the lease frees it.
  action mutantForeignRelease: bool = all {
    state.holder == contract::Owner1,
    state' = { ...state, holder: contract::Nobody, seen: contract::releases(state.seen, contract::Owner2, true) },
  }

  // fraktor-added: next-state relation with `mutantForeignRelease`.
  action mutantForeignReleaseStep: bool = any { acquire, mutantForeignRelease }

  // fraktor-added: negative control, a released lease keeps the callback of its last holder.
  action mutantReleaseKeepsCallback: bool = all {
    state.holder == contract::Owner1,
    state.kept == contract::CallbackA,
    state' = { ...released(state, contract::Owner1, true), kept: contract::CallbackA },
  }

  // fraktor-added: next-state relation with `mutantReleaseKeepsCallback`.
  action mutantReleaseKeepsCallbackStep: bool = any { acquireWithCallback, mutantReleaseKeepsCallback }

  // fraktor-added: negative control, a loss that the holder does not hear of.
  action mutantSilentLoss: bool = all {
    state.kept == contract::CallbackA,
    state' = { ...revoked(state), seen: contract::loses(state.seen, contract::NoCallback) },
  }

  // fraktor-added: next-state relation with `mutantSilentLoss`.
  action mutantSilentLossStep: bool = any { acquireWithCallback, mutantSilentLoss }

  // fraktor-added: negative control, a holder that keeps the lease after its loss.
  action mutantLossKeepsHolder: bool = all {
    state.holder == contract::Owner1,
    state' = { ...revoked(state), holder: contract::Owner1 },
  }

  // fraktor-added: next-state relation with `mutantLossKeepsHolder`.
  action mutantLossKeepsHolderStep: bool = any { acquire, mutantLossKeepsHolder }

  // fraktor-added: negative control, an acquire that does nothing until its future is polled.
  action mutantWaitsForPoll: bool = all {
    state.holder == contract::Nobody,
    state' = { ...state, seen: contract::grants(state.seen, contract::Owner1, contract::NoCallback, false) },
  }

  // fraktor-added: next-state relation with `mutantWaitsForPoll`.
  action mutantWaitsForPollStep: bool = any { release, mutantWaitsForPoll }

  // fraktor-added: the coordinator keeps the callback that the holder has passed last, and no other.
  val keepsTheLastCallback: bool = and {
    state.kept == state.seen.watching,
    state.holder == contract::Nobody implies state.kept == contract::NoCallback,
  }

  // fraktor-added: entry point for bounded verification.
  val invariant: bool = and {
    contract::contractHolds(state.seen, state.holder),
    keepsTheLastCallback,
  }

  // fraktor-added: the second owner gets the lease only after the first one has released it.
  run releaseHandsOverTest = init
    .then(state' = acquired(state, contract::Owner1, contract::CallbackA, true))
    .then(state' = acquired(state, contract::Owner2, contract::NoCallback, true))
    .expect(state.seen.answer == contract::Refused and state.holder == contract::Owner1 and invariant)
    .then(state' = released(state, contract::Owner2, true))
    .expect(state.holder == contract::Owner1 and state.kept == contract::CallbackA and invariant)
    .then(state' = released(state, contract::Owner1, true))
    .then(state' = acquired(state, contract::Owner2, contract::NoCallback, true))
    .expect(state.seen.answer == contract::Granted and state.holder == contract::Owner2 and invariant)

  // fraktor-added: a loss calls the last callback once, and frees the lease.
  run lossCallsTheLastCallbackTest = init
    .then(state' = acquired(state, contract::Owner1, contract::CallbackA, true))
    .then(state' = acquired(state, contract::Owner1, contract::CallbackB, false))
    .expect(state.seen.answer == contract::Unread and state.kept == contract::CallbackB and invariant)
    .then(revoke).expect(state.seen.called == contract::CallbackB and state.seen.answer == contract::Lost and invariant)
    .then(revoke)
    .expect(state.seen.called == contract::NoCallback and state.seen.answer == contract::NobodyLost and invariant)
    .then(state' = acquired(state, contract::Owner2, contract::NoCallback, true))
    .expect(state.holder == contract::Owner2 and invariant)

  // fraktor-added: each negative control breaks the invariant.
  run mutantsBreakTheInvariantTest = init
    .then(state' = acquired(state, contract::Owner1, contract::NoCallback, true))
    .then(mutantStealsLease).expect(not(invariant))
    .then(init).then(state' = acquired(state, contract::Owner1, contract::CallbackA, true))
    .then(mutantKeepsOldCallback).expect(not(invariant))
    .then(init).then(state' = acquired(state, contract::Owner1, contract::NoCallback, true))
    .then(mutantForeignRelease).expect(not(invariant))
    .then(init).then(state' = acquired(state, contract::Owner1, contract::CallbackA, true))
    .then(mutantReleaseKeepsCallback).expect(not(invariant))
    .then(init).then(state' = acquired(state, contract::Owner1, contract::CallbackA, true))
    .then(mutantSilentLoss).expect(not(invariant))
    .then(init).then(state' = acquired(state, contract::Owner1, contract::NoCallback, true))
    .then(mutantLossKeepsHolder).expect(not(invariant))
    .then(init).then(mutantWaitsForPoll).expect(not(invariant))
}
