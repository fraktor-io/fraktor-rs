// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// Copyright (c) 2026 fraktor-rs contributors
//
// The part of the proof by induction of the direct run (#2480) for the hand-over
// that an executor refuses, and for the close of a mailbox.
//
// The steps, the rules and the Pekko sources are those of
// `dispatcher_direct_run_steps` in dispatcher_direct_run_impl.qnt, and none is
// repeated here. That file names the parts of the proof.

// The state of the model beside its contract.
module dispatcher_direct_run_refusal_model {
  import dispatcher_direct_run_steps.* from "./dispatcher_direct_run_impl"
  import direct_run_rules as contract from "../../../bundle/specs/interface/system_termination_contract"

  var s: State
  var seen: contract::Contract

  pure def observeContract(c: contract::Contract, t: State): contract::Contract =
    contract::observe(
      c,
      oneRunPerMailbox(t) and oneRunner(t),
      sharesBalanced(t),
      closedKeepsNothing(t),
      refusalTakesItsOwn(t),
    )

  // A state that the contract observes as its first one.
  action observedAt(t: State): bool = all { s' = t, seen' = observeContract(contract::fresh, t) }

  action startWith(mode: str, scope: Scope): bool = observedAt(start(mode, scope))

  // The chosen state of the proof, which has kept the contract so far.
  action assumedAt(t: State): bool = all { s' = t, seen' = contract::fresh }

  // The name keeps the solver from working the state out once for each use.
  action applyState(t: State): bool = {
    val after = t
    all { s' = after, seen' = observeContract(seen, after) }
  }

  invariant contractKept = contract::contractHolds(seen)
  val invariant = and { contractKept, rulesKept(s) }
  val keptByEachStep = and { invariant, helpersKept(s) }
}

// The model from its first state, which `quint run` walks through.
module dispatcher_direct_run_refusal_impl {
  import dispatcher_direct_run_steps.* from "./dispatcher_direct_run_impl"
  import dispatcher_direct_run_refusal_model.*

  action init = startOf(observedAt)
  action step = stepOf(s, applyState)

  // An executor refuses the run twice while the mailbox closes in between.
  run refusedAfterCloseTest = startWith("none", ALL)
    .then(applyState(sent(s, 1, "a"))).then(applyState(submitted(s, 1))).then(applyState(refusedOnce(s, 1)))
    .then(applyState(closedMailbox(s, "a"))).then(applyState(refusedTwice(s, 1)))
    .expect(keptByEachStep and quiet(s) and s.shares == 0 and s.closed.get("a"))
}

// Each step of `stepOfRefusal` from any state that keeps `keptByEachStep` leads to a
// state that keeps it.
module dispatcher_direct_run_refusal_induction {
  import dispatcher_direct_run_steps.* from "./dispatcher_direct_run_impl"
  import dispatcher_direct_run_refusal_model.*

  // Whether the state is still the freely chosen one.
  var isAnywhere: bool

  action init = all { anyStateKept(assumedAt), isAnywhere' = true }
  action step = all { isAnywhere, isAnywhere' = false, stepOfRefusal(s, applyState) }

  // The contract, which the chosen state keeps as well, and after the step
  // `keptByEachStep`: `isAnywhere or keptByEachStep`, in the form that Apalache
  // splits into the parts of the invariant.
  val inductive = and {
    contractKept,
    (if (isAnywhere) Set() else Set(true)).forall(_ => keptByEachStep),
  }
}

// Replays for the refusal and close steps, sharing `dispatcher_direct_run_replay`.
module dispatcher_direct_run_refusal_replay {
  import dispatcher_direct_run_steps.* from "./dispatcher_direct_run_impl"
  import dispatcher_direct_run_model.* from "./dispatcher_direct_run_impl"
  import dispatcher_direct_run_replay.* from "./dispatcher_direct_run_impl"

  // An executor refuses the run twice while the mailbox closes in between.
  run refusedAfterCloseTest =
    begin("none").then(rSend(1, "a")).then(rSubmit(1)).then(rRefuse(1))
      .then(rClose(2, "a")).then(rRefuseAgain(1))
      .expect(invariant and quiet(s) and s.shares == 0 and s.closed.get("a"))
}
