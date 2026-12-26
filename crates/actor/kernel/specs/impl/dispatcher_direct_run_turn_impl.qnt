// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// Copyright (c) 2026 fraktor-rs contributors
//
// The part of the proof by induction of the direct run (#2480) for the thread of
// the executor that runs a box: its start, its end, and an actor that stops.
//
// The steps, the rules and the Pekko sources are those of
// `dispatcher_direct_run_steps` in dispatcher_direct_run_impl.qnt, and none is
// repeated here. That file names the parts of the proof.

// The state of the model beside its contract.
module dispatcher_direct_run_turn_model {
  import dispatcher_direct_run_steps.* from "./dispatcher_direct_run_impl"
  import direct_run_rules as contract from "../interface/system_termination_contract"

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
module dispatcher_direct_run_turn_impl {
  import dispatcher_direct_run_steps.* from "./dispatcher_direct_run_impl"
  import dispatcher_direct_run_turn_model.*

  action init = startOf(observedAt)
  action step = stepOf(s, applyState)

  // The run of the second message stops the actor.
  run stopsInSecondRunTest = startWith("none", ALL)
    .then(applyState(sent(s, 1, "a"))).then(applyState(sent(s, 2, "a")))
    .then(applyState(submitted(s, 1))).then(applyState(accepted(s, 1)))
    .then(applyState(ranBox(s, 11, ("a", 1)))).then(applyState(finished(s, 11))).then(applyState(accepted(s, 11)))
    .then(applyState(ranBox(s, 12, ("a", 2)))).expect(keptByEachStep and s.pc.get(12) == "running")
    .then(applyState(stoppedInRun(s, 12))).expect(keptByEachStep and quiet(s) and s.shares == 0)

  // Why the proof starts from no thread that runs a mailbox without its link. The
  // end of such a run would hand over a mailbox that knows no executor.
  run runWithoutLinkIsNoStartTest = {
    val taken = ranBox(accepted(submitted(sent(sent(start("none", ALL), 1, "a"), 2, "a"), 1), 1), 11, ("a", 1))
    val unlinkedRun = { ...taken, asked: taken.asked.set(11, "none") }
    observedAt(taken).expect(keptByEachStep)
      .then(observedAt(unlinkedRun)).expect(invariant and not(helpersKept(s)))
      .then(applyState(finished(s, 11))).expect(s.pc.get(11) == "hand" and not(handedMailboxIsLinked(s)))
  }
}

// Each step of `stepOfRun` from any state that keeps `keptByEachStep` leads to a
// state that keeps it.
module dispatcher_direct_run_turn_induction {
  import dispatcher_direct_run_steps.* from "./dispatcher_direct_run_impl"
  import dispatcher_direct_run_turn_model.*

  // Whether the state is still the freely chosen one.
  var isAnywhere: bool

  action init = all { anyStateKept(assumedAt), isAnywhere' = true }
  action step = all { isAnywhere, isAnywhere' = false, stepOfRun(s, applyState) }

  // The contract, which the chosen state keeps as well, and after the step
  // `keptByEachStep`: `isAnywhere or keptByEachStep`, in the form that Apalache
  // splits into the parts of the invariant.
  val inductive = and {
    contractKept,
    (if (isAnywhere) Set() else Set(true)).forall(_ => keptByEachStep),
  }
}

// Replays for the run-turn steps, sharing `dispatcher_direct_run_replay`.
module dispatcher_direct_run_turn_replay {
  import dispatcher_direct_run_steps.* from "./dispatcher_direct_run_impl"
  import dispatcher_direct_run_model.* from "./dispatcher_direct_run_impl"
  import dispatcher_direct_run_replay.* from "./dispatcher_direct_run_impl"

  // The run of the second message stops the actor.
  run stopsInSecondRunTest =
    begin("none").then(rSend(1, "a")).then(rSend(2, "a"))
      .then(rSubmit(1)).then(rAccept(1))
      .then(rRunBox(11, ("a", 1))).then(rFinish(11)).then(rAccept(11))
      .then(rRunBox(11, ("a", 2))).expect(invariant and s.pc.get(11) == "running")
      .then(rStopInRun(11)).expect(invariant and quiet(s) and s.shares == 0)
}
