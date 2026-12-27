// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
// spec-version: 0.2.0
//
// Callbacks that end or begin to block during a look, and the look itself up to its last queue: one part of the
// proof by induction for `std_fork_join_handover_impl`, whose header lists all parts. The model, its actions, and
// its rules stand there. `init` is any arrangement that keeps the rules, apart from those that every action here
// refuses, and one step from it keeps them (#3212).
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/dispatch/ForkJoinExecutorConfigurator.scala:39-72
// spec: actor-tests/src/test/scala/org/apache/pekko/dispatch/ForkJoinPoolStarvationSpec.scala:60-80
// Differences: those of `std_fork_join_handover_impl`.
module std_fork_join_handover_callback_in_look_impl {
  import std_fork_join_handover_rules as contract from "../boundary/std_fork_join_handover_rules"
  import std_fork_join_handover_impl as model from "./std_fork_join_handover_impl"

  // fraktor-added: any arrangement in which an action of this part may be taken.
  action init: bool = model::arrangeLook(model::become)

  // fraktor-added: the actions of this part.
  action step: bool = {
    nondet w = model::WORKERS.oneOf()
    any {
      model::callbackStep(model::state, w, model::become),
      model::visitStep(model::state, w, model::become),
    }
  }

  // fraktor-added: the invariant of the model.
  val invariant: bool = and {
    contract::contractHolds(model::state.seen, model::sightOf(model::state)),
    model::rulesKept(model::state),
  }
}
