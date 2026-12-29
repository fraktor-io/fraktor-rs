-- SPDX-License-Identifier: Apache-2.0
module

public import Quint

quint_module "../../crates/actor-testkit/bundle/specs/interface/dead_letter_warning_subscription_contract.qnt"
  (main := dead_letter_warning_subscription)
  (invariants := [subscriptionInvariant])

#gen_steps

theorem subscriptionInvariant_holds : holds% subscriptionInvariant := by
  intro th st hr
  apply reachable_induction
  · intro _ s _ h0
    cases h0
    dsimp +instances only [subscriptionInvariant, FieldRepresentation.get, getFrom, id]
    grind
  · intro _ s s' _ hp hs
    cases hs <;> dsimp +instances only [subscriptionInvariant, FieldRepresentation.get, getFrom, id] at hp ⊢ <;> grind
  · exact hr

end dead_letter_warning_subscription
