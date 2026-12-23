-- SPDX-License-Identifier: Apache-2.0
import SignalPolicy.Funs

open Aeneas Aeneas.Std Result
namespace signal_policy_domain

theorem signal_cancel_rejected (named review isolated : Bool) (h : named = true ∨ review = true) :
    signal_allowed named review true isolated = ok false := by
  cases named <;> cases review <;> simp_all [signal_allowed]

theorem signal_shared_rejected (named review cancel : Bool) (h : named = true ∨ review = true) :
    signal_allowed named review cancel false = ok false := by
  cases named <;> cases review <;> cases cancel <;> simp_all [signal_allowed]

end signal_policy_domain
