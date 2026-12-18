-- SPDX-License-Identifier: Apache-2.0
import LedgerScalaCases.Funs

open Aeneas Aeneas.Std Result
open ledger_scala_cases_domain

namespace LedgerScalaCases

/-- A pass over an input of `chars` characters, bounded by `k` examinations per character, may
make `steps` examinations exactly when `steps ≤ k * chars + (k - 1)`: `k` per character, rounded
down to whole groups of `k`. The triple-quote pass and the declaration scan both ask this after
every examination, with the bound the CLI was given (8 for the ledger). -/
theorem within_bound_spec (steps chars k : Std.Usize) (hk : 0 < k.val) :
    bound.within_bound steps chars k = ok (decide (steps.val ≤ k.val * chars.val + (k.val - 1))) := by
  obtain ⟨q, hq, hval⟩ := UScalar.div_spec steps (Nat.pos_iff_ne_zero.mp hk)
  have hq_val : q.val = steps.val / k.val := hval
  have key : q ≤ chars ↔ steps.val ≤ k.val * chars.val + (k.val - 1) := by
    show q.val ≤ chars.val ↔ _
    rw [hq_val]
    exact Nat.div_le_iff_le_mul_add_pred hk
  unfold bound.within_bound
  rw [hq]
  simp only [bind_tc_ok, bind_ok]
  exact congrArg ok (decide_eq_decide.mpr key)

end LedgerScalaCases
