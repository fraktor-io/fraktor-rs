import StreamDomain.Funs

/-
What `limitWeighted` has left to spend, proved for every limit, every cost, every outcome of a supervision strategy
and every sequence of elements, failures of the cost function included.

| Theorem | Quint spec | Quint invariant / action / operator |
|---|---|---|
| `budget_starts_with_the_limit` | `crates/stream/kernel/specs/interface/limit_weighted_contract.qnt` | `initialOf`, `GotLimitFailure(s.max)` |
| `spend_subtracts_as_long` | `crates/stream/kernel/specs/interface/limit_weighted_contract.qnt` | `minus`, `pushed` |
| `only_restart_gives_the_budget_back` | `crates/stream/kernel/specs/interface/limit_weighted_contract.qnt` | `failed` |
| `budget_is_the_limit_without_the_costs` | `crates/stream/kernel/specs/interface/limit_weighted_contract.qnt` | `theBudgetPaysForWhatPassed` |
| `element_passes_iff_the_costs_fit` | `crates/stream/kernel/specs/interface/limit_weighted_contract.qnt` | `onlyAnOverdraftReachesTheLimit` |
-/

namespace StreamDomain.Proofs

open Aeneas Aeneas.Std Result fraktor_stream_domain

abbrev LimitBudget := operators.limit_budget.LimitBudget
abbrev Outcome := supervision.supervision_outcome.SupervisionOutcome

/- Informal: `left` starts as `n` (`Ops.scala:863`), and the exception carries `n` (`Ops.scala:869`), not what is
left. -/
theorem budget_starts_with_the_limit (n : I64) :
    ∃ b, operators.limit_budget.LimitBudget.new n = ok b ∧ b.left = n ∧
      operators.limit_budget.LimitBudget.impl.max b = ok n := by
  refine ⟨_, rfl, rfl, rfl⟩

/- Informal: `left -= costFn(elem)` is the subtraction of two `Long` values, so the budget is the difference modulo
`2^64`, and the element is pushed exactly when `left >= 0` (`Ops.scala:868-869`). It never fails, and it does not
touch the limit. -/
theorem spend_subtracts_as_long (b : LimitBudget) (cost : I64) :
    ∃ passes after, operators.limit_budget.LimitBudget.spend b cost = ok (passes, after) ∧
      after.max = b.max ∧ after.left.val = Int.bmod (b.left.val - cost.val) (2 ^ 64) ∧
      (passes = true ↔ 0 ≤ Int.bmod (b.left.val - cost.val) (2 ^ 64)) := by
  have h : (core.num.I64.wrapping_sub b.left cost).val = Int.bmod (b.left.val - cost.val) (2 ^ 64) := by
    simp [core.num.I64.wrapping_sub_val_eq]
  refine ⟨decide (core.num.I64.wrapping_sub b.left cost ≥ 0#i64),
    { max := b.max, left := core.num.I64.wrapping_sub b.left cost },
    by simp [operators.limit_budget.LimitBudget.spend, lift], rfl, h, ?_⟩
  rw [← h, decide_eq_true_iff]
  constructor <;> intro <;> scalar_tac

/- Informal: `Restart` sets `left` to `n`, `Resume` and `Stop` leave it as it is (`Ops.scala:871-877`). -/
theorem only_restart_gives_the_budget_back (b : LimitBudget) (outcome : Outcome) :
    operators.limit_budget.LimitBudget.after_failure b outcome =
      ok (match outcome with
        | .ResetAndPull => { b with left := b.max }
        | .DropAndPull | .FailStage => b) := by
  cases outcome <;> simp [operators.limit_budget.LimitBudget.after_failure]

/-- What one element does to the budget. The element is its cost, or `none` when the cost function fails. -/
def charged (outcome : Outcome) (b : LimitBudget) : Option I64 → Result LimitBudget
  | none => operators.limit_budget.LimitBudget.after_failure b outcome
  | some cost => do
    let (_, after) ← operators.limit_budget.LimitBudget.spend b cost
    ok after

/-- The costs of `elements` on top of `spent`, as an unbounded sum. A failure under `Restart` forgets them. -/
def costsAfter (outcome : Outcome) (spent : Int) (elements : List (Option I64)) : Int :=
  elements.foldl (fun spent element => match element, outcome with
    | none, .ResetAndPull => 0
    | none, .DropAndPull | none, .FailStage => spent
    | some cost, _ => spent + cost.val) spent

/- Informal: by induction over the elements. `left` is a `Long` that starts as `n` and loses every cost
(`Ops.scala:863-868`), so it is `n` minus the costs since the last restart, modulo `2^64`. -/
theorem budget_is_the_limit_without_the_costs (outcome : Outcome) (elements : List (Option I64)) (b : LimitBudget)
    (spent : Int) (h : b.left.val = Int.bmod (b.max.val - spent) (2 ^ 64)) :
    ∃ after, elements.foldlM (charged outcome) b = ok after ∧ after.max = b.max ∧
      after.left.val = Int.bmod (b.max.val - costsAfter outcome spent elements) (2 ^ 64) := by
  induction elements generalizing b spent with
  | nil => exact ⟨b, rfl, rfl, h⟩
  | cons element rest ih =>
    rw [List.foldlM_cons]
    cases element with
    | none =>
      simp only [charged, only_restart_gives_the_budget_back, bind_tc_ok]
      cases outcome with
      | ResetAndPull =>
        have full : b.max.val = Int.bmod (b.max.val - 0) (2 ^ 64) := by
          rw [Int.sub_zero, Int.bmod_eq_of_le (by scalar_tac) (by scalar_tac)]
        simpa [costsAfter] using ih { b with left := b.max } 0 full
      | DropAndPull => simpa [costsAfter] using ih b spent h
      | FailStage => simpa [costsAfter] using ih b spent h
    | some cost =>
      obtain ⟨passes, next, hs, hm, hl, _⟩ := spend_subtracts_as_long b cost
      have hn : next.left.val = Int.bmod (next.max.val - (spent + cost.val)) (2 ^ 64) := by
        rw [hl, h, hm, Int.bmod_sub_bmod, Int.sub_sub]
      obtain ⟨after, hf, hmax, hleft⟩ := ih next (spent + cost.val) hn
      refine ⟨after, ?_, hmax.trans hm, ?_⟩
      · simpa [charged, hs] using hf
      · simpa [costsAfter, hm] using hleft

/- Informal: behind any elements an element passes exactly when `n` minus its cost and the costs since the last
restart is not negative as a `Long` (`Ops.scala:863-876`). -/
theorem element_passes_iff_the_costs_fit (outcome : Outcome) (n cost : I64) (elements : List (Option I64)) :
    ∃ start before passes after, operators.limit_budget.LimitBudget.new n = ok start ∧
      elements.foldlM (charged outcome) start = ok before ∧
      operators.limit_budget.LimitBudget.spend before cost = ok (passes, after) ∧
      (passes = true ↔ 0 ≤ Int.bmod (n.val - (costsAfter outcome 0 elements + cost.val)) (2 ^ 64)) := by
  have full : n.val = Int.bmod (n.val - 0) (2 ^ 64) := by
    rw [Int.sub_zero, Int.bmod_eq_of_le (by scalar_tac) (by scalar_tac)]
  obtain ⟨before, hf, _, hl⟩ := budget_is_the_limit_without_the_costs outcome elements { max := n, left := n } 0 full
  obtain ⟨passes, after, hs, _, _, hp⟩ := spend_subtracts_as_long before cost
  refine ⟨_, before, passes, after, rfl, hf, hs, ?_⟩
  rw [hp, hl, Int.bmod_sub_bmod, Int.sub_sub]

end StreamDomain.Proofs
