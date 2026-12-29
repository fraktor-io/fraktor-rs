-- SPDX-License-Identifier: Apache-2.0
import ConfigInclude.Funs

/-! Formal proofs for `IncludeBudget` of `fraktor-config-domain::include` (#1019). The limits are those of
`docs/design/config-hocon-architecture.md`, section 3.3: depth and bytes never exceed their maxima, and entering then
leaving restores the depth. The theorems about one call hold for every budget, those about a load for every sequence
of calls. -/

open Aeneas Aeneas.Std Result

namespace fraktor_config_domain
open include.include_budget include.include_error

/-- `enter` opens a document exactly when the depth is below its maximum, and changes nothing otherwise. -/
@[step]
theorem include_enter_iff (budget : IncludeBudget) :
    IncludeBudget.enter budget ⦃ outcome after =>
      (outcome = .Ok () ↔ budget.depth.val < budget.max_depth.val) ∧
      (outcome = .Err .DepthExceeded ↔ budget.max_depth.val ≤ budget.depth.val) ∧
      after.depth.val = budget.depth.val + (if budget.depth.val < budget.max_depth.val then 1 else 0) ∧
      after.max_depth = budget.max_depth ∧ after.bytes = budget.bytes ∧ after.max_bytes = budget.max_bytes ⦄ := by
  unfold IncludeBudget.enter
  split
  · have : ¬ budget.depth.val < budget.max_depth.val := by scalar_tac
    simp [this]
    scalar_tac
  · have : budget.depth.val < budget.max_depth.val := by scalar_tac
    step as ⟨depth, hdepth⟩
    simp [this, hdepth]

/-- `leave` closes a document exactly when one is open, and changes nothing otherwise. -/
@[step]
theorem include_leave_iff (budget : IncludeBudget) :
    IncludeBudget.leave budget ⦃ outcome after =>
      (outcome = .Ok () ↔ 0 < budget.depth.val) ∧ (outcome = .Err .DepthUnderflow ↔ budget.depth.val = 0) ∧
      after.depth.val = budget.depth.val - 1 ∧
      after.max_depth = budget.max_depth ∧ after.bytes = budget.bytes ∧ after.max_bytes = budget.max_bytes ⦄ := by
  unfold IncludeBudget.leave
  split
  · rename_i h
    simp [h]
  · have : 0 < budget.depth.val := by scalar_tac
    step as ⟨depth, hdepth⟩
    simp [hdepth, this]
    scalar_tac

/-- `consume` takes the bytes exactly when the total stays at or below its maximum, and changes nothing otherwise.
The sum is the one of natural numbers, so no overflow hides an excess. -/
@[step]
theorem include_consume_iff (budget : IncludeBudget) (added : Std.U64) :
    IncludeBudget.consume budget added ⦃ outcome after =>
      (outcome = .Ok () ↔ budget.bytes.val + added.val ≤ budget.max_bytes.val) ∧
      (outcome = .Err .BytesExceeded ↔ budget.max_bytes.val < budget.bytes.val + added.val) ∧
      after.bytes.val =
        budget.bytes.val + (if budget.bytes.val + added.val ≤ budget.max_bytes.val then added.val else 0) ∧
      after.max_bytes = budget.max_bytes ∧ after.depth = budget.depth ∧ after.max_depth = budget.max_depth ⦄ := by
  unfold IncludeBudget.consume
  split
  · have : ¬ budget.bytes.val + added.val ≤ budget.max_bytes.val := by scalar_tac
    simp [this]
    scalar_tac
  · step as ⟨room, hroom⟩
    split
    · have : ¬ budget.bytes.val + added.val ≤ budget.max_bytes.val := by scalar_tac
      simp [this]
      scalar_tac
    · have : budget.bytes.val + added.val ≤ budget.max_bytes.val := by scalar_tac
      step as ⟨bytes, hbytes⟩
      simp [this, hbytes]

/-- One call on a budget. -/
inductive BudgetCall where
  | enter
  | leave
  | consume (added : Std.U64)

/-- What the call answers, and the budget after it. -/
def callBudget (budget : IncludeBudget) :
    BudgetCall → Result (core.result.Result Unit IncludeError × IncludeBudget)
  | .enter => IncludeBudget.enter budget
  | .leave => IncludeBudget.leave budget
  | .consume added => IncludeBudget.consume budget added

/-- The budget after the calls in their order, where the caller goes on after a rejected call. -/
def runBudget : List BudgetCall → IncludeBudget → Result IncludeBudget
  | [], budget => ok budget
  | call :: calls, budget => do
    let (_, after) ← callBudget budget call
    runBudget calls after

/-- The budget has these maxima and is within them. -/
private def Within (max_depth : Std.U32) (max_bytes : Std.U64) (budget : IncludeBudget) : Prop :=
  budget.max_depth = max_depth ∧ budget.max_bytes = max_bytes ∧
    budget.depth.val ≤ max_depth.val ∧ budget.bytes.val ≤ max_bytes.val

@[step]
private theorem call_within (budget : IncludeBudget) (call : BudgetCall) (max_depth : Std.U32) (max_bytes : Std.U64)
    (h : Within max_depth max_bytes budget) :
    callBudget budget call ⦃ _ after => Within max_depth max_bytes after ⦄ := by
  obtain ⟨rfl, rfl, hd, hb⟩ := h
  cases call <;> unfold callBudget <;> simp only
  · step as ⟨_, after, _, _, h1, h2, h3, h4⟩
    exact ⟨h2, h4, by split at h1 <;> scalar_tac, by rw [h3]; exact hb⟩
  · step as ⟨_, after, _, _, h1, h2, h3, h4⟩
    exact ⟨h2, h4, by scalar_tac, by rw [h3]; exact hb⟩
  · step as ⟨_, after, _, _, h1, h2, h3, h4⟩
    exact ⟨h4, h2, by rw [h3]; exact hd, by split at h1 <;> scalar_tac⟩

private theorem run_within (max_depth : Std.U32) (max_bytes : Std.U64) (calls : List BudgetCall) :
    (do let budget ← IncludeBudget.new max_depth max_bytes
        runBudget calls budget) ⦃ last => Within max_depth max_bytes last ⦄ := by
  have go : ∀ budget, Within max_depth max_bytes budget →
      runBudget calls budget ⦃ last => Within max_depth max_bytes last ⦄ := by
    induction calls with
    | nil => intro budget h; simpa [runBudget] using h
    | cons call calls ih =>
      intro budget h
      unfold runBudget
      step as ⟨_, after, hafter⟩
      exact ih after hafter
  unfold IncludeBudget.new
  simp only [bind_ok]
  exact go _ ⟨rfl, rfl, by simp, by simp⟩

/-- Whatever calls a load makes, its include depth never exceeds the configured maximum. -/
theorem include_depth_le_max (max_depth : Std.U32) (max_bytes : Std.U64) (calls : List BudgetCall) :
    (do let budget ← IncludeBudget.new max_depth max_bytes
        runBudget calls budget) ⦃ last => last.max_depth = max_depth ∧ last.depth.val ≤ max_depth.val ⦄ :=
  WP.spec_mono (run_within max_depth max_bytes calls) fun _ h => ⟨h.1, h.2.2.1⟩

/-- Whatever calls a load makes, its included bytes never exceed the configured maximum. -/
theorem include_bytes_le_max (max_depth : Std.U32) (max_bytes : Std.U64) (calls : List BudgetCall) :
    (do let budget ← IncludeBudget.new max_depth max_bytes
        runBudget calls budget) ⦃ last => last.max_bytes = max_bytes ∧ last.bytes.val ≤ max_bytes.val ⦄ :=
  WP.spec_mono (run_within max_depth max_bytes calls) fun _ h => ⟨h.2.1, h.2.2.2⟩

/-- For every budget: a document that was opened can be closed, and that gives back the budget before it. A document
that was not opened leaves the budget as it was. -/
theorem include_enter_leave_id (budget : IncludeBudget) :
    IncludeBudget.enter budget ⦃ outcome opened =>
      (outcome = .Ok () → IncludeBudget.leave opened ⦃ closed after => closed = .Ok () ∧ after = budget ⦄) ∧
      (outcome ≠ .Ok () → opened = budget) ⦄ := by
  unfold IncludeBudget.enter
  split
  · simp
  · step as ⟨depth, hdepth⟩
    simp only [forall_const, ne_eq, not_true_eq_false, IsEmpty.forall_iff, and_true]
    unfold IncludeBudget.leave
    simp only
    split
    · rename_i h
      scalar_tac
    · step as ⟨before, hbefore⟩
      have : before = budget.depth := by scalar_tac
      simp [this]

end fraktor_config_domain
