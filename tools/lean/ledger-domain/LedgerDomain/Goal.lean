/-
The goal completion of `rollup.py --goal`, folded over the members with the
generated `GoalTally.add`.
-/
import HeavyQueueGuard
import LedgerDomain.Funs
open Aeneas Aeneas.Std Result

namespace ledger_domain
open domain

/-- Aeneas has no lemma on `saturating_add`; this is the one fact the fold needs:
adding 1 never yields 0, because the sum saturates at `u32::MAX` instead of wrapping. -/
theorem saturating_add_one_ne_zero (x : U32) : (core.num.U32.saturating_add x 1#u32).val ≠ 0 := by
  have hx : x.val < 2 ^ 32 := by scalar_tac
  simp only [core.num.U32.saturating_add, UScalar.saturating_add, UScalar.val, BitVec.toNat_ofNat]
  simp only [UScalar.val] at hx
  simp [UScalarTy.numBits]
  scalar_tac

/- `add` counts the member, and counts it as pending unless it is done with a clean lineage. -/
@[step]
theorem add_spec (t : goal_tally.GoalTally) (d l : Bool) :
    goal_tally.GoalTally.add t d l ⦃ t' => t'.members.val ≠ 0
      ∧ (t'.pending.val = 0 ↔ t.pending.val = 0 ∧ d = true ∧ l = true) ⦄ := by
  unfold goal_tally.GoalTally.add
  have hm := saturating_add_one_ne_zero t.members
  have hp := saturating_add_one_ne_zero t.pending
  cases d <;> cases l <;> simp [lift, *]

/-- Adds the members in order, each as (`rollup.is_done`, lineage has no problem). -/
def goalFold : List (Bool × Bool) → goal_tally.GoalTally → Result goal_tally.GoalTally
  | [], t => ok t
  | (d, l) :: ms, t => do
    let t' ← goal_tally.GoalTally.add t d l
    goalFold ms t'

/- By induction on the members: each `add` keeps `members` away from 0, and keeps
`pending` at 0 only while every member so far is done with a clean lineage. -/
theorem fold_spec (ms : List (Bool × Bool)) (t : goal_tally.GoalTally) :
    goalFold ms t ⦃ t' => (t'.members.val = 0 ↔ t.members.val = 0 ∧ ms = [])
      ∧ (t'.pending.val = 0 ↔ t.pending.val = 0 ∧ ∀ m ∈ ms, m.1 = true ∧ m.2 = true) ⦄ := by
  induction ms generalizing t with
  | nil => simp [goalFold]
  | cons m ms ih =>
    obtain ⟨d, l⟩ := m
    unfold goalFold
    step with add_spec as ⟨t1, hm1, hp1⟩
    apply WP.spec_mono (ih t1)
    intro t' ⟨hm, hp⟩
    refine ⟨by simp [hm, hm1], ?_⟩
    rw [hp, hp1]
    simp only [List.mem_cons, forall_eq_or_imp]
    constructor
    · rintro ⟨⟨h0, hd, hl⟩, hrest⟩; exact ⟨h0, ⟨hd, hl⟩, hrest⟩
    · rintro ⟨h0, ⟨hd, hl⟩, hrest⟩; exact ⟨⟨h0, hd, hl⟩, hrest⟩

@[step]
theorem start_spec : goal_tally.GoalTally.start ⦃ t => t.members.val = 0 ∧ t.pending.val = 0 ⦄ := by
  unfold goal_tally.GoalTally.start
  simp

@[step]
theorem is_complete_spec (t : goal_tally.GoalTally) :
    goal_tally.GoalTally.is_complete t ⦃ b => (b = true ↔ t.members.val ≠ 0 ∧ t.pending.val = 0) ⦄ := by
  unfold goal_tally.GoalTally.is_complete
  split
  · simp only [WP.spec_ok, decide_eq_true_eq]
    constructor
    · intro h; exact ⟨by scalar_tac, by scalar_tac⟩
    · intro h; scalar_tac
  · simp only [WP.spec_ok, Bool.false_eq_true, false_iff, not_and]
    intro h; scalar_tac

/-- A goal is complete exactly when it has a member and every member is done
with a clean lineage. -/
theorem goal_complete_iff (ms : List (Bool × Bool)) :
    (do
      let s ← goal_tally.GoalTally.start
      let t ← goalFold ms s
      goal_tally.GoalTally.is_complete t)
    ⦃ b => (b = true ↔ ms ≠ [] ∧ ∀ m ∈ ms, m.1 = true ∧ m.2 = true) ⦄ := by
  step with start_spec as ⟨s, hs0, hp0⟩
  step with fold_spec as ⟨t, hm, hp⟩
  step with is_complete_spec as ⟨b, hb⟩
  rw [hb, ne_eq, hm, hp, hs0, hp0]
  simp

end ledger_domain
