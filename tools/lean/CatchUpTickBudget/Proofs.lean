import CatchUpTickBudget.Funs

/-! Proofs of `CatchUpTurn::plan` and `CatchUpTickBudget::{new, turn}`
(`crates/fraktor-actor-kernel-domain/src/actor/`, #1710), extracted by Aeneas into
`CatchUpTickBudget.Funs`, against the Spec translated from
`crates/fraktor-actor/specs/scheduler_catch_up.qnt`:

| `scheduler_catch_up.qnt` | theorem |
|---|---|
| `turnTicks`, `turnMore` with a budget | `turn_refines` |
| `withinBudget` (a budgeted turn steps at most the budget) | `plan_within_budget` |
| `turnTicks`, `turnMore` with `budget` 0 (no budget: every tick, nothing left) | `plan_none_steps_every_tick` |
| `turnMore` (more remains only for a budget the ticks behind exceed) | `plan_more_remains_iff` |
| a budget of 0 is no budget | `new_is_some_iff_positive` |
| repeated turns reach the clock (`budgetStopsAndTheNextTurnGoesOnTest`) | `run_reaches_the_clock` |

Informal argument: `turn` branches once on `behind > max_ticks`, so each branch is the Spec's
branch read through `val`, and `plan` either calls `turn` or answers every tick behind. The
bounds follow from the two branches. `run_reaches_the_clock` inducts on the number of turns: a
turn that leaves ticks behind steps the whole budget, and the remaining turns cover the rest.
-/

namespace CatchUpTickBudget.Spec

/-- `turnTicks` in `scheduler_catch_up.qnt` for a positive budget. -/
def turnTicks (budget behind : Nat) : Nat :=
  if budget < behind then budget else behind

/-- `turnMore` in `scheduler_catch_up.qnt` for a positive budget. -/
def turnMore (budget behind : Nat) : Bool :=
  decide (budget < behind)

/-- At most `fuel` turns from `behind` ticks behind on a clock that does not move: the ticks
stepped in all and the turns taken. -/
def run (budget : Nat) : Nat → Nat → Nat × Nat
  | 0, _ => (0, 0)
  | fuel + 1, behind =>
    if turnMore budget behind then
      ((run budget fuel (behind - turnTicks budget behind)).1 + turnTicks budget behind,
        (run budget fuel (behind - turnTicks budget behind)).2 + 1)
    else (turnTicks budget behind, 1)

end CatchUpTickBudget.Spec

namespace CatchUpTickBudget.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_kernel_domain CatchUpTickBudget.Spec

/-- `CatchUpTickBudget::new` answers a budget exactly for a positive tick count. -/
theorem new_is_some_iff_positive (max_ticks : Std.U64) :
    actor.catch_up_tick_budget.CatchUpTickBudget.new max_ticks ⦃ r =>
      r.isSome = true ↔ 0 < max_ticks.val ⦄ := by
  unfold actor.catch_up_tick_budget.CatchUpTickBudget.new
  split <;> simp [WP.spec_ok] <;> scalar_tac

/-- `CatchUpTickBudget::turn` plans the Spec's turn. -/
theorem turn_refines (budget : actor.catch_up_tick_budget.CatchUpTickBudget) (behind : Std.U64) :
    actor.catch_up_tick_budget.CatchUpTickBudget.turn budget behind ⦃ t =>
      t.ticks.val = turnTicks budget.max_ticks.val behind.val ∧
      t.more_remains = turnMore budget.max_ticks.val behind.val ⦄ := by
  unfold actor.catch_up_tick_budget.CatchUpTickBudget.turn actor.catch_up_turn.CatchUpTurn.new
    turnTicks turnMore
  by_cases h : budget.max_ticks.val < behind.val
  · have hgt : behind > budget.max_ticks := by scalar_tac
    simp [hgt, h, WP.spec_ok]
  · have hgt : ¬ behind > budget.max_ticks := by scalar_tac
    simp [hgt, h, WP.spec_ok]

/-- A budgeted turn never steps more than the budget. -/
theorem plan_within_budget (budget : actor.catch_up_tick_budget.CatchUpTickBudget) (behind : Std.U64) :
    actor.catch_up_turn.CatchUpTurn.plan (some budget) behind ⦃ t =>
      t.ticks.val ≤ budget.max_ticks.val ⦄ := by
  simp only [actor.catch_up_turn.CatchUpTurn.plan]
  apply WP.spec_mono (turn_refines budget behind)
  intro t ht
  rw [ht.1]
  unfold turnTicks
  split
  · exact Nat.le_refl _
  · exact Nat.le_of_not_lt (by assumption)

/-- Without a budget a turn steps every tick behind and leaves nothing for a later turn. -/
theorem plan_none_steps_every_tick (behind : Std.U64) :
    actor.catch_up_turn.CatchUpTurn.plan none behind ⦃ t =>
      t.ticks = behind ∧ t.more_remains = false ⦄ := by
  simp [actor.catch_up_turn.CatchUpTurn.plan, actor.catch_up_turn.CatchUpTurn.new, WP.spec_ok]

/-- More remains exactly when a budget is set and the ticks behind exceed it. -/
theorem plan_more_remains_iff (budget : Option actor.catch_up_tick_budget.CatchUpTickBudget)
    (behind : Std.U64) :
    actor.catch_up_turn.CatchUpTurn.plan budget behind ⦃ t =>
      t.more_remains = true ↔ ∃ b, budget = some b ∧ b.max_ticks.val < behind.val ⦄ := by
  cases budget with
  | none =>
    simp [actor.catch_up_turn.CatchUpTurn.plan, actor.catch_up_turn.CatchUpTurn.new, WP.spec_ok]
  | some b =>
    simp only [actor.catch_up_turn.CatchUpTurn.plan]
    apply WP.spec_mono (turn_refines b behind)
    intro t ht
    rw [ht.2]
    simp [turnMore]

/-- Turns on a clock that does not move reach it: from at most `(n + 1) * budget` ticks behind,
`n + 1` turns step every tick. -/
theorem run_reaches_the_clock (budget : Nat) :
    ∀ n behind, behind ≤ (n + 1) * budget → (run budget (n + 1) behind).1 = behind := by
  intro n
  induction n with
  | zero =>
    intro behind h
    have hle : behind ≤ budget := by simpa using h
    have hnlt : ¬ budget < behind := Nat.not_lt.mpr hle
    unfold run
    simp [turnMore, turnTicks, hnlt]
  | succ n ih =>
    intro behind h
    by_cases hlt : budget < behind
    · have hsum : behind ≤ (n + 1) * budget + budget := by
        rw [Nat.add_mul, Nat.one_mul] at h
        exact h
      have hrest : behind - budget ≤ (n + 1) * budget := Nat.sub_le_iff_le_add.mpr hsum
      unfold run
      simp [turnMore, turnTicks, hlt]
      rw [ih (behind - budget) hrest]
      exact Nat.sub_add_cancel (Nat.le_of_lt hlt)
    · unfold run
      simp [turnMore, turnTicks, hlt]

end CatchUpTickBudget.Proofs
