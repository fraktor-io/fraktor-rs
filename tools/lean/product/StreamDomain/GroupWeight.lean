import StreamDomain.Funs

/-
The weight count of `groupedWeighted`, proved over the extracted `GroupWeight` for every minimum and every list of
weights, the negative ones and the bounds of `i64` included.

Apache Pekko v2.0.0: `Ops.scala:800` refuses a minimum that is not positive, lines 813-830 weigh an element. The
model below counts the gathered weight up from zero over the integers, while the Rust code, as Pekko, counts the
missing weight down in 64 bits.

| Theorem | Quint spec | Quint invariant / action / operator |
|---|---|---|
| `a_group_starts_iff_the_minimum_is_positive` | `crates/stream/kernel/specs/interface/grouped_weighted_contract.qnt` | `built`, `onlyAPositiveMinimumIsTaken` |
| `a_weight_is_refused_iff_negative` | `crates/stream/kernel/specs/interface/grouped_weighted_contract.qnt` | `gave`, `aNegativeWeightFailsTheStage` |
| `an_element_is_answered_by_the_gathered_weight` | `crates/stream/kernel/specs/interface/grouped_weighted_contract.qnt` | `gave`, `weightOf` |
| `the_elements_are_grouped_as_specified` | `crates/stream/kernel/specs/interface/grouped_weighted_contract.qnt` | `gave`, `everyGroupIsFull`, `theOpenGroupIsLight` |
-/

namespace StreamDomain.Proofs.GroupWeight

open Aeneas Aeneas.Std Result fraktor_stream_domain

abbrev Weight := buffering.group_weight.GroupWeight
abbrev Step := buffering.group_step.GroupStep

/-- `gathered` is the weight of the open group, which is lighter than the minimum. -/
def Holds (g : Weight) (minimum gathered : Int) : Prop :=
  g.minimum.val = minimum ∧ g.left.val = minimum - gathered ∧ 0 ≤ gathered ∧ gathered < minimum

/- Informal: a minimum is taken exactly when it is positive, and the first group is empty (`Ops.scala:800,811`). -/
theorem a_group_starts_iff_the_minimum_is_positive (minimum : Std.I64) :
    ∃ made, buffering.group_weight.GroupWeight.new minimum = ok made ∧
      (made = none ↔ minimum.val ≤ 0) ∧ ∀ g, made = some g → Holds g minimum.val 0 := by
  unfold buffering.group_weight.GroupWeight.new
  by_cases positive : minimum > 0#i64
  · refine ⟨some ⟨minimum, minimum⟩, by simp [positive], ?_, ?_⟩
    · simp only [reduceCtorEq, false_iff]
      scalar_tac
    · intro g same
      cases same
      exact ⟨rfl, by simp, Int.le_refl 0, by scalar_tac⟩
  · exact ⟨none, by simp [positive], by simp only [true_iff]; scalar_tac, by simp⟩

/- Informal: whatever the count is, a weight is refused exactly when it is negative, and then the count stays
(`Ops.scala:816-817`). -/
theorem a_weight_is_refused_iff_negative (g : Weight) (weight : Std.I64) :
    ∃ after step, buffering.group_weight.GroupWeight.add g weight = ok (after, step) ∧
      (step = .Refuse ↔ weight.val < 0) ∧ (step = .Refuse → after = g) := by
  unfold buffering.group_weight.GroupWeight.add
  by_cases negative : weight < 0#i64
  · exact ⟨g, .Refuse, by simp [negative], by simp only [true_iff]; scalar_tac, fun _ => rfl⟩
  · have fine : ¬ weight.val < 0 := by scalar_tac
    generalize core.num.I64.wrapping_sub g.left weight = left
    by_cases full : left ≤ 0#i64
    · exact ⟨{ g with left := g.minimum }, .Emit, by simp [negative, lift]; scalar_tac, by simp [fine], by simp⟩
    · exact ⟨{ g with left := left }, .Keep, by simp [negative, lift]; scalar_tac, by simp [fine], by simp⟩

/- Informal: the group is emitted exactly when its weight with the new element reaches the minimum, and an empty group
follows. Otherwise the weight is added. The 64-bit subtraction never wraps (`Ops.scala:818-828`). -/
theorem an_element_is_answered_by_the_gathered_weight (g : Weight) (minimum gathered : Int) (weight : Std.I64)
    (holds : Holds g minimum gathered) (taken : 0 ≤ weight.val) :
    ∃ after step, buffering.group_weight.GroupWeight.add g weight = ok (after, step) ∧
      (if minimum ≤ gathered + weight.val then step = .Emit ∧ Holds after minimum 0
       else step = .Keep ∧ Holds after minimum (gathered + weight.val)) := by
  obtain ⟨least, missing, positive, light⟩ := holds
  have exact_sub : (core.num.I64.wrapping_sub g.left weight).val = g.left.val - weight.val := by
    rw [core.num.I64.wrapping_sub_val_eq]
    exact Int.bmod_eq_of_le (by scalar_tac) (by scalar_tac)
  have fine : ¬ weight < 0#i64 := by scalar_tac
  unfold buffering.group_weight.GroupWeight.add
  generalize core.num.I64.wrapping_sub g.left weight = left at exact_sub ⊢
  by_cases full : left ≤ 0#i64
  · have reached : minimum ≤ gathered + weight.val := by scalar_tac
    refine ⟨{ g with left := g.minimum }, .Emit, by simp [fine, lift]; scalar_tac, ?_⟩
    rw [ite_eq_left reached]
    exact ⟨rfl, least, by simp [least], Int.le_refl 0, by scalar_tac⟩
  · have short : ¬ minimum ≤ gathered + weight.val := by scalar_tac
    refine ⟨{ g with left := left }, .Keep, by simp [fine, lift]; scalar_tac, ?_⟩
    rw [ite_eq_right short]
    exact ⟨rfl, least, by scalar_tac, by scalar_tac, by scalar_tac⟩

/-- The answers of the Rust code to a list of weights, up to the first refusal, which ends the stage. -/
def walk (g : Weight) : List Std.I64 → Result (List Step)
  | [] => ok []
  | weight :: rest => do
    let (after, step) ← buffering.group_weight.GroupWeight.add g weight
    match step with
    | .Refuse => ok [.Refuse]
    | step => do
      let later ← walk after rest
      ok (step :: later)

/-- The answers that Pekko documents: a group is emitted once its elements weigh `minimum` or more together
(`Flow.scala:1842-1858`). -/
def answers (minimum gathered : Int) : List Std.I64 → List Step
  | [] => []
  | weight :: rest =>
    if weight.val < 0 then [.Refuse]
    else if minimum ≤ gathered + weight.val then .Emit :: answers minimum 0 rest
    else .Keep :: answers minimum (gathered + weight.val) rest

theorem walk_follows_the_gathered_weight (weights : List Std.I64) (g : Weight) (minimum gathered : Int)
    (holds : Holds g minimum gathered) : walk g weights = ok (answers minimum gathered weights) := by
  induction weights generalizing g gathered with
  | nil => rfl
  | cons weight rest ih =>
    by_cases negative : weight.val < 0
    · obtain ⟨after, step, done, refused, _⟩ := a_weight_is_refused_iff_negative g weight
      simp [walk, answers, done, refused.mpr negative, negative]
    · obtain ⟨after, step, done, outcome⟩ :=
        an_element_is_answered_by_the_gathered_weight g minimum gathered weight holds (Int.not_lt.mp negative)
      by_cases reached : minimum ≤ gathered + weight.val
      · rw [ite_eq_left reached] at outcome
        obtain ⟨rfl, next⟩ := outcome
        simp [walk, answers, done, negative, reached, ih after 0 next]
      · rw [ite_eq_right reached] at outcome
        obtain ⟨rfl, next⟩ := outcome
        simp [walk, answers, done, negative, reached, ih after _ next]

/- Informal: from any minimum, either nothing starts, because the minimum is not positive, or every list of weights gets
the documented answers. No call fails. -/
theorem the_elements_are_grouped_as_specified (minimum : Std.I64) (weights : List Std.I64) :
    ∃ made, buffering.group_weight.GroupWeight.new minimum = ok made ∧
      match made with
      | none => minimum.val ≤ 0
      | some g => 0 < minimum.val ∧ walk g weights = ok (answers minimum.val 0 weights) := by
  obtain ⟨made, done, refused, starts⟩ := a_group_starts_iff_the_minimum_is_positive minimum
  refine ⟨made, done, ?_⟩
  cases made with
  | none => exact refused.mp rfl
  | some g =>
    have holds := starts g rfl
    exact ⟨holds.2.2.2, walk_follows_the_gathered_weight weights g _ 0 holds⟩

end StreamDomain.Proofs.GroupWeight
