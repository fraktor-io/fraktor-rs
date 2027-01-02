-- SPDX-License-Identifier: Apache-2.0
import TypedActorContextTests.Funs
import TypedActorContextTests.Spec

/-! The decisions of `tools/xtask/check-domain/src/typed_actor_context_tests.rs` meet
`TypedActorContextTests.Spec` (#2039, #2164), for lists of every length. -/

namespace TypedActorContextTests.Proofs
open Aeneas Aeneas.Std Result check_domain.typed_actor_context_tests TypedActorContextTests.Spec

private theorem ok_of {α : Type} {m : Result α} {p : α → Prop} (h : m ⦃ p ⦄) :
    ∃ value, m = ok value ∧ p value := by
  cases m <;> simp_all

/-- Reads the item at `index` and moves on to the next one. -/
private theorem reads_next {α : Type} (items : Slice α) (index : Usize)
    (inside : index.val < items.val.length) :
    ∃ item next, Slice.index_usize items index = ok item ∧ index + 1#usize = ok next ∧
      next.val = index.val + 1 ∧ items.val.drop index.val = item :: items.val.drop next.val := by
  obtain ⟨item, reads, same⟩ := ok_of (Slice.index_usize_spec items index inside)
  obtain ⟨next, adds, after⟩ :=
    ok_of (Usize.add_spec (x := index) (y := 1#usize) (by scalar_tac))
  have after : next.val = index.val + 1 := by scalar_tac
  refine ⟨item, next, reads, adds, after, ?_⟩
  rw [List.drop_eq_getElem_cons inside, after]
  simp [same]

private theorem drop_start {α : Type} (items : List α) :
    items.drop (0#usize : Usize).val = items := by simp

/-! ### Tests -/

/-- The calls of a test count exactly when it runs on a real actor system in every build. -/
theorem real_path_test_iff (harness : Harness) (file : TestFile) (test : TestBody) :
    is_real_path_test harness file test = ok true ↔
      (∀ included, RunsIn included harness file test) ∧ IsOnRealSystem test := by
  obtain ⟨registered, harness_mentions⟩ := harness
  obtain ⟨manifest, harness, mentions⟩ := file
  obtain ⟨ignored, actor, behavior⟩ := test
  cases manifest <;> cases harness <;> cases registered <;> cases harness_mentions <;>
    cases mentions <;> cases ignored <;> cases actor <;> cases behavior <;>
    simp [is_real_path_test, RunsIn, IsBuiltIn, IsIn, IsOnRealSystem]

theorem real_path_test_total (harness : Harness) (file : TestFile) (test : TestBody) :
    ∃ counts, is_real_path_test harness file test = ok counts := by
  obtain ⟨registered, harness_mentions⟩ := harness
  obtain ⟨manifest, harness, mentions⟩ := file
  obtain ⟨ignored, actor, behavior⟩ := test
  cases manifest <;> cases harness <;> cases registered <;> cases harness_mentions <;>
    cases mentions <;> cases ignored <;> cases actor <;> cases behavior <;>
    simp [is_real_path_test]

/-! ### Methods -/

open Classical in
private theorem is_required_eq (point : EntryPoint) :
    is_required point.declared = ok (decide (NeedsTest point)) := by
  obtain ⟨declared, called⟩ := point
  cases declared <;> simp [is_required, NeedsTest]

open Classical in
private theorem is_missing_eq (point : EntryPoint) :
    is_missing point = ok (decide (Untested point)) := by
  simp only [is_missing, is_required_eq, bind_ok, Untested]
  by_cases needs : NeedsTest point <;> simp [needs]

/-- The methods that the check names are those that need a test and have none. -/
theorem is_missing_iff (point : EntryPoint) : is_missing point = ok true ↔ Untested point := by
  simp [is_missing_eq]

open Classical in
private theorem verdict_loop_counts (points : Slice EntryPoint) (required missing index : Usize)
    (few : required.val ≤ index.val) (fewer : missing.val ≤ index.val) :
    ∃ all untested, verdict_loop points required missing index = ok (all, untested) ∧
      all.val = required.val + (points.val.drop index.val).countP (NeedsTest ·) ∧
      untested.val = missing.val + (points.val.drop index.val).countP (Untested ·) := by
  unfold verdict_loop
  by_cases more : index.val < points.val.length
  · have inside : index < Slice.len points := by scalar_tac
    obtain ⟨point, next, reads, adds, after, splits⟩ := reads_next points index more
    obtain ⟨required', adds_required, after_required⟩ :=
      ok_of (Usize.add_spec (x := required) (y := 1#usize) (by scalar_tac))
    obtain ⟨missing', adds_missing, after_missing⟩ :=
      ok_of (Usize.add_spec (x := missing) (y := 1#usize) (by scalar_tac))
    simp only [inside, ite_true, reads, bind_ok, adds, splits, is_required_eq, is_missing_eq,
      List.countP_cons, adds_required, adds_missing]
    by_cases needs : NeedsTest point <;> by_cases untested : Untested point
    · obtain ⟨a, b, counts, ha, hb⟩ :=
        verdict_loop_counts points required' missing' next (by scalar_tac) (by scalar_tac)
      refine ⟨a, b, by simpa [needs, untested] using counts, ?_, ?_⟩ <;> simp [needs, untested] <;>
        scalar_tac
    · obtain ⟨a, b, counts, ha, hb⟩ :=
        verdict_loop_counts points required' missing next (by scalar_tac) (by scalar_tac)
      refine ⟨a, b, by simpa [needs, untested] using counts, ?_, ?_⟩ <;> simp [needs, untested] <;>
        scalar_tac
    · exact absurd untested.1 needs
    · obtain ⟨a, b, counts, ha, hb⟩ :=
        verdict_loop_counts points required missing next (by scalar_tac) (by scalar_tac)
      refine ⟨a, b, by simpa [needs, untested] using counts, ?_, ?_⟩ <;> simp [needs, untested] <;>
        scalar_tac
  · have outside : ¬ index < Slice.len points := by scalar_tac
    have rest : points.val.drop index.val = [] := List.drop_eq_nil_of_le (not_lt.mp more)
    exact ⟨required, missing, by simp [outside], by simp [rest], by simp [rest]⟩
termination_by points.val.length - index.val
decreasing_by all_goals scalar_tac

open Classical in
private theorem verdict_counts (points : Slice EntryPoint) :
    ∃ all untested : Usize, verdict points =
        ok (if all.val = 0 then .NoEntryPoint
          else if untested.val = 0 then .Covered all else .Missing all untested) ∧
      all.val = points.val.countP (NeedsTest ·) ∧ untested.val = points.val.countP (Untested ·) := by
  obtain ⟨all, untested, counts, ha, hb⟩ :=
    verdict_loop_counts points 0#usize 0#usize 0#usize (by simp) (by simp)
  refine ⟨all, untested, ?_, by simpa using ha, by simpa using hb⟩
  have zero (count : Usize) : count = 0#usize ↔ count.val = 0 := by
    constructor <;> intro same <;> scalar_tac
  by_cases empty : all.val = 0 <;> by_cases covered : untested.val = 0 <;>
    simp [verdict, counts, zero, empty, covered]

/-- The check passes exactly when some method needs a test and every such method has one. -/
theorem passes_iff (points : Slice EntryPoint) :
    (∃ required, verdict points = ok (.Covered required)) ↔
      (∃ point ∈ points.val, NeedsTest point) ∧ ∀ point ∈ points.val, ¬ Untested point := by
  classical
  obtain ⟨all, untested, judged, ha, hb⟩ := verdict_counts points
  have some_need : all.val = 0 ↔ ¬ ∃ point ∈ points.val, NeedsTest point := by
    rw [ha, List.countP_eq_zero]; simp
  have none_untested : untested.val = 0 ↔ ∀ point ∈ points.val, ¬ Untested point := by
    rw [hb, List.countP_eq_zero]; simp
  rw [judged, ← none_untested]
  by_cases empty : all.val = 0
  · simp [empty, some_need.mp empty]
  · have needs := not_not.mp (mt some_need.mpr empty)
    by_cases covered : untested.val = 0 <;> simp [empty, covered, needs]

/-- One method without a test fails the check, whatever the others have. -/
theorem untested_fails (points : Slice EntryPoint) (point : EntryPoint)
    (is_public : point ∈ points.val) (untested : Untested point) :
    ∃ required missing, verdict points = ok (.Missing required missing) := by
  classical
  obtain ⟨all, count, judged, ha, hb⟩ := verdict_counts points
  have some_need : all.val ≠ 0 := by
    rw [ha, ← Nat.pos_iff_ne_zero, List.countP_pos_iff]
    exact ⟨point, is_public, by simpa using untested.1⟩
  have some_missing : count.val ≠ 0 := by
    rw [hb, ← Nat.pos_iff_ne_zero, List.countP_pos_iff]
    exact ⟨point, is_public, by simpa using untested⟩
  exact ⟨all, count, by simp [judged, some_need, some_missing]⟩

open Classical in
/-- The numbers of a failure count the methods that need a test and those without one. -/
theorem missing_counts (points : Slice EntryPoint) (required missing : Usize)
    (judged : verdict points = ok (.Missing required missing)) :
    required.val = points.val.countP (NeedsTest ·) ∧
      missing.val = points.val.countP (Untested ·) ∧ 0 < missing.val := by
  obtain ⟨all, count, is_judged, ha, hb⟩ := verdict_counts points
  rw [is_judged] at judged
  split_ifs at judged with empty covered <;> simp at judged
  obtain ⟨rfl, rfl⟩ := judged
  exact ⟨ha, hb, Nat.pos_of_ne_zero covered⟩

/-- A file in which no method needs a test never passes as covered. -/
theorem no_entry_point_iff (points : Slice EntryPoint) :
    verdict points = ok .NoEntryPoint ↔ ∀ point ∈ points.val, ¬ NeedsTest point := by
  classical
  obtain ⟨all, untested, judged, ha, -⟩ := verdict_counts points
  have none_need : all.val = 0 ↔ ∀ point ∈ points.val, ¬ NeedsTest point := by
    rw [ha, List.countP_eq_zero]; simp
  rw [judged, ← none_need]
  by_cases empty : all.val = 0 <;> by_cases covered : untested.val = 0 <;> simp [empty, covered]

end TypedActorContextTests.Proofs
