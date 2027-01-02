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

/-! ### Conditional compilation -/

/-- The answer that says "false" wherever the check does not know better. -/
private def least : CfgValue → Bool
  | .True => true
  | _ => false

/-- The answer that says "true" wherever the check does not know better. -/
private def most : CfgValue → Bool
  | .False => false
  | _ => true

private theorem least_of :
    least .True = true ∧ least .False = false ∧ least .Unknown = false := ⟨rfl, rfl, rfl⟩

private theorem most_of :
    most .True = true ∧ most .False = false ∧ most .Unknown = true := ⟨rfl, rfl, rfl⟩

private theorem may_be_least (values : List CfgValue) :
    List.Forall₂ MayBe values (values.map least) := by
  induction values with
  | nil => exact .nil
  | cons value _ tail => exact .cons (by cases value <;> simp [MayBe, least]) tail

private theorem may_be_most (values : List CfgValue) :
    List.Forall₂ MayBe values (values.map most) := by
  induction values with
  | nil => exact .nil
  | cons value _ tail => exact .cons (by cases value <;> simp [MayBe, most]) tail

private theorem between {values : List CfgValue} {answers : List Bool}
    (possible : List.Forall₂ MayBe values answers) :
    (values.all least = true → answers.all id = true) ∧
      (values.all most = false → answers.all id = false) ∧
      (values.any least = true → answers.any id = true) ∧
      (values.any most = false → answers.any id = false) := by
  induction possible with
  | nil => simp
  | @cons value given _ _ may_be _ tail =>
    obtain ⟨all_true, all_false, any_true, any_false⟩ := tail
    cases value <;> cases given <;> simp_all [MayBe, least_of, most_of] <;> assumption

private theorem always_all_true (values : List CfgValue) :
    AlwaysIs .All values true ↔ values.all least = true := by
  refine ⟨fun always => ?_, fun all _ possible => ?_⟩
  · simpa [answer, Function.comp_def] using always _ (may_be_least values)
  · simp only [answer, (between possible).1 all]

private theorem always_all_false (values : List CfgValue) :
    AlwaysIs .All values false ↔ values.all most = false := by
  refine ⟨fun always => ?_, fun all _ possible => ?_⟩
  · simpa [answer, Function.comp_def] using always _ (may_be_most values)
  · simp only [answer, (between possible).2.1 all]

private theorem always_any_true (values : List CfgValue) :
    AlwaysIs .Any values true ↔ values.any least = true := by
  refine ⟨fun always => ?_, fun any _ possible => ?_⟩
  · simpa [answer, Function.comp_def] using always _ (may_be_least values)
  · simp only [answer, (between possible).2.2.1 any]

private theorem always_any_false (values : List CfgValue) :
    AlwaysIs .Any values false ↔ values.any most = false := by
  refine ⟨fun always => ?_, fun any _ possible => ?_⟩
  · simpa [answer, Function.comp_def] using always _ (may_be_most values)
  · simp only [answer, (between possible).2.2.2 any]

private theorem always_not (values : List CfgValue) (result : Bool) :
    AlwaysIs .Not values result ↔ values = [if result then .False else .True] := by
  refine ⟨fun always => ?_, ?_⟩
  · have low := always _ (may_be_least values)
    have high := always _ (may_be_most values)
    match values with
    | [] => simp [answer] at low
    | [value] => cases value <;> cases result <;> simp_all [answer, least, most]
    | _ :: _ :: _ => simp [answer] at low
  · rintro rfl answers possible
    cases possible with
    | cons may_be tail =>
      cases tail
      cases result <;> simp_all [MayBe, answer]

private theorem cfg_loop_finds (values : Slice CfgValue) (has_true has_false has_unknown : Bool)
    (index : Usize) :
    ∃ found_true found_false found_unknown,
      cfg_value_loop values has_true has_false has_unknown index =
        ok (found_true, found_false, found_unknown) ∧
      (found_true = true ↔ has_true = true ∨ .True ∈ values.val.drop index.val) ∧
      (found_false = true ↔ has_false = true ∨ .False ∈ values.val.drop index.val) ∧
      (found_unknown = true ↔ has_unknown = true ∨ .Unknown ∈ values.val.drop index.val) := by
  unfold cfg_value_loop
  by_cases more : index.val < values.val.length
  · have inside : index < Slice.len values := by scalar_tac
    obtain ⟨value, next, reads, adds, after, splits⟩ := reads_next values index more
    simp only [inside, ite_true, reads, bind_ok, adds, splits]
    cases value
    · obtain ⟨a, b, c, finds, ha, hb, hc⟩ := cfg_loop_finds values true has_false has_unknown next
      exact ⟨a, b, c, by simpa using finds, by simp [ha], by simp [hb], by simp [hc]⟩
    · obtain ⟨a, b, c, finds, ha, hb, hc⟩ := cfg_loop_finds values has_true true has_unknown next
      exact ⟨a, b, c, by simpa using finds, by simp [ha], by simp [hb], by simp [hc]⟩
    · obtain ⟨a, b, c, finds, ha, hb, hc⟩ := cfg_loop_finds values has_true has_false true next
      exact ⟨a, b, c, by simpa using finds, by simp [ha], by simp [hb], by simp [hc]⟩
  · have outside : ¬ index < Slice.len values := by scalar_tac
    have rest : values.val.drop index.val = [] := List.drop_eq_nil_of_le (not_lt.mp more)
    exact ⟨has_true, has_false, has_unknown, by simp [outside], by simp [rest], by simp [rest],
      by simp [rest]⟩
termination_by values.val.length - index.val
decreasing_by all_goals scalar_tac

private theorem all_least_iff (values : List CfgValue) :
    values.all least = true ↔ .False ∉ values ∧ .Unknown ∉ values := by
  induction values with
  | nil => simp
  | cons value _ tail => cases value <;> simp_all [least]

private theorem all_most_iff (values : List CfgValue) :
    values.all most = false ↔ .False ∈ values := by
  induction values with
  | nil => simp
  | cons value _ tail => cases value <;> simp_all [most]

private theorem any_least_iff (values : List CfgValue) :
    values.any least = true ↔ .True ∈ values := by
  induction values with
  | nil => simp
  | cons value _ tail => cases value <;> simp_all [least]

private theorem any_most_iff (values : List CfgValue) :
    values.any most = false ↔ .True ∉ values ∧ .Unknown ∉ values := by
  induction values with
  | nil => simp
  | cons value _ tail => cases value <;> simp_all [most]

private theorem cfg_value_decides (operator : CfgOperator) (values : Slice CfgValue) :
    ∃ value, cfg_value operator values = ok value ∧
      (value = .True ↔ AlwaysIs operator values.val true) ∧
      (value = .False ↔ AlwaysIs operator values.val false) := by
  obtain ⟨a, b, c, finds, ha, hb, hc⟩ := cfg_loop_finds values false false false 0#usize
  simp only [Bool.false_eq_true, false_or, drop_start] at ha hb hc
  cases operator
  · simp only [cfg_value, finds, bind_ok, always_all_true, always_all_false, all_least_iff,
      all_most_iff, ← hb, ← hc]
    cases b <;> cases c <;> simp
  · simp only [cfg_value, finds, bind_ok, always_any_true, always_any_false, any_least_iff,
      any_most_iff, ← ha, ← hc]
    cases a <;> cases c <;> simp
  · simp only [cfg_value, finds, bind_ok, always_not]
    by_cases one : values.val.length = 1
    · obtain ⟨value, single⟩ := List.length_eq_one_iff.mp one
      have inside : Slice.len values = 1#usize := by scalar_tac
      obtain ⟨item, reads, same⟩ :=
        ok_of (Slice.index_usize_spec values 0#usize (by scalar_tac))
      have same : item = value := by simp_all
      simp only [inside, ite_true, reads, bind_ok, single, same]
      cases value <;> simp [negate]
    · have outside : ¬ Slice.len values = 1#usize := by scalar_tac
      have several : ∀ value, values.val ≠ [value] := fun value single => one (by simp [single])
      simp [outside, several]

/-- Code is left out exactly when its predicate is false in every build. -/
theorem cfg_false_iff (operator : CfgOperator) (values : Slice CfgValue) :
    cfg_value operator values = ok .False ↔ AlwaysIs operator values.val false := by
  obtain ⟨value, decides, -, is_false⟩ := cfg_value_decides operator values
  rw [decides, ok.injEq, is_false]

theorem cfg_true_iff (operator : CfgOperator) (values : Slice CfgValue) :
    cfg_value operator values = ok .True ↔ AlwaysIs operator values.val true := by
  obtain ⟨value, decides, is_true, -⟩ := cfg_value_decides operator values
  rw [decides, ok.injEq, is_true]

/-- The check says that it does not know exactly when builds differ, or a `not` is malformed. -/
theorem cfg_unknown_iff (operator : CfgOperator) (values : Slice CfgValue) :
    cfg_value operator values = ok .Unknown ↔
      ∀ result, ¬ AlwaysIs operator values.val result := by
  obtain ⟨value, decides, is_true, is_false⟩ := cfg_value_decides operator values
  rw [decides, ok.injEq, Bool.forall_bool, ← is_true, ← is_false]
  cases value <;> simp

/-! ### Tests -/

/-- Cargo builds the files that the manifest names, and those in the two usual places unless the
manifest turns that off. -/
theorem test_target_iff (autotests listed : Bool) (place : TestPlace) :
    is_test_target autotests listed place = ok true ↔
      listed = true ∨ (autotests = true ∧ IsDiscovered place) := by
  cases autotests <;> cases listed <;> cases place <;> simp [is_test_target, IsDiscovered]

private theorem real_path_loop_finds (reached : Slice Reached) (is_real : Bool) (index : Usize) :
    ∃ counts, is_real_path_test_loop reached is_real index = ok counts ∧
      (counts = true ↔
        (is_real = true ∨ ∃ body ∈ reached.val.drop index.val, body.actor_test_kit = true) ∧
          ∀ body ∈ reached.val.drop index.val, body.behavior_test_kit = false) := by
  unfold is_real_path_test_loop
  by_cases more : index.val < reached.val.length
  · have inside : index < Slice.len reached := by scalar_tac
    obtain ⟨body, next, reads, adds, after, splits⟩ := reads_next reached index more
    simp only [inside, ite_true, reads, bind_ok, adds, splits]
    obtain ⟨actor, behavior⟩ := body
    cases behavior
    · obtain ⟨counts, finds, means⟩ := real_path_loop_finds reached (actor || is_real) next
      refine ⟨counts, by cases actor <;> simpa using finds, ?_⟩
      rw [means]
      cases actor <;> cases is_real <;> simp
    · exact ⟨false, by simp, by simp⟩
  · have outside : ¬ index < Slice.len reached := by scalar_tac
    have rest : reached.val.drop index.val = [] := List.drop_eq_nil_of_le (not_lt.mp more)
    exact ⟨is_real, by simp [outside], by simp [rest]⟩
termination_by reached.val.length - index.val
decreasing_by scalar_tac

/-- The calls of a test count exactly when it runs, reaches `ActorTestKit`, and reaches no
`BehaviorTestKit`, neither itself nor through a helper. -/
theorem real_path_test_iff (ignored : Bool) (reached : Slice Reached) :
    is_real_path_test ignored reached = ok true ↔
      ignored = false ∧ (∃ body ∈ reached.val, body.actor_test_kit = true) ∧
        ∀ body ∈ reached.val, body.behavior_test_kit = false := by
  obtain ⟨counts, finds, means⟩ := real_path_loop_finds reached false 0#usize
  cases ignored <;> simp_all [is_real_path_test]

theorem real_path_test_total (ignored : Bool) (reached : Slice Reached) :
    ∃ counts, is_real_path_test ignored reached = ok counts := by
  obtain ⟨counts, finds, -⟩ := real_path_loop_finds reached false 0#usize
  cases ignored <;> simp [is_real_path_test, finds]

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
