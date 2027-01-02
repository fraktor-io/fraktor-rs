-- SPDX-License-Identifier: Apache-2.0
import LeanTargets.Funs
import LeanTargets.Spec

/-! The decisions of `tools/xtask/check-domain/src/lean_targets.rs` meet `LeanTargets.Spec` (#2164),
for every value of every fact, and for modules and dependency lists of every length. -/

namespace LeanTargets.Proofs
open Aeneas Aeneas.Std Result check_domain.lean_targets LeanTargets.Spec

/-! ### Target files -/

open Classical in
private theorem is_readable_eq (key : ListKey) (state : ListState) :
    is_readable key state = ok (decide (CanBeRead key state)) := by
  cases key <;> cases state <;> simp [is_readable, CanBeRead, IsRequired]

private theorem forall_key (p : ListKey → Prop) :
    (∀ key, p key) ↔ p .RustPaths ∧ p .LeanPaths ∧ p .DependsOn ∧ p .Roots :=
  ⟨fun h => ⟨h _, h _, h _, h _⟩, fun h key => by cases key <;> simp [h]⟩

/-- A target file is complete exactly when it declares a target that some proof file selects. -/
theorem complete_iff (file : Registration) :
    registration_verdict file = ok .Complete ↔ DeclaresTarget file ∧ file.lean_paths ≠ .Empty := by
  simp only [registration_verdict, is_readable_eq, bind_ok, DeclaresTarget, forall_key, listOf]
  repeat' split
  all_goals simp_all

/-- The only fault of a target that can still be used is that no proof file selects it. -/
theorem no_lean_paths_iff (file : Registration) :
    registration_verdict file = ok .NoLeanPaths ↔ DeclaresTarget file ∧ file.lean_paths = .Empty := by
  simp only [registration_verdict, is_readable_eq, bind_ok, DeclaresTarget, forall_key, listOf]
  repeat' split
  all_goals simp_all

/-- The list that a verdict names cannot be read, and no list is blamed for an unknown key. -/
theorem malformed_list_cannot_be_read (file : Registration) (key : ListKey)
    (judged : registration_verdict file = ok (.MalformedList key)) :
    file.unknown_keys = false ∧ ¬ CanBeRead key (listOf file key) := by
  simp only [registration_verdict, is_readable_eq, bind_ok] at judged
  repeat' split at judged
  all_goals simp at judged
  all_goals subst judged; simp_all [listOf]

/-- Every file gets a verdict. -/
theorem registration_total (file : Registration) :
    ∃ verdict, registration_verdict file = ok verdict := by
  simp only [registration_verdict, is_readable_eq, bind_ok]
  repeat' split
  all_goals exact ⟨_, rfl⟩

/-- A target depends on another registered target, never on itself. -/
theorem may_depend_on_iff (target : Usize) (named : Option Usize) :
    may_depend_on target named = ok true ↔ ∃ other, named = some other ∧ other ≠ target := by
  cases named <;> simp [may_depend_on]

/-! ### Paths -/

/-- A path passes exactly when it exists or is excused, and the retired manifest when it is gone. -/
theorem path_passes_iff (role : PathRole) (state : PathState) :
    is_path_fault role state = ok false ↔
      (IsExpected role ∧ (state = .Present ∨ IsExcused role state)) ∨
        (¬ IsExpected role ∧ state ≠ .Present) := by
  cases role <;> cases state <;> simp [is_path_fault, IsExpected, IsExcused, MayBePattern]

/-- A missing path is a fault for every role that expects one. -/
theorem missing_path_fails (role : PathRole) (expected : IsExpected role) :
    is_path_fault role .Missing = ok true := by
  cases role <;> simp_all [is_path_fault, IsExpected]

/-- Every path gets an answer. -/
theorem path_total (role : PathRole) (state : PathState) :
    ∃ fault, is_path_fault role state = ok fault := by
  cases role <;> cases state <;> simp [is_path_fault]

/-! ### `extract` -/

/-- An entry passes exactly when there is nothing to extract, or when it is an object with every
required key and at least one generated file. -/
theorem extract_passes_iff (extract : Extract) (keys : List Bool) (files : Usize) :
    (∀ part ∈ partsOf keys files, is_extract_fault extract part = ok false) ↔
      extract = .Unset ∨ (extract = .Object ∧ (∀ present ∈ keys, present = true) ∧ 0 < files.val) := by
  cases extract with
  | Unset => simp [is_extract_fault]
  | NotAnObject => simp [partsOf, is_extract_fault]
  | Object =>
    simp only [partsOf, List.forall_mem_cons, List.forall_mem_map, is_extract_fault, ok.injEq,
      decide_eq_false_iff_not, not_not, reduceCtorEq, true_and, false_or, and_comm]
    constructor
    · rintro ⟨nonempty, complete⟩
      exact ⟨by scalar_tac, complete⟩
    · rintro ⟨nonempty, complete⟩
      exact ⟨by scalar_tac, complete⟩

/-- A value that is no object is one fault, whatever else is missing. -/
theorem not_an_object_is_one_fault (part : ExtractPart) :
    is_extract_fault .NotAnObject part = ok true ↔ part = .Entry := by
  cases part <;> simp [is_extract_fault]

/-! ### Imports -/

private theorem ok_of {α : Type} {m : Result α} {p : α → Prop} (h : m ⦃ p ⦄) :
    ∃ value, m = ok value ∧ p value := by
  cases m <;> simp_all

/-- The last owner in a list, or `start` when it has none. -/
private def lastOwner (owners : List (Option Usize)) (start : Option Usize) : Option Usize :=
  owners.foldl (fun longest owner => if owner.isSome then owner else longest) start

private theorem longest_owner_loop_eq (owners : Slice (Option Usize)) (longest : Option Usize)
    (index : Usize) :
    longest_owner_loop owners longest index = ok (lastOwner (owners.val.drop index.val) longest) := by
  unfold longest_owner_loop
  by_cases more : index.val < owners.val.length
  · have inside : index < Slice.len owners := by scalar_tac
    obtain ⟨owner, reads, same⟩ := ok_of (Slice.index_usize_spec owners index more)
    obtain ⟨next, adds, after⟩ := ok_of (Usize.add_spec (x := index) (y := 1#usize) (by scalar_tac))
    have after : next.val = index.val + 1 := by scalar_tac
    simp only [inside, ite_true, reads, bind_ok, adds]
    rw [List.drop_eq_getElem_cons more, ← same, ← after]
    cases owner <;>
      simp [lastOwner, core.option.Option.is_some, longest_owner_loop_eq owners _ next]
  · have outside : ¬ index < Slice.len owners := by scalar_tac
    simp [outside, lastOwner, List.drop_eq_nil_of_le (not_lt.mp more)]
termination_by owners.val.length - index.val
decreasing_by all_goals scalar_tac

private theorem names_loop_eq (targets : Slice Usize) (target index : Usize) :
    names_loop targets target index = ok (decide (target ∈ targets.val.drop index.val)) := by
  unfold names_loop
  by_cases more : index.val < targets.val.length
  · have inside : index < Slice.len targets := by scalar_tac
    obtain ⟨named, reads, same⟩ := ok_of (Slice.index_usize_spec targets index more)
    obtain ⟨next, adds, after⟩ := ok_of (Usize.add_spec (x := index) (y := 1#usize) (by scalar_tac))
    have after : next.val = index.val + 1 := by scalar_tac
    simp only [inside, ite_true, reads, bind_ok, adds]
    rw [List.drop_eq_getElem_cons more, ← same, ← after]
    by_cases found : named = target
    · simp [found]
    · simp [found, Ne.symm found, names_loop_eq targets target next]
  · have outside : ¬ index < Slice.len targets := by scalar_tac
    simp [outside, List.drop_eq_nil_of_le (not_lt.mp more)]
termination_by targets.val.length - index.val
decreasing_by scalar_tac

private theorem last_owner_append (owners : List (Option Usize)) (owner : Option Usize) :
    lastOwner (owners ++ [owner]) none = if owner.isSome then owner else lastOwner owners none := by
  simp [lastOwner]

private theorem last_owner_iff (owners : List (Option Usize)) (owner : Usize) :
    lastOwner owners none = some owner ↔ IsLongestOwner owners owner := by
  induction owners using List.reverseRecOn with
  | nil => simp [lastOwner, IsLongestOwner]
  | append_singleton shorter last ih =>
    rw [last_owner_append]
    cases last with
    | some found =>
      simp only [Option.isSome_some, ite_true, Option.some.injEq]
      constructor
      · rintro rfl
        refine ⟨shorter.length, by simp, fun longer beyond other => ?_⟩
        rw [List.getElem?_eq_none (by simpa using beyond)]
        simp
      · rintro ⟨position, here, none_longer⟩
        rcases Nat.lt_trichotomy position shorter.length with before | rfl | beyond
        · exact absurd (by simp) (none_longer shorter.length before found)
        · simpa using here
        · rw [List.getElem?_eq_none (by simpa using beyond)] at here
          simp at here
    | none =>
      simp only [Option.isSome_none, Bool.false_eq_true, ite_false, ih]
      have same : ∀ (position : Nat) (other : Usize),
          (shorter ++ [none])[position]? = some (some other) ↔ shorter[position]? = some (some other) := by
        intro position other
        rcases Nat.lt_trichotomy position shorter.length with before | rfl | beyond
        · rw [List.getElem?_append_left before]
        · simp
        · rw [List.getElem?_eq_none (by simpa using beyond),
            List.getElem?_eq_none (Nat.le_of_lt beyond)]
      simp only [IsLongestOwner, same, ne_eq]

private theorem no_last_owner_iff (owners : List (Option Usize)) :
    lastOwner owners none = none ↔ ∀ owner, some owner ∉ owners := by
  induction owners using List.reverseRecOn with
  | nil => simp [lastOwner]
  | append_singleton shorter last ih =>
    rw [last_owner_append]
    cases last with
    | some found =>
      simp only [Option.isSome_some, ite_true, reduceCtorEq, false_iff, not_forall, not_not]
      exact ⟨found, by simp⟩
    | none => simp [ih]

private theorem import_verdict_eq (target : Usize) (owners : Slice (Option Usize)) (declared : Slice Usize) :
    import_verdict target owners declared = ok (match lastOwner owners.val none with
      | none => .Foreign
      | some owner =>
        if owner = target then .Own else if owner ∈ declared.val then .Declared else .Undeclared owner) := by
  have start : (0#usize : Usize).val = 0 := rfl
  simp only [import_verdict, longest_owner_loop_eq, names_loop_eq, bind_ok, start, List.drop_zero]
  cases lastOwner owners.val none with
  | none => rfl
  | some owner =>
    by_cases own : owner = target
    · simp [own]
    · by_cases named : owner ∈ declared.val <;> simp [own, named]

/-- An import is rejected exactly when the target with the longest matching root is another one that
`depends_on` does not name, and the verdict names that target. -/
theorem undeclared_iff (target owner : Usize) (owners : Slice (Option Usize)) (declared : Slice Usize) :
    import_verdict target owners declared = ok (.Undeclared owner) ↔
      IsLongestOwner owners.val owner ∧ owner ≠ target ∧ owner ∉ declared.val := by
  rw [import_verdict_eq, ← last_owner_iff]
  cases lastOwner owners.val none with
  | none => simp
  | some found =>
    by_cases own : found = target
    · simp only [own, ite_true, ok.injEq, reduceCtorEq, Option.some.injEq, false_iff]
      rintro ⟨rfl, other, _⟩
      exact other rfl
    · by_cases named : found ∈ declared.val <;>
        simp only [own, named, ite_true, ite_false, ok.injEq, reduceCtorEq, ImportVerdict.Undeclared.injEq,
          Option.some.injEq, false_iff]
      · rintro ⟨rfl, _, missing⟩
        exact missing named
      · constructor
        · rintro rfl
          exact ⟨rfl, own, named⟩
        · exact fun found => found.1

/-- An import is foreign exactly when no prefix of the module is a root of a target. -/
theorem foreign_iff (target : Usize) (owners : Slice (Option Usize)) (declared : Slice Usize) :
    import_verdict target owners declared = ok .Foreign ↔ ∀ owner, some owner ∉ owners.val := by
  rw [import_verdict_eq, ← no_last_owner_iff]
  cases lastOwner owners.val none with
  | none => simp
  | some found => by_cases own : found = target <;> by_cases named : found ∈ declared.val <;> simp [own, named]

/-- Every import gets a verdict, whatever the lengths of the module name and of `depends_on`. -/
theorem import_total (target : Usize) (owners : Slice (Option Usize)) (declared : Slice Usize) :
    ∃ verdict, import_verdict target owners declared = ok verdict :=
  ⟨_, import_verdict_eq target owners declared⟩

/-! ### `lean-verify.yml` -/

/-- `xtask` goes through `ALL`, and no rule is missing in it. -/
theorem all_has_every_rule (rule : WorkflowRule) : rule ∈ WorkflowRule.ALL.val := by
  unfold WorkflowRule.ALL
  rcases rule with _ | _ | _ | wanted | job | _ | _ | _ | _ | _ | command
  case HasNoStartVariable => cases wanted <;> simp [Array.make]
  case HasJob => cases job <;> simp [Array.make]
  case VerifyRuns => cases command <;> simp [Array.make]
  all_goals simp [Array.make]

/-- The workflow passes every rule exactly when each pull request and merge group is guarded. -/
theorem workflow_passes_iff (workflow : Workflow) :
    (∀ rule ∈ WorkflowRule.ALL.val, is_workflow_fault workflow rule = ok false) ↔ IsGuarded workflow := by
  obtain ⟨trigger, group, ⟨child, bits, ledger⟩, changes, verify, gate⟩ := workflow
  unfold WorkflowRule.ALL
  rcases changes with _ | ⟨selects, isolated⟩ <;>
    rcases verify with _ | ⟨extract, diff, sync, prove⟩ <;>
    rcases gate with _ | ⟨named, _ | _, second, always⟩ <;>
    cases trigger <;>
    simp [Array.make, is_workflow_fault, has_start_variable, verify_runs, IsGuarded]
  tauto

/-- A missing job is reported once: none of the rules about what it does is broken as well. -/
theorem missing_gate_is_one_fault (workflow : Workflow) (missing : workflow.gate = none) :
    is_workflow_fault workflow (.HasJob .Gate) = ok true ∧
      is_workflow_fault workflow .GateHasRequiredName = ok false ∧
      is_workflow_fault workflow .GateNeedsTheOtherJobs = ok false ∧
      is_workflow_fault workflow .GateRunsAlways = ok false := by
  simp [is_workflow_fault, missing]

theorem missing_changes_is_one_fault (workflow : Workflow) (missing : workflow.changes = none) :
    is_workflow_fault workflow (.HasJob .Changes) = ok true ∧
      is_workflow_fault workflow .ChangesSelectsTargets = ok false ∧
      is_workflow_fault workflow .ChangesChecksIsolation = ok false := by
  simp [is_workflow_fault, missing]

theorem missing_verify_is_one_fault (workflow : Workflow) (missing : workflow.verify = none) :
    is_workflow_fault workflow (.HasJob .Verify) = ok true ∧
      ∀ command, is_workflow_fault workflow (.VerifyRuns command) = ok false := by
  simp [is_workflow_fault, missing]

end LeanTargets.Proofs
