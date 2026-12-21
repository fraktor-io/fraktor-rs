-- SPDX-License-Identifier: Apache-2.0
import PublicApiCoverage.Funs

open Aeneas Aeneas.Std Result
namespace public_api_coverage_domain

open axis_verdict batch_step_action entry_fact entry_verdict exclusion_context exclusion_error
open exclusion_kind gate_counts gate_outcome replay_outcome

/-- `baseline-gap` exclusion profile requires a meaningful reason, exact keys, and priority in `1..=3`. -/
theorem validate_exclusion_profile_baseline_gap_iff
    (has_reason has_keys : Bool) (priority : U8) :
    validate_exclusion_profile .BaselineGap has_reason has_keys priority = ok true ↔
      has_reason = true ∧ has_keys = true ∧ 1 ≤ priority.val ∧ priority.val ≤ 3 := by
  unfold validate_exclusion_profile
  cases has_reason
  · constructor
    · intro h
      simp at h
    · rintro ⟨h, _⟩
      cases h
  · cases has_keys
    · constructor
      · intro h
        simp at h
      · rintro ⟨_, h, _⟩
        cases h
    · dsimp only
      by_cases hge : 1#u8 <= priority
      · simp only [hge, ↓reduceIte]
        by_cases hle : priority <= 3#u8
        · simp only [hle, ↓reduceIte]
          constructor
          · intro _
            exact ⟨rfl, rfl, by scalar_tac, by scalar_tac⟩
          · intro _
            rfl
        · simp only [hle, ↓reduceIte]
          constructor
          · intro h
            simp at h
          · rintro ⟨_, _, _, hle'⟩
            exfalso
            scalar_tac
      · simp only [hge, ↓reduceIte]
        constructor
        · intro h
          simp at h
        · rintro ⟨_, _, hge', _⟩
          exfalso
          scalar_tac

/-- Non-baseline exclusion profiles succeed iff both reason and keys are valid. -/
theorem validate_exclusion_profile_non_baseline
    (has_reason has_keys : Bool) (priority : U8) :
    validate_exclusion_profile .PureDtoAccessor has_reason has_keys priority = ok (has_reason && has_keys) ∧
    validate_exclusion_profile .ReexportFacade has_reason has_keys priority = ok (has_reason && has_keys) ∧
    validate_exclusion_profile .TestHarness has_reason has_keys priority = ok (has_reason && has_keys) ∧
    validate_exclusion_profile .PendingIssue has_reason has_keys priority = ok (has_reason && has_keys) := by
  cases has_reason <;> cases has_keys <;> exact ⟨rfl, rfl, rfl, rfl⟩

/-- Evidence profile validation succeeds iff at least one axis, scope, exact keys, non-empty lists,
and no duplicate references all hold. -/
theorem validate_evidence_profile_iff
    (axis_count : U32) (has_scope has_keys all_non_empty has_dups : Bool) :
    validate_evidence_profile axis_count has_scope has_keys all_non_empty has_dups = ok true ↔
      1 ≤ axis_count.val ∧ has_scope = true ∧ has_keys = true ∧
      all_non_empty = true ∧ has_dups = false := by
  unfold validate_evidence_profile
  by_cases hge : axis_count >= 1#u32
  · simp only [hge, ↓reduceIte]
    cases has_scope
    · constructor
      · intro h
        simp at h
      · rintro ⟨_, h, _⟩
        cases h
    · cases has_keys
      · constructor
        · intro h
          simp at h
        · rintro ⟨_, _, h, _⟩
          cases h
      · cases all_non_empty
        · constructor
          · intro h
            simp at h
          · rintro ⟨_, _, _, h, _⟩
            cases h
        · cases has_dups
          · constructor
            · intro _
              exact ⟨by scalar_tac, rfl, rfl, rfl, rfl⟩
            · intro _
              rfl
          · constructor
            · intro h
              simp at h
            · rintro ⟨_, _, _, _, h⟩
              cases h
  · simp only [hge, ↓reduceIte]
    constructor
    · intro h
      simp at h
    · rintro ⟨hge', _⟩
      exfalso
      scalar_tac

/-- `baseline-gap` is accepted for an API iff the API is present in the pinned initial snapshot. -/
theorem validate_exclusion_for_api_baseline_gap (ctx : ExclusionContext) :
    validate_exclusion_for_api .BaselineGap ctx = ok none ↔ ctx.in_legacy_baseline = true := by
  cases ctx with
  | mk in_base is_ns is_tk =>
    cases in_base
    · constructor
      · intro h
        simp [validate_exclusion_for_api] at h
      · intro h
        cases h
    · constructor
      · intro _
        rfl
      · intro _
        rfl

/-- `reexport-facade` is accepted for an API iff it is a namespace or re-export declaration. -/
theorem validate_exclusion_for_api_reexport_facade (ctx : ExclusionContext) :
    validate_exclusion_for_api .ReexportFacade ctx = ok none ↔ ctx.is_namespace_or_reexport = true := by
  cases ctx with
  | mk in_base is_ns is_tk =>
    cases is_ns
    · constructor
      · intro h
        simp [validate_exclusion_for_api] at h
      · intro h
        cases h
    · constructor
      · intro _
        rfl
      · intro _
        rfl

/-- `test-harness` is accepted for an API iff it belongs to a testkit crate. -/
theorem validate_exclusion_for_api_test_harness (ctx : ExclusionContext) :
    validate_exclusion_for_api .TestHarness ctx = ok none ↔ ctx.is_testkit_api = true := by
  cases ctx with
  | mk in_base is_ns is_tk =>
    cases is_tk
    · constructor
      · intro h
        simp [validate_exclusion_for_api] at h
      · intro h
        cases h
    · constructor
      · intro _
        rfl
      · intro _
        rfl

/-- `pure-dto-accessor` and `pending-issue` exclusions apply unconditionally once profile-valid. -/
theorem validate_exclusion_for_api_unconditional (ctx : ExclusionContext) :
    validate_exclusion_for_api .PureDtoAccessor ctx = ok none ∧
    validate_exclusion_for_api .PendingIssue ctx = ok none :=
  ⟨rfl, rfl⟩

/-- Entry classification emits `UnregisteredApi` iff the API is in inventory and absent from ledger. -/
theorem classify_entry_unregistered_iff (fact : EntryFact) :
    classify_entry fact = ok (some .UnregisteredApi) ↔
      fact.in_inventory = true ∧ fact.in_ledger = false := by
  cases fact with
  | mk inv led prof excl val =>
    cases inv <;> cases led <;> cases prof <;> cases excl <;> cases val <;>
      first
      | exact ⟨(fun _ => ⟨rfl, rfl⟩), (fun _ => rfl)⟩
      | exact ⟨(fun h => nomatch h), (fun h => nomatch h.1)⟩
      | exact ⟨(fun h => nomatch h), (fun h => nomatch h.2)⟩

/-- Entry classification emits `StaleApi` iff the API is absent from inventory and present in ledger. -/
theorem classify_entry_stale_iff (fact : EntryFact) :
    classify_entry fact = ok (some .StaleApi) ↔
      fact.in_inventory = false ∧ fact.in_ledger = true := by
  cases fact with
  | mk inv led prof excl val =>
    cases inv <;> cases led <;> cases prof <;> cases excl <;> cases val <;>
      first
      | exact ⟨(fun _ => ⟨rfl, rfl⟩), (fun _ => rfl)⟩
      | exact ⟨(fun h => nomatch h), (fun h => nomatch h.1)⟩
      | exact ⟨(fun h => nomatch h), (fun h => nomatch h.2)⟩

/-- Entry classification emits `Verified` iff present in both with a known non-excluded profile. -/
theorem classify_entry_verified_iff (fact : EntryFact) :
    classify_entry fact = ok (some .Verified) ↔
      fact.in_inventory = true ∧ fact.in_ledger = true ∧
      fact.profile_known = true ∧ fact.is_excluded = false := by
  cases fact with
  | mk inv led prof excl val =>
    cases inv <;> cases led <;> cases prof <;> cases excl <;> cases val <;>
      first
      | exact ⟨(fun _ => ⟨rfl, rfl, rfl, rfl⟩), (fun _ => rfl)⟩
      | exact ⟨(fun h => nomatch h), (fun h => nomatch h.1)⟩
      | exact ⟨(fun h => nomatch h), (fun h => nomatch h.2.1)⟩
      | exact ⟨(fun h => nomatch h), (fun h => nomatch h.2.2.1)⟩
      | exact ⟨(fun h => nomatch h), (fun h => nomatch h.2.2.2)⟩

/-- Entry classification emits `Excluded` iff present in both with a known valid exclusion. -/
theorem classify_entry_excluded_iff (fact : EntryFact) :
    classify_entry fact = ok (some .Excluded) ↔
      fact.in_inventory = true ∧ fact.in_ledger = true ∧
      fact.profile_known = true ∧ fact.is_excluded = true ∧ fact.exclusion_valid = true := by
  cases fact with
  | mk inv led prof excl val =>
    cases inv <;> cases led <;> cases prof <;> cases excl <;> cases val <;>
      first
      | exact ⟨(fun _ => ⟨rfl, rfl, rfl, rfl, rfl⟩), (fun _ => rfl)⟩
      | exact ⟨(fun h => nomatch h), (fun h => nomatch h.1)⟩
      | exact ⟨(fun h => nomatch h), (fun h => nomatch h.2.1)⟩
      | exact ⟨(fun h => nomatch h), (fun h => nomatch h.2.2.1)⟩
      | exact ⟨(fun h => nomatch h), (fun h => nomatch h.2.2.2.1)⟩
      | exact ⟨(fun h => nomatch h), (fun h => nomatch h.2.2.2.2)⟩

/-- Entry classification emits `InvalidExclusion` iff present in both with an invalid exclusion. -/
theorem classify_entry_invalid_exclusion_iff (fact : EntryFact) :
    classify_entry fact = ok (some .InvalidExclusion) ↔
      fact.in_inventory = true ∧ fact.in_ledger = true ∧
      fact.profile_known = true ∧ fact.is_excluded = true ∧ fact.exclusion_valid = false := by
  cases fact with
  | mk inv led prof excl val =>
    cases inv <;> cases led <;> cases prof <;> cases excl <;> cases val <;>
      first
      | exact ⟨(fun _ => ⟨rfl, rfl, rfl, rfl, rfl⟩), (fun _ => rfl)⟩
      | exact ⟨(fun h => nomatch h), (fun h => nomatch h.1)⟩
      | exact ⟨(fun h => nomatch h), (fun h => nomatch h.2.1)⟩
      | exact ⟨(fun h => nomatch h), (fun h => nomatch h.2.2.1)⟩
      | exact ⟨(fun h => nomatch h), (fun h => nomatch h.2.2.2.1)⟩
      | exact ⟨(fun h => nomatch h), (fun h => nomatch h.2.2.2.2)⟩

/-- Entry classification emits `UnknownProfile` iff present in both and profile is missing. -/
theorem classify_entry_unknown_profile_iff (fact : EntryFact) :
    classify_entry fact = ok (some .UnknownProfile) ↔
      fact.in_inventory = true ∧ fact.in_ledger = true ∧ fact.profile_known = false := by
  cases fact with
  | mk inv led prof excl val =>
    cases inv <;> cases led <;> cases prof <;> cases excl <;> cases val <;>
      first
      | exact ⟨(fun _ => ⟨rfl, rfl, rfl⟩), (fun _ => rfl)⟩
      | exact ⟨(fun h => nomatch h), (fun h => nomatch h.1)⟩
      | exact ⟨(fun h => nomatch h), (fun h => nomatch h.2.1)⟩
      | exact ⟨(fun h => nomatch h), (fun h => nomatch h.2.2)⟩

/-- Deduplication planner enqueues unseen replay paths and reuses scheduled ones. -/
theorem plan_replay_registration_deduplicates :
    plan_replay_registration false = ok .Enqueue ∧
    plan_replay_registration true = ok .ReuseCached :=
  ⟨rfl, rfl⟩

/-- Combining replay outcomes is commutative, making batch evaluation order-independent. -/
theorem combine_outcomes_comm (a b : ReplayOutcome) :
    combine_outcomes a b = combine_outcomes b a := by
  cases a <;> cases b <;> rfl

/-- Combining replay outcomes is idempotent, justifying deduplication across shared controls. -/
theorem combine_outcomes_idem (a : ReplayOutcome) :
    combine_outcomes a a = ok a := by
  cases a <;> rfl

/-- Combining replay outcomes is associative across multi-control folds. -/
theorem combine_outcomes_assoc (a b c : ReplayOutcome) :
    (do let x ← combine_outcomes a b; combine_outcomes x c) =
    (do let y ← combine_outcomes b c; combine_outcomes a y) := by
  cases a <;> cases b <;> cases c <;> rfl

/-- Batched single-run MBT verdict is identical to the legacy per-reference verdict for every input. -/
theorem batched_matches_per_ref_verdict
    (schema_valid : Bool) (positive_passed : Bool) (failed_controls : U32) :
    batched_ref_verdict schema_valid
      (if positive_passed then .Passed else .Failed)
      (if failed_controls = 0#u32 then .Passed else .Failed) =
    per_ref_verdict schema_valid positive_passed failed_controls := by
  cases schema_valid
  · rfl
  · cases positive_passed
    · rfl
    · dsimp only [batched_ref_verdict, per_ref_verdict]
      by_cases h : failed_controls = 0#u32
      · simp only [h, ↓reduceIte]
        rfl
      · simp only [h, ↓reduceIte]
        rfl

/-- Batched MBT reference passes iff schema is valid and both positive and control replays pass. -/
theorem batched_ref_verdict_passed_iff
    (schema_valid : Bool) (pos ctrl : ReplayOutcome) :
    batched_ref_verdict schema_valid pos ctrl = ok .Passed ↔
      schema_valid = true ∧ pos = .Passed ∧ ctrl = .Passed := by
  cases schema_valid <;> cases pos <;> cases ctrl <;>
    first
    | exact ⟨(fun _ => ⟨rfl, rfl, rfl⟩), (fun _ => rfl)⟩
    | exact ⟨(fun h => nomatch h), (fun h => nomatch h.1)⟩
    | exact ⟨(fun h => nomatch h), (fun h => nomatch h.2.1)⟩
    | exact ⟨(fun h => nomatch h), (fun h => nomatch h.2.2)⟩

/-- Baseline snapshot check passes iff the file is empty or matches the pinned SHA-256 digest. -/
theorem baseline_snapshot_valid_iff (is_empty matches_hash : Bool) :
    baseline_snapshot_valid is_empty matches_hash = ok true ↔
      is_empty = true ∨ matches_hash = true := by
  cases is_empty <;> cases matches_hash
  · constructor
    · intro h
      simp [baseline_snapshot_valid] at h
    · rintro (h | h) <;> cases h
  · constructor
    · intro _
      exact Or.inr rfl
    · intro _
      rfl
  · constructor
    · intro _
      exact Or.inl rfl
    · intro _
      rfl
  · constructor
    · intro _
      exact Or.inl rfl
    · intro _
      rfl

/-- Overall gate verdict is `Pass` iff every violation category count is zero. -/
theorem gate_verdict_pass_iff (counts : GateCounts) :
    gate_verdict counts = ok .Pass ↔
      counts.unregistered = 0#u32 ∧
      counts.stale = 0#u32 ∧
      counts.unknown_profile = 0#u32 ∧
      counts.invalid_exclusion = 0#u32 ∧
      counts.invalid_profile = 0#u32 ∧
      counts.unused_profile = 0#u32 ∧
      counts.broken_evidence = 0#u32 := by
  unfold gate_verdict
  constructor
  · intro h
    split at h
    · split at h
      · split at h
        · split at h
          · split at h
            · split at h
              · split at h
                · exact ⟨by assumption, by assumption, by assumption, by assumption,
                    by assumption, by assumption, by assumption⟩
                · simp at h
              · simp at h
            · simp at h
          · simp at h
        · simp at h
      · simp at h
    · simp at h
  · rintro ⟨h1, h2, h3, h4, h5, h6, h7⟩
    simp only [h1, h2, h3, h4, h5, h6, h7, ↓reduceIte]

end public_api_coverage_domain
