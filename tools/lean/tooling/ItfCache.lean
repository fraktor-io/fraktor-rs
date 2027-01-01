-- SPDX-License-Identifier: Apache-2.0
import ItfCache.FetchSource
import ItfCache.Funs
import ItfCache.Layout
import ItfCache.MutantEdit
import ItfCache.MutantEntry
import ItfCache.SizeCap

/-!
Full-domain Lean 4 proofs for `tools/xtask/itf-cache-domain` (#2879, #2887).

Source Quint specifications:
- `tools/xtask/itf-cache-domain/specs/interface/itf_cache_contract.qnt`
  (`itf_cache_rules::kindConsistent`, `expectedEntryPasses`, `expectedCoveragePasses`,
   `observationHolds`, `contractHolds`)
- `tools/xtask/itf-cache-domain/specs/impl/itf_cache_impl.qnt`
  (`schemaCheckedBeforeIo`, `dualHashSoundness`, `traceStructureSoundness`,
   `coverageOneToOneSoundness`, `manifestPassIffAllHold`, `invariant`)
-/

open Aeneas Aeneas.Std Result
namespace itf_cache_domain

/-- Independent specification of trace-kind / `--mbt` metadata consistency
    (`itf_cache_rules::kindConsistent`). -/
def KindConsistent (kind : TraceKind) (manifest_mbt trace_has_mbt_meta : Bool) : Prop :=
  match kind with
  | .Run => manifest_mbt = trace_has_mbt_meta
  | .Test => manifest_mbt = false ∧ trace_has_mbt_meta = false

/-- Independent specification of static entry schema validity. -/
def SchemaHolds (f : SchemaFacts) (require_hashes : Bool) : Prop :=
  f.entry_id_valid = true ∧
  f.spec_path_valid = true ∧
  f.trace_path_valid = true ∧
  (match f.kind with
   | .Run => f.has_test_field = false
   | .Test => f.has_non_empty_test_name = true ∧ f.has_run_only_fields = false ∧ f.mbt_enabled = false) ∧
  (require_hashes = true → f.qnt_hash_valid = true ∧ f.itf_hash_valid = true)

/-- Independent specification of Req 2 cached ITF JSON structural, kind, and symbol validity. -/
def TraceHolds (f : TraceStructureFacts) : Prop :=
  f.trace_present = true ∧
  f.hash_matches = true ∧
  f.json_valid = true ∧
  f.has_non_empty_states = true ∧
  f.meta_valid = true ∧
  KindConsistent f.kind f.manifest_mbt f.trace_has_mbt_meta ∧
  f.symbol_present_in_qnt = true

/-- Independent specification of Req 1 fail-closed 1:1 coverage
    (`itf_cache_rules::expectedCoveragePasses`). -/
def CoverageHolds (f : CoverageFacts) (require_full_coverage : Bool) : Prop :=
  require_full_coverage = false ∨
  (f.replays_readable = true ∧
   f.required_targets ≠ 0#u32 ∧
   f.uncovered_targets = 0#u32 ∧
   f.orphaned_entries = 0#u32)

private theorem u32_gt_zero_iff (n : Std.U32) : (n > 0#u32) ↔ n ≠ 0#u32 := by
  constructor
  · intro hgt heq
    subst heq
    scalar_tac
  · intro hne
    have hval : n.val ≠ 0 := by
      intro h0
      apply hne
      apply UScalar.eq_of_val_eq
      exact h0
    scalar_tac

private theorem schema_verdict_total (f : SchemaFacts) (req : Bool) :
    ∃ sv, schema_verdict f req = ok sv := by
  cases f with
  | mk e s t k ht hnt hr hm hq hi =>
    cases e <;> cases s <;> cases t <;> cases k <;> cases ht <;>
      cases hnt <;> cases hr <;> cases hm <;> cases req <;> cases hq <;> cases hi <;>
      exact ⟨_, rfl⟩

private theorem trace_structure_verdict_total (f : TraceStructureFacts) :
    ∃ tv, trace_structure_verdict f = ok tv := by
  cases f with
  | mk p h j st m k mm tm sym =>
    cases p <;> cases h <;> cases j <;> cases st <;> cases m <;>
      cases k <;> cases mm <;> cases tm <;> cases sym <;>
      simp [trace_structure_verdict]

private theorem coverage_verdict_total_and_ne_not_required (f : CoverageFacts) :
    ∃ cv, coverage_verdict f true = ok cv ∧ cv ≠ .NotRequired := by
  unfold coverage_verdict
  cases hread : f.replays_readable
  · exact ⟨.ReplaysUnreadable, by simp, CoverageVerdict.noConfusion⟩
  · by_cases hreq : f.required_targets = 0#u32
    · exact ⟨.NoQuintTargets, by simp [hreq], CoverageVerdict.noConfusion⟩
    · by_cases hunc : f.uncovered_targets > 0#u32
      · by_cases horph : f.orphaned_entries > 0#u32
        · exact ⟨.UncoveredAndOrphaned, by simp [hreq, hunc, horph], CoverageVerdict.noConfusion⟩
        · exact ⟨.UncoveredTargets, by simp [hreq, hunc, horph], CoverageVerdict.noConfusion⟩
      · by_cases horph : f.orphaned_entries > 0#u32
        · exact ⟨.OrphanedEntries, by simp [hreq, hunc, horph], CoverageVerdict.noConfusion⟩
        · exact ⟨.Covered, by simp [hreq, hunc, horph], CoverageVerdict.noConfusion⟩

/-- Full-domain characterization: `validate_schema_version` accepts `1#u32` and rejects every
    other `u32`. -/
theorem schema_version_valid_iff (v : Std.U32) :
    validate_schema_version v = ok true ↔ v = 1#u32 := by
  unfold validate_schema_version SCHEMA_VERSION
  simp

/-- Exact full-domain characterization of `schema_verdict` returning `Valid`. -/
theorem schema_verdict_valid_iff (f : SchemaFacts) (require_hashes : Bool) :
    schema_verdict f require_hashes = ok .Valid ↔ SchemaHolds f require_hashes := by
  cases f with
  | mk e s t k ht hnt hr hm hq hi =>
    cases e <;> cases s <;> cases t <;> cases k <;> cases ht <;>
      cases hnt <;> cases hr <;> cases hm <;> cases require_hashes <;> cases hq <;> cases hi <;>
      simp [schema_verdict, SchemaHolds]

/-- `kind == Test` with `mbt: true` never passes static schema validation. -/
theorem schema_rejects_test_with_mbt (f : SchemaFacts) (require_hashes : Bool)
    (hk : f.kind = .Test) (hm : f.mbt_enabled = true) :
    schema_verdict f require_hashes ≠ ok .Valid := by
  intro hvalid
  have hh := (schema_verdict_valid_iff f require_hashes).mp hvalid
  rcases hh with ⟨_, _, _, hkind, _⟩
  rw [hk] at hkind
  rcases hkind with ⟨_, _, hmf⟩
  rw [hm] at hmf
  exact Bool.noConfusion hmf

/-- Exact full-domain characterization of `closure_verdict` returning `Ok`. -/
theorem closure_verdict_ok_iff (obs : ClosureObservation) :
    closure_verdict obs = ok .Ok ↔ obs = .HashMatches := by
  cases obs <;> simp [closure_verdict]

/-- Exact full-domain characterization of `trace_structure_verdict` returning `Valid` (Req 2). -/
theorem trace_structure_valid_iff (f : TraceStructureFacts) :
    trace_structure_verdict f = ok .Valid ↔ TraceHolds f := by
  cases f with
  | mk p h j st m k mm tm sym =>
    cases p <;> cases h <;> cases j <;> cases st <;> cases m <;>
      cases k <;> cases mm <;> cases tm <;> cases sym <;>
      simp [trace_structure_verdict, TraceHolds, KindConsistent]

/-- Req 2 soundness: empty `states` never yields `TraceStructureVerdict.Valid`. -/
theorem trace_rejects_empty_states (f : TraceStructureFacts)
    (he : f.has_non_empty_states = false) :
    trace_structure_verdict f ≠ ok .Valid := by
  intro hvalid
  have hh := (trace_structure_valid_iff f).mp hvalid
  rcases hh with ⟨_, _, _, hst, _, _, _⟩
  rw [he] at hst
  exact Bool.noConfusion hst

/-- Req 2 soundness: missing `.qnt` `init`/`step`/`test` symbol never yields `Valid`. -/
theorem trace_rejects_missing_symbol (f : TraceStructureFacts)
    (hs : f.symbol_present_in_qnt = false) :
    trace_structure_verdict f ≠ ok .Valid := by
  intro hvalid
  have hh := (trace_structure_valid_iff f).mp hvalid
  rcases hh with ⟨_, _, _, _, _, _, hsym⟩
  rw [hs] at hsym
  exact Bool.noConfusion hsym

/-- Req 2 soundness: a `Test` trace carrying `--mbt` metadata or `mbt: true` never yields `Valid`. -/
theorem trace_rejects_test_mbt_meta (f : TraceStructureFacts)
    (hk : f.kind = .Test) (hm : f.manifest_mbt = true ∨ f.trace_has_mbt_meta = true) :
    trace_structure_verdict f ≠ ok .Valid := by
  intro hvalid
  have hh := (trace_structure_valid_iff f).mp hvalid
  rcases hh with ⟨_, _, _, _, _, hkc, _⟩
  unfold KindConsistent at hkc
  rw [hk] at hkc
  rcases hkc with ⟨hmm, htm⟩
  cases hm with
  | inl h1 => rw [h1] at hmm; exact Bool.noConfusion hmm
  | inr h2 => rw [h2] at htm; exact Bool.noConfusion htm

/-- Schema-before-IO soundness (`itf_cache_impl::schemaCheckedBeforeIo`): any failing static schema
    returns `EntryVerdict.SchemaFailed sv` regardless of closure or trace observations. -/
theorem entry_verdict_schema_first (s : SchemaFacts) (c : ClosureObservation)
    (t : TraceStructureFacts) (sv : SchemaVerdict)
    (hs : schema_verdict s true = ok sv) (hne : sv ≠ .Valid) :
    entry_verdict s c t = ok (.SchemaFailed sv) := by
  unfold entry_verdict
  rw [hs]
  simp only [bind_ok]
  cases sv with
  | Valid => exact False.elim (hne rfl)
  | InvalidEntryId | InvalidSpecPath | InvalidTracePath | RunSpecifiesTest
  | TestMissingName | TestSpecifiesRunFields | TestEnablesMbt
  | InvalidQntHash | InvalidItfHash =>
    rfl

/-- Exact full-domain characterization of `entry_verdict` returning `Pass`
    (`itf_cache_rules::expectedEntryPasses`, `dualHashSoundness`, `traceStructureSoundness`). -/
theorem entry_verdict_pass_iff (s : SchemaFacts) (c : ClosureObservation)
    (t : TraceStructureFacts) :
    entry_verdict s c t = ok .Pass ↔
      SchemaHolds s true ∧ c = .HashMatches ∧ TraceHolds t := by
  rcases schema_verdict_total s true with ⟨sv, hsv⟩
  rcases trace_structure_verdict_total t with ⟨tv, htv⟩
  have hsv_iff := schema_verdict_valid_iff s true
  have htv_iff := trace_structure_valid_iff t
  unfold entry_verdict
  rw [hsv]
  simp only [bind_ok]
  cases sv with
  | Valid =>
    cases c with
    | HashMatches =>
      simp only [closure_verdict, bind_ok]
      rw [htv]
      simp only [bind_ok]
      cases tv with
      | Valid =>
        constructor
        · intro _
          exact ⟨hsv_iff.mp hsv, trivial, htv_iff.mp htv⟩
        · intro _
          rfl
      | MissingTrace | TraceTamper | InvalidTraceJson | EmptyTraceStates
      | InvalidTraceMeta | TraceKindMismatch | MissingSpecSymbol =>
        simp only [ok.injEq, reduceCtorEq, false_iff, not_and]
        intro _ _ ht_holds
        have htv' := htv_iff.mpr ht_holds
        rw [htv] at htv'
        simp at htv'
    | HashMismatch | MissingRoot | MissingImport | CyclicImport | ParseFailed | Unreadable =>
      simp only [closure_verdict, bind_ok]
      rw [htv]
      simp [bind_ok]
  | InvalidEntryId | InvalidSpecPath | InvalidTracePath | RunSpecifiesTest
  | TestMissingName | TestSpecifiesRunFields | TestEnablesMbt
  | InvalidQntHash | InvalidItfHash =>
    simp only [ok.injEq, reduceCtorEq, false_iff, not_and]
    intro hs_holds
    have hsv' := hsv_iff.mpr hs_holds
    rw [hsv] at hsv'
    simp at hsv'

/-- Req 1: when full coverage is not required, `coverage_verdict` always returns `NotRequired`. -/
theorem coverage_not_required (f : CoverageFacts) :
    coverage_verdict f false = ok .NotRequired := by
  rfl

/-- Req 1 fail-closed: unreadable `mbt-replays/` always returns `ReplaysUnreadable` when full
    coverage is required. -/
theorem coverage_fails_closed_on_unreadable (f : CoverageFacts)
    (hu : f.replays_readable = false) :
    coverage_verdict f true = ok .ReplaysUnreadable := by
  unfold coverage_verdict
  simp [hu]

/-- Req 1 fail-closed: zero `job == "quint"` targets always returns `NoQuintTargets`. -/
theorem coverage_fails_closed_on_zero_targets (f : CoverageFacts)
    (hr : f.replays_readable = true) (hz : f.required_targets = 0#u32) :
    coverage_verdict f true = ok .NoQuintTargets := by
  unfold coverage_verdict
  simp [hr, hz]

/-- Req 1 exact full-domain 1:1 coverage theorem (`itf_cache_impl::coverageOneToOneSoundness`):
    over all `u32` counts, `coverage_verdict f true = ok .Covered` iff replays are readable,
    at least one quint target exists, 0 targets are uncovered, and 0 entries are orphaned. -/
theorem coverage_one_to_one_iff (f : CoverageFacts) :
    coverage_verdict f true = ok .Covered ↔
      f.replays_readable = true ∧
      f.required_targets ≠ 0#u32 ∧
      f.uncovered_targets = 0#u32 ∧
      f.orphaned_entries = 0#u32 := by
  unfold coverage_verdict
  cases hread : f.replays_readable
  · simp
  · by_cases hreq : f.required_targets = 0#u32
    · simp [hreq]
    · by_cases hunc : f.uncovered_targets > 0#u32
      · have hunc_ne : f.uncovered_targets ≠ 0#u32 := (u32_gt_zero_iff _).mp hunc
        by_cases horph : f.orphaned_entries > 0#u32
        · simp [hreq, hunc, horph, hunc_ne]
        · simp [hreq, hunc, horph, hunc_ne]
      · have hunc_eq : f.uncovered_targets = 0#u32 := by
          by_contra hne
          exact hunc ((u32_gt_zero_iff _).mpr hne)
        by_cases horph : f.orphaned_entries > 0#u32
        · have horph_ne : f.orphaned_entries ≠ 0#u32 := (u32_gt_zero_iff _).mp horph
          simp [hreq, hunc, horph, horph_ne]
        · have horph_eq : f.orphaned_entries = 0#u32 := by
            by_contra hne
            exact horph ((u32_gt_zero_iff _).mpr hne)
          simp [hreq, hunc_eq, horph_eq]

/-- Req 1 fail-closed corollary: any uncovered target or orphaned entry prevents `Covered`. -/
theorem coverage_rejects_uncovered_or_orphaned (f : CoverageFacts)
    (h : f.uncovered_targets ≠ 0#u32 ∨ f.orphaned_entries ≠ 0#u32) :
    coverage_verdict f true ≠ ok .Covered := by
  intro hcov
  have hh := (coverage_one_to_one_iff f).mp hcov
  rcases hh with ⟨_, _, hunc, horph⟩
  cases h with
  | inl h1 => exact h1 hunc
  | inr h2 => exact h2 horph

/-- Exact full-domain characterization of `manifest_gate_verdict` returning `Pass`
    (`itf_cache_impl::manifestPassIffAllHold`). -/
theorem manifest_gate_pass_iff (ver issues : Std.U32) (cov : CoverageFacts)
    (req : Bool) :
    manifest_gate_verdict ver issues cov req = ok .Pass ↔
      ver = 1#u32 ∧ issues = 0#u32 ∧ CoverageHolds cov req := by
  unfold manifest_gate_verdict
  by_cases hver : ver = 1#u32
  · subst hver
    have hv : validate_schema_version 1#u32 = ok true := (schema_version_valid_iff 1#u32).mpr rfl
    rw [hv]
    simp only [bind_ok, ↓reduceIte]
    by_cases hiss : issues > 0#u32
    · have hiss_ne : issues ≠ 0#u32 := (u32_gt_zero_iff _).mp hiss
      simp [hiss, hiss_ne]
    · have hiss_eq : issues = 0#u32 := by
        by_contra hne
        exact hiss ((u32_gt_zero_iff _).mpr hne)
      simp only [hiss, ↓reduceIte]
      simp only [hiss_eq, true_and]
      cases req
      · simp [coverage_verdict, CoverageHolds]
      · have hcov_iff := coverage_one_to_one_iff cov
        unfold CoverageHolds
        simp only [Bool.true_eq_false, false_or]
        rcases coverage_verdict_total_and_ne_not_required cov with ⟨cv, hcv, hne⟩
        rw [hcv]
        simp only [bind_ok]
        cases cv with
        | Covered =>
          constructor
          · intro _
            exact hcov_iff.mp hcv
          · intro _
            rfl
        | NotRequired =>
          exact False.elim (hne rfl)
        | ReplaysUnreadable | NoQuintTargets | UncoveredTargets | OrphanedEntries | UncoveredAndOrphaned =>
          simp only [ok.injEq, reduceCtorEq, false_iff]
          intro hholds
          have hcov' := hcov_iff.mpr hholds
          rw [hcv] at hcov'
          simp at hcov'
  · have hv : validate_schema_version ver = ok false := by
      unfold validate_schema_version SCHEMA_VERSION
      simp [hver]
    rw [hv]
    simp [hver]

/-- Issue #2957 safety property: a mutated-spec negative-control entry is never regenerated from
    the unmutated baseline spec (`GenerateBaseline` is unreachable when `is_mutant_entry = true`). -/
theorem mutant_generate_never_overwrites_baseline (f : MutantGenerateFacts)
    (hmut : f.is_mutant_entry = true) :
    mutant_generate_verdict f ≠ ok .GenerateBaseline := by
  cases f with
  | mk im hm md sm sel =>
    simp at hmut
    subst hmut
    cases hm <;> cases md <;> cases sm <;> cases sel <;> simp [mutant_generate_verdict]

/-- Full-domain characterization of `mutant_generate_verdict` allowing mutant regeneration:
    requires a mutant entry, an explicit mutant source that differs from the baseline closure, and
    no conflicting `--skip-mutants` flag (#2957). -/
theorem mutant_generate_mutant_iff (f : MutantGenerateFacts) :
    mutant_generate_verdict f = ok .GenerateMutant ↔
      f.is_mutant_entry = true ∧
      f.has_mutant_source = true ∧
      f.mutant_differs_from_baseline = true ∧
      f.skip_mutants = false := by
  cases f with
  | mk im hm md sm sel =>
    cases im <;> cases hm <;> cases md <;> cases sm <;> cases sel <;>
      simp [mutant_generate_verdict]

/-- Full-domain characterization of `mutant_generate_verdict` skipping a mutant entry:
    requires a mutant entry, no mutant source, `--skip-mutants`, and bulk selection (not named
    explicitly by entry ID) (#2957). -/
theorem mutant_generate_skip_iff (f : MutantGenerateFacts) :
    mutant_generate_verdict f = ok .SkipMutant ↔
      f.is_mutant_entry = true ∧
      f.has_mutant_source = false ∧
      f.skip_mutants = true ∧
      f.selected_by_entry_id = false := by
  cases f with
  | mk im hm md sm sel =>
    cases im <;> cases hm <;> cases md <;> cases sm <;> cases sel <;>
      simp [mutant_generate_verdict]

/-- Full-domain characterization of `mutant_generate_verdict` allowing baseline regeneration:
    holds iff the entry is non-mutant and no mutant source override was supplied (#2957). -/
theorem mutant_generate_baseline_iff (f : MutantGenerateFacts) :
    mutant_generate_verdict f = ok .GenerateBaseline ↔
      f.is_mutant_entry = false ∧ f.has_mutant_source = false := by
  cases f with
  | mk im hm md sm sel =>
    cases im <;> cases hm <;> cases md <;> cases sm <;> cases sel <;>
      simp [mutant_generate_verdict]

/-- Full-domain characterization of `mutant_divergence_verdict`: flags `MatchesBaseline` iff the
    entry is a mutant entry whose trace matches a sibling baseline trace (#2957). -/
theorem mutant_divergence_matches_baseline_iff (f : MutantDivergenceFacts) :
    mutant_divergence_verdict f = ok .MatchesBaseline ↔
      f.is_mutant_entry = true ∧ f.matches_baseline_trace = true := by
  cases f with
  | mk im mb =>
    cases im <;> cases mb <;> simp [mutant_divergence_verdict]

end itf_cache_domain
