-- SPDX-License-Identifier: Apache-2.0
import ToolsCheck.Funs

open Aeneas Aeneas.Std Result
namespace tools_check_domain

/-- Fail-closed: an unavailable diff always forces `check-tools` to run when not `docs_only`. -/
theorem fail_closed_unavailable (e : EventKind) :
    should_run_check_tools ⟨e, false, .Unavailable⟩ = ok true := by
  cases e <;> rfl

/-- Fail-closed: an empty diff always forces `check-tools` to run when not `docs_only`. -/
theorem fail_closed_empty (e : EventKind) :
    should_run_check_tools ⟨e, false, .Empty⟩ = ok true := by
  cases e <;> rfl

/-- Hourly `schedule` runs unconditionally execute `check-tools`, regardless of `docs_only`. -/
theorem schedule_always_runs (docs_only : Bool) (d : DiffState) :
    should_run_check_tools ⟨.Schedule, docs_only, d⟩ = ok true := by
  cases docs_only <;> cases d <;> rfl

/-- `workflow_dispatch` runs unconditionally execute `check-tools`, regardless of `docs_only`. -/
theorem workflow_dispatch_always_runs (docs_only : Bool) (d : DiffState) :
    should_run_check_tools ⟨.WorkflowDispatch, docs_only, d⟩ = ok true := by
  cases docs_only <;> cases d <;> rfl

/-- Documentation-only pull requests and merge groups skip `check-tools` (handled by `docs-check`). -/
theorem docs_only_skips (d : DiffState) :
    should_run_check_tools ⟨.PullRequest, true, d⟩ = ok false ∧
    should_run_check_tools ⟨.MergeGroup, true, d⟩ = ok false := by
  constructor <;> cases d <;> rfl

/-- Product-code-only PRs and merge groups skip `check-tools`. -/
theorem product_code_only_skips_pr_and_mq :
    should_run_check_tools ⟨.PullRequest, false, .ProductCodeOnly⟩ = ok false ∧
    should_run_check_tools ⟨.MergeGroup, false, .ProductCodeOnly⟩ = ok false :=
  ⟨rfl, rfl⟩

/-- Every path kind except product code and product records requires `check-tools`. -/
theorem non_product_path_requires_check_tools (k : PathKind)
    (h : k ≠ .ProductCrateCode ∧ k ≠ .ProductRecord) :
    path_requires_check_tools k = ok true := by
  cases k with
  | ProductCrateCode => exact False.elim (h.1 rfl)
  | ProductRecord => exact False.elim (h.2 rfl)
  | _ => rfl

/-- Combining any path but product code and records into any diff state forces `should_run_check_tools = ok true`. -/
theorem non_product_path_forces_run (e : EventKind) (s : DiffState) (k : PathKind)
    (h : k ≠ .ProductCrateCode ∧ k ≠ .ProductRecord) :
    (do let s' ← combine_path s k; should_run_check_tools ⟨e, false, s'⟩) = ok true := by
  cases k with
  | ProductCrateCode => exact False.elim (h.1 rfl)
  | ProductRecord => exact False.elim (h.2 rfl)
  | _ => cases s <;> cases e <;> simp [combine_path, path_requires_check_tools, should_run_check_tools]

/-- No later path, a product record included, clears a requirement that an earlier path or a failed diff set. -/
theorem required_diff_state_absorbs_every_path (e : EventKind) (s : DiffState) (k : PathKind)
    (h : s = .Unavailable ∨ s = .HasNonProductPath) :
    (do let s' ← combine_path s k; should_run_check_tools ⟨e, false, s'⟩) = ok true := by
  rcases h with rfl | rfl <;> cases e <;> cases k <;> simp [combine_path, should_run_check_tools]

/-- Gate soundness: when `check-tools` is required, a skipped `check-tools` never passes (#2477). -/
theorem gate_rejects_skipped_when_required (tests lints : JobOutcome) :
    check_gate_verdict tests lints true .Skipped = ok .Fail := by
  cases tests <;> cases lints <;> simp [check_gate_verdict]

/-- Gate soundness: when `check-tools` is required, a failed or cancelled `check-tools` never passes. -/
theorem gate_rejects_failed_or_cancelled_when_required (tests lints : JobOutcome) :
    check_gate_verdict tests lints true .Failure = ok .Fail ∧
    check_gate_verdict tests lints true .Cancelled = ok .Fail := by
  constructor <;> cases tests <;> cases lints <;> simp [check_gate_verdict]

/-- Gate soundness: when `check-tools` is legitimately skipped, `check` passes without requiring it. -/
theorem gate_passes_skipped_when_not_required :
    check_gate_verdict .Success .Success false .Skipped = ok .Pass := by
  simp [check_gate_verdict]

/-- Gate soundness: even when `check-tools` is not required, a failed or cancelled run fails the gate. -/
theorem gate_rejects_failed_or_cancelled_when_not_required (tests lints : JobOutcome) :
    check_gate_verdict tests lints false .Failure = ok .Fail ∧
    check_gate_verdict tests lints false .Cancelled = ok .Fail := by
  constructor <;> cases tests <;> cases lints <;> simp [check_gate_verdict]

/-- Exact characterization of when `check_gate_verdict` returns `Pass`. -/
theorem gate_pass_iff (tests lints tools : JobOutcome) (tools_required : Bool) :
    check_gate_verdict tests lints tools_required tools = ok .Pass ↔
      tests = .Success ∧
      lints = .Success ∧
      (tools = .Success ∨ (tools_required = false ∧ tools = .Skipped)) := by
  cases tests <;> cases lints <;> cases tools_required <;> cases tools <;>
    simp [check_gate_verdict]

/-- `joinedOf` in `tools/xtask/specs/boundary/check_tools_receipts_boundary.qnt`: a matrix that ended
well while its gate did not is a failure, and any other result of the matrix stays as it is. -/
theorem joined_outcome_spec (outcome gate : JobOutcome) :
    (outcome = .Success → gate ≠ .Success → joined_outcome outcome gate = ok .Failure) ∧
    (outcome ≠ .Success ∨ gate = .Success → joined_outcome outcome gate = ok outcome) := by
  cases outcome <;> cases gate <;> simp [joined_outcome]

/-- `acceptedIsWhole` in `tools/xtask/specs/boundary/check_tools_receipts_boundary.qnt`, for the
results that `check` reads: `check-tools` passes only when its matrix and its gate succeeded, or
when the diff did not select it and the matrix was skipped. -/
theorem joined_gate_pass_iff (tests lints outcome gate : JobOutcome) (tools_required : Bool) :
    (do let tools ← joined_outcome outcome gate
        check_gate_verdict tests lints tools_required tools) = ok .Pass ↔
      tests = .Success ∧
      lints = .Success ∧
      ((outcome = .Success ∧ gate = .Success) ∨ (tools_required = false ∧ outcome = .Skipped)) := by
  cases tests <;> cases lints <;> cases tools_required <;> cases outcome <;> cases gate <;>
    simp [joined_outcome, check_gate_verdict]

/-! ## Selection of `quint-pr-checks` (#2879)

The statements below translate `tools/xtask/specs/quint_pr_checks.qnt`. Each names the definition or
the law of that model that it states for the extracted Rust code. The model's strings are the
constructors here: `"no_quint_check_path"` is `NoQuintCheckPath`, and so on. -/

/-- `shouldRunQuintPrChecks`: the job runs iff the event is a pull request that is not
documentation-only and whose diff is not known to be free of Quint check inputs. -/
theorem should_run_quint_pr_checks_iff (e : EventKind) (docs_only : Bool) (d : QuintPrDiffState) :
    should_run_quint_pr_checks ⟨e, docs_only, d⟩ = ok true ↔
      e = .PullRequest ∧ docs_only = false ∧ d ≠ .NoQuintCheckPath := by
  cases e <;> cases docs_only <;> cases d <;> simp [should_run_quint_pr_checks]

/-- `shouldRunQuintPrChecks` is a total definition: the Rust decision returns a verdict on every input. -/
theorem should_run_quint_pr_checks_total (input : QuintPrChecksInput) :
    ∃ b, should_run_quint_pr_checks input = ok b := by
  obtain ⟨e, docs_only, d⟩ := input
  cases e <;> cases docs_only <;> cases d <;> exact ⟨_, rfl⟩

/-- `onlyPullRequestsRun`: every event other than a pull request skips the job. -/
theorem quint_pr_checks_skip_non_pr (e : EventKind) (docs_only : Bool) (d : QuintPrDiffState)
    (h : e ≠ .PullRequest) :
    should_run_quint_pr_checks ⟨e, docs_only, d⟩ = ok false := by
  cases e with
  | PullRequest => exact False.elim (h rfl)
  | _ => rfl

/-- `docsOnlySkips`: documentation-only changes skip the job. -/
theorem quint_pr_checks_skip_docs_only (e : EventKind) (d : QuintPrDiffState) :
    should_run_quint_pr_checks ⟨e, true, d⟩ = ok false := by
  cases e <;> rfl

/-- `unknownDiffRuns`: an unavailable or empty diff runs the job on a non-documentation pull request. -/
theorem quint_pr_checks_fail_closed :
    should_run_quint_pr_checks ⟨.PullRequest, false, .Unavailable⟩ = ok true ∧
    should_run_quint_pr_checks ⟨.PullRequest, false, .Empty⟩ = ok true :=
  ⟨rfl, rfl⟩

/-- `exactlyRequiringKindsRequire`: exactly the unmatched paths do not require the job. -/
theorem path_requires_quint_pr_checks_iff (k : QuintPrPathKind) :
    path_requires_quint_pr_checks k = ok true ↔ k ≠ .Other := by
  cases k <;> simp [path_requires_quint_pr_checks]

/-- `exactlyRequiringKindsRequire` at `"invalid_path"`: an empty, absolute, or `..` path requires the job. -/
theorem invalid_path_requires_quint_pr_checks :
    path_requires_quint_pr_checks .InvalidPath = ok true := rfl

/-- `absorbingDiffs`: `Unavailable` and `HasQuintCheckPath` absorb every further path. -/
theorem combine_quint_pr_path_absorbing (k : QuintPrPathKind) :
    combine_quint_pr_path .Unavailable k = ok .Unavailable ∧
    combine_quint_pr_path .HasQuintCheckPath k = ok .HasQuintCheckPath :=
  ⟨rfl, rfl⟩

/-- `requiringPathMarksDiff`: a requiring path moves every available diff to `HasQuintCheckPath`. -/
theorem combine_quint_pr_path_requiring (s : QuintPrDiffState) (k : QuintPrPathKind)
    (hs : s ≠ .Unavailable) (hk : k ≠ .Other) :
    combine_quint_pr_path s k = ok .HasQuintCheckPath := by
  cases s <;> cases k <;> simp_all [combine_quint_pr_path, path_requires_quint_pr_checks]

/-- `otherPathMarksDiff`: an unmatched path moves an empty or unmatched diff to `NoQuintCheckPath`. -/
theorem combine_quint_pr_path_other :
    combine_quint_pr_path .Empty .Other = ok .NoQuintCheckPath ∧
    combine_quint_pr_path .NoQuintCheckPath .Other = ok .NoQuintCheckPath := by
  constructor <;> simp [combine_quint_pr_path, path_requires_quint_pr_checks]

/-- `requiringPathRuns`: any requiring path makes a non-documentation pull request run the job, from
any diff state. -/
theorem requiring_path_forces_quint_pr_checks (s : QuintPrDiffState) (k : QuintPrPathKind)
    (h : k ≠ .Other) :
    (do let s' ← combine_quint_pr_path s k
        should_run_quint_pr_checks ⟨.PullRequest, false, s'⟩) = ok true := by
  cases s <;> cases k <;>
    simp_all [combine_quint_pr_path, path_requires_quint_pr_checks, should_run_quint_pr_checks]

/-- `foldMonotoneFromNonEmpty`: once a non-empty diff requires the job, no further path cancels it. -/
theorem combine_quint_pr_path_monotone (s : QuintPrDiffState) (k : QuintPrPathKind)
    (hs : s ≠ .Empty)
    (h : should_run_quint_pr_checks ⟨.PullRequest, false, s⟩ = ok true) :
    (do let s' ← combine_quint_pr_path s k
        should_run_quint_pr_checks ⟨.PullRequest, false, s'⟩) = ok true := by
  cases s <;> simp_all [combine_quint_pr_path, should_run_quint_pr_checks]

/-! ## The plan and the receipts of the shards

The statements below translate `tools/xtask/specs/boundary/check_tools_receipts_boundary.qnt`. The
list `owners` has one entry for each member of the model's `TOOLS`: the shard that the plan names,
or `none` when the plan does not name it. `unknown` counts the names of the plan outside `TOOLS`. -/

/-- `c.owners.keys() == TOOLS`: the plan names everything that `check-tools` runs, and nothing else. -/
def NamesTools (owners : List (Option U32)) (unknown : Usize) : Prop :=
  unknown.val = 0 ∧ ∀ owner ∈ owners, owner ≠ none

/-- `isPlan`: moreover, each named shard is one of the matrix. -/
def IsPlan (owners : List (Option U32)) (unknown : Usize) (shards : U32) : Prop :=
  NamesTools owners unknown ∧
    ∀ shard : U32, some shard ∈ owners → 1 ≤ shard.val ∧ shard.val ≤ shards.val

theorem ok_of {T : Type} {m : Result T} {p : T → Prop} (h : m ⦃ r => p r ⦄) :
    ∃ r, m = ok r ∧ p r := by
  cases hm : m with
  | ret r => exact ⟨r, rfl, by simpa [hm] using h⟩
  | _ => simp_all

theorem slice_index_ok {T : Type} (items : Slice T) (i : Usize) (h : i.val < items.val.length) :
    Slice.index_usize items i = ok (items.val[i.val]'h) := by
  simp [Slice.index_usize, h]

theorem all_named_loop_spec (owners : Slice (Option U32)) :
    ∀ (k : Nat) (all : Bool) (i : Usize), i.val + k = owners.val.length →
      receipts.all_named_loop owners all i ⦃ r =>
        r = true ↔ all = true ∧ ∀ owner ∈ owners.val.drop i.val, owner ≠ none ⦄ := by
  intro k
  induction k with
  | zero =>
    intro all i hi
    rw [receipts.all_named_loop]
    have hnot : ¬ (i < Slice.len owners) := by scalar_tac
    have hdrop : owners.val.drop i.val = [] := List.drop_eq_nil_of_le (by scalar_tac)
    simp [hnot, hdrop]
  | succ k ih =>
    intro all i hi
    rw [receipts.all_named_loop]
    have hlt : i < Slice.len owners := by scalar_tac
    have hlt_nat : i.val < owners.val.length := by scalar_tac
    rw [List.drop_eq_getElem_cons hlt_nat]
    simp only [hlt, ↓reduceIte, slice_index_ok owners i hlt_nat, bind_ok]
    cases all <;> simp only [Bool.false_eq_true, ↓reduceIte, bind_ok] <;>
      step as ⟨ i1, hi1 ⟩ <;>
      have hi1' : i1.val = i.val + 1 := by scalar_tac
    all_goals
      refine WP.spec_mono (ih _ i1 (by scalar_tac)) ?_
      intro r hr
      rw [hr, hi1']
      cases owners.val[i.val] <;> simp

theorem all_inside_loop_spec (owners : Slice (Option U32)) (shards : U32) :
    ∀ (k : Nat) (all : Bool) (i : Usize), i.val + k = owners.val.length →
      receipts.all_inside_loop owners shards all i ⦃ r =>
        r = true ↔ all = true ∧ ∀ shard : U32, some shard ∈ owners.val.drop i.val →
          1 ≤ shard.val ∧ shard.val ≤ shards.val ⦄ := by
  intro k
  induction k with
  | zero =>
    intro all i hi
    rw [receipts.all_inside_loop]
    have hnot : ¬ (i < Slice.len owners) := by scalar_tac
    have hdrop : owners.val.drop i.val = [] := List.drop_eq_nil_of_le (by scalar_tac)
    simp [hnot, hdrop]
  | succ k ih =>
    intro all i hi
    rw [receipts.all_inside_loop]
    have hlt : i < Slice.len owners := by scalar_tac
    have hlt_nat : i.val < owners.val.length := by scalar_tac
    have inside : ∀ owner : Option U32, ∃ b, receipts.is_inside owner shards = ok b ∧
        (b = true ↔ ∀ shard : U32, some shard = owner →
          1 ≤ shard.val ∧ shard.val ≤ shards.val) := by
      intro owner
      cases owner with
      | none => exact ⟨true, rfl, by simp⟩
      | some shard =>
        by_cases h : 1#u32 ≤ shard
        · refine ⟨decide (shard ≤ shards), by simp [receipts.is_inside, h], ?_⟩
          have h' : 1 ≤ shard.val := by scalar_tac
          simp [h']
        · refine ⟨false, by simp [receipts.is_inside, h], ?_⟩
          have h' : ¬ 1 ≤ shard.val := by scalar_tac
          simp [h']
    obtain ⟨b, hb, hiff⟩ := inside (owners.val[i.val]'hlt_nat)
    rw [List.drop_eq_getElem_cons hlt_nat]
    simp only [hlt, ↓reduceIte, slice_index_ok owners i hlt_nat, bind_ok, hb]
    cases all <;> simp only [Bool.false_eq_true, ↓reduceIte, bind_ok] <;>
      step as ⟨ i1, hi1 ⟩ <;>
      have hi1' : i1.val = i.val + 1 := by scalar_tac
    · refine WP.spec_mono (ih _ i1 (by scalar_tac)) ?_
      intro r hr
      rw [hr]
      simp
    · refine WP.spec_mono (ih _ i1 (by scalar_tac)) ?_
      intro r hr
      rw [hr, hi1', hiff]
      simp only [List.mem_cons]
      constructor
      · rintro ⟨head, tail⟩ shard (h | h)
        · exact head shard h
        · exact tail shard h
      · intro h
        exact ⟨fun shard hs => h shard (Or.inl hs), fun shard hs => h shard (Or.inr hs)⟩

theorem all_true_loop_spec (flags : Slice Bool) :
    ∀ (k : Nat) (all : Bool) (i : Usize), i.val + k = flags.val.length →
      receipts.all_true_loop flags all i ⦃ r =>
        r = true ↔ all = true ∧ ∀ flag ∈ flags.val.drop i.val, flag = true ⦄ := by
  intro k
  induction k with
  | zero =>
    intro all i hi
    rw [receipts.all_true_loop]
    have hnot : ¬ (i < Slice.len flags) := by scalar_tac
    have hdrop : flags.val.drop i.val = [] := List.drop_eq_nil_of_le (by scalar_tac)
    simp [hnot, hdrop]
  | succ k ih =>
    intro all i hi
    rw [receipts.all_true_loop]
    have hlt : i < Slice.len flags := by scalar_tac
    have hlt_nat : i.val < flags.val.length := by scalar_tac
    rw [List.drop_eq_getElem_cons hlt_nat]
    simp only [hlt, ↓reduceIte, slice_index_ok flags i hlt_nat]
    cases all <;> simp only [Bool.false_eq_true, ↓reduceIte, bind_ok] <;>
      step as ⟨ i1, hi1 ⟩ <;>
      have hi1' : i1.val = i.val + 1 := by scalar_tac
    all_goals
      refine WP.spec_mono (ih _ i1 (by scalar_tac)) ?_
      intro r hr
      rw [hr, hi1']
      cases flags.val[i.val] <;> simp

theorem all_named_spec (owners : Slice (Option U32)) :
    ∃ r, receipts.all_named owners = ok r ∧ (r = true ↔ ∀ owner ∈ owners.val, owner ≠ none) := by
  obtain ⟨r, hr, hiff⟩ :=
    ok_of (all_named_loop_spec owners owners.val.length true 0#usize (by simp))
  exact ⟨r, hr, by simpa using hiff⟩

theorem all_inside_spec (owners : Slice (Option U32)) (shards : U32) :
    ∃ r, receipts.all_inside owners shards = ok r ∧
      (r = true ↔ ∀ shard : U32, some shard ∈ owners.val →
        1 ≤ shard.val ∧ shard.val ≤ shards.val) := by
  obtain ⟨r, hr, hiff⟩ :=
    ok_of (all_inside_loop_spec owners shards owners.val.length true 0#usize (by simp))
  exact ⟨r, hr, by simpa using hiff⟩

theorem all_true_spec (flags : Slice Bool) :
    ∃ r, receipts.all_true flags = ok r ∧ (r = true ↔ ∀ flag ∈ flags.val, flag = true) := by
  obtain ⟨r, hr, hiff⟩ :=
    ok_of (all_true_loop_spec flags flags.val.length true 0#usize (by simp))
  exact ⟨r, hr, by simpa using hiff⟩

/-- `isPlan` decides the plan: `Complete` for a plan of the matrix and for no other. A plan that
names everything but gives something to a shard outside the matrix is `Outside`. -/
theorem plan_verdict_spec (owners : Slice (Option U32)) (unknown : Usize) (shards : U32) :
    ∃ v, receipts.plan_verdict owners unknown shards = ok v ∧
      (v = .Complete ↔ IsPlan owners.val unknown shards) ∧
      (v = .Complete ∨ v = .Outside ↔ NamesTools owners.val unknown) := by
  obtain ⟨named, hn, named_iff⟩ := all_named_spec owners
  obtain ⟨inside, hi, inside_iff⟩ := all_inside_spec owners shards
  unfold receipts.plan_verdict IsPlan NamesTools
  rw [← named_iff, ← inside_iff, hn, hi]
  have hz : unknown > 0#usize ↔ ¬ unknown.val = 0 := by constructor <;> intro h <;> scalar_tac
  cases named <;> cases inside <;> by_cases h : unknown.val = 0 <;> simp [hz, h]

/-- `receiptsAfter`: a shard leaves a receipt exactly when the plan names everything, each of its
steps succeeded, and it left out none of its parts. -/
theorem leaves_receipt_iff (owners : Slice (Option U32)) (unknown : Usize) (shards : U32)
    (succeeded : Slice Bool) (ran_its_parts : Bool) :
    (do let plan ← receipts.plan_verdict owners unknown shards
        receipts.leaves_receipt plan succeeded ran_its_parts) = ok true ↔
      NamesTools owners.val unknown ∧ ran_its_parts = true ∧
        ∀ step ∈ succeeded.val, step = true := by
  obtain ⟨plan, hp, -, names⟩ := plan_verdict_spec owners unknown shards
  obtain ⟨all, ha, all_iff⟩ := all_true_spec succeeded
  rw [← names, ← all_iff, hp, bind_ok]
  cases plan <;> cases ran_its_parts <;> simp [receipts.leaves_receipt, ha]

/-- `received` in `verdictOf`: `check` accepts the receipts exactly when the plan is one of the
matrix and the receipt of each of its shards lists what the plan gives it. -/
theorem accepts_receipts_iff (owners : Slice (Option U32)) (unknown : Usize) (shards : U32)
    (matching : Slice Bool) :
    (do let plan ← receipts.plan_verdict owners unknown shards
        receipts.accepts_receipts plan matching) = ok true ↔
      IsPlan owners.val unknown shards ∧ ∀ receipt ∈ matching.val, receipt = true := by
  obtain ⟨plan, hp, complete, -⟩ := plan_verdict_spec owners unknown shards
  obtain ⟨all, ha, all_iff⟩ := all_true_spec matching
  rw [← complete, ← all_iff, hp, bind_ok]
  cases plan <;> simp [receipts.accepts_receipts, ha]

/-- Both decisions answer on every input. A `false` is a refusal and never a crash. -/
theorem receipts_total (plan : receipts.PlanVerdict) (flags : Slice Bool) (ran_its_parts : Bool) :
    (∃ r, receipts.leaves_receipt plan flags ran_its_parts = ok r) ∧
    (∃ r, receipts.accepts_receipts plan flags = ok r) := by
  obtain ⟨all, ha, -⟩ := all_true_spec flags
  cases plan <;> cases ran_its_parts <;>
    simp [receipts.leaves_receipt, receipts.accepts_receipts, ha]

end tools_check_domain
