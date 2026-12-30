-- SPDX-License-Identifier: Apache-2.0
import MergeGroupGate.Funs

namespace MergeGroupGate
open Aeneas Aeneas.Std Result check_domain check_domain.merge_group_gate

theorem merge_group_skips_ci_quint (disp : Bool) :
    ci_quint_runs .MergeGroup disp = ok false := by
  rfl

theorem merge_group_skips_ci_itf_mbt (docs_only draft : Bool) :
    ci_itf_mbt_runs .MergeGroup docs_only draft = ok false := by
  simp [ci_itf_mbt_runs]

theorem merge_group_skips_quint_verify_pr (due draft : Bool) :
    quint_verify_pr_runs .MergeGroup due draft = ok false := by
  rfl

theorem merge_group_skips_quint_verify_schedule :
    quint_verify_full_schedule_runs .MergeGroup = ok false := by
  rfl

theorem merge_group_all_three_gates_pass (draft : Bool) (chk dc : JobOutcome) (fc qpn qpr : Bool)
    (should_run full_needed lean_should_run : Bool) :
    fraktor_ci_gate ⟨.MergeGroup, false, draft, .Success, chk, .Success, dc, fc, false, qpn, qpr, .Success, .Success⟩ = ok .Pass ∧
    quint_verify_gate ⟨.MergeGroup, draft, .Success, should_run, full_needed, .Skipped, .Skipped⟩ = ok .Pass ∧
    lean_verify_gate ⟨.MergeGroup, draft, .Success, lean_should_run, .Success⟩ = ok .Pass := by
  cases lean_should_run <;> simp [fraktor_ci_gate, quint_verify_gate, lean_verify_gate]

theorem merge_group_fraktor_gate_requires_core
    (draft : Bool) (ci chk fg dc pre mgt : JobOutcome) (fc imr qpn qpr : Bool)
    (h : fraktor_ci_gate ⟨.MergeGroup, false, draft, ci, chk, fg, dc, fc, imr, qpn, qpr, pre, mgt⟩ = ok .Pass) :
    ci = .Success ∧ fg = .Success ∧ pre = .Success ∧ mgt = .Success := by
  cases ci <;> cases fg <;> cases pre <;> cases mgt <;>
    simp [fraktor_ci_gate] at h ⊢

theorem merge_group_tests_run_iff (e : TriggerEvent) (docs_only : Bool) :
    merge_group_tests_run e docs_only = ok true ↔ e = .MergeGroup ∧ docs_only = false := by
  cases e <;> cases docs_only <;> simp [merge_group_tests_run]

/-- The tests start whatever the preflight ends as, so the gate alone stops a group whose preflight
did not succeed, even when every other job did. -/
theorem merge_group_preflight_failure_fails_gate
    (draft : Bool) (ci chk fg dc pre mgt : JobOutcome) (fc imr qpn qpr : Bool)
    (h : pre ≠ .Success) :
    fraktor_ci_gate ⟨.MergeGroup, false, draft, ci, chk, fg, dc, fc, imr, qpn, qpr, pre, mgt⟩ = ok .Fail := by
  cases ci <;> cases fg <;> cases pre <;> cases mgt <;> simp [fraktor_ci_gate] at h ⊢

theorem merge_group_fast_gates_failure_fails_gate
    (draft : Bool) (ci chk fg dc pre mgt : JobOutcome) (fc imr qpn qpr : Bool)
    (h : fg ≠ .Success) :
    fraktor_ci_gate ⟨.MergeGroup, false, draft, ci, chk, fg, dc, fc, imr, qpn, qpr, pre, mgt⟩ = ok .Fail := by
  cases ci <;> cases fg <;> cases pre <;> cases mgt <;> simp [fraktor_ci_gate] at h ⊢

theorem merge_group_skipped_tests_fail_gate
    (draft : Bool) (ci chk fg dc pre : JobOutcome) (fc imr qpn qpr : Bool) :
    fraktor_ci_gate ⟨.MergeGroup, false, draft, ci, chk, fg, dc, fc, imr, qpn, qpr, pre, .Skipped⟩ = ok .Fail := by
  cases ci <;> cases fg <;> cases pre <;> simp [fraktor_ci_gate]

theorem nextest_shards_complete_iff (succeeded shards : Std.U32) (all_ok : Bool) :
    nextest_shards_complete succeeded shards all_ok = ok true ↔
      0 < shards.val ∧ succeeded.val = shards.val ∧ all_ok = true := by
  unfold nextest_shards_complete
  by_cases positive : 0 < shards.val <;> by_cases same : succeeded = shards <;> cases all_ok <;>
    simp_all [UScalar.eq_equiv]

/-- One shard that did not succeed is enough, whatever the number of shards is. -/
theorem nextest_skipped_shard_rejected (succeeded shards : Std.U32) (all_ok : Bool)
    (h : succeeded.val < shards.val) :
    nextest_shards_complete succeeded shards all_ok = ok false := by
  have different : succeeded ≠ shards := by rintro rfl; exact Nat.lt_irrefl _ h
  unfold nextest_shards_complete
  by_cases positive : shards > 0#u32 <;> simp [positive, different]

theorem merge_group_quint_verify_gate_requires_changes_and_skip
    (draft : Bool) (ch : JobOutcome) (sr fn : Bool) (pr full : JobOutcome)
    (h : quint_verify_gate ⟨.MergeGroup, draft, ch, sr, fn, pr, full⟩ = ok .Pass) :
    ch = .Success ∧ pr = .Skipped ∧ full = .Skipped := by
  cases ch <;> cases pr <;> cases full <;>
    simp [quint_verify_gate] at h ⊢

theorem pr_ready_fraktor_gate_requires_itf_mbt
    (ci chk fg dc pre mgt : JobOutcome) (fc imr qpn qpr : Bool) :
    fraktor_ci_gate ⟨.PullRequest, false, false, ci, chk, fg, dc, fc, imr, qpn, qpr, pre, mgt⟩ = ok .Pass ↔
      ci = .Success ∧ chk = .Success ∧ fg = .Success ∧ fc = true ∧ imr = true ∧
        (qpn = false ∨ qpr = true) := by
  cases qpn <;> cases ci <;> simp [fraktor_ci_gate]
  all_goals cases chk <;> simp
  all_goals cases fg <;> simp
  all_goals cases fc <;> cases imr <;> cases qpr <;> simp

theorem pr_ready_quint_pr_checks_skipped_fails_closed
    (ci chk fg dc pre mgt : JobOutcome) (fc imr : Bool) :
    fraktor_ci_gate ⟨.PullRequest, false, false, ci, chk, fg, dc, fc, imr, true, false, pre, mgt⟩ = ok .Fail := by
  cases ci <;> simp [fraktor_ci_gate]
  cases chk <;> simp
  cases fg <;> simp

theorem pr_ready_quint_verify_gate_requires_pr_success
    (ch : JobOutcome) (fn : Bool) (pr full : JobOutcome)
    (h : quint_verify_gate ⟨.PullRequest, false, ch, true, fn, pr, full⟩ = ok .Pass) :
    ch = .Success ∧ pr = .Success := by
  cases ch <;> cases fn <;> cases pr <;> cases full <;>
    simp [quint_verify_gate] at h ⊢

theorem pr_ready_quint_verify_gate_requires_full_success
    (ch : JobOutcome) (sr : Bool) (pr full : JobOutcome)
    (h : quint_verify_gate ⟨.PullRequest, false, ch, sr, true, pr, full⟩ = ok .Pass) :
    ch = .Success ∧ full = .Success := by
  cases ch <;> cases sr <;> cases pr <;> cases full <;>
    simp [quint_verify_gate] at h ⊢

theorem pr_ready_itf_mbt_skipped_fails_closed
    (dc pre mgt : JobOutcome) (qpn qpr fn : Bool) (full : JobOutcome) :
    fraktor_ci_gate ⟨.PullRequest, false, false, .Success, .Success, .Success, dc, true, false, qpn, qpr, pre, mgt⟩ = ok .Fail ∧
    quint_verify_gate ⟨.PullRequest, false, .Success, true, fn, .Skipped, full⟩ = ok .Fail := by
  cases qpn <;> cases qpr <;> cases fn <;> cases full <;> simp [fraktor_ci_gate, quint_verify_gate]

theorem pr_ready_runs_ci_itf_mbt :
    ci_itf_mbt_runs .PullRequest false false = ok true := by
  simp [ci_itf_mbt_runs]

theorem ci_itf_mbt_runs_iff (e : TriggerEvent) (docs_only draft : Bool) :
    ci_itf_mbt_runs e docs_only draft = ok true ↔
      e = .PullRequest ∧ docs_only = false ∧ draft = false := by
  cases e <;> cases docs_only <;> cases draft <;> simp [ci_itf_mbt_runs]

theorem pr_skips_legacy_ci_quint (disp : Bool) :
    ci_quint_runs .PullRequest disp = ok false := by
  rfl

theorem pr_ready_runs_quint_verify_pr :
    quint_verify_pr_runs .PullRequest true false = ok true := by
  rfl

theorem push_main_runs_no_ci_quint (disp : Bool) :
    ci_quint_runs .PushMain disp = ok false := by
  rfl

theorem schedule_runs_ci_quint (disp : Bool) :
    ci_quint_runs .Schedule disp = ok true := by
  rfl

theorem schedule_runs_quint_verify_full :
    quint_verify_full_schedule_runs .Schedule = ok true := by
  rfl

theorem merge_group_triggers_no_downstream (w : DownstreamWorkflow) :
    downstream_workflow_run_triggered w .MergeGroup = ok false := by
  cases w <;> rfl

theorem downstream_event_isolation (w : DownstreamWorkflow) (e : TriggerEvent)
    (h : downstream_workflow_run_triggered w e = ok true) :
    (w = .QuintResultRecord ∧ e = .PullRequest) ∨ (w = .QuintNet ∧ (e = .PushMain ∨ e = .Schedule ∨ e = .WorkflowDispatch)) := by
  cases w <;> cases e <;> simp [downstream_workflow_run_triggered] at h ⊢

theorem dispatch_reaches_net :
    downstream_workflow_run_triggered .QuintNet .WorkflowDispatch = ok true := by rfl

theorem push_main_reaches_net :
    downstream_workflow_run_triggered .QuintNet .PushMain = ok true := by rfl

/-- A failed job goes unreported only when it repeats the failure of a lane that is reported. -/
theorem failed_job_reported_or_repeats_lane (repeats laneFailed : Bool) :
    reports_job true repeats laneFailed = ok false ↔ repeats = true ∧ laneFailed = true := by
  cases repeats <;> cases laneFailed <;> simp [reports_job]

theorem passed_job_not_reported (repeats laneFailed : Bool) :
    reports_job false repeats laneFailed = ok false := by
  simp [reports_job]

/-- A failed run is reported through a job or, when no job is, as the run itself. -/
theorem failed_run_never_unreported (jobReported : Bool) :
    ∃ r, reports_run true jobReported = ok r ∧ (r || jobReported) = true := by
  cases jobReported <;> simp [reports_run]

theorem only_failed_run_reported (jobReported : Bool) :
    reports_run false jobReported = ok false := by
  simp [reports_run]

/-- An issue is opened only for an attempt not reported yet and a cause without an open issue. -/
theorem issue_opened_iff (attemptReported issueOpen : Bool) :
    issue_action attemptReported issueOpen = ok .Open ↔ attemptReported = false ∧ issueOpen = false := by
  cases attemptReported <;> cases issueOpen <;> simp [issue_action]

theorem attempt_reported_once (issueOpen : Bool) :
    issue_action true issueOpen = ok .Skip := by
  simp [issue_action]

theorem hourly_report_exact (e : TriggerEvent) (main trusted : Bool) (result : JobOutcome) :
    report_hourly_quint e main trusted result = ok true ↔
      e = .WorkflowDispatch ∧ main = true ∧ trusted = true ∧ (result = .Failure ∨ result = .Cancelled) := by
  cases e <;> cases main <;> cases trusted <;> cases result <;> simp [report_hourly_quint]

theorem wait_only_for_first (first completed : Bool) :
    wait_for_first first completed = ok true ↔ first = true ∧ completed = false := by
  cases first <;> cases completed <;> simp [wait_for_first]

theorem hourly_source_exact (ci ciTitle quint quintTitle shard actor trigger : Bool) :
    hourly_source ci ciTitle quint quintTitle shard actor trigger = ok true ↔
      actor = true ∧ trigger = true ∧
        ((ci = true ∧ ciTitle = true) ∨ (quint = true ∧ quintTitle = true ∧ shard = true)) := by
  cases actor <;> cases trigger <;> cases ci <;> cases ciTitle <;> cases quint <;>
    cases quintTitle <;> cases shard <;> simp [hourly_source]

/-- A run that was cancelled without a job past its time limit opens no issue, and neither does a
green or a skipped one (#2235). -/
theorem cause_reported_iff (run : JobOutcome) (timedOut : Bool) :
    reports_cause run timedOut = ok true ↔
      run = .Failure ∨ (run = .Cancelled ∧ timedOut = true) := by
  cases run <;> cases timedOut <;> simp [reports_cause]

/-- The green attempt `green` proves something about the commit that failed in `failed`: it is a later
attempt of the same run, or a run that was created after the failure started. This is `runsAfter` of
`tools/xtask/specs/boundary/quint_net_recovery_boundary.qnt` (#2235). -/
def ComesAfter (green failed : RunOrder) : Prop :=
  (green.id = failed.id ∧ failed.attempt.val < green.attempt.val) ∨
    (green.id ≠ failed.id ∧ failed.started.val < green.created.val)

theorem runs_after_iff (green failed : RunOrder) :
    runs_after green failed = ok true ↔ ComesAfter green failed := by
  unfold runs_after ComesAfter
  by_cases same : green.id = failed.id <;> simp [same]

/-- A failed run never recovers itself. -/
theorem no_run_after_itself (run : RunOrder) : runs_after run run = ok false := by
  simp [runs_after]

/-- A green run from before the failure started proves nothing, whenever it ended and even when it
was started again since. -/
theorem stale_run_not_after (green failed : RunOrder) (other : green.id ≠ failed.id)
    (older : green.created.val ≤ failed.started.val) : runs_after green failed = ok false := by
  simp [runs_after, other, older]

private theorem runs_after_spec (green failed : RunOrder) :
    runs_after green failed ⦃ b => (b = true ↔ ComesAfter green failed) ⦄ := by
  unfold runs_after ComesAfter
  by_cases same : green.id = failed.id <;> simp [same]

private theorem runs_after_all_loop_spec (green : RunOrder) (failed : Slice RunOrder) :
    ∀ (n : Nat) (i : Usize), failed.length - i.val = n → i.val ≤ failed.length →
      runs_after_all_loop green failed i ⦃ b =>
        (b = true ↔ ∀ k, i.val ≤ k → ∀ f, failed.val[k]? = some f → ComesAfter green f) ⦄ := by
  intro n
  induction n with
  | zero =>
    intro i hn hi
    rw [runs_after_all_loop]
    have hnot : ¬ (i < Slice.len failed) := by scalar_tac
    simp only [hnot, ↓reduceIte, WP.spec_ok, true_iff]
    intro k hk f hf
    rw [List.getElem?_eq_none (by scalar_tac)] at hf
    cases hf
  | succ n ih =>
    intro i hn hi
    rw [runs_after_all_loop]
    have hlt : i < Slice.len failed := by scalar_tac
    simp only [hlt, ↓reduceIte]
    step as ⟨ f, hf ⟩
    have hget : failed.val[i.val]? = some f := by
      rw [List.getElem?_eq_getElem (by scalar_tac)]; simp [hf]
    step with runs_after_spec green f as ⟨ b, hb ⟩
    cases b
    case true =>
      simp only [↓reduceIte]
      step as ⟨ i1, hi1 ⟩
      refine WP.spec_mono (ih i1 (by scalar_tac) (by scalar_tac)) ?_
      intro r hr
      rw [hr]
      constructor
      · intro h k hk f' hf'
        rcases Nat.eq_or_lt_of_le hk with heq | hgt
        · subst heq
          rw [hget] at hf'
          cases hf'
          exact hb.mp rfl
        · exact h k (by scalar_tac) f' hf'
      · intro h k hk f' hf'
        exact h k (by scalar_tac) f' hf'
    case false =>
      simp only [Bool.false_eq_true, ↓reduceIte, WP.spec_ok, false_iff]
      intro h
      have := hb.mpr (h i.val (Nat.le_refl _) f hget)
      cases this

/-- A green run settles a workflow only when it comes after every failure of that workflow. -/
theorem runs_after_all_spec (green : RunOrder) (failed : Slice RunOrder) :
    runs_after_all green failed ⦃ b => (b = true ↔ ∀ f ∈ failed.val, ComesAfter green f) ⦄ := by
  unfold runs_after_all
  refine WP.spec_mono (runs_after_all_loop_spec green failed _ 0#usize rfl (by scalar_tac)) ?_
  intro b hb
  rw [hb]
  constructor
  · intro h f hf
    obtain ⟨ k, hk ⟩ := List.mem_iff_getElem?.mp hf
    exact h k (by simp) f hk
  · intro h k _ f hf
    exact h f (List.mem_of_getElem? hf)

/-- After a reopening, only an attempt that starts later counts. -/
theorem starts_after_reopening_iff (green : RunOrder) (reopened : Option U64) :
    starts_after_reopening green reopened = ok true ↔
      ∀ time, reopened = some time → time.val < green.started.val := by
  cases reopened <;> simp [starts_after_reopening]

/-- The green run that closed an issue started before the issue was reopened, so it never closes the
issue again. -/
theorem reopened_issue_not_closed_again (green : RunOrder) (time : U64)
    (earlier : green.started.val ≤ time.val) :
    starts_after_reopening green (some time) = ok false := by
  simp [starts_after_reopening, earlier]

/-- The job counts: it is a part of the failed one, or the run as a whole had failed. -/
def Counts (whole : Bool) (part : JobPart) : Prop := whole = true ∨ part.same_cause = true

private theorem job_passed_loop_spec (whole : Bool) (parts : Slice JobPart) :
    ∀ (n : Nat) (ran : Bool) (i : Usize), parts.length - i.val = n → i.val ≤ parts.length →
      job_passed_loop whole parts ran i ⦃ b => (b = true ↔
        (ran = true ∨ ∃ k p, i.val ≤ k ∧ parts.val[k]? = some p ∧ Counts whole p ∧ p.outcome = .Success) ∧
        ∀ k, i.val ≤ k → ∀ p, parts.val[k]? = some p → Counts whole p →
          p.outcome = .Success ∨ p.outcome = .Skipped) ⦄ := by
  intro n
  induction n with
  | zero =>
    intro ran i hn hi
    rw [job_passed_loop]
    have hnot : ¬ (i < Slice.len parts) := by scalar_tac
    have none : ∀ k, i.val ≤ k → parts.val[k]? = none := by
      intro k hk
      exact List.getElem?_eq_none (by scalar_tac)
    simp only [hnot, ↓reduceIte, WP.spec_ok]
    constructor
    · intro h
      refine ⟨ Or.inl h, ?_ ⟩
      intro k hk p hp
      rw [none k hk] at hp
      cases hp
    · rintro ⟨ h | ⟨ k, p, hk, hp, _ ⟩, _ ⟩
      · exact h
      · rw [none k hk] at hp
        cases hp
  | succ n ih =>
    intro ran i hn hi
    rw [job_passed_loop]
    have hlt : i < Slice.len parts := by scalar_tac
    have hbound : i.val < parts.val.length := by scalar_tac
    have hget : parts.val[i.val]? = some parts.val[i.val] := List.getElem?_eq_getElem hbound
    -- What the rest of the parts says about all of them, once this part neither fails nor is missed.
    have next : ∀ (ran' : Bool) (i1 : Usize), i1.val = i.val + 1 →
        (Counts whole parts.val[i.val] →
          (parts.val[i.val].outcome = .Success ∧ ran' = true) ∨
          (parts.val[i.val].outcome = .Skipped ∧ ran' = ran)) →
        (¬ Counts whole parts.val[i.val] → ran' = ran) →
        job_passed_loop whole parts ran' i1 ⦃ b => (b = true ↔
          (ran = true ∨ ∃ k p, i.val ≤ k ∧ parts.val[k]? = some p ∧ Counts whole p ∧ p.outcome = .Success) ∧
          ∀ k, i.val ≤ k → ∀ p, parts.val[k]? = some p → Counts whole p →
            p.outcome = .Success ∨ p.outcome = .Skipped) ⦄ := by
      intro ran' i1 hi1 counted missed
      refine WP.spec_mono (ih ran' i1 (by scalar_tac) (by scalar_tac)) ?_
      intro b hb
      rw [hb]
      constructor
      · rintro ⟨ some_ran, all ⟩
        constructor
        · rcases some_ran with h | ⟨ k, p, hk, hp ⟩
          · by_cases c : Counts whole parts.val[i.val]
            · rcases counted c with ⟨ hs, _ ⟩ | ⟨ _, same ⟩
              · exact Or.inr ⟨ i.val, _, Nat.le_refl _, hget, c, hs ⟩
              · exact Or.inl (same ▸ h)
            · exact Or.inl (missed c ▸ h)
          · exact Or.inr ⟨ k, p, by scalar_tac, hp ⟩
        · intro k hk p hp c
          rcases Nat.eq_or_lt_of_le hk with heq | hgt
          · subst heq
            rw [hget] at hp
            cases hp
            rcases counted c with ⟨ hs, _ ⟩ | ⟨ hs, _ ⟩
            · exact Or.inl hs
            · exact Or.inr hs
          · exact all k (by scalar_tac) p hp c
      · rintro ⟨ some_ran, all ⟩
        refine ⟨ ?_, fun k hk p hp c => all k (by scalar_tac) p hp c ⟩
        have here : ran = true → ran' = true := by
          intro h
          by_cases c : Counts whole parts.val[i.val]
          · rcases counted c with ⟨ _, h' ⟩ | ⟨ _, same ⟩
            · exact h'
            · exact same ▸ h
          · exact missed c ▸ h
        rcases some_ran with h | ⟨ k, p, hk, hp, c, hs ⟩
        · exact Or.inl (here h)
        · rcases Nat.eq_or_lt_of_le hk with heq | hgt
          · subst heq
            rw [hget] at hp
            cases hp
            rcases counted c with ⟨ _, h' ⟩ | ⟨ hk', _ ⟩
            · exact Or.inl h'
            · rw [hs] at hk'
              cases hk'
          · exact Or.inr ⟨ k, p, by scalar_tac, hp, c, hs ⟩
    -- A part that counts and neither passed nor was skipped decides the answer.
    have stop : Counts whole parts.val[i.val] → parts.val[i.val].outcome ≠ .Success →
        parts.val[i.val].outcome ≠ .Skipped →
        ¬ ((ran = true ∨ ∃ k p, i.val ≤ k ∧ parts.val[k]? = some p ∧ Counts whole p ∧ p.outcome = .Success) ∧
          ∀ k, i.val ≤ k → ∀ p, parts.val[k]? = some p → Counts whole p →
            p.outcome = .Success ∨ p.outcome = .Skipped) := by
      rintro c not_passed not_skipped ⟨ _, all ⟩
      rcases all i.val (Nat.le_refl _) _ hget c with h | h
      · exact not_passed h
      · exact not_skipped h
    simp only [hlt, ↓reduceIte]
    cases whole
    case true =>
      have c : Counts true parts.val[i.val] := Or.inl rfl
      simp only [↓reduceIte]
      step as ⟨ jp, hjp ⟩
      have hjp' : jp = parts.val[i.val] := by simp [hjp]
      cases ho : jp.outcome
      case Success =>
        step as ⟨ i1, hi1 ⟩
        exact next true i1 hi1 (fun _ => Or.inl ⟨ hjp' ▸ ho, rfl ⟩) (fun h => absurd c h)
      case Skipped =>
        step as ⟨ i1, hi1 ⟩
        exact next ran i1 hi1 (fun _ => Or.inr ⟨ hjp' ▸ ho, rfl ⟩) (fun _ => rfl)
      all_goals
        simp only [WP.spec_ok, Bool.false_eq_true, false_iff]
        exact stop c (by rw [← hjp', ho]; simp) (by rw [← hjp', ho]; simp)
    case false =>
      simp only [Bool.false_eq_true, ↓reduceIte]
      step as ⟨ jp, hjp ⟩
      have hjp' : jp = parts.val[i.val] := by simp [hjp]
      cases hc : jp.same_cause
      case false =>
        have c : ¬ Counts false parts.val[i.val] := by
          rw [← hjp']
          simp [Counts, hc]
        simp only [Bool.false_eq_true, ↓reduceIte]
        step as ⟨ i1, hi1 ⟩
        exact next ran i1 hi1 (fun h => absurd h c) (fun _ => rfl)
      case true =>
        have c : Counts false parts.val[i.val] := Or.inr (hjp' ▸ hc)
        simp only [↓reduceIte]
        cases ho : jp.outcome
        case Success =>
          step as ⟨ i1, hi1 ⟩
          exact next true i1 hi1 (fun _ => Or.inl ⟨ hjp' ▸ ho, rfl ⟩) (fun h => absurd c h)
        case Skipped =>
          step as ⟨ i1, hi1 ⟩
          exact next ran i1 hi1 (fun _ => Or.inr ⟨ hjp' ▸ ho, rfl ⟩) (fun _ => rfl)
        all_goals
          simp only [WP.spec_ok, Bool.false_eq_true, false_iff]
          exact stop c (by rw [← hjp', ho]; simp) (by rw [← hjp', ho]; simp)

/-- A job passed exactly when one of its parts passed and every other part passed or was skipped, for
any number of jobs and parts. -/
theorem job_passed_spec (whole : Bool) (parts : Slice JobPart) :
    job_passed whole parts ⦃ b => (b = true ↔
      (∃ p ∈ parts.val, Counts whole p ∧ p.outcome = .Success) ∧
      ∀ p ∈ parts.val, Counts whole p → p.outcome = .Success ∨ p.outcome = .Skipped) ⦄ := by
  unfold job_passed
  refine WP.spec_mono (job_passed_loop_spec whole parts _ false 0#usize rfl (by scalar_tac)) ?_
  intro b hb
  rw [hb]
  constructor
  · rintro ⟨ h | ⟨ k, p, _, hp, passed ⟩, all ⟩
    · cases h
    · refine ⟨ ⟨ p, List.mem_of_getElem? hp, passed ⟩, ?_ ⟩
      intro q hq
      obtain ⟨ j, hj ⟩ := List.mem_iff_getElem?.mp hq
      exact all j (by simp) q hj
  · rintro ⟨ ⟨ p, hp, passed ⟩, all ⟩
    obtain ⟨ k, hk ⟩ := List.mem_iff_getElem?.mp hp
    exact ⟨ Or.inr ⟨ k, p, by simp, hk, passed ⟩, fun j _ q hj => all q (List.mem_of_getElem? hj) ⟩

theorem recovers_iff (run : JobOutcome) (jobPassed sameWorkflow after afterReopening : Bool) :
    recovers run jobPassed sameWorkflow after afterReopening = ok true ↔
      run = .Success ∧ jobPassed = true ∧ sameWorkflow = true ∧ after = true ∧ afterReopening = true := by
  cases run <;> cases jobPassed <;> cases sameWorkflow <;> cases after <;> cases afterReopening <;>
    simp [recovers]

end MergeGroupGate
