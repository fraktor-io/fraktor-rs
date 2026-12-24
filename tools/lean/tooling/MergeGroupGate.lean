-- SPDX-License-Identifier: Apache-2.0
import MergeGroupGate.Funs

namespace MergeGroupGate
open Aeneas Aeneas.Std Result check_domain check_domain.merge_group_gate

theorem merge_group_skips_ci_quint (docs_only draft disp : Bool) (mode : PrQuintMbtMode) :
    ci_quint_runs .MergeGroup docs_only draft disp mode = ok false := by
  rfl

theorem merge_group_skips_quint_verify_pr (due draft : Bool) :
    quint_verify_pr_runs .MergeGroup due draft = ok false := by
  rfl

theorem merge_group_skips_quint_verify_schedule :
    quint_verify_full_schedule_runs .MergeGroup = ok false := by
  rfl

theorem merge_group_all_three_gates_pass (draft : Bool) (chk dc : JobOutcome) (fc : Bool)
    (mode : PrQuintMbtMode) (should_run full_needed lean_should_run : Bool) :
    fraktor_ci_gate ⟨.MergeGroup, false, draft, .Success, chk, .Success, dc, fc, false, false, mode, .Success, .Success⟩ = ok .Pass ∧
    quint_verify_gate ⟨.MergeGroup, draft, .Success, should_run, full_needed, .Skipped, .Skipped⟩ = ok .Pass ∧
    lean_verify_gate ⟨.MergeGroup, draft, .Success, lean_should_run, .Success⟩ = ok .Pass := by
  cases lean_should_run <;> simp [fraktor_ci_gate, quint_verify_gate, lean_verify_gate]

theorem merge_group_fraktor_gate_requires_core
    (draft : Bool) (ci chk fg dc pre mgt : JobOutcome) (fc qr qs : Bool) (mode : PrQuintMbtMode)
    (h : fraktor_ci_gate ⟨.MergeGroup, false, draft, ci, chk, fg, dc, fc, qr, qs, mode, pre, mgt⟩ = ok .Pass) :
    ci = .Success ∧ fg = .Success ∧ pre = .Success ∧ mgt = .Success := by
  cases ci <;> cases fg <;> cases pre <;> cases mgt <;>
    simp [fraktor_ci_gate] at h ⊢

theorem merge_group_tests_run_iff (e : TriggerEvent) (docs_only : Bool) :
    merge_group_tests_run e docs_only = ok true ↔ e = .MergeGroup ∧ docs_only = false := by
  cases e <;> cases docs_only <;> simp [merge_group_tests_run]

/-- The tests start whatever the preflight ends as, so the gate alone stops a group whose preflight
did not succeed, even when every other job did. -/
theorem merge_group_preflight_failure_fails_gate
    (draft : Bool) (ci chk fg dc pre mgt : JobOutcome) (fc qr qs : Bool) (mode : PrQuintMbtMode)
    (h : pre ≠ .Success) :
    fraktor_ci_gate ⟨.MergeGroup, false, draft, ci, chk, fg, dc, fc, qr, qs, mode, pre, mgt⟩ = ok .Fail := by
  cases ci <;> cases fg <;> cases pre <;> cases mgt <;> simp [fraktor_ci_gate] at h ⊢

theorem merge_group_fast_gates_failure_fails_gate
    (draft : Bool) (ci chk fg dc pre mgt : JobOutcome) (fc qr qs : Bool) (mode : PrQuintMbtMode)
    (h : fg ≠ .Success) :
    fraktor_ci_gate ⟨.MergeGroup, false, draft, ci, chk, fg, dc, fc, qr, qs, mode, pre, mgt⟩ = ok .Fail := by
  cases ci <;> cases fg <;> cases pre <;> cases mgt <;> simp [fraktor_ci_gate] at h ⊢

theorem merge_group_skipped_tests_fail_gate
    (draft : Bool) (ci chk fg dc pre : JobOutcome) (fc qr qs : Bool) (mode : PrQuintMbtMode) :
    fraktor_ci_gate ⟨.MergeGroup, false, draft, ci, chk, fg, dc, fc, qr, qs, mode, pre, .Skipped⟩ = ok .Fail := by
  cases ci <;> cases fg <;> cases pre <;> simp [fraktor_ci_gate]

theorem nextest_shards_complete_iff (s1 s2 : JobOutcome) (all_ok : Bool) :
    nextest_shards_complete s1 s2 all_ok = ok true ↔
      s1 = .Success ∧ s2 = .Success ∧ all_ok = true := by
  cases s1 <;> cases s2 <;> cases all_ok <;> simp [nextest_shards_complete]

theorem nextest_skipped_shard_rejected (s1 s2 : JobOutcome) (all_ok : Bool) :
    nextest_shards_complete .Skipped s2 all_ok = ok false ∧
    nextest_shards_complete s1 .Skipped all_ok = ok false := by
  cases s1 <;> cases s2 <;> cases all_ok <;> simp [nextest_shards_complete]

theorem merge_group_quint_verify_gate_requires_changes_and_skip
    (draft : Bool) (ch : JobOutcome) (sr fn : Bool) (pr full : JobOutcome)
    (h : quint_verify_gate ⟨.MergeGroup, draft, ch, sr, fn, pr, full⟩ = ok .Pass) :
    ch = .Success ∧ pr = .Skipped ∧ full = .Skipped := by
  cases ch <;> cases pr <;> cases full <;>
    simp [quint_verify_gate] at h ⊢

theorem pr_ready_fraktor_gate_requires_quint
    (ci chk fg dc pre mgt : JobOutcome) (fc qr qs : Bool)
    (h : fraktor_ci_gate ⟨.PullRequest, false, false, ci, chk, fg, dc, fc, qr, qs, .On, pre, mgt⟩ = ok .Pass) :
    ci = .Success ∧ chk = .Success ∧ fg = .Success ∧ fc = true ∧ qr = true ∧ qs = true := by
  cases ci <;> cases chk <;> cases fg <;> cases fc <;> cases qr <;> cases qs <;>
    simp [fraktor_ci_gate] at h ⊢

/-- When `PR_CI_QUINT_MBT_MODE=off` on a Ready non-docs `pull_request`, only `quint_ran` is
relaxed; `ci`, `check`, `fast_gates`, `full_check`, and `quint_specs_valid` remain strictly
enforced. -/
theorem pr_ready_fraktor_gate_off_relaxes_only_quint_ran
    (ci chk fg dc pre mgt : JobOutcome) (fc qr qs : Bool) :
    fraktor_ci_gate ⟨.PullRequest, false, false, ci, chk, fg, dc, fc, qr, qs, .Off, pre, mgt⟩ = ok .Pass ↔
      ci = .Success ∧ chk = .Success ∧ fg = .Success ∧ fc = true ∧ qs = true := by
  cases ci <;> cases chk <;> cases fg <;> cases fc <;> cases qr <;> cases qs <;>
    simp [fraktor_ci_gate]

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

theorem pr_ready_quint_skipped_fails_closed
    (dc pre mgt : JobOutcome) (fn : Bool) (full : JobOutcome) :
    fraktor_ci_gate ⟨.PullRequest, false, false, .Success, .Success, .Success, dc, true, false, false, .On, pre, mgt⟩ = ok .Fail ∧
    quint_verify_gate ⟨.PullRequest, false, .Success, true, fn, .Skipped, full⟩ = ok .Fail := by
  cases fn <;> cases full <;> simp [fraktor_ci_gate, quint_verify_gate]

theorem pr_ready_runs_ci_quint (disp : Bool) :
    ci_quint_runs .PullRequest false false disp .On = ok true := by
  rfl

theorem pr_ready_skips_ci_quint_when_off (disp : Bool) :
    ci_quint_runs .PullRequest false false disp .Off = ok false := by
  rfl

theorem non_pr_ci_quint_ignores_pr_mbt_mode (e : TriggerEvent) (docs_only draft disp : Bool)
    (h : e ≠ .PullRequest) :
    ci_quint_runs e docs_only draft disp .Off = ci_quint_runs e docs_only draft disp .On := by
  cases e <;> simp [ci_quint_runs] at h ⊢

theorem pr_ready_runs_quint_verify_pr :
    quint_verify_pr_runs .PullRequest true false = ok true := by
  rfl

theorem push_main_runs_no_ci_quint (docs_only draft disp : Bool) (mode : PrQuintMbtMode) :
    ci_quint_runs .PushMain docs_only draft disp mode = ok false := by
  rfl

theorem schedule_runs_ci_quint (docs_only draft disp : Bool) (mode : PrQuintMbtMode) :
    ci_quint_runs .Schedule docs_only draft disp mode = ok true := by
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

end MergeGroupGate
