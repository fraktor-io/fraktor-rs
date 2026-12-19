-- SPDX-License-Identifier: Apache-2.0
import MergeGroupGate.Funs

namespace MergeGroupGate
open Aeneas Aeneas.Std Result check_domain check_domain.merge_group_gate

theorem merge_group_skips_ci_quint (docs_only draft disp : Bool) :
    ci_quint_runs .MergeGroup docs_only draft disp = ok false := by
  rfl

theorem merge_group_skips_quint_verify_pr (due draft : Bool) :
    quint_verify_pr_runs .MergeGroup due draft = ok false := by
  rfl

theorem merge_group_skips_quint_verify_schedule :
    quint_verify_full_schedule_runs .MergeGroup = ok false := by
  rfl

theorem merge_group_all_three_gates_pass (draft : Bool) (dc : JobOutcome)
    (should_run full_needed lean_should_run : Bool) :
    fraktor_ci_gate ⟨.MergeGroup, false, draft, .Success, .Success, .Success, dc, true, false, false⟩ = ok .Pass ∧
    quint_verify_gate ⟨.MergeGroup, draft, .Success, should_run, full_needed, .Skipped, .Skipped⟩ = ok .Pass ∧
    lean_verify_gate ⟨.MergeGroup, draft, .Success, lean_should_run, .Success⟩ = ok .Pass := by
  cases lean_should_run <;> simp [fraktor_ci_gate, quint_verify_gate, lean_verify_gate]

theorem merge_group_fraktor_gate_requires_core
    (draft : Bool) (ci chk fg dc : JobOutcome) (fc qr qs : Bool)
    (h : fraktor_ci_gate ⟨.MergeGroup, false, draft, ci, chk, fg, dc, fc, qr, qs⟩ = ok .Pass) :
    ci = .Success ∧ chk = .Success ∧ fg = .Success ∧ fc = true := by
  cases ci <;> cases chk <;> cases fg <;> cases fc <;>
    simp [fraktor_ci_gate] at h ⊢

theorem merge_group_quint_verify_gate_requires_changes_and_skip
    (draft : Bool) (ch : JobOutcome) (sr fn : Bool) (pr full : JobOutcome)
    (h : quint_verify_gate ⟨.MergeGroup, draft, ch, sr, fn, pr, full⟩ = ok .Pass) :
    ch = .Success ∧ pr = .Skipped ∧ full = .Skipped := by
  cases ch <;> cases pr <;> cases full <;>
    simp [quint_verify_gate] at h ⊢

theorem pr_ready_fraktor_gate_requires_quint
    (ci chk fg dc : JobOutcome) (fc qr qs : Bool)
    (h : fraktor_ci_gate ⟨.PullRequest, false, false, ci, chk, fg, dc, fc, qr, qs⟩ = ok .Pass) :
    ci = .Success ∧ chk = .Success ∧ fg = .Success ∧ fc = true ∧ qr = true ∧ qs = true := by
  cases ci <;> cases chk <;> cases fg <;> cases fc <;> cases qr <;> cases qs <;>
    simp [fraktor_ci_gate] at h ⊢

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
    (dc : JobOutcome) (fn : Bool) (full : JobOutcome) :
    fraktor_ci_gate ⟨.PullRequest, false, false, .Success, .Success, .Success, dc, true, false, false⟩ = ok .Fail ∧
    quint_verify_gate ⟨.PullRequest, false, .Success, true, fn, .Skipped, full⟩ = ok .Fail := by
  cases fn <;> cases full <;> simp [fraktor_ci_gate, quint_verify_gate]

theorem pr_ready_runs_ci_quint (disp : Bool) :
    ci_quint_runs .PullRequest false false disp = ok true := by
  rfl

theorem pr_ready_runs_quint_verify_pr :
    quint_verify_pr_runs .PullRequest true false = ok true := by
  rfl

theorem push_main_runs_no_ci_quint (docs_only draft disp : Bool) :
    ci_quint_runs .PushMain docs_only draft disp = ok false := by
  rfl

theorem schedule_runs_ci_quint (docs_only draft disp : Bool) :
    ci_quint_runs .Schedule docs_only draft disp = ok true := by
  rfl

theorem schedule_runs_quint_verify_full :
    quint_verify_full_schedule_runs .Schedule = ok true := by
  rfl

theorem merge_group_triggers_no_downstream (w : DownstreamWorkflow) :
    downstream_workflow_run_triggered w .MergeGroup = ok false := by
  cases w <;> rfl

theorem downstream_event_isolation (w : DownstreamWorkflow) (e : TriggerEvent)
    (h : downstream_workflow_run_triggered w e = ok true) :
    (w = .QuintResultRecord ∧ e = .PullRequest) ∨ (w = .QuintNet ∧ (e = .Schedule ∨ e = .WorkflowDispatch)) := by
  cases w <;> cases e <;> simp [downstream_workflow_run_triggered] at h ⊢

theorem dispatch_reaches_net :
    downstream_workflow_run_triggered .QuintNet .WorkflowDispatch = ok true := by rfl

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
