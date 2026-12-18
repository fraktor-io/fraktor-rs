-- SPDX-License-Identifier: Apache-2.0
import WorkflowsPolicy.Funs

open Aeneas Aeneas.Std Result
namespace workflows_domain

theorem accepted (p : Policy) (h : accepts_workflow p = ok true) :
    (p.cache_write = true → p.push = true ∧ p.main = true) ∧
    (p.external = true → p.revision_length = 40#usize ∧ p.lower_hex = true) ∧
    (p.cancelled = false ∧ p.tests = true ∧ p.lints = true) := by
  unfold accepts_workflow at h
  repeat' first | contradiction | split at h
  all_goals simp_all

theorem cache_main_push (p : Policy) (h : accepts_workflow p = ok true)
    (w : p.cache_write = true) : p.push = true ∧ p.main = true :=
  (accepted p h).1 w

theorem external_pinned (p : Policy) (h : accepts_workflow p = ok true)
    (e : p.external = true) : p.revision_length = 40#usize ∧ p.lower_hex = true :=
  (accepted p h).2.1 e

theorem cancelled_rejected (p : Policy) (c : p.cancelled = true) :
    accepts_workflow p ≠ ok true := by
  intro h
  have noCancel := (accepted p h).2.2.1
  simp [c] at noCancel

theorem workflow_selection (python docs changed readable : Bool) :
    should_run_workflows python docs changed readable =
      ok (python || (!docs && (changed || !readable))) := by
  cases python <;> cases docs <;> cases changed <;> cases readable <;> rfl

theorem unreadable_diff_runs (changed : Bool) :
    should_run_workflows false false changed false = ok true := by
  rw [workflow_selection]
  cases changed <;> rfl

namespace pr_agent

/-! PR-Agent (#1058): a failed run of this `workflow_run` / `issue_comment` workflow is shown on
`main`, so only runner or image integrity faults may fail it. -/

theorem probe_is_advisory (curl : Std.U8) (http : Std.U16) :
    ∃ r, classify_probe curl http = ok r ∧ ∀ d, r = some d → fails_closed d = ok false := by
  obtain ⟨q, hq, -⟩ := UScalar.div_spec http (y := 100#u16) (by simp)
  unfold classify_probe
  repeat' split
  all_goals simp [hq, fails_closed]
  split <;> simp

theorem advisory_outage_never_fails_main (curl : Std.U8) (http : Std.U16) (exhausted : Bool) :
    ∃ found outcome, preflight true true curl http = ok found ∧
      run_outcome found exhausted = ok outcome ∧ exit_code outcome = ok 0#u8 := by
  obtain ⟨r, probe, advisory⟩ := probe_is_advisory curl http
  refine ⟨r, ?_⟩
  simp only [preflight, probe]
  cases r with
  | none => cases exhausted <;> simp [run_outcome, exit_code]
  | some d =>
    have h := advisory d rfl
    simp [run_outcome, h, exit_code]

theorem config_fault_fails_closed (version : Bool) (curl : Std.U8) (http : Std.U16) (exhausted : Bool) :
    preflight false version curl http = ok (some Diagnostic.MissingEndpoint) ∧
    preflight true false curl http = ok (some Diagnostic.VersionMismatch) ∧
    run_outcome (some Diagnostic.MissingEndpoint) exhausted = ok (Outcome.HardFail Diagnostic.MissingEndpoint) ∧
    run_outcome (some Diagnostic.VersionMismatch) exhausted = ok (Outcome.HardFail Diagnostic.VersionMismatch) ∧
    exit_code (Outcome.HardFail Diagnostic.MissingEndpoint) = ok 1#u8 ∧
    exit_code (Outcome.HardFail Diagnostic.VersionMismatch) = ok 1#u8 := by
  simp [preflight, run_outcome, fails_closed, exit_code]

theorem only_integrity_faults_fail (outcome : Outcome) :
    exit_code outcome = ok 1#u8 ↔ ∃ d, outcome = Outcome.HardFail d := by
  cases outcome <;> simp [exit_code]

theorem hard_fail_is_integrity (found : Option Diagnostic) (exhausted : Bool) (d : Diagnostic)
    (h : run_outcome found exhausted = ok (Outcome.HardFail d)) :
    found = some d ∧ (d = Diagnostic.MissingEndpoint ∨ d = Diagnostic.VersionMismatch) := by
  cases found with
  | none => cases exhausted <;> simp [run_outcome] at h
  | some e => cases e <;> simp_all [run_outcome, fails_closed]

theorem max_attempts_val : MAX_ATTEMPTS.val = 2 := by
  simp [MAX_ATTEMPTS]

theorem after_attempt_cases (attempt : Std.U8) (succeeded : Bool) :
    (succeeded = true ∧ after_attempt attempt succeeded = ok Attempt.Succeeded) ∨
    (succeeded = false ∧ attempt.val < MAX_ATTEMPTS.val ∧ ∃ next : Std.U8,
      next.val = attempt.val + 1 ∧ after_attempt attempt succeeded = ok (Attempt.Retry next)) ∨
    (succeeded = false ∧ MAX_ATTEMPTS.val ≤ attempt.val ∧
      after_attempt attempt succeeded = ok Attempt.Exhausted) := by
  rw [max_attempts_val]
  cases succeeded
  · by_cases h : attempt.val < 2
    · have h2 := UScalar.add_equiv attempt 1#u8
      have lt : attempt < MAX_ATTEMPTS := by simp [MAX_ATTEMPTS]; scalar_tac
      split at h2 <;> simp_all [after_attempt]
      · scalar_tac
    · have ge : ¬ attempt < MAX_ATTEMPTS := by simp [MAX_ATTEMPTS]; scalar_tac
      simp [after_attempt, ge]
      scalar_tac
  · simp [after_attempt]

theorem retries_bounded (attempt : Std.U8) (succeeded : Bool) :
    (after_attempt attempt succeeded = ok Attempt.Succeeded ↔ succeeded = true) ∧
    (∀ next, after_attempt attempt succeeded = ok (Attempt.Retry next) →
      attempt.val < next.val ∧ next.val ≤ MAX_ATTEMPTS.val) ∧
    (after_attempt attempt succeeded = ok Attempt.Exhausted ↔
      succeeded = false ∧ MAX_ATTEMPTS.val ≤ attempt.val) := by
  rcases after_attempt_cases attempt succeeded with ⟨s, e⟩ | ⟨s, lt, next, v, e⟩ | ⟨s, ge, e⟩ <;>
    subst s <;> rw [e]
  · simp
  · refine ⟨by simp, fun n h => ?_, by simp; scalar_tac⟩
    simp only [ok.injEq, Attempt.Retry.injEq] at h
    subst h
    rw [max_attempts_val] at lt ⊢
    constructor <;> scalar_tac
  · simp [ge]

end pr_agent

end workflows_domain
