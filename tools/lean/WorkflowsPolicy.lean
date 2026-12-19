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

/-- `main_push_fault` names the first missing property, in this order, and accepts only when all hold (#1217). -/
theorem main_push_fault_order (c : MainPushConcurrency) :
    main_push_fault c = ok
      (if !c.block then some .NoConcurrency
       else if !c.group_names_sha then some .GroupWithoutSha
       else if !c.cancel_reviewed then some .CancelsMainPush
       else if !c.group_reviewed then some .GroupChanged
       else none) := by
  obtain ⟨b, s, k, g⟩ := c
  cases b <;> cases s <;> cases k <;> cases g <;> rfl

/-- An accepted main push concurrency block is present, names the commit, cannot cancel the run and is reviewed. -/
theorem main_push_accepted (c : MainPushConcurrency) (h : main_push_fault c = ok none) :
    c.block = true ∧ c.group_names_sha = true ∧ c.cancel_reviewed = true ∧ c.group_reviewed = true := by
  unfold main_push_fault at h
  repeat' first | contradiction | split at h
  all_goals simp_all

/-- `main_cadence_fault` names the first broken part of the split between the hourly heavy checks and the push
smoke test, and accepts only when none is broken (#1217). -/
theorem main_cadence_fault_order (c : MainCadence) :
    main_cadence_fault c = ok
      (if c.heavy_on_push then some .HeavyOnPush
       else if !c.heavy_hourly then some .NoHourlySchedule
       else if !c.smoke_shape then some .SmokeGrown
       else none) := by
  obtain ⟨p, h, s⟩ := c
  cases p <;> cases h <;> cases s <;> rfl

/-- An accepted cadence keeps the heavy checks off push, on the hourly schedule, and the smoke test small. -/
theorem main_cadence_accepted (c : MainCadence) (h : main_cadence_fault c = ok none) :
    c.heavy_on_push = false ∧ c.heavy_hourly = true ∧ c.smoke_shape = true := by
  unfold main_cadence_fault at h
  repeat' first | contradiction | split at h
  all_goals simp_all


/-! The runner routing table of tools/xtask/workflows-domain/src/routing.rs (#1319). `routing.route` is
extracted as nested `match`es with no monadic bind, so every case below reduces by `rfl`; a bind through
the `Result` interaction tree does not (#1346). Fork and Draft are fields of the event payload, so the
guarantees hold for the payload a run starts from. -/

/-- Whether a runner is one of the self-hosted pools. -/
def onPool : routing.Runner → Bool
  | routing.Runner.PrPool | routing.Runner.QueuePool | routing.Runner.SharedPool
  | routing.Runner.LeanPool => true
  | _ => false

theorem route_total (r : routing.Run) (j : routing.Job) : ∃ x, routing.route r j = ok x := by
  obtain ⟨e, d, o, p, w, s, h⟩ := r
  cases e <;> cases d <;> cases o <;> cases w <;> cases s <;> cases h <;> cases j <;> exact ⟨_, rfl⟩

/-- A fork pull request never takes a self-hosted pool, for any job. -/
theorem fork_pull_request_stays_on_github (d : routing.Draft) (p : routing.Phase)
    (w : routing.DispatchRunner) (s : routing.Os) (h : routing.Hourly) (j : routing.Job) :
    ∃ x, routing.route ⟨routing.Event.PullRequest, d, routing.Origin.Fork, p, w, s, h⟩ j = ok x ∧
      onPool x = false := by
  cases d <;> cases w <;> cases s <;> cases j <;> exact ⟨_, rfl, rfl⟩

/-- A Draft pull request never takes a self-hosted pool, for any job. -/
theorem draft_pull_request_stays_on_github (o : routing.Origin) (p : routing.Phase)
    (w : routing.DispatchRunner) (s : routing.Os) (h : routing.Hourly) (j : routing.Job) :
    ∃ x, routing.route ⟨routing.Event.PullRequest, routing.Draft.Draft, o, p, w, s, h⟩ j = ok x ∧
      onPool x = false := by
  cases o <;> cases w <;> cases s <;> cases j <;> exact ⟨_, rfl, rfl⟩

/-- The heavy jobs on the path to a required check (fast-gates, the heavy Rust and Quint jobs and the
Lean proofs) take a self-hosted pool for a Ready pull request from this repository. -/
theorem ready_same_repository_required_jobs_take_the_pools (p : routing.Phase)
    (w : routing.DispatchRunner) (s : routing.Os) (h : routing.Hourly) :
    routing.route ⟨routing.Event.PullRequest, routing.Draft.Ready, routing.Origin.SameRepository, p, w, s, h⟩
        routing.Job.FastGates = ok routing.Runner.PrPool ∧
      routing.route ⟨routing.Event.PullRequest, routing.Draft.Ready, routing.Origin.SameRepository, p, w, s, h⟩
        routing.Job.Heavy = ok routing.Runner.PrPool ∧
      routing.route ⟨routing.Event.PullRequest, routing.Draft.Ready, routing.Origin.SameRepository, p, w, s, h⟩
        routing.Job.LeanProofs = ok routing.Runner.LeanPool :=
  ⟨rfl, rfl, rfl⟩

/-- The light entry jobs and gates stay on GitHub's runners for every run. -/
theorem light_jobs_stay_on_github (r : routing.Run) :
    routing.route r routing.Job.Entry = ok routing.Runner.UbuntuLatest ∧
      routing.route r routing.Job.Gate = ok routing.Runner.UbuntuLatest :=
  ⟨rfl, rfl⟩

theorem route_ignores_phase (e : routing.Event) (d : routing.Draft) (o : routing.Origin)
    (w : routing.DispatchRunner) (s : routing.Os) (h : routing.Hourly) (j : routing.Job) :
    routing.route ⟨e, d, o, routing.Phase.BeforeReady, w, s, h⟩ j =
      routing.route ⟨e, d, o, routing.Phase.AfterReady, w, s, h⟩ j := by
  cases e <;> cases d <;> cases o <;> cases w <;> cases s <;> cases h <;> cases j <;> rfl

/-- Whether a runner is the pull request pool. -/
def onPrPool : routing.Runner → Bool
  | routing.Runner.PrPool => true
  | _ => false

/-- A manual run that is not the trusted hourly dispatch never takes the PR pool, for any job, so a
person's dispatch or one from a branch cannot reach it (#1349). It still reaches the shared pool and
the Lean pool, as before. -/
theorem untrusted_dispatch_never_takes_the_pr_pool (d : routing.Draft) (o : routing.Origin)
    (p : routing.Phase) (w : routing.DispatchRunner) (s : routing.Os) (j : routing.Job) :
    ∃ x, routing.route ⟨routing.Event.Dispatch, d, o, p, w, s, routing.Hourly.Absent⟩ j = ok x ∧
      onPrPool x = false := by
  cases w <;> cases s <;> cases j <;> exact ⟨_, rfl, rfl⟩

/-- The trusted hourly dispatch routes every job like the schedule (#1349). `route` reads
`hourly` in the fast-gates and heavy arm, the quint arm and the Linux host-link arm. -/
theorem trusted_hourly_dispatch_routes_like_the_schedule (d : routing.Draft) (o : routing.Origin)
    (p : routing.Phase) (w : routing.DispatchRunner) (s : routing.Os) (j : routing.Job) :
    routing.route ⟨routing.Event.Dispatch, d, o, p, w, s, routing.Hourly.Trusted⟩ j =
      routing.route ⟨routing.Event.Schedule, d, o, p, w, s, routing.Hourly.Absent⟩ j := by
  cases d <;> cases o <;> cases p <;> cases w <;> cases s <;> cases j <;> rfl

/-- The first hourly heavy run is always due (#1349). -/
theorem heavy_first_run_due : heavy.heavy_run_due none = ok true := by rfl

/-- After the interval, a moved head runs unless the last run is still going. -/
theorem heavy_changed_head_runs (o : heavy.LastOutcome) (h : o ≠ heavy.LastOutcome.Running) :
    heavy.heavy_run_due (some ⟨false, o, true⟩) = ok true := by
  cases o <;> first | rfl | exact absurd rfl h

/-- An unchanged head after a success never runs again. -/
theorem heavy_unchanged_success_never_runs (e : Bool) :
    heavy.heavy_run_due (some ⟨true, heavy.LastOutcome.Succeeded, e⟩) = ok false := by
  cases e <;> rfl

/-- A failed last run reruns once the interval has passed, on the same or a moved head. -/
theorem heavy_failure_reruns (same : Bool) :
    heavy.heavy_run_due (some ⟨same, heavy.LastOutcome.Failed, true⟩) = ok true := by
  cases same <;> rfl

/-- Nothing runs before the interval has passed, or while the last run is still going. -/
theorem heavy_waits (same : Bool) (o : heavy.LastOutcome) :
    heavy.heavy_run_due (some ⟨same, o, false⟩) = ok false ∧
      heavy.heavy_run_due (some ⟨same, heavy.LastOutcome.Running, true⟩) = ok false := by
  cases same <;> cases o <;> exact ⟨rfl, rfl⟩

/-! CI Success pin (#1269, G5). main's required status checks are accepted only when CI Success is
the only one and is pinned to the App that publishes it. -/

theorem unpinned_rejected (onlyCi : Bool) : pinned onlyCi none = ok false := by
  cases onlyCi <;> rfl

theorem pinned_iff (onlyCi : Bool) (id : Std.I64) :
    pinned onlyCi (some id) = ok true ↔ onlyCi = true ∧ id = contract.CI_SUCCESS_APP_ID := by
  cases onlyCi <;> simp [pinned]

theorem other_app_rejected (onlyCi : Bool) (id : Std.I64) (other : id ≠ contract.CI_SUCCESS_APP_ID) :
    pinned onlyCi (some id) = ok false := by
  cases onlyCi <;> simp [pinned, other]

theorem extra_check_rejected (app : Option Std.I64) : pinned false app = ok false := by
  cases app <;> rfl

end workflows_domain
