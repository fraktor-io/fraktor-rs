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

/-! The runner routing table of tools/xtask/workflows-domain/src/routing.rs (#1319). Fork and Draft are
fields of the event payload, so the guarantees below hold for the payload a run starts from. -/

/-- The jobs on the path to a required check: the entry jobs, the gates, fast-gates, the heavy Rust and
Quint jobs, and the Lean proofs. -/
def requiredPath : routing.Job → Bool
  | routing.Job.Entry | routing.Job.Gate | routing.Job.FastGates | routing.Job.Heavy
  | routing.Job.LeanProofs => true
  | _ => false

theorem route_total (r : routing.Run) (j : routing.Job) : ∃ x, routing.route r j = ok x := by
  obtain ⟨e, d, o, p, w, s⟩ := r
  cases e <;> cases d <;> cases o <;> cases p <;> cases w <;> cases s <;> cases j <;> exact ⟨_, rfl⟩

theorem fork_pull_request_stays_on_github (d : routing.Draft) (p : routing.Phase)
    (w : routing.DispatchRunner) (s : routing.Os) (j : routing.Job) :
    routing.takes_self_hosted
      ⟨routing.Event.PullRequest, d, routing.Origin.Fork, p, w, s⟩ j = ok false := by
  cases d <;> cases p <;> cases w <;> cases s <;> cases j <;> rfl

theorem draft_pull_request_stays_on_github (o : routing.Origin) (p : routing.Phase)
    (w : routing.DispatchRunner) (s : routing.Os) (j : routing.Job) :
    routing.takes_self_hosted
      ⟨routing.Event.PullRequest, routing.Draft.Draft, o, p, w, s⟩ j = ok false := by
  cases o <;> cases p <;> cases w <;> cases s <;> cases j <;> rfl

theorem ready_same_repository_required_jobs_take_the_pools (p : routing.Phase)
    (w : routing.DispatchRunner) (s : routing.Os) (j : routing.Job) (h : requiredPath j = true) :
    routing.takes_self_hosted
      ⟨routing.Event.PullRequest, routing.Draft.Ready, routing.Origin.SameRepository, p, w, s⟩ j =
      ok true := by
  cases p <;> cases w <;> cases s <;> cases j <;> first | rfl | simp [requiredPath] at h

theorem route_ignores_phase (e : routing.Event) (d : routing.Draft) (o : routing.Origin)
    (w : routing.DispatchRunner) (s : routing.Os) (j : routing.Job) :
    routing.route ⟨e, d, o, routing.Phase.BeforeReady, w, s⟩ j =
      routing.route ⟨e, d, o, routing.Phase.AfterReady, w, s⟩ j := by
  cases e <;> cases d <;> cases o <;> cases w <;> cases s <;> cases j <;> rfl

end workflows_domain
