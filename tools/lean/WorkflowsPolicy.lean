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

theorem fixed_makers_task (fields skipCore rootOnly cargo args : Bool) :
    makers.makefile_fault fields skipCore rootOnly cargo args = ok none ↔
      fields = true ∧ skipCore = true ∧ rootOnly = true ∧ cargo = true ∧ args = true := by
  cases fields <;> cases skipCore <;> cases rootOnly <;> cases cargo <;> cases args <;> simp [makers.makefile_fault]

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

/-! `mbt_gate.runs_both_modes` (#1225): the fast gates call the MBT gate exactly four times. Under
`uv` they run it on every layer and then with `--io-adaptor`, and the `python3` fallback does the
same, so dropping either mode or either branch fails `check-workflows`. -/

/-- `call` runs under `interpreter` and checks `layers`, for the two layers the fast gates use. -/
def isCall : mbt_gate.GateCall → mbt_gate.Interpreter → mbt_gate.Layers → Bool
  | ⟨.Uv, .Every⟩, .Uv, .Every => true
  | ⟨.Uv, .IoAdaptor⟩, .Uv, .IoAdaptor => true
  | ⟨.Python3, .Every⟩, .Python3, .Every => true
  | ⟨.Python3, .IoAdaptor⟩, .Python3, .IoAdaptor => true
  | _, _, _ => false

theorem is_call_spec (c : mbt_gate.GateCall) (i : mbt_gate.Interpreter) (l : mbt_gate.Layers) :
    mbt_gate.is_call c i l = ok (isCall c i l) := by
  obtain ⟨ci, cl⟩ := c
  cases ci <;> cases i <;> cases cl <;> cases l <;> simp [mbt_gate.is_call, isCall]

theorem runs_both_modes_four (s : Slice mbt_gate.GateCall) (a b c d : mbt_gate.GateCall)
    (h : s.val = [a, b, c, d]) :
    mbt_gate.runs_both_modes s =
      ok (isCall a .Uv .Every && isCall b .Uv .IoAdaptor && isCall c .Python3 .Every &&
        isCall d .Python3 .IoAdaptor) := by
  have len : Slice.len s = 4#usize := by
    apply UScalar.eq_of_val_eq
    simp [h]
  have i0 : Slice.index_usize s 0#usize = ok a := by simp [Slice.index_usize, h]
  have i1 : Slice.index_usize s 1#usize = ok b := by simp [Slice.index_usize, h]
  have i2 : Slice.index_usize s 2#usize = ok c := by simp [Slice.index_usize, h]
  have i3 : Slice.index_usize s 3#usize = ok d := by simp [Slice.index_usize, h]
  unfold mbt_gate.runs_both_modes
  simp only [len, bne_self_eq_false, Bool.false_eq_true, ↓reduceIte, i0, i1, i2, i3, is_call_spec,
    bind_tc_ok, bind_ok]
  cases isCall a .Uv .Every <;> cases isCall b .Uv .IoAdaptor <;> cases isCall c .Python3 .Every <;>
    cases isCall d .Python3 .IoAdaptor <;> simp

theorem runs_both_modes_not_four (s : Slice mbt_gate.GateCall) (h : s.length ≠ 4) :
    mbt_gate.runs_both_modes s = ok false := by
  have len : (Slice.len s != 4#usize) = true := by
    simp only [bne_iff_ne, ne_eq]
    intro e
    apply h
    have := congrArg UScalar.val e
    simpa [Slice.len_val] using this
  unfold mbt_gate.runs_both_modes
  simp [len]

/-- An accepted set of calls runs `--io-adaptor` under both interpreters (#1225). -/
theorem runs_both_modes_keeps_io_adaptor (s : Slice mbt_gate.GateCall) (a b c d : mbt_gate.GateCall)
    (h : s.val = [a, b, c, d]) (ok4 : mbt_gate.runs_both_modes s = ok true) :
    isCall b .Uv .IoAdaptor = true ∧ isCall d .Python3 .IoAdaptor = true := by
  rw [runs_both_modes_four s a b c d h] at ok4
  simp only [Result.ok.injEq, Bool.and_eq_true] at ok4
  exact ⟨ok4.1.1.2, ok4.2⟩

/-- An accepted set of calls runs every layer under both interpreters (#1225). -/
theorem runs_both_modes_keeps_every_layer (s : Slice mbt_gate.GateCall) (a b c d : mbt_gate.GateCall)
    (h : s.val = [a, b, c, d]) (ok4 : mbt_gate.runs_both_modes s = ok true) :
    isCall a .Uv .Every = true ∧ isCall c .Python3 .Every = true := by
  rw [runs_both_modes_four s a b c d h] at ok4
  simp only [Result.ok.injEq, Bool.and_eq_true] at ok4
  exact ⟨ok4.1.1.1, ok4.1.2⟩

/-! The start-side rules of the actor-kernel cargo-mutants job, translated from
`tools/xtask/specs/workflows_policy.qnt` (`filterFault`, `planFault`, `planTimeout`, the `cp-*`
cases). `filter_fault` refuses a filter Cargo reads as an option and an unfiltered MBT run,
`mutant_timeout` raises five times the baseline to the longest dilated wait of the selected
tests (`raise_wait`), and `budget_fault` refuses one mutant's timeout or a largest shard that does
not fit its job's limit. -/

/-- The measured baseline time is capped at the baseline job's 30-minute limit. -/
theorem cargo_mutants_capped_secs (e : Std.U64) :
    cargo_mutants.capped_secs e =
      ok (if e > cargo_mutants.BASELINE_SECS_LIMIT then cargo_mutants.BASELINE_SECS_LIMIT else e) := by
  unfold cargo_mutants.capped_secs
  split <;> rfl

/-- `largest_shard` always returns a value. -/
theorem cargo_mutants_largest_shard_total (m s : Std.U64) : ∃ l, cargo_mutants.largest_shard m s = ok l := by
  unfold cargo_mutants.largest_shard
  cases hd : U64.checked_div m s with
  | none => simp [lift, hd]
  | some w =>
    cases hm : U64.checked_mul w s with
    | none => simp [lift, hd, hm]
    | some c => by_cases hlt : c.val < m.val <;> simp [lift, hd, hm, hlt]

/-- `at_least` is the larger of a value and its floor. -/
theorem cargo_mutants_at_least_spec (v fl : Std.U64) :
    cargo_mutants.at_least v fl = ok (if v < fl then fl else v) := by
  unfold cargo_mutants.at_least
  split <;> rfl

/-- The chosen timeout is at least the floor and at least the measured timeout. -/
theorem cargo_mutants_at_least_bounds (v fl : Std.U64) :
    fl.val ≤ (if v < fl then fl else v).val ∧ v.val ≤ (if v < fl then fl else v).val := by
  split <;> constructor <;> scalar_tac

/-- With tests run, the per-mutant timeout is the measured timeout raised to the floor that
covers the longest wait among the selected tests. -/
theorem cargo_mutants_mutant_timeout_spec (p e w f : Std.U64) (hp : p ≠ 0#u64) :
    cargo_mutants.mutant_timeout p e w f = (do
      let v ← cargo_mutants.measured_timeout e
      let fl ← cargo_mutants.minimum_timeout w f
      let t ← cargo_mutants.at_least v fl
      ok (core.result.Result.Ok t)) := by
  unfold cargo_mutants.mutant_timeout
  simp [hp]

/-- The floor is the longest selected wait times the factor plus cargo-mutants' 20 seconds, when
that product fits in a `u64`. -/
theorem cargo_mutants_minimum_timeout_spec (w f d : Std.U64) (hd : U64.checked_mul w f = some d) :
    cargo_mutants.minimum_timeout w f =
      ok (core.num.U64.saturating_add d cargo_mutants.MINIMUM_TEST_TIMEOUT_SECS) := by
  unfold cargo_mutants.minimum_timeout
  simp [lift, hd]

/-- An MBT run over every ignored replay, and a filter Cargo reads as an option, are refused. -/
theorem cargo_mutants_filter_fault (mbt : Bool) (filter : cargo_mutants.Filter) :
    cargo_mutants.filter_fault mbt filter = ok
      (match filter with
       | .Option => some .FilterIsOption
       | .Absent => if mbt then some .UnfilteredMbt else none
       | .Name => none) := by
  cases filter <;> cases mbt <;> rfl

/-- A baseline that ran no test never yields a timeout. -/
theorem cargo_mutants_no_tests (elapsed w f : Std.U64) :
    cargo_mutants.mutant_timeout 0#u64 elapsed w f = ok (core.result.Result.Err .NoTests) := by
  simp [cargo_mutants.mutant_timeout]

/-- The floor takes only the selected tests' waits: an unselected test leaves it unchanged, and a
selected one raises it to at least its own wait. -/
theorem cargo_mutants_raise_wait_bounds (l : Std.U64) (t : cargo_mutants.TestWait) :
    ∃ r, cargo_mutants.raise_wait l t = ok r ∧ l.val ≤ r.val ∧
      (t.selected = true → t.wait_secs.val ≤ r.val) ∧ (t.selected = false → r = l) := by
  obtain ⟨sel, w⟩ := t
  cases sel
  · exact ⟨l, by simp [cargo_mutants.raise_wait], le_refl _, by simp, fun _ => rfl⟩
  · by_cases h : w > l
    · exact ⟨w, by simp [cargo_mutants.raise_wait, h], by scalar_tac, fun _ => le_refl _, by simp⟩
    · exact ⟨l, by simp [cargo_mutants.raise_wait, h], le_refl _, fun _ => by scalar_tac, by simp⟩

/-- With no recorded start the plan has no budget, so it refuses. -/
theorem cargo_mutants_budget_without_start (jm now : Std.U64) :
    cargo_mutants.test_budget_secs jm none now = ok none := by
  simp [cargo_mutants.test_budget_secs]

/-- A start after the plan's own time is not trusted. -/
theorem cargo_mutants_budget_future_start (jm s now : Std.U64) (h : now.val < s.val) :
    cargo_mutants.test_budget_secs jm (some s) now = ok none := by
  have spec := U64.checked_sub_bv_spec now s
  unfold cargo_mutants.test_budget_secs
  cases hs : U64.checked_sub now s with
  | none => simp [lift, hs]
  | some used =>
    rw [hs] at spec
    obtain ⟨le, _, _⟩ := spec
    scalar_tac

/-- A trusted start leaves the job's limit less the time used, less 300 seconds for the upload. -/
theorem cargo_mutants_budget_from_start (jm s now used limit left : Std.U64)
    (hu : U64.checked_sub now s = some used) (hl : U64.checked_mul jm 60#u64 = some limit)
    (hr : U64.checked_sub limit used = some left) :
    cargo_mutants.test_budget_secs jm (some s) now =
      ok (some (core.num.U64.saturating_sub left cargo_mutants.UPLOAD_MARGIN_SECS)) := by
  unfold cargo_mutants.test_budget_secs
  simp [lift, hu, hl, hr]

/-- A mutant costs its capped baseline run plus its capped incremental rebuild. -/
theorem cargo_mutants_mutant_cost_spec (b r cb cr : Std.U64)
    (hb : cargo_mutants.capped_secs b = ok cb) (hr : cargo_mutants.capped_secs r = ok cr) :
    cargo_mutants.mutant_cost b r = ok (core.num.U64.saturating_add cb cr) := by
  unfold cargo_mutants.mutant_cost
  simp [hb, hr]

/-- A run that selects no mutant never starts the shards. -/
theorem cargo_mutants_budget_no_mutants (c s t : Std.U64) (budget : Option Std.U64) :
    cargo_mutants.budget_fault c 0#u64 s budget t = ok (some cargo_mutants.BaselineFault.NoMutants) := by
  simp [cargo_mutants.budget_fault]

/-- A job whose start cannot be trusted is refused: the plan fails closed. -/
theorem cargo_mutants_budget_unreadable_clock (c m s t : Std.U64) (hm : m ≠ 0#u64) :
    cargo_mutants.budget_fault c m s none t = ok (some cargo_mutants.BaselineFault.UnreadableClock) := by
  simp [cargo_mutants.budget_fault, hm]

/-- One mutant's timeout over the time left is refused before the shard's cost is weighed. -/
theorem cargo_mutants_timeout_over_budget (c m s t b : Std.U64) (hm : m ≠ 0#u64) (ht : t > b) :
    cargo_mutants.budget_fault c m s (some b) t = ok (some cargo_mutants.BaselineFault.TimeoutOverBudget) := by
  simp [cargo_mutants.budget_fault, hm, ht]

/-- The shards start only when some mutant is selected, the job's start is trusted, one mutant's
timeout fits the time left, and the largest shard at one rebuild and one baseline run per mutant
fits it too. The measured mbt=true CounterMatrix run (36 x 38s of 1965s) passes; a plan that would
run past the job's limit does not. -/
theorem cargo_mutants_budget_accepted (c m s t l : Std.U64) (budget : Option Std.U64)
    (hl : cargo_mutants.largest_shard m s = ok l) (h : cargo_mutants.budget_fault c m s budget t = ok none) :
    m ≠ 0#u64 ∧ ∃ b, budget = some b ∧ t.val ≤ b.val ∧ l.val * c.val ≤ b.val := by
  by_cases hm : m = 0#u64
  · simp [cargo_mutants.budget_fault, hm] at h
  · refine ⟨hm, ?_⟩
    cases budget with
    | none => simp [cargo_mutants.budget_fault, hm] at h
    | some b =>
      refine ⟨b, rfl, ?_⟩
      by_cases ht : t > b
      · simp [cargo_mutants.budget_fault, hm, ht] at h
      · refine ⟨by scalar_tac, ?_⟩
        unfold cargo_mutants.budget_fault at h
        have spec := U64.checked_mul_bv_spec l c
        cases hmul : U64.checked_mul l c with
        | none => simp [lift, hm, hl, hmul, ht] at h
        | some needed =>
          simp [lift, hm, hl, hmul, ht] at h
          rw [hmul] at spec
          obtain ⟨_, hv, _⟩ := spec
          rw [← hv]
          first | exact h | scalar_tac | simp_all

end workflows_domain
