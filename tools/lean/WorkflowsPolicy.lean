-- SPDX-License-Identifier: Apache-2.0
import WorkflowsPolicy.Funs

open Aeneas Aeneas.Std Result
namespace workflows_domain

theorem accepted (p : Policy) (h : accepts_workflow p = ok true) :
    (p.cache_write = true → p.push = true ∧ p.main = true) ∧
    (p.external = true → p.revision_length = 40#usize ∧ p.lower_hex = true) ∧
    (p.cancelled = false ∧ p.tests = true ∧ p.lints = true) := by
  unfold accepts_workflow at h
  repeat' split at h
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

theorem fixed_cargo_make_task (fields skipCore rootOnly cargo args : Bool) :
    cargo_make.makefile_fault fields skipCore rootOnly cargo args = ok none ↔
      fields = true ∧ skipCore = true ∧ rootOnly = true ∧ cargo = true ∧ args = true := by
  cases fields <;> cases skipCore <;> cases rootOnly <;> cases cargo <;> cases args <;> simp [cargo_make.makefile_fault]

/-- `scripts/syn_check.sh` passes only when every run takes one scan with every default rule, only
`--format text`, every crate directory and `examples`, returns the scan status, and the script is the
reviewed one (#1873). -/
theorem fixed_syn_scan (one allRules options paths status reviewed : Bool) :
    syn_scan.syn_scan_fault one allRules options paths status reviewed = ok none ↔
      one = true ∧ allRules = true ∧ options = true ∧ paths = true ∧ status = true ∧ reviewed = true := by
  cases one <;> cases allRules <;> cases options <;> cases paths <;> cases status <;> cases reviewed <;>
    simp [syn_scan.syn_scan_fault]

/-- A script that swallows a failed scan is diagnosed as such once the scan itself is reviewed (#1873). -/
theorem swallowed_syn_scan (reviewed : Bool) :
    syn_scan.syn_scan_fault true true true true false reviewed = ok (some .Status) := by
  cases reviewed <;> simp [syn_scan.syn_scan_fault]

/-- A script whose runs all pass still fails when it is not the reviewed one (#1873). -/
theorem unreviewed_syn_scan :
    syn_scan.syn_scan_fault true true true true true false = ok (some .Digest) := by
  simp [syn_scan.syn_scan_fault]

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
  repeat' split at h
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
  repeat' split at h
  all_goals simp_all

/-- Full runs reach a single proof queue that keeps pending jobs (#1558). -/
theorem lean_queue_accepted (isolated serial queued : Bool) :
    lean_queue_fault isolated serial queued = ok none ↔
      isolated = true ∧ serial = true ∧ queued = true := by
  cases isolated <;> cases serial <;> cases queued <;> simp [lean_queue_fault]

/-- A single pending slot loses the waiting proof even with separate workflow groups. -/
theorem lean_single_slot_rejected :
    lean_queue_fault true true false = ok (some .Pending) := by rfl

/-- `BaseSyn` is accepted iff `schedule` pins `BASE_SHA` to `github.sha` and all other events stay unchanged. -/
theorem base_syn_accepted (schedulePinned otherEventsPreserved : Bool) :
    base_syn_fault schedulePinned otherEventsPreserved = ok none ↔
      schedulePinned = true ∧ otherEventsPreserved = true := by
  cases schedulePinned <;> cases otherEventsPreserved <;> simp [base_syn_fault]

theorem base_syn_schedule_unpinned_rejected (otherEventsPreserved : Bool) :
    base_syn_fault false otherEventsPreserved = ok (some .ScheduleUnpinned) := by
  cases otherEventsPreserved <;> rfl

theorem base_syn_other_events_changed_rejected :
    base_syn_fault true false = ok (some .OtherEventsChanged) := by rfl

private theorem job_with_continue_on_error_loop_spec {JobId : Type} (jobs : Slice (JobId × Bool))
    (index : Usize) :
    job_with_continue_on_error_loop jobs index
      ⦃ r => r = (jobs.val.drop index.val).findSome? (fun job => if job.2 then some job.1 else none) ⦄ := by
  unfold job_with_continue_on_error_loop
  dsimp only
  split
  · have inBounds : index.val < jobs.val.length := by scalar_tac
    rw [List.drop_eq_getElem_cons inBounds, List.findSome?_cons]
    step as ⟨jobId, hasKey, hentry⟩
    rw [← hentry]
    cases hasKey
    · simp only [Bool.false_eq_true, ↓reduceIte]
      step as ⟨next, hnext⟩
      simpa [hnext] using job_with_continue_on_error_loop_spec jobs next
    · simp [WP.spec_ok]
  · have exhausted : jobs.val.drop index.val = [] := by simp; scalar_tac
    simp [exhausted, WP.spec_ok]
termination_by jobs.length - index.val
decreasing_by scalar_decr_tac

/-- The scan accepts exactly when no job mapping contains the key. -/
theorem no_job_continue_on_error_iff {JobId : Type} (jobs : Slice (JobId × Bool)) :
    job_with_continue_on_error jobs ⦃ r => r = none ↔ ∀ job ∈ jobs.val, job.2 = false ⦄ := by
  unfold job_with_continue_on_error
  apply WP.spec_mono (job_with_continue_on_error_loop_spec jobs 0#usize)
  intro result hr
  simp [hr]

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
theorem heavy_changed_head_runs (o : heavy.last_outcome.LastOutcome)
    (h : o ≠ heavy.last_outcome.LastOutcome.Running) :
    heavy.heavy_run_due (some ⟨false, o, true⟩) = ok true := by
  cases o <;> first | rfl | exact absurd rfl h

/-- An unchanged head after a success never runs again. -/
theorem heavy_unchanged_success_never_runs (e : Bool) :
    heavy.heavy_run_due (some ⟨true, heavy.last_outcome.LastOutcome.Succeeded, e⟩) = ok false := by
  cases e <;> rfl

/-- A failed last run reruns once the interval has passed, on the same or a moved head. -/
theorem heavy_failure_reruns (same : Bool) :
    heavy.heavy_run_due (some ⟨same, heavy.last_outcome.LastOutcome.Failed, true⟩) = ok true := by
  cases same <;> rfl

/-- Nothing runs before the interval has passed, or while the last run is still going. -/
theorem heavy_waits (same : Bool) (o : heavy.last_outcome.LastOutcome) :
    heavy.heavy_run_due (some ⟨same, o, false⟩) = ok false ∧
      heavy.heavy_run_due (some ⟨same, heavy.last_outcome.LastOutcome.Running, true⟩) = ok false := by
  cases same <;> cases o <;> exact ⟨rfl, rfl⟩

/-- `heavy_run_due` is total, so every hourly workflow always receives a boolean verdict (#1558). -/
theorem heavy_run_due_total (last : Option heavy.last_heavy_run.LastHeavyRun) :
    ∃ b, heavy.heavy_run_due last = ok b := by
  cases last with
  | none => exact ⟨true, rfl⟩
  | some r =>
    obtain ⟨s, o, e⟩ := r
    cases s <;> cases o <;> cases e <;> exact ⟨_, rfl⟩

/-- `HourlyRuns.due` decides each hourly workflow from its own run history alone (#1558). -/
theorem heavy_runs_due_per_workflow (c l q : Option heavy.last_heavy_run.LastHeavyRun)
    (bc bl bq : Bool)
    (hc : heavy.heavy_run_due c = ok bc)
    (hl : heavy.heavy_run_due l = ok bl)
    (hq : heavy.heavy_run_due q = ok bq) :
    heavy.hourly_runs.HourlyRuns.due ⟨c, l, q⟩ = ok ⟨bc, bl, bq⟩ := by
  unfold heavy.hourly_runs.HourlyRuns.due
  simp [hc, hl, hq]

/-- Failing or absent `ci.yml` runs never cause Lean Verify or Quint Verify to dispatch while their
own interval has not elapsed (#1558). -/
theorem heavy_runs_due_independent_of_ci (c : Option heavy.last_heavy_run.LastHeavyRun)
    (sl sq : Bool) (ol oq : heavy.last_outcome.LastOutcome) :
    ∃ bc, heavy.hourly_runs.HourlyRuns.due ⟨c, some ⟨sl, ol, false⟩, some ⟨sq, oq, false⟩⟩ =
      ok ⟨bc, false, false⟩ := by
  obtain ⟨bc, hbc⟩ := heavy_run_due_total c
  refine ⟨bc, ?_⟩
  have hl : heavy.heavy_run_due (some ⟨sl, ol, false⟩) = ok false := (heavy_waits sl ol).1
  have hq : heavy.heavy_run_due (some ⟨sq, oq, false⟩) = ok false := (heavy_waits sq oq).1
  exact heavy_runs_due_per_workflow c _ _ bc false false hbc hl hq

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
  simp only [len, bne_self_eq_false, Bool.false_eq_true, ↓reduceIte, i0, i1, i2, i3, is_call_spec, bind_ok]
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

/-! The aggregate of the actor-kernel cargo-mutants workflow, translated from
`tools/xtask/specs/workflows_policy.qnt` (`verdict`, `judged`, `cargoFault`, the `cm-*` cases).
`shard_verdict` checks each shard artifact on its own, `start` reads the two job results, `absorb`
adds one shard, and `fault` names the first failure. `adds_up` sums with `checked_add`, so its
spec below covers a sum past `u64::MAX`. -/

/-- `cargo_mutants.fault` names the first broken finding in the order of `cargoFault`. -/
theorem cargo_mutants_fault_order (f : cargo_mutants.Findings) :
    cargo_mutants.fault f = ok
      (if !f.baseline_ok then some .BaselineFailed
       else if !f.shards_ok then some .ShardJobFailed
       else if f.shard_failed then some .ShardFailed
       else if f.shard_missing then some .MissingShard
       else if f.shard_unexpected then some .UnexpectedShard
       else if f.unaccounted then some .Unaccounted
       else if f.exit_mismatch then some .ExitMismatch
       else if f.no_mutants then some .NoMutants
       else if f.timeout then some .Timeout
       else if f.missed then some .Missed
       else none) := by
  obtain ⟨b, so, sf, sm, su, un, em, nm, tmo, mi⟩ := f
  cases b <;> cases so <;> cases sf <;> cases sm <;> cases su <;> cases un <;> cases em <;> cases nm <;>
    cases tmo <;> cases mi <;> rfl

/-- An accepted aggregate has both jobs succeeded, every clean precondition, and no missed or
timed-out mutant. -/
theorem cargo_mutants_accepted (f : cargo_mutants.Findings) (h : cargo_mutants.fault f = ok none) :
    f.baseline_ok = true ∧ f.shards_ok = true ∧ f.shard_failed = false ∧ f.shard_missing = false ∧
      f.shard_unexpected = false ∧ f.unaccounted = false ∧ f.exit_mismatch = false ∧
      f.no_mutants = false ∧ f.timeout = false ∧ f.missed = false := by
  unfold cargo_mutants.fault at h
  repeat' split at h
  all_goals simp_all

/-- A failed baseline is named first. -/
theorem cargo_mutants_baseline_rejected (f : cargo_mutants.Findings) (h : f.baseline_ok = false) :
    cargo_mutants.fault f = ok (some cargo_mutants.Fault.BaselineFailed) := by
  simp [cargo_mutants.fault, h]

/-- A shards job that did not succeed is named before anything its artifacts say. -/
theorem cargo_mutants_shards_job_rejected (f : cargo_mutants.Findings)
    (hb : f.baseline_ok = true) (hs : f.shards_ok = false) :
    cargo_mutants.fault f = ok (some cargo_mutants.Fault.ShardJobFailed) := by
  simp [cargo_mutants.fault, hb, hs]

/-- `start` reads a job result as succeeded only when it is `Success`, and begins with no mutant. -/
theorem cargo_mutants_start_spec (b s : cargo_mutants.JobResult) (f : cargo_mutants.Findings)
    (h : cargo_mutants.start b s = ok f) :
    (f.baseline_ok = true ↔ b = .Success) ∧ (f.shards_ok = true ↔ s = .Success) ∧
      f.no_mutants = true ∧ f.shard_failed = false ∧ f.unaccounted = false ∧
      f.exit_mismatch = false ∧ f.timeout = false ∧ f.missed = false := by
  cases b <;> cases s <;> simp [cargo_mutants.start] at h <;> subst h <;> simp

/-- `absorb` sets exactly the flag of a failed, unaccounted or mismatched shard, passes an empty
shard through unchanged, and records a tested shard's mutants, timeouts and missed mutants. -/
theorem cargo_mutants_absorb_spec (f : cargo_mutants.Findings) (tmo mi : Bool) :
    cargo_mutants.absorb f .Failed = ok { f with shard_failed := true } ∧
      cargo_mutants.absorb f .Unaccounted = ok { f with unaccounted := true } ∧
      cargo_mutants.absorb f .ExitMismatch = ok { f with exit_mismatch := true } ∧
      cargo_mutants.absorb f .Empty = ok f ∧
      cargo_mutants.absorb f (.Tested tmo mi) =
        ok { f with no_mutants := false, timeout := f.timeout || tmo, missed := f.missed || mi } := by
  obtain ⟨b, so, sf, sm, su, un, em, nm, ft, fm⟩ := f
  cases ft <;> cases fm <;> cases tmo <;> cases mi <;> simp [cargo_mutants.absorb]

/-- `coverage` records a missing shard when fewer distinct shards arrived than expected, and an
unexpected one when a stray artifact arrived or more did. -/
theorem cargo_mutants_coverage_spec (f : cargo_mutants.Findings) (e p : Std.U64) (stray : Bool) :
    cargo_mutants.coverage f e p stray =
      ok { f with shard_missing := decide (p < e), shard_unexpected := stray || decide (p > e) } := by
  cases stray <;> simp [cargo_mutants.coverage]

/-- An artifact belongs to the run only when it names the run's shard count and an index below it. -/
theorem cargo_mutants_belongs_spec (e i c : Std.U64) :
    cargo_mutants.belongs e i c = ok (decide (c = e) && decide (i < e)) := by
  unfold cargo_mutants.belongs
  split <;> simp_all

/-- A shard whose exit code cargo-mutants does not return after testing is a failed shard. -/
theorem cargo_mutants_unfinished_failed (r : cargo_mutants.ShardRecord)
    (h0 : r.exit ≠ 0#u32) (h2 : r.exit ≠ 2#u32) (h3 : r.exit ≠ 3#u32) :
    cargo_mutants.shard_verdict r = ok cargo_mutants.ShardVerdict.Failed := by
  simp [cargo_mutants.shard_verdict, cargo_mutants.finished, h0, h2, h3]

/-- `adds_up` holds exactly when the four outcome counts sum to the total, with no wrap-around. -/
theorem cargo_mutants_adds_up_spec (t : cargo_mutants.Tally) :
    cargo_mutants.adds_up t =
      ok (decide (t.caught.val + t.missed.val + t.timeout.val + t.unviable.val = t.total.val)) := by
  have s1 := U64.checked_add_bv_spec t.caught t.missed
  unfold cargo_mutants.adds_up
  simp only [lift]
  cases h1 : U64.checked_add t.caught t.missed with
  | none =>
    rw [h1] at s1
    simp only at s1
    have over : ¬ (t.caught.val + t.missed.val + t.timeout.val + t.unviable.val = t.total.val) := by
      scalar_tac
    simp [over]
  | some a =>
    rw [h1] at s1
    obtain ⟨_, ha, _⟩ := s1
    have s2 := U64.checked_add_bv_spec a t.timeout
    cases h2 : U64.checked_add a t.timeout with
    | none =>
      rw [h2] at s2
      simp only at s2
      have over : ¬ (t.caught.val + t.missed.val + t.timeout.val + t.unviable.val = t.total.val) := by
        scalar_tac
      simp [h2, over]
    | some b =>
      rw [h2] at s2
      obtain ⟨_, hb, _⟩ := s2
      have s3 := U64.checked_add_bv_spec b t.unviable
      cases h3 : U64.checked_add b t.unviable with
      | none =>
        rw [h3] at s3
        simp only at s3
        have over : ¬ (t.caught.val + t.missed.val + t.timeout.val + t.unviable.val = t.total.val) := by
          scalar_tac
        simp [h2, h3, over]
      | some c =>
        rw [h3] at s3
        obtain ⟨_, hc, _⟩ := s3
        have same : c = t.total ↔ c.val = t.total.val :=
          ⟨fun h => h ▸ rfl, fun h => UScalar.eq_of_val_eq h⟩
        simp [h2, h3, same, hc, hb, ha]

/-- `expected_exit` is cargo-mutants 27.1.0's exit code: a timeout before a missed mutant. -/
theorem cargo_mutants_expected_exit (t : cargo_mutants.Tally) :
    cargo_mutants.expected_exit t =
      ok (if t.timeout > 0#u64 then 3#u32 else if t.missed > 0#u64 then 2#u32 else 0#u32) := by
  unfold cargo_mutants.expected_exit
  split_ifs <;> rfl

/-- A tested shard passed every per-shard check: its outcomes exist, its counts match the listed
mutants and sum to the total, at least one mutant was viable, its exit code is the one cargo-mutants
returns for them, and the verdict reports exactly its timeouts and missed mutants. So a short shard cannot offset a long one,
and an exit code that disagrees with the counts is never read as tested. -/
theorem cargo_mutants_tested_shard (r : cargo_mutants.ShardRecord) (tmo mi : Bool)
    (h : cargo_mutants.shard_verdict r = ok (.Tested tmo mi)) :
    ∃ t, r.tally = some t ∧ t.entries.val = r.listed.val ∧ t.total.val = r.listed.val ∧
      t.caught.val + t.missed.val + t.timeout.val + t.unviable.val = t.total.val ∧
      r.exit.val = (if 0 < t.timeout.val then 3 else if 0 < t.missed.val then 2 else 0) ∧
      t.unviable ≠ t.total ∧ tmo = decide (0 < t.timeout.val) ∧ mi = decide (0 < t.missed.val) := by
  unfold cargo_mutants.shard_verdict cargo_mutants.finished at h
  cases ht : r.tally with
  | none =>
    simp only [ht] at h
    repeat' split at h
    all_goals simp_all
    split_ifs at h <;> simp_all
  | some t =>
    refine ⟨t, rfl, ?_⟩
    simp only [ht, cargo_mutants.tally_verdict, cargo_mutants_adds_up_spec, cargo_mutants_expected_exit] at h
    repeat' split at h
    all_goals simp_all
    all_goals (split_ifs at h <;> simp_all)

/-- An empty shard passes nothing to the aggregate, so it must have nothing to test: either no
outcomes, exit 0 and no listed mutant, or outcomes that match the listed mutants and add up with
every mutant unviable. -/
theorem cargo_mutants_empty_shard (r : cargo_mutants.ShardRecord)
    (h : cargo_mutants.shard_verdict r = ok .Empty) :
    (r.tally = none ∧ r.exit.val = 0 ∧ r.listed.val = 0) ∨
      (∃ t, r.tally = some t ∧ t.entries.val = r.listed.val ∧ t.total.val = r.listed.val ∧
        t.caught.val + t.missed.val + t.timeout.val + t.unviable.val = t.total.val ∧
        t.unviable.val = t.total.val) := by
  unfold cargo_mutants.shard_verdict cargo_mutants.finished at h
  cases ht : r.tally with
  | none =>
    left
    simp only [ht] at h
    repeat' split at h
    all_goals simp_all
    split_ifs at h <;> simp_all
  | some t =>
    right
    refine ⟨t, rfl, ?_⟩
    simp only [ht, cargo_mutants.tally_verdict, cargo_mutants_adds_up_spec, cargo_mutants_expected_exit] at h
    repeat' split at h
    all_goals simp_all
    all_goals (split_ifs at h <;> simp_all)

/-- An MBT run over every ignored replay, and a filter Cargo reads as an option, are refused. -/
theorem cargo_mutants_filter_fault (mbt : Bool) (filter : cargo_mutants.Filter) :
    cargo_mutants.filter_fault mbt filter = ok
      (match filter with
       | .Option => some .FilterIsOption
       | .Absent => if mbt then some .UnfilteredMbt else none
       | .Name => none) := by
  cases filter <;> cases mbt <;> rfl

/-- The measured baseline time is capped at the baseline job's 30-minute limit. -/
theorem cargo_mutants_capped_secs (e : Std.U64) :
    cargo_mutants.capped_secs e =
      ok (if e > cargo_mutants.BASELINE_SECS_LIMIT then cargo_mutants.BASELINE_SECS_LIMIT else e) := by
  unfold cargo_mutants.capped_secs
  split <;> rfl

/-- `largest_shard` always returns a value. -/
theorem cargo_mutants_largest_shard_total (m s : Std.U64) : ∃ l, cargo_mutants.largest_shard m s = ok l := by
  unfold cargo_mutants.largest_shard
  cases U64.checked_div m s with
  | none => simp [lift]
  | some w =>
    cases hm : U64.checked_mul w s with
    | none => simp [lift, hm]
    | some c => by_cases hlt : c.val < m.val <;> simp [lift, hm, hlt]

/-- A run that selects no mutant never starts the shards. -/
theorem cargo_mutants_budget_no_mutants (e s : Std.U64) :
    cargo_mutants.budget_fault e 0#u64 s = ok (some cargo_mutants.BaselineFault.NoMutants) := by
  simp [cargo_mutants.budget_fault]

/-- The shards start only when some mutant is selected and the largest shard, at the capped
baseline time per mutant, fits in `SHARD_TEST_SECS`. A wide MBT filter whose baseline takes ten
minutes therefore never takes the runners. -/
theorem cargo_mutants_budget_accepted (e m s c l : Std.U64)
    (hc : cargo_mutants.capped_secs e = ok c) (hl : cargo_mutants.largest_shard m s = ok l)
    (h : cargo_mutants.budget_fault e m s = ok none) :
    m ≠ 0#u64 ∧ l.val * c.val ≤ cargo_mutants.SHARD_TEST_SECS.val := by
  by_cases hm : m = 0#u64
  · simp [cargo_mutants.budget_fault, hm] at h
  · refine ⟨hm, ?_⟩
    unfold cargo_mutants.budget_fault at h
    have spec := U64.checked_mul_bv_spec l c
    cases hmul : U64.checked_mul l c with
    | none => simp [lift, hm, hc, hl, hmul] at h
    | some needed =>
      simp [lift, hm, hc, hl, hmul] at h
      rw [hmul] at spec
      obtain ⟨_, hv, _⟩ := spec
      rw [← hv]
      exact h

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
covers the longest dilated wait; the floor is the longest wait times the factor plus 20 seconds. -/
theorem cargo_mutants_mutant_timeout_spec (p e : Std.U64) (mbt : Bool) (f : Std.U64) (hp : p ≠ 0#u64) :
    cargo_mutants.mutant_timeout p e mbt f = (do
      let v ← cargo_mutants.measured_timeout e
      let fl ← cargo_mutants.minimum_timeout mbt f
      let t ← cargo_mutants.at_least v fl
      ok (core.result.Result.Ok t)) := by
  unfold cargo_mutants.mutant_timeout
  simp [hp]

/-- The floor is the longest wait times the factor plus cargo-mutants' 20 seconds, when that
product fits in a `u64`. -/
theorem cargo_mutants_minimum_timeout_spec (mbt : Bool) (f d : Std.U64)
    (hd : U64.checked_mul (if mbt then cargo_mutants.LONGEST_MBT_WAIT_SECS else cargo_mutants.LONGEST_TEST_WAIT_SECS) f
      = some d) :
    cargo_mutants.minimum_timeout mbt f =
      ok (core.num.U64.saturating_add d cargo_mutants.MINIMUM_TEST_TIMEOUT_SECS) := by
  unfold cargo_mutants.minimum_timeout
  cases mbt <;> simp_all [lift]

/-- A baseline that ran no test never yields a timeout. -/
theorem cargo_mutants_no_tests (elapsed : Std.U64) (mbt : Bool) (f : Std.U64) :
    cargo_mutants.mutant_timeout 0#u64 elapsed mbt f = ok (core.result.Result.Err .NoTests) := by
  simp [cargo_mutants.mutant_timeout]

theorem exact_makers_tasks (download needs gates extra : Bool) :
    cargo_make.exact_tasks download needs gates extra = ok true ↔
      download = true ∧ needs = true ∧ gates = true ∧ extra = false := by
  cases download <;> cases needs <;> cases gates <;> cases extra <;> simp [cargo_make.exact_tasks]

theorem fixed_makers_call (extra bound : Bool) :
    cargo_make.fixed_call extra bound = ok true ↔ extra = false ∧ bound = true := by
  cases extra <;> cases bound <;> simp [cargo_make.fixed_call]

/-! Invariant 1 (#2189): minimum 180-minute interval across the entire 7-day week (including
Saturday -> Sunday wrap-around) and the 180 - 5 = 175-minute Heavy Dispatch floor. All floors
are written as the literal 180 (and slack 5), so lowering the Rust constants breaks this proof. -/

/-- Minute-of-day value at slot `i` of a `DaySchedule` (0 if out of bounds). -/
def slotVal (d : cadence.DaySchedule) (i : Nat) : Nat :=
  match d.minutes.val[i]? with
  | some x => x.val
  | none => 0

/-- The `d`-th day of a `WeekSchedule` (`0` = Sunday .. `6` = Saturday). -/
def dayAt (w : cadence.WeekSchedule) (d : Nat) : cadence.DaySchedule :=
  match w.days.val[d]? with
  | some x => x
  | none => ⟨0#usize, false, Array.repeat 8#usize 0#u16⟩

/-- Data-only validity predicate for one day of a weekly schedule (literal 180-minute floor). -/
def DayOk (d : cadence.DaySchedule) : Prop :=
  d.overflow = false ∧ d.count.val ≤ 8 ∧
    (∀ i < d.count.val, slotVal d i < 1440) ∧
    (∀ i, i + 1 < d.count.val → slotVal d i + 180 ≤ slotVal d (i + 1))

/-- Data-only prefix validity for slots `0..n` of a day. -/
def DayPrefixOk (d : cadence.DaySchedule) (n : Nat) : Prop :=
  (∀ i < n, slotVal d i < 1440) ∧
    (∀ i, i + 1 < n → slotVal d i + 180 ≤ slotVal d (i + 1))

/-- Data-only cross-day boundary predicate between two adjacent days (literal 180-minute floor). -/
def CrossDayOk (today tomorrow : cadence.DaySchedule) : Prop :=
  today.count.val > 0 → tomorrow.count.val > 0 →
    (1440 - slotVal today (today.count.val - 1)) + slotVal tomorrow 0 ≥ 180

/-- Data-only validity predicate for the entire 7-day week, including Saturday (`6`) -> Sunday (`0`). -/
def WeekOk (w : cadence.WeekSchedule) : Prop :=
  (∃ d < 7, (dayAt w d).count.val > 0) ∧
    (∀ d < 7, DayOk (dayAt w d)) ∧
    (∀ d < 7, CrossDayOk (dayAt w d) (dayAt w ((d + 1) % 7)))

private def pairSpec (prev curr : Nat) : Option cadence.CadenceFault :=
  if curr ≥ 1440 then some .InvalidMinute
  else if curr ≤ prev then some .UnsortedOrDuplicate
  else if curr - prev < 180 then some .TooFrequent
  else none

private def dayPairsSpec (d : cadence.DaySchedule) : Nat → Option cadence.CadenceFault
  | 0 => none
  | 1 => if slotVal d 0 ≥ 1440 then some .InvalidMinute else none
  | k + 2 =>
      match dayPairsSpec d (k + 1) with
      | some f => some f
      | none => pairSpec (slotVal d k) (slotVal d (k + 1))

private def daySpec (d : cadence.DaySchedule) : Option cadence.CadenceFault :=
  if d.overflow = true then some .TooFrequent
  else if d.count.val > 8 then some .TooFrequent
  else dayPairsSpec d d.count.val

private def gapSpec (today tomorrow : cadence.DaySchedule) : Option cadence.CadenceFault :=
  if today.count.val = 0 then none
  else if tomorrow.count.val = 0 then none
  else if today.count.val > 8 then some .TooFrequent
  else if slotVal today (today.count.val - 1) ≥ 1440 then some .InvalidMinute
  else if slotVal tomorrow 0 ≥ 1440 then some .InvalidMinute
  else if (1440 - slotVal today (today.count.val - 1)) + slotVal tomorrow 0 < 180 then
    some .WrapAroundTooClose
  else none

private def firstSome : List (Option cadence.CadenceFault) → Option cadence.CadenceFault
  | [] => none
  | some f :: _ => some f
  | none :: rest => firstSome rest

private def allDaysSpec (w : cadence.WeekSchedule) : Option cadence.CadenceFault :=
  firstSome [daySpec (dayAt w 0), daySpec (dayAt w 1), daySpec (dayAt w 2),
    daySpec (dayAt w 3), daySpec (dayAt w 4), daySpec (dayAt w 5), daySpec (dayAt w 6)]

private def allGapsSpec (w : cadence.WeekSchedule) : Option cadence.CadenceFault :=
  firstSome [gapSpec (dayAt w 0) (dayAt w 1), gapSpec (dayAt w 1) (dayAt w 2),
    gapSpec (dayAt w 2) (dayAt w 3), gapSpec (dayAt w 3) (dayAt w 4),
    gapSpec (dayAt w 4) (dayAt w 5), gapSpec (dayAt w 5) (dayAt w 6),
    gapSpec (dayAt w 6) (dayAt w 0)]

private def hasAnySpec (w : cadence.WeekSchedule) : Bool :=
  decide ((dayAt w 0).count.val > 0) || decide ((dayAt w 1).count.val > 0) ||
  decide ((dayAt w 2).count.val > 0) || decide ((dayAt w 3).count.val > 0) ||
  decide ((dayAt w 4).count.val > 0) || decide ((dayAt w 5).count.val > 0) ||
  decide ((dayAt w 6).count.val > 0)

private def weekSpec (w : cadence.WeekSchedule) : Option cadence.CadenceFault :=
  match allDaysSpec w with
  | some f => some f
  | none => if hasAnySpec w then allGapsSpec w else some .EmptySchedule

private theorem spec_at_ok {α : Type} {m : Result α} {P : α → Prop} {x : α}
    (hs : m ⦃ r => P r ⦄) (h : m = ok x) : P x := by
  rw [h] at hs
  simpa [WP.spec_ok] using hs

private theorem spec_const_eq_ok {α : Type} {m : Result α} {v : α}
    (hs : m ⦃ r => r = v ⦄) : m = ok v := by
  cases m with
  | ret r =>
    have hr : r = v := (WP.spec_ok r).mp hs
    subst hr; rfl
  | vis e k =>
    exact False.elim ((WP.spec_vis e k).mp hs)
  | div =>
    exact False.elim (WP.spec_div.mp hs)

private theorem slotVal_of_index (d : cadence.DaySchedule) (n : Nat) (x : Std.U16)
    (hi : n < 8) (hx : x = d.minutes.val[n]'(by have := d.minutes.property; scalar_tac)) :
    slotVal d n = x.val := by
  have hlen : n < d.minutes.val.length := by have := d.minutes.property; scalar_tac
  simp [slotVal, List.getElem?_eq_getElem hlen, hx]

private theorem dayAt_of_index (w : cadence.WeekSchedule) (n : Nat) (x : cadence.DaySchedule)
    (hi : n < 7) (hx : x = w.days.val[n]'(by have := w.days.property; scalar_tac)) :
    dayAt w n = x := by
  have hlen : n < w.days.val.length := by have := w.days.property; scalar_tac
  simp [dayAt, List.getElem?_eq_getElem hlen, hx]

private theorem ite_false_eq {α : Type} (c : Bool) (h : c = false) (t e : α) :
    (if c = true then t else e) = e := by
  subst h; rfl

private theorem check_pair_eq_spec (prev curr : Std.U16) :
    cadence.check_pair prev curr ⦃ r => r = pairSpec prev.val curr.val ⦄ := by
  have hmin : cadence.MIN_HEAVY_INTERVAL_MINUTES.val = 180 := by
    unfold cadence.MIN_HEAVY_INTERVAL_MINUTES; rfl
  have hday : cadence.MINUTES_PER_DAY.val = 1440 := by
    unfold cadence.MINUTES_PER_DAY; rfl
  unfold cadence.check_pair pairSpec
  split
  · rw [WP.spec_ok]
    have h1 : curr.val ≥ 1440 := by scalar_tac
    simp only [h1, ↓reduceIte]
  · have h1 : ¬ (curr.val ≥ 1440) := by scalar_tac
    split
    · rw [WP.spec_ok]
      have h2 : curr.val ≤ prev.val := by scalar_tac
      simp only [h2, ↓reduceIte]
    · have h2 : ¬ (curr.val ≤ prev.val) := by scalar_tac
      step as ⟨d, hd⟩
      split
      · rw [WP.spec_ok]
        have h3 : curr.val - prev.val < 180 := by scalar_tac
        simp only [h3, ↓reduceIte]
      · rw [WP.spec_ok]
        have h3 : ¬ (curr.val - prev.val < 180) := by scalar_tac
        simp only [h3, ↓reduceIte]

private theorem dayPairsSpec_eq (d : cadence.DaySchedule) (n : Nat)
    (h : d.count.val = n) (hov : d.overflow = false) (hle : n ≤ 8) :
    daySpec d = dayPairsSpec d n := by
  unfold daySpec
  have hgt : ¬ (d.count.val > 8) := by scalar_tac
  simp [hov, hgt]
  rw [h]

private theorem dayPairsSpec_mono_some (d : cadence.DaySchedule) (k n : Nat) (f : cadence.CadenceFault)
    (hk : dayPairsSpec d k = some f) (hle : k ≤ n) : dayPairsSpec d n = some f := by
  induction n with
  | zero =>
    have : k = 0 := by scalar_tac
    subst this; exact hk
  | succ m ih =>
    by_cases heq : k = m + 1
    · subst heq; exact hk
    · have ihm := ih (by scalar_tac)
      cases m with
      | zero =>
        have : k = 0 := by scalar_tac
        subst this; simp [dayPairsSpec] at hk
      | succ j =>
        simp [dayPairsSpec, ihm]

private theorem check_day_eq_spec (day : cadence.DaySchedule) :
    cadence.check_day day ⦃ r => r = daySpec day ⦄ := by
  have hmax : cadence.MAX_DAILY_SLOTS.val = 8 := by unfold cadence.MAX_DAILY_SLOTS; rfl
  have hday : cadence.MINUTES_PER_DAY.val = 1440 := by unfold cadence.MINUTES_PER_DAY; rfl
  unfold cadence.check_day
  by_cases hov : day.overflow = true
  · simp only [hov, ↓reduceIte, WP.spec_ok, daySpec]
  · have hovf : day.overflow = false := by
      cases h : day.overflow
      · rfl
      · exact absurd h hov
    rw [ite_false_eq day.overflow hovf]
    split
    · rename_i hgt
      rw [WP.spec_ok]; unfold daySpec
      have : day.count.val > 8 := by scalar_tac
      simp [hovf, this]
    · rename_i hgt
      split
      · rename_i hc0
        rw [WP.spec_ok, dayPairsSpec_eq day 0 (by rw [hc0]; rfl) hovf (by scalar_tac)]; rfl
      · rename_i hc0
        step as ⟨m0, hm0⟩
        have hs0 := slotVal_of_index day 0 m0 (by scalar_tac) (by simpa using hm0)
        split
        · rename_i h0
          have h0' : slotVal day 0 ≥ 1440 := by rw [hs0]; scalar_tac
          have hp1 : dayPairsSpec day 1 = some .InvalidMinute := by simp [dayPairsSpec, h0']
          rw [WP.spec_ok, dayPairsSpec_eq day day.count.val rfl hovf (by scalar_tac)]
          exact (dayPairsSpec_mono_some day 1 day.count.val .InvalidMinute hp1 (by scalar_tac)).symm
        · rename_i h0
          have h0' : ¬ (slotVal day 0 ≥ 1440) := by rw [hs0]; scalar_tac
          have hp1 : dayPairsSpec day 1 = none := by simp [dayPairsSpec, h0']
          split
          · rw [WP.spec_ok, dayPairsSpec_eq day 1 (by scalar_tac) hovf (by scalar_tac), hp1]
          · step as ⟨m1, hm1⟩
            have hs1 := slotVal_of_index day 1 m1 (by scalar_tac) (by simpa using hm1)
            step with check_pair_eq_spec as ⟨o1, ho1⟩
            have hp2 : dayPairsSpec day 2 = o1 := by rw [dayPairsSpec, hp1, hs0, hs1, ho1]
            split
            · split
              · rw [WP.spec_ok, dayPairsSpec_eq day 2 (by scalar_tac) hovf (by scalar_tac), hp2]
              · step as ⟨m2, hm2⟩
                have hs2 := slotVal_of_index day 2 m2 (by scalar_tac) (by simpa using hm2)
                step with check_pair_eq_spec as ⟨o2, ho2⟩
                have hp3 : dayPairsSpec day 3 = o2 := by rw [dayPairsSpec, hp2, hs1, hs2, ho2]
                split
                · split
                  · rw [WP.spec_ok, dayPairsSpec_eq day 3 (by scalar_tac) hovf (by scalar_tac), hp3]
                  · step as ⟨m3, hm3⟩
                    have hs3 := slotVal_of_index day 3 m3 (by scalar_tac) (by simpa using hm3)
                    step with check_pair_eq_spec as ⟨o3, ho3⟩
                    have hp4 : dayPairsSpec day 4 = o3 := by rw [dayPairsSpec, hp3, hs2, hs3, ho3]
                    split
                    · split
                      · rw [WP.spec_ok, dayPairsSpec_eq day 4 (by scalar_tac) hovf (by scalar_tac), hp4]
                      · step as ⟨m4, hm4⟩
                        have hs4 := slotVal_of_index day 4 m4 (by scalar_tac) (by simpa using hm4)
                        step with check_pair_eq_spec as ⟨o4, ho4⟩
                        have hp5 : dayPairsSpec day 5 = o4 := by rw [dayPairsSpec, hp4, hs3, hs4, ho4]
                        split
                        · split
                          · rw [WP.spec_ok, dayPairsSpec_eq day 5 (by scalar_tac) hovf (by scalar_tac), hp5]
                          · step as ⟨m5, hm5⟩
                            have hs5 := slotVal_of_index day 5 m5 (by scalar_tac) (by simpa using hm5)
                            step with check_pair_eq_spec as ⟨o5, ho5⟩
                            have hp6 : dayPairsSpec day 6 = o5 := by rw [dayPairsSpec, hp5, hs4, hs5, ho5]
                            split
                            · split
                              · rw [WP.spec_ok, dayPairsSpec_eq day 6 (by scalar_tac) hovf (by scalar_tac), hp6]
                              · step as ⟨m6, hm6⟩
                                have hs6 := slotVal_of_index day 6 m6 (by scalar_tac) (by simpa using hm6)
                                step with check_pair_eq_spec as ⟨o6, ho6⟩
                                have hp7 : dayPairsSpec day 7 = o6 := by rw [dayPairsSpec, hp6, hs5, hs6, ho6]
                                split
                                · split
                                  · rw [WP.spec_ok, dayPairsSpec_eq day 7 (by scalar_tac) hovf (by scalar_tac), hp7]
                                  · step as ⟨m7, hm7⟩
                                    have hs7 := slotVal_of_index day 7 m7 (by scalar_tac) (by simpa using hm7)
                                    step with check_pair_eq_spec as ⟨o7, ho7⟩
                                    have hp8 : dayPairsSpec day 8 = o7 := by rw [dayPairsSpec, hp7, hs6, hs7, ho7]
                                    rw [dayPairsSpec_eq day 8 (by scalar_tac) hovf (by scalar_tac), hp8]
                                · rename_i f
                                  rw [WP.spec_ok, dayPairsSpec_eq day day.count.val rfl hovf (by scalar_tac)]
                                  exact (dayPairsSpec_mono_some day 7 day.count.val f hp7 (by scalar_tac)).symm
                            · rename_i f
                              rw [WP.spec_ok, dayPairsSpec_eq day day.count.val rfl hovf (by scalar_tac)]
                              exact (dayPairsSpec_mono_some day 6 day.count.val f hp6 (by scalar_tac)).symm
                        · rename_i f
                          rw [WP.spec_ok, dayPairsSpec_eq day day.count.val rfl hovf (by scalar_tac)]
                          exact (dayPairsSpec_mono_some day 5 day.count.val f hp5 (by scalar_tac)).symm
                    · rename_i f
                      rw [WP.spec_ok, dayPairsSpec_eq day day.count.val rfl hovf (by scalar_tac)]
                      exact (dayPairsSpec_mono_some day 4 day.count.val f hp4 (by scalar_tac)).symm
                · rename_i f
                  rw [WP.spec_ok, dayPairsSpec_eq day day.count.val rfl hovf (by scalar_tac)]
                  exact (dayPairsSpec_mono_some day 3 day.count.val f hp3 (by scalar_tac)).symm
            · rename_i f
              rw [WP.spec_ok, dayPairsSpec_eq day day.count.val rfl hovf (by scalar_tac)]
              exact (dayPairsSpec_mono_some day 2 day.count.val f hp2 (by scalar_tac)).symm

private theorem check_adjacent_day_gap_eq_spec (today tomorrow : cadence.DaySchedule) :
    cadence.check_adjacent_day_gap today tomorrow ⦃ r => r = gapSpec today tomorrow ⦄ := by
  have hmax : cadence.MAX_DAILY_SLOTS.val = 8 := by unfold cadence.MAX_DAILY_SLOTS; rfl
  have hmin : cadence.MIN_HEAVY_INTERVAL_MINUTES.val = 180 := by
    unfold cadence.MIN_HEAVY_INTERVAL_MINUTES; rfl
  have hday : cadence.MINUTES_PER_DAY.val = 1440 := by unfold cadence.MINUTES_PER_DAY; rfl
  unfold cadence.check_adjacent_day_gap gapSpec
  split
  · rw [WP.spec_ok]
    have : today.count.val = 0 := by scalar_tac
    simp only [this, ↓reduceIte]
  · have ht0 : today.count.val ≠ 0 := by scalar_tac
    split
    · rw [WP.spec_ok]
      have : tomorrow.count.val = 0 := by scalar_tac
      simp only [this, ↓reduceIte]
    · have hn0 : tomorrow.count.val ≠ 0 := by scalar_tac
      split
      · rw [WP.spec_ok]
        have : today.count.val > 8 := by scalar_tac
        simp only [this, ↓reduceIte]
      · have hle8 : ¬ (today.count.val > 8) := by scalar_tac
        step as ⟨idx, hidx⟩
        step as ⟨lt, hlt⟩
        step as ⟨ft, hft⟩
        have hslt : slotVal today (today.count.val - 1) = lt.val := by
          have heq : idx.val = today.count.val - 1 := by scalar_tac
          rw [← heq]
          exact slotVal_of_index today idx.val lt (by scalar_tac) (by simpa using hlt)
        have hsft : slotVal tomorrow 0 = ft.val :=
          slotVal_of_index tomorrow 0 ft (by scalar_tac) (by simpa using hft)
        split
        · rw [WP.spec_ok]
          have : slotVal today (today.count.val - 1) ≥ 1440 := by rw [hslt]; scalar_tac
          simp only [this, ↓reduceIte]
        · have hltb : ¬ (slotVal today (today.count.val - 1) ≥ 1440) := by rw [hslt]; scalar_tac
          split
          · rw [WP.spec_ok]
            have : slotVal tomorrow 0 ≥ 1440 := by rw [hsft]; scalar_tac
            simp only [this, ↓reduceIte]
          · have hftb : ¬ (slotVal tomorrow 0 ≥ 1440) := by rw [hsft]; scalar_tac
            step as ⟨rem, hrem⟩
            step as ⟨gap, hgap⟩
            split
            · rw [WP.spec_ok]
              have : (1440 - slotVal today (today.count.val - 1)) + slotVal tomorrow 0 < 180 := by
                rw [hslt, hsft]; scalar_tac
              simp only [this, ↓reduceIte]
            · rw [WP.spec_ok]
              have : ¬ ((1440 - slotVal today (today.count.val - 1)) + slotVal tomorrow 0 < 180) := by
                rw [hslt, hsft]; scalar_tac
              simp only [this, ↓reduceIte]

private theorem has_any_firing_eq_spec (w : cadence.WeekSchedule) :
    cadence.has_any_firing w ⦃ b => b = hasAnySpec w ⦄ := by
  unfold cadence.has_any_firing hasAnySpec
  step as ⟨d0, hd0⟩; have ha0 := dayAt_of_index w 0 d0 (by scalar_tac) (by simpa using hd0)
  split
  · rw [WP.spec_ok]; have : (dayAt w 0).count.val > 0 := by rw [ha0]; scalar_tac
    simp [this]
  · have h0 : ¬ ((dayAt w 0).count.val > 0) := by rw [ha0]; scalar_tac
    step as ⟨d1, hd1⟩; have ha1 := dayAt_of_index w 1 d1 (by scalar_tac) (by simpa using hd1)
    split
    · rw [WP.spec_ok]; have : (dayAt w 1).count.val > 0 := by rw [ha1]; scalar_tac
      simp [h0, this]
    · have h1 : ¬ ((dayAt w 1).count.val > 0) := by rw [ha1]; scalar_tac
      step as ⟨d2, hd2⟩; have ha2 := dayAt_of_index w 2 d2 (by scalar_tac) (by simpa using hd2)
      split
      · rw [WP.spec_ok]; have : (dayAt w 2).count.val > 0 := by rw [ha2]; scalar_tac
        simp [h0, h1, this]
      · have h2 : ¬ ((dayAt w 2).count.val > 0) := by rw [ha2]; scalar_tac
        step as ⟨d3, hd3⟩; have ha3 := dayAt_of_index w 3 d3 (by scalar_tac) (by simpa using hd3)
        split
        · rw [WP.spec_ok]; have : (dayAt w 3).count.val > 0 := by rw [ha3]; scalar_tac
          simp [h0, h1, h2, this]
        · have h3 : ¬ ((dayAt w 3).count.val > 0) := by rw [ha3]; scalar_tac
          step as ⟨d4, hd4⟩; have ha4 := dayAt_of_index w 4 d4 (by scalar_tac) (by simpa using hd4)
          split
          · rw [WP.spec_ok]; have : (dayAt w 4).count.val > 0 := by rw [ha4]; scalar_tac
            simp [h0, h1, h2, h3, this]
          · have h4 : ¬ ((dayAt w 4).count.val > 0) := by rw [ha4]; scalar_tac
            step as ⟨d5, hd5⟩; have ha5 := dayAt_of_index w 5 d5 (by scalar_tac) (by simpa using hd5)
            split
            · rw [WP.spec_ok]; have : (dayAt w 5).count.val > 0 := by rw [ha5]; scalar_tac
              simp [h0, h1, h2, h3, h4, this]
            · have h5 : ¬ ((dayAt w 5).count.val > 0) := by rw [ha5]; scalar_tac
              step as ⟨d6, hd6⟩; have ha6 := dayAt_of_index w 6 d6 (by scalar_tac) (by simpa using hd6)
              simp only [h0, h1, h2, h3, h4, h5, decide_false, Bool.false_or, ha6]
              by_cases h6 : d6.count.val > 0
              · have h6' : d6.count > 0#usize := by scalar_tac
                simp [h6, h6']
              · have h6' : ¬ (d6.count > 0#usize) := by scalar_tac
                simp [h6, h6']

private theorem check_all_days_eq_spec (w : cadence.WeekSchedule) :
    cadence.check_all_days w ⦃ r => r = allDaysSpec w ⦄ := by
  unfold cadence.check_all_days allDaysSpec
  step as ⟨d0, hd0⟩; have ha0 := dayAt_of_index w 0 d0 (by scalar_tac) (by simpa using hd0)
  step with check_day_eq_spec as ⟨o0, ho0⟩
  split
  · step as ⟨d1, hd1⟩; have ha1 := dayAt_of_index w 1 d1 (by scalar_tac) (by simpa using hd1)
    step with check_day_eq_spec as ⟨o1, ho1⟩
    split
    · step as ⟨d2, hd2⟩; have ha2 := dayAt_of_index w 2 d2 (by scalar_tac) (by simpa using hd2)
      step with check_day_eq_spec as ⟨o2, ho2⟩
      split
      · step as ⟨d3, hd3⟩; have ha3 := dayAt_of_index w 3 d3 (by scalar_tac) (by simpa using hd3)
        step with check_day_eq_spec as ⟨o3, ho3⟩
        split
        · step as ⟨d4, hd4⟩; have ha4 := dayAt_of_index w 4 d4 (by scalar_tac) (by simpa using hd4)
          step with check_day_eq_spec as ⟨o4, ho4⟩
          split
          · step as ⟨d5, hd5⟩; have ha5 := dayAt_of_index w 5 d5 (by scalar_tac) (by simpa using hd5)
            step with check_day_eq_spec as ⟨o5, ho5⟩
            split
            · step as ⟨d6, hd6⟩; have ha6 := dayAt_of_index w 6 d6 (by scalar_tac) (by simpa using hd6)
              step with check_day_eq_spec as ⟨o6, ho6⟩
              simp [firstSome, ha0, ha1, ha2, ha3, ha4, ha5, ha6, ← ho0, ← ho1, ← ho2, ← ho3, ← ho4, ← ho5, ← ho6]
              cases o6 <;> rfl
            · rw [WP.spec_ok]; simp [firstSome, ha0, ha1, ha2, ha3, ha4, ha5, ← ho0, ← ho1, ← ho2, ← ho3, ← ho4, ← ho5]
          · rw [WP.spec_ok]; simp [firstSome, ha0, ha1, ha2, ha3, ha4, ← ho0, ← ho1, ← ho2, ← ho3, ← ho4]
        · rw [WP.spec_ok]; simp [firstSome, ha0, ha1, ha2, ha3, ← ho0, ← ho1, ← ho2, ← ho3]
      · rw [WP.spec_ok]; simp [firstSome, ha0, ha1, ha2, ← ho0, ← ho1, ← ho2]
    · rw [WP.spec_ok]; simp [firstSome, ha0, ha1, ← ho0, ← ho1]
  · rw [WP.spec_ok]; simp [firstSome, ha0, ← ho0]

private theorem check_all_cross_day_gaps_eq_spec (w : cadence.WeekSchedule) :
    cadence.check_all_cross_day_gaps w ⦃ r => r = allGapsSpec w ⦄ := by
  unfold cadence.check_all_cross_day_gaps allGapsSpec
  step as ⟨d0, hd0⟩; have ha0 := dayAt_of_index w 0 d0 (by scalar_tac) (by simpa using hd0)
  step as ⟨d1, hd1⟩; have ha1 := dayAt_of_index w 1 d1 (by scalar_tac) (by simpa using hd1)
  step with check_adjacent_day_gap_eq_spec as ⟨o0, ho0⟩
  split
  · step as ⟨d2, hd2⟩; have ha2 := dayAt_of_index w 2 d2 (by scalar_tac) (by simpa using hd2)
    step with check_adjacent_day_gap_eq_spec as ⟨o1, ho1⟩
    split
    · step as ⟨d3, hd3⟩; have ha3 := dayAt_of_index w 3 d3 (by scalar_tac) (by simpa using hd3)
      step with check_adjacent_day_gap_eq_spec as ⟨o2, ho2⟩
      split
      · step as ⟨d4, hd4⟩; have ha4 := dayAt_of_index w 4 d4 (by scalar_tac) (by simpa using hd4)
        step with check_adjacent_day_gap_eq_spec as ⟨o3, ho3⟩
        split
        · step as ⟨d5, hd5⟩; have ha5 := dayAt_of_index w 5 d5 (by scalar_tac) (by simpa using hd5)
          step with check_adjacent_day_gap_eq_spec as ⟨o4, ho4⟩
          split
          · step as ⟨d6, hd6⟩; have ha6 := dayAt_of_index w 6 d6 (by scalar_tac) (by simpa using hd6)
            step with check_adjacent_day_gap_eq_spec as ⟨o5, ho5⟩
            split
            · step with check_adjacent_day_gap_eq_spec as ⟨o6, ho6⟩
              simp [firstSome, ha0, ha1, ha2, ha3, ha4, ha5, ha6, ← ho0, ← ho1, ← ho2, ← ho3, ← ho4, ← ho5, ← ho6]
              cases o6 <;> rfl
            · rw [WP.spec_ok]; simp [firstSome, ha0, ha1, ha2, ha3, ha4, ha5, ha6, ← ho0, ← ho1, ← ho2, ← ho3, ← ho4, ← ho5]
          · rw [WP.spec_ok]; simp [firstSome, ha0, ha1, ha2, ha3, ha4, ha5, ← ho0, ← ho1, ← ho2, ← ho3, ← ho4]
        · rw [WP.spec_ok]; simp [firstSome, ha0, ha1, ha2, ha3, ha4, ← ho0, ← ho1, ← ho2, ← ho3]
      · rw [WP.spec_ok]; simp [firstSome, ha0, ha1, ha2, ha3, ← ho0, ← ho1, ← ho2]
    · rw [WP.spec_ok]; simp [firstSome, ha0, ha1, ha2, ← ho0, ← ho1]
  · rw [WP.spec_ok]; simp [firstSome, ha0, ha1, ← ho0]

private theorem check_week_cadence_eq_spec (w : cadence.WeekSchedule) :
    cadence.check_week_cadence w ⦃ r => r = weekSpec w ⦄ := by
  unfold cadence.check_week_cadence weekSpec
  step with check_all_days_eq_spec as ⟨oa, hoa⟩
  split
  · step with has_any_firing_eq_spec as ⟨b, hb⟩
    split
    · step with check_all_cross_day_gaps_eq_spec as ⟨og, hog⟩
      rename_i hbt
      simp [← hoa, ← hb, hbt, hog]
    · rename_i hbf
      rw [WP.spec_ok]
      have hbf' : hasAnySpec w = false := by cases h : hasAnySpec w <;> simp_all
      simp [← hoa, hbf']
  · rw [WP.spec_ok]; simp [← hoa]

/-! Pure algebra on `dayPairsSpec`, `daySpec`, `gapSpec`, `weekSpec`. -/

private theorem dayPairsSpec_none_iff (d : cadence.DaySchedule) (n : Nat) :
    dayPairsSpec d n = none ↔ DayPrefixOk d n := by
  induction n with
  | zero =>
    simp [dayPairsSpec, DayPrefixOk]
  | succ k ih =>
    cases k with
    | zero =>
      unfold dayPairsSpec DayPrefixOk
      constructor
      · intro h
        by_cases h0 : slotVal d 0 ≥ 1440
        · simp [h0] at h
        · refine ⟨fun i hi => ?_, fun i hi => by scalar_tac⟩
          have : i = 0 := by scalar_tac
          subst this; scalar_tac
      · rintro ⟨hlt, _⟩
        have : ¬ (slotVal d 0 ≥ 1440) := by have := hlt 0 (by scalar_tac); scalar_tac
        simp [this]
    | succ j =>
      unfold dayPairsSpec
      cases hprev : dayPairsSpec d (j + 1) with
      | some f =>
        simp only [reduceCtorEq, false_iff]
        intro hok
        have hprev_ok : DayPrefixOk d (j + 1) :=
          ⟨fun i hi => hok.1 i (by scalar_tac), fun i hi => hok.2 i (by scalar_tac)⟩
        have := ih.mpr hprev_ok
        rw [hprev] at this; cases this
      | none =>
        have hprev_ok := ih.mp hprev
        unfold pairSpec
        constructor
        · intro h
          by_cases h1 : slotVal d (j + 1) ≥ 1440
          · simp [h1] at h
          · by_cases h2 : slotVal d (j + 1) ≤ slotVal d j
            · simp [h1, h2] at h
            · by_cases h3 : slotVal d (j + 1) - slotVal d j < 180
              · simp [h1, h2, h3] at h
              · refine ⟨fun i hi => ?_, fun i hi => ?_⟩
                · by_cases hilt : i < j + 1
                  · exact hprev_ok.1 i hilt
                  · have : i = j + 1 := by scalar_tac
                    subst this; scalar_tac
                · by_cases hilt : i + 1 < j + 1
                  · exact hprev_ok.2 i hilt
                  · have : i = j := by scalar_tac
                    subst this; scalar_tac
        · intro hok
          have h1 : ¬ (slotVal d (j + 1) ≥ 1440) := by have := hok.1 (j + 1) (by scalar_tac); scalar_tac
          have hgap : slotVal d j + 180 ≤ slotVal d (j + 1) := hok.2 j (by scalar_tac)
          have h2 : ¬ (slotVal d (j + 1) ≤ slotVal d j) := by scalar_tac
          have h3 : ¬ (slotVal d (j + 1) - slotVal d j < 180) := by scalar_tac
          simp [h1, h2, h3]

private theorem dayPairsSpec_some_mono (d : cadence.DaySchedule) (n m : Nat) (f : cadence.CadenceFault)
    (hnm : n ≤ m) (h : dayPairsSpec d n = some f) :
    dayPairsSpec d m = some f := by
  induction m with
  | zero =>
    have : n = 0 := by scalar_tac
    subst this; simp [dayPairsSpec] at h
  | succ k ih =>
    by_cases hnk : n ≤ k
    · cases k with
      | zero =>
        have : n = 0 := by scalar_tac
        subst this; simp [dayPairsSpec] at h
      | succ j =>
        simp [dayPairsSpec, ih hnk]
    · have : n = k + 1 := by scalar_tac
      subst this; exact h

private theorem daySpec_none_iff (d : cadence.DaySchedule) :
    daySpec d = none ↔ DayOk d := by
  unfold daySpec DayOk
  by_cases hov : d.overflow = true
  · simp [hov]
  · have hovf : d.overflow = false := by cases h : d.overflow <;> simp_all
    by_cases hgt : d.count.val > 8
    · have : ¬ (d.count.val ≤ 8) := by scalar_tac
      simp [hovf, hgt, this]
    · have hle : d.count.val ≤ 8 := by scalar_tac
      simp only [hovf, Bool.false_eq_true, ↓reduceIte, hgt, true_and, hle]
      exact dayPairsSpec_none_iff d d.count.val

private theorem gapSpec_none_of_dayOk (t n : cadence.DaySchedule) (ht : DayOk t) (hn : DayOk n) :
    gapSpec t n = none ↔ CrossDayOk t n := by
  unfold gapSpec CrossDayOk
  by_cases ht0 : t.count.val = 0
  · simp [ht0]
  · by_cases hn0 : n.count.val = 0
    · simp [ht0, hn0]
    · have hle8 : ¬ (t.count.val > 8) := by have := ht.2.1; scalar_tac
      have hlt : ¬ (slotVal t (t.count.val - 1) ≥ 1440) := by
        have := ht.2.2.1 (t.count.val - 1) (by scalar_tac); scalar_tac
      have hft : ¬ (slotVal n 0 ≥ 1440) := by
        have := hn.2.2.1 0 (by scalar_tac); scalar_tac
      simp only [ht0, hn0, hle8, hlt, hft, ↓reduceIte]
      constructor
      · intro h _ _
        by_cases hc : (1440 - slotVal t (t.count.val - 1)) + slotVal n 0 < 180
        · simp [hc] at h
        · scalar_tac
      · intro hok
        have hg := hok (by scalar_tac) (by scalar_tac)
        have hc : ¬ ((1440 - slotVal t (t.count.val - 1)) + slotVal n 0 < 180) := by scalar_tac
        simp [hc]

private theorem hasAnySpec_true_iff (w : cadence.WeekSchedule) :
    hasAnySpec w = true ↔ ∃ d < 7, (dayAt w d).count.val > 0 := by
  unfold hasAnySpec
  simp only [Bool.or_eq_true, decide_eq_true_eq]
  constructor
  · intro h
    rcases h with (((((h0 | h1) | h2) | h3) | h4) | h5) | h6
    · exact ⟨0, by scalar_tac, h0⟩
    · exact ⟨1, by scalar_tac, h1⟩
    · exact ⟨2, by scalar_tac, h2⟩
    · exact ⟨3, by scalar_tac, h3⟩
    · exact ⟨4, by scalar_tac, h4⟩
    · exact ⟨5, by scalar_tac, h5⟩
    · exact ⟨6, by scalar_tac, h6⟩
  · rintro ⟨d, hd, hpos⟩
    have : d = 0 ∨ d = 1 ∨ d = 2 ∨ d = 3 ∨ d = 4 ∨ d = 5 ∨ d = 6 := by scalar_tac
    rcases this with rfl | rfl | rfl | rfl | rfl | rfl | rfl <;> simp [hpos]

private theorem allDaysSpec_none_iff (w : cadence.WeekSchedule) :
    allDaysSpec w = none ↔ ∀ d < 7, DayOk (dayAt w d) := by
  unfold allDaysSpec
  have hfs : ∀ a0 a1 a2 a3 a4 a5 a6 : Option cadence.CadenceFault,
      firstSome [a0, a1, a2, a3, a4, a5, a6] = none ↔
      a0 = none ∧ a1 = none ∧ a2 = none ∧ a3 = none ∧ a4 = none ∧ a5 = none ∧ a6 = none := by
    intro a0 a1 a2 a3 a4 a5 a6
    cases a0 <;> cases a1 <;> cases a2 <;> cases a3 <;> cases a4 <;> cases a5 <;> cases a6 <;>
      simp [firstSome]
  rw [hfs, daySpec_none_iff, daySpec_none_iff, daySpec_none_iff, daySpec_none_iff,
    daySpec_none_iff, daySpec_none_iff, daySpec_none_iff]
  constructor
  · rintro ⟨h0, h1, h2, h3, h4, h5, h6⟩ d hd
    have : d = 0 ∨ d = 1 ∨ d = 2 ∨ d = 3 ∨ d = 4 ∨ d = 5 ∨ d = 6 := by scalar_tac
    rcases this with rfl | rfl | rfl | rfl | rfl | rfl | rfl <;> assumption
  · intro h
    exact ⟨h 0 (by scalar_tac), h 1 (by scalar_tac), h 2 (by scalar_tac), h 3 (by scalar_tac),
      h 4 (by scalar_tac), h 5 (by scalar_tac), h 6 (by scalar_tac)⟩

private theorem allDaysSpec_first_fault (w : cadence.WeekSchedule) (d : Nat) (f : cadence.CadenceFault)
    (hd : d < 7) (hprev : ∀ k < d, DayOk (dayAt w k)) (hf : daySpec (dayAt w d) = some f) :
    allDaysSpec w = some f := by
  unfold allDaysSpec
  have hprev' : ∀ k < d, daySpec (dayAt w k) = none := fun k hk => (daySpec_none_iff _).mpr (hprev k hk)
  have : d = 0 ∨ d = 1 ∨ d = 2 ∨ d = 3 ∨ d = 4 ∨ d = 5 ∨ d = 6 := by scalar_tac
  rcases this with rfl | rfl | rfl | rfl | rfl | rfl | rfl
  · simp [firstSome, hf]
  · simp [firstSome, hprev' 0 (by scalar_tac), hf]
  · simp [firstSome, hprev' 0 (by scalar_tac), hprev' 1 (by scalar_tac), hf]
  · simp [firstSome, hprev' 0 (by scalar_tac), hprev' 1 (by scalar_tac), hprev' 2 (by scalar_tac), hf]
  · simp [firstSome, hprev' 0 (by scalar_tac), hprev' 1 (by scalar_tac), hprev' 2 (by scalar_tac),
      hprev' 3 (by scalar_tac), hf]
  · simp [firstSome, hprev' 0 (by scalar_tac), hprev' 1 (by scalar_tac), hprev' 2 (by scalar_tac),
      hprev' 3 (by scalar_tac), hprev' 4 (by scalar_tac), hf]
  · simp [firstSome, hprev' 0 (by scalar_tac), hprev' 1 (by scalar_tac), hprev' 2 (by scalar_tac),
      hprev' 3 (by scalar_tac), hprev' 4 (by scalar_tac), hprev' 5 (by scalar_tac), hf]

private theorem allGapsSpec_none_iff (w : cadence.WeekSchedule) (hdays : ∀ d < 7, DayOk (dayAt w d)) :
    allGapsSpec w = none ↔ ∀ d < 7, CrossDayOk (dayAt w d) (dayAt w ((d + 1) % 7)) := by
  unfold allGapsSpec
  have hfs : ∀ a0 a1 a2 a3 a4 a5 a6 : Option cadence.CadenceFault,
      firstSome [a0, a1, a2, a3, a4, a5, a6] = none ↔
      a0 = none ∧ a1 = none ∧ a2 = none ∧ a3 = none ∧ a4 = none ∧ a5 = none ∧ a6 = none := by
    intro a0 a1 a2 a3 a4 a5 a6
    cases a0 <;> cases a1 <;> cases a2 <;> cases a3 <;> cases a4 <;> cases a5 <;> cases a6 <;>
      simp [firstSome]
  rw [hfs,
    gapSpec_none_of_dayOk _ _ (hdays 0 (by scalar_tac)) (hdays 1 (by scalar_tac)),
    gapSpec_none_of_dayOk _ _ (hdays 1 (by scalar_tac)) (hdays 2 (by scalar_tac)),
    gapSpec_none_of_dayOk _ _ (hdays 2 (by scalar_tac)) (hdays 3 (by scalar_tac)),
    gapSpec_none_of_dayOk _ _ (hdays 3 (by scalar_tac)) (hdays 4 (by scalar_tac)),
    gapSpec_none_of_dayOk _ _ (hdays 4 (by scalar_tac)) (hdays 5 (by scalar_tac)),
    gapSpec_none_of_dayOk _ _ (hdays 5 (by scalar_tac)) (hdays 6 (by scalar_tac)),
    gapSpec_none_of_dayOk _ _ (hdays 6 (by scalar_tac)) (hdays 0 (by scalar_tac))]
  constructor
  · rintro ⟨h0, h1, h2, h3, h4, h5, h6⟩ d hd
    have : d = 0 ∨ d = 1 ∨ d = 2 ∨ d = 3 ∨ d = 4 ∨ d = 5 ∨ d = 6 := by scalar_tac
    rcases this with rfl | rfl | rfl | rfl | rfl | rfl | rfl <;> assumption
  · intro h
    exact ⟨h 0 (by scalar_tac), h 1 (by scalar_tac), h 2 (by scalar_tac), h 3 (by scalar_tac),
      h 4 (by scalar_tac), h 5 (by scalar_tac), h 6 (by scalar_tac)⟩

private theorem allGapsSpec_first_fault (w : cadence.WeekSchedule) (d : Nat) (f : cadence.CadenceFault)
    (hd : d < 7) (hdays : ∀ k < 7, DayOk (dayAt w k))
    (hprev : ∀ k < d, CrossDayOk (dayAt w k) (dayAt w ((k + 1) % 7)))
    (hf : gapSpec (dayAt w d) (dayAt w ((d + 1) % 7)) = some f) :
    allGapsSpec w = some f := by
  unfold allGapsSpec
  have hprev' : ∀ k < d, gapSpec (dayAt w k) (dayAt w ((k + 1) % 7)) = none := fun k hk =>
    (gapSpec_none_of_dayOk _ _ (hdays k (by scalar_tac)) (hdays ((k + 1) % 7) (by scalar_tac))).mpr (hprev k hk)
  have : d = 0 ∨ d = 1 ∨ d = 2 ∨ d = 3 ∨ d = 4 ∨ d = 5 ∨ d = 6 := by scalar_tac
  rcases this with rfl | rfl | rfl | rfl | rfl | rfl | rfl
  · simp [firstSome, hf]
  · simp [firstSome, hprev' 0 (by scalar_tac), hf]
  · simp [firstSome, hprev' 0 (by scalar_tac), hprev' 1 (by scalar_tac), hf]
  · simp [firstSome, hprev' 0 (by scalar_tac), hprev' 1 (by scalar_tac), hprev' 2 (by scalar_tac), hf]
  · simp [firstSome, hprev' 0 (by scalar_tac), hprev' 1 (by scalar_tac), hprev' 2 (by scalar_tac),
      hprev' 3 (by scalar_tac), hf]
  · simp [firstSome, hprev' 0 (by scalar_tac), hprev' 1 (by scalar_tac), hprev' 2 (by scalar_tac),
      hprev' 3 (by scalar_tac), hprev' 4 (by scalar_tac), hf]
  · simp [firstSome, hprev' 0 (by scalar_tac), hprev' 1 (by scalar_tac), hprev' 2 (by scalar_tac),
      hprev' 3 (by scalar_tac), hprev' 4 (by scalar_tac), hprev' 5 (by scalar_tac), hf]

private theorem weekSpec_none_iff (w : cadence.WeekSchedule) :
    weekSpec w = none ↔ WeekOk w := by
  unfold weekSpec WeekOk
  cases hd : allDaysSpec w with
  | some f =>
    simp only [reduceCtorEq, false_iff]
    intro hok
    have := (allDaysSpec_none_iff w).mpr hok.2.1
    rw [hd] at this; cases this
  | none =>
    have hdays := (allDaysSpec_none_iff w).mp hd
    cases ha : hasAnySpec w with
    | false =>
      simp only [Bool.false_eq_true, ↓reduceIte, reduceCtorEq, false_iff]
      intro hok
      have := (hasAnySpec_true_iff w).mpr hok.1
      rw [ha] at this; cases this
    | true =>
      simp only [↓reduceIte]
      have hany := (hasAnySpec_true_iff w).mp ha
      rw [allGapsSpec_none_iff w hdays]
      exact ⟨fun hg => ⟨hany, hdays, hg⟩, fun h => h.2.2⟩

/-- Invariant 1 (totality): `check_week_cadence` is total and always returns `ok` (#2189). -/
theorem cadence_week_total (w : cadence.WeekSchedule) :
    ∃ r, cadence.check_week_cadence w = ok r :=
  ⟨weekSpec w, spec_const_eq_ok (check_week_cadence_eq_spec w)⟩

/-- Invariant 1 (soundness and completeness): `check_week_cadence` accepts a week iff `WeekOk w`
holds — at least one scheduled run across the week, at most 8 valid (`< 1440`) ascending runs per
day spaced by at least 180 minutes, and at least 180 minutes across every adjacent day boundary
including Saturday (`6`) -> Sunday (`0`) (#2189). -/
theorem cadence_week_accepted_iff (w : cadence.WeekSchedule) :
    cadence.check_week_cadence w = ok none ↔ WeekOk w := by
  have heq : cadence.check_week_cadence w = ok (weekSpec w) :=
    spec_const_eq_ok (check_week_cadence_eq_spec w)
  rw [heq, Result.ok.injEq]
  exact weekSpec_none_iff w

/-- Invariant 1 (`EmptySchedule`): a week with zero firings on every day is rejected with
`EmptySchedule` (#2189). -/
theorem cadence_week_empty_rejected (w : cadence.WeekSchedule)
    (h : ∀ d < 7, (dayAt w d).overflow = false ∧ (dayAt w d).count = 0#usize) :
    cadence.check_week_cadence w = ok (some .EmptySchedule) := by
  rw [spec_const_eq_ok (check_week_cadence_eq_spec w)]
  have hdays : allDaysSpec w = none := by
    rw [allDaysSpec_none_iff]
    intro d hd
    have ⟨ho, hc⟩ := h d hd
    refine ⟨ho, by rw [hc]; scalar_tac, fun i hi => by rw [hc] at hi; scalar_tac,
      fun i hi => by rw [hc] at hi; scalar_tac⟩
  have hno : hasAnySpec w = false := by
    cases ha : hasAnySpec w
    · rfl
    · obtain ⟨d, hd, hpos⟩ := (hasAnySpec_true_iff w).mp ha
      have := (h d hd).2
      rw [this] at hpos; scalar_tac
  simp [weekSpec, hdays, hno]

/-- Invariant 1 (`InvalidMinute`): for any day `d < 7`, if earlier days are valid and slot `i` is
the first failing slot on day `d` with `slotVal ≥ 1440`, `check_week_cadence` returns
`InvalidMinute` (#2189). -/
theorem cadence_week_invalid_minute_rejected (w : cadence.WeekSchedule) (d i : Nat)
    (hd : d < 7) (hprev : ∀ k < d, DayOk (dayAt w k))
    (hov : (dayAt w d).overflow = false) (hle : (dayAt w d).count.val ≤ 8)
    (hi : i < (dayAt w d).count.val) (hpre : DayPrefixOk (dayAt w d) i)
    (hinv : slotVal (dayAt w d) i ≥ 1440) :
    cadence.check_week_cadence w = ok (some .InvalidMinute) := by
  rw [spec_const_eq_ok (check_week_cadence_eq_spec w)]
  have hday : daySpec (dayAt w d) = some .InvalidMinute := by
    rw [dayPairsSpec_eq (dayAt w d) (dayAt w d).count.val rfl hov hle]
    have hstep : dayPairsSpec (dayAt w d) (i + 1) = some .InvalidMinute := by
      cases i with
      | zero => simp [dayPairsSpec, hinv]
      | succ j =>
        have hp : dayPairsSpec (dayAt w d) (j + 1) = none := (dayPairsSpec_none_iff _ _).mpr hpre
        simp [dayPairsSpec, hp, pairSpec, hinv]
    exact dayPairsSpec_some_mono (dayAt w d) (i + 1) (dayAt w d).count.val .InvalidMinute (by scalar_tac) hstep
  simp [weekSpec, allDaysSpec_first_fault w d .InvalidMinute hd hprev hday]

/-- Invariant 1 (`UnsortedOrDuplicate`): for any day `d < 7`, if earlier days are valid and pair
`(i, i + 1)` on day `d` has a valid prefix, valid minute `< 1440`, and `slotVal (i + 1) ≤ slotVal i`,
`check_week_cadence` returns `UnsortedOrDuplicate` (#2189). -/
theorem cadence_week_unsorted_or_duplicate_rejected (w : cadence.WeekSchedule) (d i : Nat)
    (hd : d < 7) (hprev : ∀ k < d, DayOk (dayAt w k))
    (hov : (dayAt w d).overflow = false) (hle : (dayAt w d).count.val ≤ 8)
    (hi : i + 1 < (dayAt w d).count.val) (hpre : DayPrefixOk (dayAt w d) (i + 1))
    (hvalid : slotVal (dayAt w d) (i + 1) < 1440)
    (hdup : slotVal (dayAt w d) (i + 1) ≤ slotVal (dayAt w d) i) :
    cadence.check_week_cadence w = ok (some .UnsortedOrDuplicate) := by
  rw [spec_const_eq_ok (check_week_cadence_eq_spec w)]
  have hday : daySpec (dayAt w d) = some .UnsortedOrDuplicate := by
    rw [dayPairsSpec_eq (dayAt w d) (dayAt w d).count.val rfl hov hle]
    have hp : dayPairsSpec (dayAt w d) (i + 1) = none := (dayPairsSpec_none_iff _ _).mpr hpre
    have hlt : ¬ (slotVal (dayAt w d) (i + 1) ≥ 1440) := by scalar_tac
    have hstep : dayPairsSpec (dayAt w d) (i + 2) = some .UnsortedOrDuplicate := by
      simp [dayPairsSpec, hp, pairSpec, hlt, hdup]
    exact dayPairsSpec_some_mono (dayAt w d) (i + 2) (dayAt w d).count.val .UnsortedOrDuplicate (by scalar_tac) hstep
  simp [weekSpec, allDaysSpec_first_fault w d .UnsortedOrDuplicate hd hprev hday]

/-- Invariant 1 (`TooFrequent` via overflow or `count > 8`): for any day `d < 7`, if earlier days
are valid and day `d` overflows or exceeds 8 slots, `check_week_cadence` returns `TooFrequent`
(#2189). -/
theorem cadence_week_overflow_rejected (w : cadence.WeekSchedule) (d : Nat)
    (hd : d < 7) (hprev : ∀ k < d, DayOk (dayAt w k))
    (hov : (dayAt w d).overflow = true ∨ (dayAt w d).count.val > 8) :
    cadence.check_week_cadence w = ok (some .TooFrequent) := by
  rw [spec_const_eq_ok (check_week_cadence_eq_spec w)]
  have hday : daySpec (dayAt w d) = some .TooFrequent := by
    unfold daySpec
    rcases hov with h1 | h2
    · simp [h1]
    · by_cases h1 : (dayAt w d).overflow = true <;> simp [h1, h2]
  simp [weekSpec, allDaysSpec_first_fault w d .TooFrequent hd hprev hday]

/-- Invariant 1 (`TooFrequent` via same-day gap `< 180`): for any day `d < 7`, if earlier days are
valid and pair `(i, i + 1)` on day `d` has a valid prefix, valid ascending minute `< 1440`, and
gap `< 180`, `check_week_cadence` returns `TooFrequent` (#2189). -/
theorem cadence_week_too_frequent_rejected (w : cadence.WeekSchedule) (d i : Nat)
    (hd : d < 7) (hprev : ∀ k < d, DayOk (dayAt w k))
    (hov : (dayAt w d).overflow = false) (hle : (dayAt w d).count.val ≤ 8)
    (hi : i + 1 < (dayAt w d).count.val) (hpre : DayPrefixOk (dayAt w d) (i + 1))
    (hvalid : slotVal (dayAt w d) (i + 1) < 1440)
    (hasc : slotVal (dayAt w d) i < slotVal (dayAt w d) (i + 1))
    (hclose : slotVal (dayAt w d) (i + 1) - slotVal (dayAt w d) i < 180) :
    cadence.check_week_cadence w = ok (some .TooFrequent) := by
  rw [spec_const_eq_ok (check_week_cadence_eq_spec w)]
  have hday : daySpec (dayAt w d) = some .TooFrequent := by
    rw [dayPairsSpec_eq (dayAt w d) (dayAt w d).count.val rfl hov hle]
    have hp : dayPairsSpec (dayAt w d) (i + 1) = none := (dayPairsSpec_none_iff _ _).mpr hpre
    have hlt : ¬ (slotVal (dayAt w d) (i + 1) ≥ 1440) := by scalar_tac
    have hord : ¬ (slotVal (dayAt w d) (i + 1) ≤ slotVal (dayAt w d) i) := by scalar_tac
    have hstep : dayPairsSpec (dayAt w d) (i + 2) = some .TooFrequent := by
      simp [dayPairsSpec, hp, pairSpec, hlt, hord, hclose]
    exact dayPairsSpec_some_mono (dayAt w d) (i + 2) (dayAt w d).count.val .TooFrequent (by scalar_tac) hstep
  simp [weekSpec, allDaysSpec_first_fault w d .TooFrequent hd hprev hday]

/-- Invariant 1 (`WrapAroundTooClose`): for any day boundary `d < 7` (including Saturday `6` ->
Sunday `0`), if all 7 days are valid, earlier boundaries `< d` are valid, and boundary `d` has
gap `< 180`, `check_week_cadence` returns `WrapAroundTooClose` (#2189). -/
theorem cadence_week_wrap_rejected (w : cadence.WeekSchedule) (d : Nat)
    (hd : d < 7) (hdays : ∀ k < 7, DayOk (dayAt w k))
    (hprev : ∀ k < d, CrossDayOk (dayAt w k) (dayAt w ((k + 1) % 7)))
    (ht : (dayAt w d).count.val > 0) (hn : (dayAt w ((d + 1) % 7)).count.val > 0)
    (hclose : (1440 - slotVal (dayAt w d) ((dayAt w d).count.val - 1)) +
      slotVal (dayAt w ((d + 1) % 7)) 0 < 180) :
    cadence.check_week_cadence w = ok (some .WrapAroundTooClose) := by
  rw [spec_const_eq_ok (check_week_cadence_eq_spec w)]
  have hall : allDaysSpec w = none := (allDaysSpec_none_iff w).mpr hdays
  have hany : hasAnySpec w = true := (hasAnySpec_true_iff w).mpr ⟨d, hd, ht⟩
  have hdt := hdays d hd
  have hdn := hdays ((d + 1) % 7) (by scalar_tac)
  have ht0 : (dayAt w d).count.val ≠ 0 := by scalar_tac
  have hn0 : (dayAt w ((d + 1) % 7)).count.val ≠ 0 := by scalar_tac
  have hle8 : ¬ ((dayAt w d).count.val > 8) := by have := hdt.2.1; scalar_tac
  have hltv : ¬ (slotVal (dayAt w d) ((dayAt w d).count.val - 1) ≥ 1440) := by
    have := hdt.2.2.1 ((dayAt w d).count.val - 1) (by scalar_tac); scalar_tac
  have hftv : ¬ (slotVal (dayAt w ((d + 1) % 7)) 0 ≥ 1440) := by
    have := hdn.2.2.1 0 (by scalar_tac); scalar_tac
  have hgap : gapSpec (dayAt w d) (dayAt w ((d + 1) % 7)) = some .WrapAroundTooClose := by
    simp [gapSpec, ht0, hn0, hle8, hltv, hftv, hclose]
  simp [weekSpec, hall, hany, allGapsSpec_first_fault w d .WrapAroundTooClose hd hdays hprev hgap]

private theorem heavy_interval_elapsed_spec (minutes : Std.U64) :
    heavy.interval_elapsed minutes ⦃ b => b = decide (minutes.val ≥ 180 - 5) ⦄ := by
  have hmin : cadence.MIN_HEAVY_INTERVAL_MINUTES.val = 180 := by
    unfold cadence.MIN_HEAVY_INTERVAL_MINUTES; rfl
  have hslack : cadence.HEAVY_DISPATCH_SLACK_MINUTES.val = 5 := by
    unfold cadence.HEAVY_DISPATCH_SLACK_MINUTES; rfl
  unfold heavy.interval_elapsed heavy.HEAVY_INTERVAL_MINUTES
  step as ⟨d, hd⟩
  by_cases h : minutes.val ≥ 180 - 5
  · have h1 : minutes ≥ UScalar.cast .U64 d := by scalar_tac
    simp [h, h1]
  · have h1 : ¬ (minutes ≥ UScalar.cast .U64 d) := by scalar_tac
    simp [h, h1]

/-- Invariant 1 (Heavy Dispatch floor): `interval_elapsed` accepts `minutes` iff `minutes ≥ 180 - 5`
(= 175). Lowering `MIN_HEAVY_INTERVAL_MINUTES` below 180 or raising `HEAVY_DISPATCH_SLACK_MINUTES`
above 5 breaks this proof (#2189). -/
theorem heavy_interval_floor (minutes : Std.U64) :
    heavy.interval_elapsed minutes = ok true ↔ minutes.val ≥ 180 - 5 := by
  have hs := heavy_interval_elapsed_spec minutes
  constructor
  · intro h
    have heq := spec_at_ok hs h
    exact of_decide_eq_true heq.symm
  · intro h
    apply spec_const_eq_ok
    refine WP.spec_mono hs ?_
    intro b hb
    rw [hb]
    exact decide_eq_true h

/-- Invariant 1 (Heavy Dispatch rejection): fewer than `180 - 5` minutes is always rejected (#2189). -/
theorem heavy_interval_too_soon_rejected (minutes : Std.U64) (h : minutes.val < 180 - 5) :
    heavy.interval_elapsed minutes = ok false := by
  apply spec_const_eq_ok
  refine WP.spec_mono (heavy_interval_elapsed_spec minutes) ?_
  intro b hb
  rw [hb]
  exact decide_eq_false (by scalar_tac)

/-- A consolidated short-checks job runs iff at least one of the five checks is selected (#2187). -/
theorem short_checks_job_runs_spec (sel : short_checks.ShortCheckSelection) :
    short_checks.short_checks_job_runs sel =
      ok (sel.kernel_no_std || sel.execution_host_link || sel.embedded_link ||
          sel.fsm_timer_scan || sel.condition_one) := by
  obtain ⟨k, h, e, f, c⟩ := sel
  cases k <;> cases h <;> cases e <;> cases f <;> cases c <;> rfl

/-- The shared coverage test binary build is needed iff either coverage check is selected (#2187). -/
theorem short_checks_coverage_build_needed_spec (sel : short_checks.ShortCheckSelection) :
    short_checks.coverage_build_needed sel = ok (sel.fsm_timer_scan || sel.condition_one) := by
  obtain ⟨_, _, _, f, c⟩ := sel
  cases f <;> cases c <;> rfl

/-- One step passes iff: when selected it ended in `Success`, and when unselected it was neither
`Failure` nor `Cancelled` (#2187). -/
theorem short_checks_step_outcome_ok_iff
    (selected : Bool) (outcome : short_checks.StepOutcome)
    (incomplete : short_checks.ShortChecksVerdict) :
    short_checks.check_step_outcome selected outcome incomplete = ok none ↔
      (selected = true → outcome = .Success) ∧
      (selected = false → outcome ≠ .Failure ∧ outcome ≠ .Cancelled) := by
  cases selected <;> cases outcome <;> simp [short_checks.check_step_outcome]

/-- A selected step that did not end in `Success` always yields its specific incomplete verdict (#2187). -/
theorem short_checks_selected_non_success_fails
    (outcome : short_checks.StepOutcome) (incomplete : short_checks.ShortChecksVerdict)
    (h : outcome ≠ .Success) :
    short_checks.check_step_outcome true outcome incomplete = ok (some incomplete) := by
  cases outcome <;> simp_all [short_checks.check_step_outcome]

/-- An unselected step that was `Skipped` never causes failure (#2187). -/
theorem short_checks_unselected_skipped_ok (incomplete : short_checks.ShortChecksVerdict) :
    short_checks.check_step_outcome false .Skipped incomplete = ok none := by
  rfl

private theorem check_step_outcome_cases
    (selected : Bool) (outcome : short_checks.StepOutcome)
    (incomplete : short_checks.ShortChecksVerdict) :
    ∃ o, short_checks.check_step_outcome selected outcome incomplete = ok o ∧
      (o = none ∨ o = some incomplete ∨ o = some .UnexpectedStepFailure) := by
  cases selected <;> cases outcome <;> simp [short_checks.check_step_outcome]

/-- The completeness gate returns `Pass` iff each of its nine step checks finds no fault (#2187). -/
private theorem short_checks_complete_pass_iff_steps
    (sel : short_checks.ShortCheckSelection) (out : short_checks.ShortCheckOutcomes) :
    short_checks.short_checks_complete sel out = ok .Pass ↔
      short_checks.check_step_outcome sel.kernel_no_std out.kernel_no_std_tests .KernelNoStdIncomplete = ok none ∧
      short_checks.check_step_outcome sel.kernel_no_std out.kernel_test_host .KernelNoStdIncomplete = ok none ∧
      short_checks.check_step_outcome sel.kernel_no_std out.kernel_blocking_tests .KernelNoStdIncomplete = ok none ∧
      short_checks.check_step_outcome sel.kernel_no_std out.kernel_mbt_replays .KernelNoStdIncomplete = ok none ∧
      short_checks.check_step_outcome sel.execution_host_link out.execution_host_link .ExecutionHostLinkIncomplete = ok none ∧
      short_checks.check_step_outcome sel.embedded_link out.embedded_link .EmbeddedLinkIncomplete = ok none ∧
      short_checks.check_step_outcome (sel.fsm_timer_scan || sel.condition_one) out.coverage_build .CoverageBuildIncomplete = ok none ∧
      short_checks.check_step_outcome sel.fsm_timer_scan out.fsm_timer_scan .FsmTimerScanIncomplete = ok none ∧
      short_checks.check_step_outcome sel.condition_one out.condition_one .ConditionOneIncomplete = ok none := by
  unfold short_checks.short_checks_complete
  rw [short_checks_coverage_build_needed_spec]
  obtain ⟨o0, h0, c0⟩ := check_step_outcome_cases sel.kernel_no_std out.kernel_no_std_tests .KernelNoStdIncomplete
  obtain ⟨o1, h1, c1⟩ := check_step_outcome_cases sel.kernel_no_std out.kernel_test_host .KernelNoStdIncomplete
  obtain ⟨o2, h2, c2⟩ := check_step_outcome_cases sel.kernel_no_std out.kernel_blocking_tests .KernelNoStdIncomplete
  obtain ⟨o3, h3, c3⟩ := check_step_outcome_cases sel.kernel_no_std out.kernel_mbt_replays .KernelNoStdIncomplete
  obtain ⟨o4, h4, c4⟩ := check_step_outcome_cases sel.execution_host_link out.execution_host_link .ExecutionHostLinkIncomplete
  obtain ⟨o5, h5, c5⟩ := check_step_outcome_cases sel.embedded_link out.embedded_link .EmbeddedLinkIncomplete
  obtain ⟨o6, h6, c6⟩ := check_step_outcome_cases (sel.fsm_timer_scan || sel.condition_one) out.coverage_build .CoverageBuildIncomplete
  obtain ⟨o7, h7, c7⟩ := check_step_outcome_cases sel.fsm_timer_scan out.fsm_timer_scan .FsmTimerScanIncomplete
  obtain ⟨o8, h8, c8⟩ := check_step_outcome_cases sel.condition_one out.condition_one .ConditionOneIncomplete
  simp only [h0, h1, h2, h3, h4, h5, h6, h7, h8, bind_ok, ok.injEq]
  clear h0 h1 h2 h3 h4 h5 h6 h7 h8
  rcases c0 with rfl | rfl | rfl <;> simp
  rcases c1 with rfl | rfl | rfl <;> simp
  rcases c2 with rfl | rfl | rfl <;> simp
  rcases c3 with rfl | rfl | rfl <;> simp
  rcases c4 with rfl | rfl | rfl <;> simp
  rcases c5 with rfl | rfl | rfl <;> simp
  rcases c6 with rfl | rfl | rfl <;> simp
  rcases c7 with rfl | rfl | rfl <;> simp
  rcases c8 with rfl | rfl | rfl <;> simp

/-- The consolidated `kernel-no-std` completeness gate returns `Pass` iff every selected check's
required steps ended in `Success` and no unselected step ended in `Failure` or `Cancelled` (#2187). -/
theorem short_checks_complete_pass_iff
    (sel : short_checks.ShortCheckSelection) (out : short_checks.ShortCheckOutcomes) :
    short_checks.short_checks_complete sel out = ok .Pass ↔
      (sel.kernel_no_std = true →
        out.kernel_no_std_tests = .Success ∧ out.kernel_test_host = .Success ∧
        out.kernel_blocking_tests = .Success ∧ out.kernel_mbt_replays = .Success) ∧
      (sel.kernel_no_std = false →
        (out.kernel_no_std_tests ≠ .Failure ∧ out.kernel_no_std_tests ≠ .Cancelled) ∧
        (out.kernel_test_host ≠ .Failure ∧ out.kernel_test_host ≠ .Cancelled) ∧
        (out.kernel_blocking_tests ≠ .Failure ∧ out.kernel_blocking_tests ≠ .Cancelled) ∧
        (out.kernel_mbt_replays ≠ .Failure ∧ out.kernel_mbt_replays ≠ .Cancelled)) ∧
      (sel.execution_host_link = true → out.execution_host_link = .Success) ∧
      (sel.execution_host_link = false →
        out.execution_host_link ≠ .Failure ∧ out.execution_host_link ≠ .Cancelled) ∧
      (sel.embedded_link = true → out.embedded_link = .Success) ∧
      (sel.embedded_link = false →
        out.embedded_link ≠ .Failure ∧ out.embedded_link ≠ .Cancelled) ∧
      ((sel.fsm_timer_scan || sel.condition_one) = true → out.coverage_build = .Success) ∧
      ((sel.fsm_timer_scan || sel.condition_one) = false →
        out.coverage_build ≠ .Failure ∧ out.coverage_build ≠ .Cancelled) ∧
      (sel.fsm_timer_scan = true → out.fsm_timer_scan = .Success) ∧
      (sel.fsm_timer_scan = false →
        out.fsm_timer_scan ≠ .Failure ∧ out.fsm_timer_scan ≠ .Cancelled) ∧
      (sel.condition_one = true → out.condition_one = .Success) ∧
      (sel.condition_one = false →
        out.condition_one ≠ .Failure ∧ out.condition_one ≠ .Cancelled) := by
  rw [short_checks_complete_pass_iff_steps]
  simp only [short_checks_step_outcome_ok_iff]
  constructor
  · rintro ⟨⟨a0, b0⟩, ⟨a1, b1⟩, ⟨a2, b2⟩, ⟨a3, b3⟩, ⟨a4, b4⟩, ⟨a5, b5⟩, ⟨a6, b6⟩, ⟨a7, b7⟩, a8, b8⟩
    exact ⟨fun h => ⟨a0 h, a1 h, a2 h, a3 h⟩, fun h => ⟨b0 h, b1 h, b2 h, b3 h⟩,
      a4, b4, a5, b5, a6, b6, a7, b7, a8, b8⟩
  · rintro ⟨a, b, a4, b4, a5, b5, a6, b6, a7, b7, a8, b8⟩
    exact ⟨⟨fun h => (a h).1, fun h => (b h).1⟩, ⟨fun h => (a h).2.1, fun h => (b h).2.1⟩,
      ⟨fun h => (a h).2.2.1, fun h => (b h).2.2.1⟩, ⟨fun h => (a h).2.2.2, fun h => (b h).2.2.2⟩,
      ⟨a4, b4⟩, ⟨a5, b5⟩, ⟨a6, b6⟩, ⟨a7, b7⟩, a8, b8⟩

-- =============================================================================
-- Invariant 2: Unified Heavy Start Decision (PR Priority + Before/After 175m)
-- =============================================================================

private def startDecisionSpec (ex : start_policy.DeferException) (gate : start_policy.GateStatus)
    (queue : start_policy.QueueRead) (last : start_policy.LastStart)
    (nextEx : start_policy.NextException) : start_policy.StartDecision :=
  match ex with
  | .CiDailyPlatform | .QuintWeeklyFull => .Start
  | .None =>
    match gate with
    | .FailedOrMissing => .Defer .GateFailed
    | .Succeeded =>
      match queue with
      | .Unreadable => .Defer .QueueUnreadable
      | .Ok qpr qmq ip =>
        if qpr.val > 0 then .Defer .PrQueued
        else if qmq.val > 0 then .Defer .MqQueued
        else if ip.val ≥ 3 then .Defer .PrInProgressBusy
        else
          match last with
          | .Running => .Defer .LastStartRunning
          | .Unreadable => .Defer .LastStartUnreadable
          | .Minutes m =>
            if m.val < 180 - 5 then .Defer .TooSoonSinceLastStart
            else
              match nextEx with
              | .None => .Start
              | .Minutes rem =>
                if rem.val < 180 - 5 then .Defer .TooCloseToNextException else .Start
          | .Never =>
            match nextEx with
            | .None => .Start
            | .Minutes rem =>
              if rem.val < 180 - 5 then .Defer .TooCloseToNextException else .Start

private theorem heavy_start_decision_eq_spec (ex : start_policy.DeferException)
    (gate : start_policy.GateStatus) (queue : start_policy.QueueRead)
    (last : start_policy.LastStart) (nextEx : start_policy.NextException) :
    start_policy.heavy_start_decision ex gate queue last nextEx ⦃ r =>
      r = startDecisionSpec ex gate queue last nextEx ⦄ := by
  have hthr : start_policy.PR_IN_PROGRESS_DEFER_THRESHOLD.val = 3 := by
    unfold start_policy.PR_IN_PROGRESS_DEFER_THRESHOLD; rfl
  unfold start_policy.heavy_start_decision startDecisionSpec
  cases ex with
  | CiDailyPlatform => dsimp only; rw [WP.spec_ok]
  | QuintWeeklyFull => dsimp only; rw [WP.spec_ok]
  | None =>
    dsimp only
    cases gate with
    | FailedOrMissing => dsimp only; rw [WP.spec_ok]
    | Succeeded =>
      dsimp only
      cases queue with
      | Unreadable => dsimp only; rw [WP.spec_ok]
      | Ok qpr qmq ip =>
        dsimp only
        split
        · rw [WP.spec_ok]
          have h1 : qpr.val > 0 := by scalar_tac
          simp only [h1, ↓reduceIte]
        · have h1 : ¬ (qpr.val > 0) := by scalar_tac
          split
          · rw [WP.spec_ok]
            have h2 : qmq.val > 0 := by scalar_tac
            simp only [h2, ↓reduceIte]
          · have h2 : ¬ (qmq.val > 0) := by scalar_tac
            split
            · rw [WP.spec_ok]
              have h3 : ip.val ≥ 3 := by scalar_tac
              simp only [h3, ↓reduceIte]
            · have h3 : ¬ (ip.val ≥ 3) := by scalar_tac
              simp only [h3, ↓reduceIte]
              cases last with
              | Running => dsimp only; rw [WP.spec_ok]
              | Unreadable => dsimp only; rw [WP.spec_ok]
              | Never =>
                dsimp only
                cases nextEx with
                | None => dsimp only; rw [WP.spec_ok]
                | Minutes rem =>
                  dsimp only
                  step with heavy_interval_elapsed_spec as ⟨b, hb⟩
                  split
                  · rename_i hbt
                    rw [WP.spec_ok]
                    have hr : ¬ (rem.val < 180 - 5) := by
                      have : rem.val ≥ 180 - 5 := of_decide_eq_true (hb.symm.trans hbt)
                      scalar_tac
                    simp only [hr, ↓reduceIte]
                  · rename_i hbf
                    rw [WP.spec_ok]
                    have hr : rem.val < 180 - 5 := by
                      have : ¬ (rem.val ≥ 180 - 5) := of_decide_eq_false (by
                        cases hbc : b
                        · exact hb.symm.trans hbc
                        · exact absurd hbc hbf)
                      scalar_tac
                    simp only [hr, ↓reduceIte]
              | Minutes elapsed =>
                dsimp only
                step with heavy_interval_elapsed_spec as ⟨b, hb⟩
                split
                · rename_i hbt
                  have he : ¬ (elapsed.val < 180 - 5) := by
                    have : elapsed.val ≥ 180 - 5 := of_decide_eq_true (hb.symm.trans hbt)
                    scalar_tac
                  simp only [he, ↓reduceIte]
                  cases nextEx with
                  | None => dsimp only; rw [WP.spec_ok]
                  | Minutes rem =>
                    dsimp only
                    step with heavy_interval_elapsed_spec as ⟨b1, hb1⟩
                    split
                    · rename_i hbt1
                      rw [WP.spec_ok]
                      have hr : ¬ (rem.val < 180 - 5) := by
                        have : rem.val ≥ 180 - 5 := of_decide_eq_true (hb1.symm.trans hbt1)
                        scalar_tac
                      simp only [hr, ↓reduceIte]
                    · rename_i hbf1
                      rw [WP.spec_ok]
                      have hr : rem.val < 180 - 5 := by
                        have : ¬ (rem.val ≥ 180 - 5) := of_decide_eq_false (by
                          cases hbc1 : b1
                          · exact hb1.symm.trans hbc1
                          · exact absurd hbc1 hbf1)
                        scalar_tac
                      simp only [hr, ↓reduceIte]
                · rename_i hbf
                  rw [WP.spec_ok]
                  have he : elapsed.val < 180 - 5 := by
                    have : ¬ (elapsed.val ≥ 180 - 5) := of_decide_eq_false (by
                      cases hbc : b
                      · exact hb.symm.trans hbc
                      · exact absurd hbc hbf)
                    scalar_tac
                  simp only [he, ↓reduceIte]

private theorem heavy_start_decision_eq (ex : start_policy.DeferException)
    (gate : start_policy.GateStatus) (queue : start_policy.QueueRead)
    (last : start_policy.LastStart) (nextEx : start_policy.NextException) :
    start_policy.heavy_start_decision ex gate queue last nextEx =
      ok (startDecisionSpec ex gate queue last nextEx) :=
  spec_const_eq_ok (heavy_start_decision_eq_spec ex gate queue last nextEx)

/-- Invariant 2 (totality): `heavy_start_decision` always terminates with `ok` (#2189). -/
theorem heavy_start_decision_total (ex : start_policy.DeferException)
    (gate : start_policy.GateStatus) (queue : start_policy.QueueRead)
    (last : start_policy.LastStart) (nextEx : start_policy.NextException) :
    ∃ r, start_policy.heavy_start_decision ex gate queue last nextEx = ok r :=
  ⟨startDecisionSpec ex gate queue last nextEx, heavy_start_decision_eq ex gate queue last nextEx⟩

/-- Invariant 2 (exceptions): named exceptions (`CiDailyPlatform`, `QuintWeeklyFull`) always start (#2189). -/
theorem heavy_start_exception_always_starts (ex : start_policy.DeferException)
    (hex : ex ≠ .None) (gate : start_policy.GateStatus) (queue : start_policy.QueueRead)
    (last : start_policy.LastStart) (nextEx : start_policy.NextException) :
    start_policy.heavy_start_decision ex gate queue last nextEx = ok .Start := by
  rw [heavy_start_decision_eq]
  cases ex with
  | None => exact absurd rfl hex
  | CiDailyPlatform => rfl
  | QuintWeeklyFull => rfl

/-- Invariant 2 (bidirectional non-exception acceptance): a non-exception run starts iff the gate
succeeded, the queue is readable and idle (`queued_pr = 0`, `queued_mq = 0`, `in_progress_pr < 3`),
the last start is `Never` or `≥ 180 - 5` minutes ago, and the next exception is `None` or
`≥ 180 - 5` minutes away (#2189). -/
theorem heavy_start_non_exception_iff (gate : start_policy.GateStatus)
    (queue : start_policy.QueueRead) (last : start_policy.LastStart)
    (nextEx : start_policy.NextException) :
    start_policy.heavy_start_decision .None gate queue last nextEx = ok .Start ↔
      gate = .Succeeded ∧
      (∃ ip : Std.U32, queue = .Ok 0#u32 0#u32 ip ∧ ip.val < 3) ∧
      (last = .Never ∨ ∃ m : Std.U64, last = .Minutes m ∧ m.val ≥ 180 - 5) ∧
      (nextEx = .None ∨ ∃ rem : Std.U64, nextEx = .Minutes rem ∧ rem.val ≥ 180 - 5) := by
  constructor
  · intro h
    have hspec : startDecisionSpec .None gate queue last nextEx = .Start :=
      (spec_at_ok (heavy_start_decision_eq_spec .None gate queue last nextEx) h).symm
    cases gate with
    | FailedOrMissing => simp [startDecisionSpec] at hspec
    | Succeeded =>
      cases queue with
      | Unreadable => simp [startDecisionSpec] at hspec
      | Ok qpr qmq ip =>
        by_cases h1 : qpr.val > 0
        · simp [startDecisionSpec, h1] at hspec
        · by_cases h2 : qmq.val > 0
          · simp [startDecisionSpec, h1, h2] at hspec
          · by_cases h3 : ip.val ≥ 3
            · simp [startDecisionSpec, h1, h2, h3] at hspec
            · have hqpr : qpr = 0#u32 := by scalar_tac
              have hqmq : qmq = 0#u32 := by scalar_tac
              have hip : ip.val < 3 := by scalar_tac
              refine ⟨rfl, ⟨ip, by rw [hqpr, hqmq], hip⟩, ?_, ?_⟩
              · cases last with
                | Running => simp [startDecisionSpec, h1, h2, h3] at hspec
                | Unreadable => simp [startDecisionSpec, h1, h2, h3] at hspec
                | Never => exact Or.inl rfl
                | Minutes m =>
                  by_cases hm : m.val < 180 - 5
                  · simp [startDecisionSpec, h1, h2, h3, hm] at hspec
                  · exact Or.inr ⟨m, rfl, by scalar_tac⟩
              · cases last with
                | Running => simp [startDecisionSpec, h1, h2, h3] at hspec
                | Unreadable => simp [startDecisionSpec, h1, h2, h3] at hspec
                | Never =>
                  cases nextEx with
                  | None => exact Or.inl rfl
                  | Minutes rem =>
                    by_cases hr : rem.val < 180 - 5
                    · simp [startDecisionSpec, h1, h2, h3, hr] at hspec
                    · exact Or.inr ⟨rem, rfl, by scalar_tac⟩
                | Minutes m =>
                  by_cases hm : m.val < 180 - 5
                  · simp [startDecisionSpec, h1, h2, h3, hm] at hspec
                  · cases nextEx with
                    | None => exact Or.inl rfl
                    | Minutes rem =>
                      by_cases hr : rem.val < 180 - 5
                      · simp [startDecisionSpec, h1, h2, h3, hm, hr] at hspec
                      · exact Or.inr ⟨rem, rfl, by scalar_tac⟩
  · rintro ⟨rfl, ⟨ip, rfl, hip⟩, hlast, hnext⟩
    rw [heavy_start_decision_eq]
    have h3 : ¬ (ip.val ≥ 3) := by scalar_tac
    rcases hlast with rfl | ⟨m, rfl, hm⟩
    · rcases hnext with rfl | ⟨rem, rfl, hrem⟩
      · simp [startDecisionSpec, h3]
      · have hr : ¬ (rem.val < 180 - 5) := by scalar_tac
        simp [startDecisionSpec, h3, hr]
    · have hmlt : ¬ (m.val < 180 - 5) := by scalar_tac
      rcases hnext with rfl | ⟨rem, rfl, hrem⟩
      · simp [startDecisionSpec, h3, hmlt]
      · have hr : ¬ (rem.val < 180 - 5) := by scalar_tac
        simp [startDecisionSpec, h3, hmlt, hr]

/-- Invariant 2 (GateFailed): a failed or missing gate defers non-exception runs (#2189). -/
theorem heavy_start_gate_failed_rejected (queue : start_policy.QueueRead)
    (last : start_policy.LastStart) (nextEx : start_policy.NextException) :
    start_policy.heavy_start_decision .None .FailedOrMissing queue last nextEx =
      ok (.Defer .GateFailed) := by
  rw [heavy_start_decision_eq]; rfl

/-- Invariant 2 (QueueUnreadable): unreadable PR/MQ queue state fails closed to defer (#2189). -/
theorem heavy_start_queue_unreadable_rejected (last : start_policy.LastStart)
    (nextEx : start_policy.NextException) :
    start_policy.heavy_start_decision .None .Succeeded .Unreadable last nextEx =
      ok (.Defer .QueueUnreadable) := by
  rw [heavy_start_decision_eq]; rfl

/-- Invariant 2 (PrQueued): any queued PR run defers non-exception runs (#2189). -/
theorem heavy_start_pr_queued_rejected (qpr qmq ip : Std.U32) (hqpr : qpr.val > 0)
    (last : start_policy.LastStart) (nextEx : start_policy.NextException) :
    start_policy.heavy_start_decision .None .Succeeded (.Ok qpr qmq ip) last nextEx =
      ok (.Defer .PrQueued) := by
  rw [heavy_start_decision_eq]
  simp [startDecisionSpec, hqpr]

/-- Invariant 2 (MqQueued): any queued merge-group run defers when no PR run is queued (#2189). -/
theorem heavy_start_mq_queued_rejected (qmq ip : Std.U32) (hqmq : qmq.val > 0)
    (last : start_policy.LastStart) (nextEx : start_policy.NextException) :
    start_policy.heavy_start_decision .None .Succeeded (.Ok 0#u32 qmq ip) last nextEx =
      ok (.Defer .MqQueued) := by
  rw [heavy_start_decision_eq]
  simp [startDecisionSpec, hqmq]

/-- Invariant 2 (PrInProgressBusy): `≥ 3` in-progress PR CI runs defer when queues are empty (#2189). -/
theorem heavy_start_pr_in_progress_busy_rejected (ip : Std.U32) (hip : ip.val ≥ 3)
    (last : start_policy.LastStart) (nextEx : start_policy.NextException) :
    start_policy.heavy_start_decision .None .Succeeded (.Ok 0#u32 0#u32 ip) last nextEx =
      ok (.Defer .PrInProgressBusy) := by
  rw [heavy_start_decision_eq]
  simp [startDecisionSpec, hip]

/-- Invariant 2 (LastStartRunning): an active heavy run defers when gate and queues are clear (#2189). -/
theorem heavy_start_last_running_rejected (ip : Std.U32) (hip : ip.val < 3)
    (nextEx : start_policy.NextException) :
    start_policy.heavy_start_decision .None .Succeeded (.Ok 0#u32 0#u32 ip) .Running nextEx =
      ok (.Defer .LastStartRunning) := by
  rw [heavy_start_decision_eq]
  have h3 : ¬ (ip.val ≥ 3) := by scalar_tac
  simp [startDecisionSpec, h3]

/-- Invariant 2 (LastStartUnreadable): unreadable history fails closed when gate and queues are clear (#2189). -/
theorem heavy_start_last_unreadable_rejected (ip : Std.U32) (hip : ip.val < 3)
    (nextEx : start_policy.NextException) :
    start_policy.heavy_start_decision .None .Succeeded (.Ok 0#u32 0#u32 ip) .Unreadable nextEx =
      ok (.Defer .LastStartUnreadable) := by
  rw [heavy_start_decision_eq]
  have h3 : ¬ (ip.val ≥ 3) := by scalar_tac
  simp [startDecisionSpec, h3]

/-- Invariant 2 (TooSoonSinceLastStart): `< 180 - 5` minutes since last heavy start defers (#2189). -/
theorem heavy_start_too_soon_rejected (ip : Std.U32) (hip : ip.val < 3)
    (elapsed : Std.U64) (he : elapsed.val < 180 - 5) (nextEx : start_policy.NextException) :
    start_policy.heavy_start_decision .None .Succeeded (.Ok 0#u32 0#u32 ip) (.Minutes elapsed) nextEx =
      ok (.Defer .TooSoonSinceLastStart) := by
  rw [heavy_start_decision_eq]
  have h3 : ¬ (ip.val ≥ 3) := by scalar_tac
  simp [startDecisionSpec, h3, he]

/-- Invariant 2 (TooCloseToNextException): `< 180 - 5` minutes before next exception run defers (#2189). -/
theorem heavy_start_too_close_to_next_exception_rejected (ip : Std.U32) (hip : ip.val < 3)
    (last : start_policy.LastStart)
    (hlast : last = .Never ∨ ∃ m : Std.U64, last = .Minutes m ∧ m.val ≥ 180 - 5)
    (rem : Std.U64) (hr : rem.val < 180 - 5) :
    start_policy.heavy_start_decision .None .Succeeded (.Ok 0#u32 0#u32 ip) last (.Minutes rem) =
      ok (.Defer .TooCloseToNextException) := by
  rw [heavy_start_decision_eq]
  have h3 : ¬ (ip.val ≥ 3) := by scalar_tac
  rcases hlast with rfl | ⟨m, rfl, hm⟩
  · simp [startDecisionSpec, h3, hr]
  · have hmlt : ¬ (m.val < 180 - 5) := by scalar_tac
    simp [startDecisionSpec, h3, hmlt, hr]

end workflows_domain
