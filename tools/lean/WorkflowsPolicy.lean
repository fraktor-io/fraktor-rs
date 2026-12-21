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
  repeat' first | contradiction | split at h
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
  simp only [lift, bind_tc_ok]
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
    repeat' first | contradiction | split at h | simp only [bind_tc_ok] at h
    all_goals simp_all
    all_goals (split_ifs at h <;> simp_all)
  | some t =>
    refine ⟨t, rfl, ?_⟩
    simp only [ht, cargo_mutants.tally_verdict, cargo_mutants_adds_up_spec, cargo_mutants_expected_exit,
      bind_tc_ok] at h
    repeat' first | contradiction | split at h | simp only [bind_tc_ok] at h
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
    repeat' first | contradiction | split at h | simp only [bind_tc_ok] at h
    all_goals simp_all
    all_goals (split_ifs at h <;> simp_all)
  | some t =>
    right
    refine ⟨t, rfl, ?_⟩
    simp only [ht, cargo_mutants.tally_verdict, cargo_mutants_adds_up_spec, cargo_mutants_expected_exit,
      bind_tc_ok] at h
    repeat' first | contradiction | split at h | simp only [bind_tc_ok] at h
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
  cases hd : U64.checked_div m s with
  | none => simp [lift, hd]
  | some w =>
    cases hm : U64.checked_mul w s with
    | none => simp [lift, hd, hm]
    | some c => by_cases hlt : c.val < m.val <;> simp [lift, hd, hm, hlt]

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
      first | exact h | scalar_tac | simp_all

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

end workflows_domain
