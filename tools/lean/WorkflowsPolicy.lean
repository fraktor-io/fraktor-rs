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

private theorem check_pair_spec (prev curr : Std.U16) :
    cadence.check_pair prev curr ⦃ r =>
      (r = none → curr.val < 1440 ∧ prev.val + 180 ≤ curr.val) ∧
      (curr.val < 1440 → prev.val < curr.val → curr.val - prev.val < 180 →
        r = some .TooFrequent) ⦄ := by
  have hmin : cadence.MIN_HEAVY_INTERVAL_MINUTES.val = 180 := by
    unfold cadence.MIN_HEAVY_INTERVAL_MINUTES; rfl
  have hday : cadence.MINUTES_PER_DAY.val = 1440 := by
    unfold cadence.MINUTES_PER_DAY; rfl
  unfold cadence.check_pair
  split
  · simp only [WP.spec_ok]
    exact ⟨fun h => (by cases h), fun h1 => (by scalar_tac)⟩
  · split
    · simp only [WP.spec_ok]
      exact ⟨fun h => (by cases h), fun _ h2 => (by scalar_tac)⟩
    · step as ⟨d, hd⟩
      split
      · simp only [WP.spec_ok]
        exact ⟨fun h => (by cases h), fun _ _ _ => trivial⟩
      · simp only [WP.spec_ok]
        exact ⟨fun _ => ⟨by scalar_tac, by scalar_tac⟩, fun _ _ hgap => (by scalar_tac)⟩

private theorem day_step_lt (d : cadence.DaySchedule) (k : Nat)
    (hprev : ∀ i < k, slotVal d i < 1440) (hk : slotVal d k < 1440) :
    ∀ i < k + 1, slotVal d i < 1440 := by
  intro i hi
  by_cases h : i < k
  · exact hprev i h
  · have : i = k := by scalar_tac
    subst this; exact hk

private theorem day_step_gap (d : cadence.DaySchedule) (k : Nat)
    (hprev : ∀ i, i + 1 < k → slotVal d i + 180 ≤ slotVal d (i + 1))
    (hk : k > 0 → slotVal d (k - 1) + 180 ≤ slotVal d k) :
    ∀ i, i + 1 < k + 1 → slotVal d i + 180 ≤ slotVal d (i + 1) := by
  intro i hi
  by_cases h : i + 1 < k
  · exact hprev i h
  · have hi_eq : i + 1 = k := by scalar_tac
    have hkpos : k > 0 := by scalar_tac
    have : i = k - 1 := by scalar_tac
    subst this; rw [hi_eq]; exact hk hkpos

private theorem day_ok_post (day : cadence.DaySchedule) (k : Nat)
    (hovf : day.overflow = false) (hcount : day.count.val = k) (hle : k ≤ 8)
    (hlt : ∀ i < k, slotVal day i < 1440)
    (hgap : ∀ i, i + 1 < k → slotVal day i + 180 ≤ slotVal day (i + 1))
    (hc0 : day.count ≠ 0#usize) :
    ((none : Option cadence.CadenceFault) = none → day.overflow = false ∧ day.count.val ≤ 8 ∧
      (∀ i < day.count.val, slotVal day i < 1440) ∧
      (∀ i, i + 1 < day.count.val → slotVal day i + 180 ≤ slotVal day (i + 1))) ∧
    (day.overflow = true → (none : Option cadence.CadenceFault) = some .TooFrequent) ∧
    (day.overflow = false → day.count = 0#usize → (none : Option cadence.CadenceFault) = none) :=
  ⟨fun _ => ⟨hovf, by scalar_tac, fun i hi => hlt i (by scalar_tac), fun i hi => hgap i (by scalar_tac)⟩,
    fun h => (by rw [hovf] at h; cases h),
    fun _ hc => absurd hc hc0⟩

private theorem day_err_post (day : cadence.DaySchedule) (f : cadence.CadenceFault)
    (hovf : day.overflow = false) (hc0 : day.count ≠ 0#usize) :
    (some f = none → day.overflow = false ∧ day.count.val ≤ 8 ∧
      (∀ i < day.count.val, slotVal day i < 1440) ∧
      (∀ i, i + 1 < day.count.val → slotVal day i + 180 ≤ slotVal day (i + 1))) ∧
    (day.overflow = true → some f = some .TooFrequent) ∧
    (day.overflow = false → day.count = 0#usize → some f = none) :=
  ⟨fun h => (by cases h), fun h => (by rw [hovf] at h; cases h), fun _ hc => absurd hc hc0⟩

private theorem ite_false_eq {α : Type} (c : Bool) (h : c = false) (t e : α) :
    (if c = true then t else e) = e := by
  subst h; rfl

private theorem check_day_spec (day : cadence.DaySchedule) :
    cadence.check_day day ⦃ r =>
      (r = none → day.overflow = false ∧ day.count.val ≤ 8 ∧
        (∀ i < day.count.val, slotVal day i < 1440) ∧
        (∀ i, i + 1 < day.count.val → slotVal day i + 180 ≤ slotVal day (i + 1))) ∧
      (day.overflow = true → r = some .TooFrequent) ∧
      (day.overflow = false → day.count = 0#usize → r = none) ⦄ := by
  have hmax : cadence.MAX_DAILY_SLOTS.val = 8 := by unfold cadence.MAX_DAILY_SLOTS; rfl
  have hday : cadence.MINUTES_PER_DAY.val = 1440 := by unfold cadence.MINUTES_PER_DAY; rfl
  unfold cadence.check_day
  by_cases hov : day.overflow = true
  · simp only [hov, ↓reduceIte, WP.spec_ok]
    exact ⟨fun h => (by cases h), fun _ => trivial, fun h _ => (by cases h)⟩
  · have hovf : day.overflow = false := by
      cases h : day.overflow
      · rfl
      · exact absurd h hov
    rw [ite_false_eq day.overflow hovf]
    split
    · rename_i hgt
      simp only [WP.spec_ok]
      exact ⟨fun h => (by cases h), fun h => (by rw [hovf] at h; cases h),
        fun _ hc => (by rw [hc] at hgt; scalar_tac)⟩
    · rename_i hgt
      split
      · rename_i hc0
        simp only [WP.spec_ok]
        exact ⟨fun _ => ⟨hovf, by scalar_tac, fun i hi => (by rw [hc0] at hi; scalar_tac),
          fun i hi => (by rw [hc0] at hi; scalar_tac)⟩,
          fun h => (by rw [hovf] at h; cases h), fun _ _ => trivial⟩
      · rename_i hc0
        step as ⟨m0, hm0⟩
        have hs0 := slotVal_of_index day 0 m0 (by scalar_tac) (by simpa using hm0)
        split
        · rw [WP.spec_ok]; exact day_err_post day .InvalidMinute hovf hc0
        · have hlt1 : ∀ i < 1, slotVal day i < 1440 :=
            day_step_lt day 0 (fun _ hi => by scalar_tac) (by rw [hs0]; scalar_tac)
          have hgap1 : ∀ i, i + 1 < 1 → slotVal day i + 180 ≤ slotVal day (i + 1) :=
            fun _ hi => by scalar_tac
          split
          · rw [WP.spec_ok]
            exact day_ok_post day 1 hovf (by scalar_tac) (by scalar_tac) hlt1 hgap1 hc0
          · step as ⟨m1, hm1⟩
            have hs1 := slotVal_of_index day 1 m1 (by scalar_tac) (by simpa using hm1)
            step with check_pair_spec as ⟨o1, ho1, _⟩
            split
            · have ⟨hm1lt, hg01⟩ := ho1 rfl
              have hlt2 := day_step_lt day 1 hlt1 (by rw [hs1]; exact hm1lt)
              have hgap2 := day_step_gap day 1 hgap1 (fun _ => by rw [hs0, hs1]; exact hg01)
              split
              · rw [WP.spec_ok]
                exact day_ok_post day 2 hovf (by scalar_tac) (by scalar_tac) hlt2 hgap2 hc0
              · step as ⟨m2, hm2⟩
                have hs2 := slotVal_of_index day 2 m2 (by scalar_tac) (by simpa using hm2)
                step with check_pair_spec as ⟨o2, ho2, _⟩
                split
                · have ⟨hm2lt, hg12⟩ := ho2 rfl
                  have hlt3 := day_step_lt day 2 hlt2 (by rw [hs2]; exact hm2lt)
                  have hgap3 := day_step_gap day 2 hgap2 (fun _ => by rw [hs1, hs2]; exact hg12)
                  split
                  · rw [WP.spec_ok]
                    exact day_ok_post day 3 hovf (by scalar_tac) (by scalar_tac) hlt3 hgap3 hc0
                  · step as ⟨m3, hm3⟩
                    have hs3 := slotVal_of_index day 3 m3 (by scalar_tac) (by simpa using hm3)
                    step with check_pair_spec as ⟨o3, ho3, _⟩
                    split
                    · have ⟨hm3lt, hg23⟩ := ho3 rfl
                      have hlt4 := day_step_lt day 3 hlt3 (by rw [hs3]; exact hm3lt)
                      have hgap4 := day_step_gap day 3 hgap3 (fun _ => by rw [hs2, hs3]; exact hg23)
                      split
                      · rw [WP.spec_ok]
                        exact day_ok_post day 4 hovf (by scalar_tac) (by scalar_tac) hlt4 hgap4 hc0
                      · step as ⟨m4, hm4⟩
                        have hs4 := slotVal_of_index day 4 m4 (by scalar_tac) (by simpa using hm4)
                        step with check_pair_spec as ⟨o4, ho4, _⟩
                        split
                        · have ⟨hm4lt, hg34⟩ := ho4 rfl
                          have hlt5 := day_step_lt day 4 hlt4 (by rw [hs4]; exact hm4lt)
                          have hgap5 := day_step_gap day 4 hgap4 (fun _ => by rw [hs3, hs4]; exact hg34)
                          split
                          · rw [WP.spec_ok]
                            exact day_ok_post day 5 hovf (by scalar_tac) (by scalar_tac) hlt5 hgap5 hc0
                          · step as ⟨m5, hm5⟩
                            have hs5 := slotVal_of_index day 5 m5 (by scalar_tac) (by simpa using hm5)
                            step with check_pair_spec as ⟨o5, ho5, _⟩
                            split
                            · have ⟨hm5lt, hg45⟩ := ho5 rfl
                              have hlt6 := day_step_lt day 5 hlt5 (by rw [hs5]; exact hm5lt)
                              have hgap6 := day_step_gap day 5 hgap5 (fun _ => by rw [hs4, hs5]; exact hg45)
                              split
                              · rw [WP.spec_ok]
                                exact day_ok_post day 6 hovf (by scalar_tac) (by scalar_tac) hlt6 hgap6 hc0
                              · step as ⟨m6, hm6⟩
                                have hs6 := slotVal_of_index day 6 m6 (by scalar_tac) (by simpa using hm6)
                                step with check_pair_spec as ⟨o6, ho6, _⟩
                                split
                                · have ⟨hm6lt, hg56⟩ := ho6 rfl
                                  have hlt7 := day_step_lt day 6 hlt6 (by rw [hs6]; exact hm6lt)
                                  have hgap7 := day_step_gap day 6 hgap6 (fun _ => by rw [hs5, hs6]; exact hg56)
                                  split
                                  · rw [WP.spec_ok]
                                    exact day_ok_post day 7 hovf (by scalar_tac) (by scalar_tac) hlt7 hgap7 hc0
                                  · step as ⟨m7, hm7⟩
                                    have hs7 := slotVal_of_index day 7 m7 (by scalar_tac) (by simpa using hm7)
                                    step with check_pair_spec as ⟨o7, ho7, _⟩
                                    refine ⟨fun h7 => ?_, fun h => (by rw [hovf] at h; cases h),
                                      fun _ hc => absurd hc hc0⟩
                                    have ⟨hm7lt, hg67⟩ := ho7 h7
                                    have hlt8 := day_step_lt day 7 hlt7 (by rw [hs7]; exact hm7lt)
                                    have hgap8 := day_step_gap day 7 hgap7 (fun _ => by rw [hs6, hs7]; exact hg67)
                                    exact ⟨hovf, by scalar_tac,
                                      fun i hi => hlt8 i (by scalar_tac),
                                      fun i hi => hgap8 i (by scalar_tac)⟩
                                · rw [WP.spec_ok]; exact day_err_post day _ hovf hc0
                            · rw [WP.spec_ok]; exact day_err_post day _ hovf hc0
                        · rw [WP.spec_ok]; exact day_err_post day _ hovf hc0
                    · rw [WP.spec_ok]; exact day_err_post day _ hovf hc0
                · rw [WP.spec_ok]; exact day_err_post day _ hovf hc0
            · rw [WP.spec_ok]; exact day_err_post day _ hovf hc0

private theorem check_adjacent_day_gap_spec (today tomorrow : cadence.DaySchedule) :
    cadence.check_adjacent_day_gap today tomorrow ⦃ r =>
      (r = none → today.count.val > 0 → tomorrow.count.val > 0 →
        (1440 - slotVal today (today.count.val - 1)) + slotVal tomorrow 0 ≥ 180) ∧
      (today.count.val > 0 → today.count.val ≤ 8 → tomorrow.count.val > 0 →
        slotVal today (today.count.val - 1) < 1440 → slotVal tomorrow 0 < 1440 →
        (1440 - slotVal today (today.count.val - 1)) + slotVal tomorrow 0 < 180 →
        r = some .WrapAroundTooClose) ⦄ := by
  have hmax : cadence.MAX_DAILY_SLOTS.val = 8 := by unfold cadence.MAX_DAILY_SLOTS; rfl
  have hmin : cadence.MIN_HEAVY_INTERVAL_MINUTES.val = 180 := by
    unfold cadence.MIN_HEAVY_INTERVAL_MINUTES; rfl
  have hday : cadence.MINUTES_PER_DAY.val = 1440 := by unfold cadence.MINUTES_PER_DAY; rfl
  unfold cadence.check_adjacent_day_gap
  split
  · simp only [WP.spec_ok]
    exact ⟨fun _ ht _ => by scalar_tac, fun ht => by scalar_tac⟩
  · split
    · simp only [WP.spec_ok]
      exact ⟨fun _ _ hn => by scalar_tac, fun _ _ hn => by scalar_tac⟩
    · split
      · simp only [WP.spec_ok]
        exact ⟨fun h _ _ => (by cases h), fun _ hle => by scalar_tac⟩
      · step as ⟨idx, hidx⟩
        step as ⟨lt, hlt⟩
        step as ⟨ft, hft⟩
        have hslt : slotVal today (today.count.val - 1) = lt.val := by
          have heq : idx.val = today.count.val - 1 := by scalar_tac
          rw [← heq]
          exact slotVal_of_index today idx.val lt (by scalar_tac) (by simpa using hlt)
        have hsft : slotVal tomorrow 0 = ft.val :=
          slotVal_of_index tomorrow 0 ft (by scalar_tac) (by simpa using hft)
        split
        · simp only [WP.spec_ok]
          exact ⟨fun h _ _ => (by cases h), fun _ _ _ hltv => by rw [hslt] at hltv; scalar_tac⟩
        · split
          · simp only [WP.spec_ok]
            exact ⟨fun h _ _ => (by cases h), fun _ _ _ _ hftv => by rw [hsft] at hftv; scalar_tac⟩
          · step as ⟨rem, hrem⟩
            step as ⟨gap, hgap⟩
            split
            · simp only [WP.spec_ok]
              exact ⟨fun h _ _ => (by cases h), fun _ _ _ _ _ _ => trivial⟩
            · simp only [WP.spec_ok]
              exact ⟨fun _ _ _ => by rw [hslt, hsft]; scalar_tac,
                fun _ _ _ _ _ hclose => by rw [hslt, hsft] at hclose; scalar_tac⟩

private theorem has_any_firing_spec (w : cadence.WeekSchedule) :
    cadence.has_any_firing w ⦃ b =>
      (b = true ↔ ∃ d < 7, (dayAt w d).count.val > 0) ⦄ := by
  unfold cadence.has_any_firing
  step as ⟨d0, hd0⟩; have ha0 := dayAt_of_index w 0 d0 (by scalar_tac) (by simpa using hd0)
  split
  · simp only [WP.spec_ok]; exact ⟨fun _ => ⟨0, by scalar_tac, by rw [ha0]; scalar_tac⟩, fun _ => trivial⟩
  · step as ⟨d1, hd1⟩; have ha1 := dayAt_of_index w 1 d1 (by scalar_tac) (by simpa using hd1)
    split
    · simp only [WP.spec_ok]; exact ⟨fun _ => ⟨1, by scalar_tac, by rw [ha1]; scalar_tac⟩, fun _ => trivial⟩
    · step as ⟨d2, hd2⟩; have ha2 := dayAt_of_index w 2 d2 (by scalar_tac) (by simpa using hd2)
      split
      · simp only [WP.spec_ok]; exact ⟨fun _ => ⟨2, by scalar_tac, by rw [ha2]; scalar_tac⟩, fun _ => trivial⟩
      · step as ⟨d3, hd3⟩; have ha3 := dayAt_of_index w 3 d3 (by scalar_tac) (by simpa using hd3)
        split
        · simp only [WP.spec_ok]; exact ⟨fun _ => ⟨3, by scalar_tac, by rw [ha3]; scalar_tac⟩, fun _ => trivial⟩
        · step as ⟨d4, hd4⟩; have ha4 := dayAt_of_index w 4 d4 (by scalar_tac) (by simpa using hd4)
          split
          · simp only [WP.spec_ok]; exact ⟨fun _ => ⟨4, by scalar_tac, by rw [ha4]; scalar_tac⟩, fun _ => trivial⟩
          · step as ⟨d5, hd5⟩; have ha5 := dayAt_of_index w 5 d5 (by scalar_tac) (by simpa using hd5)
            split
            · simp only [WP.spec_ok]; exact ⟨fun _ => ⟨5, by scalar_tac, by rw [ha5]; scalar_tac⟩, fun _ => trivial⟩
            · step as ⟨d6, hd6⟩; have ha6 := dayAt_of_index w 6 d6 (by scalar_tac) (by simpa using hd6)
              constructor
              · intro h6; exact ⟨6, by scalar_tac, by rw [ha6]; scalar_tac⟩
              · rintro ⟨d, hd, hpos⟩
                have : d = 0 ∨ d = 1 ∨ d = 2 ∨ d = 3 ∨ d = 4 ∨ d = 5 ∨ d = 6 := by scalar_tac
                rcases this with rfl | rfl | rfl | rfl | rfl | rfl | rfl
                · rw [ha0] at hpos; scalar_tac
                · rw [ha1] at hpos; scalar_tac
                · rw [ha2] at hpos; scalar_tac
                · rw [ha3] at hpos; scalar_tac
                · rw [ha4] at hpos; scalar_tac
                · rw [ha5] at hpos; scalar_tac
                · rw [ha6] at hpos; exact decide_eq_true (by scalar_tac)

private theorem check_all_days_spec (w : cadence.WeekSchedule) :
    cadence.check_all_days w ⦃ r =>
      (r = none → ∀ d < 7, (dayAt w d).overflow = false ∧ (dayAt w d).count.val ≤ 8 ∧
        (∀ i < (dayAt w d).count.val, slotVal (dayAt w d) i < 1440) ∧
        (∀ i, i + 1 < (dayAt w d).count.val →
          slotVal (dayAt w d) i + 180 ≤ slotVal (dayAt w d) (i + 1))) ∧
      ((dayAt w 0).overflow = true → r = some .TooFrequent) ∧
      ((∀ d < 7, (dayAt w d).overflow = false ∧ (dayAt w d).count = 0#usize) → r = none) ⦄ := by
  unfold cadence.check_all_days
  step as ⟨d0, hd0⟩; have ha0 := dayAt_of_index w 0 d0 (by scalar_tac) (by simpa using hd0)
  step with check_day_spec as ⟨o0, ho0a, ho0b, ho0c⟩
  split
  · step as ⟨d1, hd1⟩; have ha1 := dayAt_of_index w 1 d1 (by scalar_tac) (by simpa using hd1)
    step with check_day_spec as ⟨o1, ho1a, _, ho1c⟩
    split
    · step as ⟨d2, hd2⟩; have ha2 := dayAt_of_index w 2 d2 (by scalar_tac) (by simpa using hd2)
      step with check_day_spec as ⟨o2, ho2a, _, ho2c⟩
      split
      · step as ⟨d3, hd3⟩; have ha3 := dayAt_of_index w 3 d3 (by scalar_tac) (by simpa using hd3)
        step with check_day_spec as ⟨o3, ho3a, _, ho3c⟩
        split
        · step as ⟨d4, hd4⟩; have ha4 := dayAt_of_index w 4 d4 (by scalar_tac) (by simpa using hd4)
          step with check_day_spec as ⟨o4, ho4a, _, ho4c⟩
          split
          · step as ⟨d5, hd5⟩; have ha5 := dayAt_of_index w 5 d5 (by scalar_tac) (by simpa using hd5)
            step with check_day_spec as ⟨o5, ho5a, _, ho5c⟩
            split
            · step as ⟨d6, hd6⟩; have ha6 := dayAt_of_index w 6 d6 (by scalar_tac) (by simpa using hd6)
              step with check_day_spec as ⟨o6, ho6a, _, ho6c⟩
              refine ⟨fun h6 d hd => ?_, fun hov => ?_, fun hemp => ?_⟩
              · have : d = 0 ∨ d = 1 ∨ d = 2 ∨ d = 3 ∨ d = 4 ∨ d = 5 ∨ d = 6 := by scalar_tac
                rcases this with rfl | rfl | rfl | rfl | rfl | rfl | rfl
                · rw [ha0]; exact ho0a rfl
                · rw [ha1]; exact ho1a rfl
                · rw [ha2]; exact ho2a rfl
                · rw [ha3]; exact ho3a rfl
                · rw [ha4]; exact ho4a rfl
                · rw [ha5]; exact ho5a rfl
                · rw [ha6]; exact ho6a h6
              · rw [ha0] at hov; have := ho0b hov; cases this
              · have h6e := hemp 6 (by scalar_tac); rw [ha6] at h6e; exact ho6c h6e.1 h6e.2
            · simp only [WP.spec_ok]
              exact ⟨fun h => (by cases h), fun hov => (by rw [ha0] at hov; have := ho0b hov; cases this),
                fun hemp => (by have h5e := hemp 5 (by scalar_tac); rw [ha5] at h5e; have := ho5c h5e.1 h5e.2; cases this)⟩
          · simp only [WP.spec_ok]
            exact ⟨fun h => (by cases h), fun hov => (by rw [ha0] at hov; have := ho0b hov; cases this),
              fun hemp => (by have h4e := hemp 4 (by scalar_tac); rw [ha4] at h4e; have := ho4c h4e.1 h4e.2; cases this)⟩
        · simp only [WP.spec_ok]
          exact ⟨fun h => (by cases h), fun hov => (by rw [ha0] at hov; have := ho0b hov; cases this),
            fun hemp => (by have h3e := hemp 3 (by scalar_tac); rw [ha3] at h3e; have := ho3c h3e.1 h3e.2; cases this)⟩
      · simp only [WP.spec_ok]
        exact ⟨fun h => (by cases h), fun hov => (by rw [ha0] at hov; have := ho0b hov; cases this),
          fun hemp => (by have h2e := hemp 2 (by scalar_tac); rw [ha2] at h2e; have := ho2c h2e.1 h2e.2; cases this)⟩
    · simp only [WP.spec_ok]
      exact ⟨fun h => (by cases h), fun hov => (by rw [ha0] at hov; have := ho0b hov; cases this),
        fun hemp => (by have h1e := hemp 1 (by scalar_tac); rw [ha1] at h1e; have := ho1c h1e.1 h1e.2; cases this)⟩
  · simp only [WP.spec_ok]
    exact ⟨fun h => (by cases h), fun hov => (by rw [ha0] at hov; exact ho0b hov),
      fun hemp => (by have h0e := hemp 0 (by scalar_tac); rw [ha0] at h0e; have := ho0c h0e.1 h0e.2; cases this)⟩

private theorem check_all_cross_day_gaps_spec (w : cadence.WeekSchedule) :
    cadence.check_all_cross_day_gaps w ⦃ r =>
      r = none → ∀ d < 7, (dayAt w d).count.val > 0 → (dayAt w ((d + 1) % 7)).count.val > 0 →
        (1440 - slotVal (dayAt w d) ((dayAt w d).count.val - 1)) +
          slotVal (dayAt w ((d + 1) % 7)) 0 ≥ 180 ⦄ := by
  unfold cadence.check_all_cross_day_gaps
  step as ⟨d0, hd0⟩; have ha0 := dayAt_of_index w 0 d0 (by scalar_tac) (by simpa using hd0)
  step as ⟨d1, hd1⟩; have ha1 := dayAt_of_index w 1 d1 (by scalar_tac) (by simpa using hd1)
  step with check_adjacent_day_gap_spec as ⟨o0, ho0, _⟩
  split
  · step as ⟨d2, hd2⟩; have ha2 := dayAt_of_index w 2 d2 (by scalar_tac) (by simpa using hd2)
    step with check_adjacent_day_gap_spec as ⟨o1, ho1, _⟩
    split
    · step as ⟨d3, hd3⟩; have ha3 := dayAt_of_index w 3 d3 (by scalar_tac) (by simpa using hd3)
      step with check_adjacent_day_gap_spec as ⟨o2, ho2, _⟩
      split
      · step as ⟨d4, hd4⟩; have ha4 := dayAt_of_index w 4 d4 (by scalar_tac) (by simpa using hd4)
        step with check_adjacent_day_gap_spec as ⟨o3, ho3, _⟩
        split
        · step as ⟨d5, hd5⟩; have ha5 := dayAt_of_index w 5 d5 (by scalar_tac) (by simpa using hd5)
          step with check_adjacent_day_gap_spec as ⟨o4, ho4, _⟩
          split
          · step as ⟨d6, hd6⟩; have ha6 := dayAt_of_index w 6 d6 (by scalar_tac) (by simpa using hd6)
            step with check_adjacent_day_gap_spec as ⟨o5, ho5, _⟩
            split
            · step with check_adjacent_day_gap_spec as ⟨o6, ho6, _⟩
              rename_i h6 d hd ht hn
              have : d = 0 ∨ d = 1 ∨ d = 2 ∨ d = 3 ∨ d = 4 ∨ d = 5 ∨ d = 6 := by scalar_tac
              rcases this with rfl | rfl | rfl | rfl | rfl | rfl | rfl
              · simpa [ha0, ha1] using ho0 rfl (by simpa [ha0] using ht) (by simpa [ha1] using hn)
              · simpa [ha1, ha2] using ho1 rfl (by simpa [ha1] using ht) (by simpa [ha2] using hn)
              · simpa [ha2, ha3] using ho2 rfl (by simpa [ha2] using ht) (by simpa [ha3] using hn)
              · simpa [ha3, ha4] using ho3 rfl (by simpa [ha3] using ht) (by simpa [ha4] using hn)
              · simpa [ha4, ha5] using ho4 rfl (by simpa [ha4] using ht) (by simpa [ha5] using hn)
              · simpa [ha5, ha6] using ho5 rfl (by simpa [ha5] using ht) (by simpa [ha6] using hn)
              · simpa [ha6, ha0] using ho6 h6 (by simpa [ha6] using ht) (by simpa [ha0] using hn)
            · simp only [WP.spec_ok]; intro h; cases h
          · simp only [WP.spec_ok]; intro h; cases h
        · simp only [WP.spec_ok]; intro h; cases h
      · simp only [WP.spec_ok]; intro h; cases h
    · simp only [WP.spec_ok]; intro h; cases h
  · simp only [WP.spec_ok]; intro h; cases h

private theorem check_week_cadence_spec (w : cadence.WeekSchedule) :
    cadence.check_week_cadence w ⦃ r =>
      (r = none →
        (∃ d < 7, (dayAt w d).count.val > 0) ∧
        (∀ d < 7, (dayAt w d).overflow = false ∧ (dayAt w d).count.val ≤ 8 ∧
          (∀ i < (dayAt w d).count.val, slotVal (dayAt w d) i < 1440) ∧
          (∀ i, i + 1 < (dayAt w d).count.val →
            slotVal (dayAt w d) i + 180 ≤ slotVal (dayAt w d) (i + 1))) ∧
        (∀ d < 7, (dayAt w d).count.val > 0 → (dayAt w ((d + 1) % 7)).count.val > 0 →
          (1440 - slotVal (dayAt w d) ((dayAt w d).count.val - 1)) +
            slotVal (dayAt w ((d + 1) % 7)) 0 ≥ 180)) ∧
      ((dayAt w 0).overflow = true → r = some .TooFrequent) ∧
      ((∀ d < 7, (dayAt w d).overflow = false ∧ (dayAt w d).count = 0#usize) →
        r = some .EmptySchedule) ⦄ := by
  unfold cadence.check_week_cadence
  step with check_all_days_spec as ⟨oa, hoa1, hoa2, hoa3⟩
  split
  · step with has_any_firing_spec as ⟨b, hb⟩
    split
    · rename_i hbt
      step with check_all_cross_day_gaps_spec as ⟨og, hog⟩
      exact ⟨fun h => ⟨hb.mp hbt, hoa1 rfl, hog h⟩,
        fun hov => (by have := hoa2 hov; cases this),
        fun hemp => (by
          have ⟨d, hd, hpos⟩ := hb.mp hbt
          have := (hemp d hd).2
          rw [this] at hpos; scalar_tac)⟩
    · simp only [WP.spec_ok]
      exact ⟨fun h => (by cases h), fun hov => (by have := hoa2 hov; cases this), fun _ => trivial⟩
  · simp only [WP.spec_ok]
    exact ⟨fun h => (by cases h), fun hov => hoa2 hov,
      fun hemp => (by have := hoa3 hemp; cases this)⟩

/-- Invariant 1 (accepted direction): an accepted weekly schedule has at least one scheduled run
across the week, at most 8 runs per day with valid minutes (`< 1440`), at least 180 minutes
between consecutive runs on the same day, and at least 180 minutes across every adjacent day
boundary including Saturday (`6`) -> Sunday (`0`) (#2189). -/
theorem cadence_week_accepted (w : cadence.WeekSchedule)
    (h : cadence.check_week_cadence w = ok none) :
    (∃ d < 7, (dayAt w d).count.val > 0) ∧
    (∀ d < 7, (dayAt w d).overflow = false ∧ (dayAt w d).count.val ≤ 8 ∧
      (∀ i < (dayAt w d).count.val, slotVal (dayAt w d) i < 1440) ∧
      (∀ i, i + 1 < (dayAt w d).count.val →
        slotVal (dayAt w d) i + 180 ≤ slotVal (dayAt w d) (i + 1))) ∧
    (∀ d < 7, (dayAt w d).count.val > 0 → (dayAt w ((d + 1) % 7)).count.val > 0 →
      (1440 - slotVal (dayAt w d) ((dayAt w d).count.val - 1)) +
        slotVal (dayAt w ((d + 1) % 7)) 0 ≥ 180) :=
  (spec_at_ok (check_week_cadence_spec w) h).1 rfl

/-- Invariant 1 (rejection: empty week): a week with zero firings on every day is rejected with
`EmptySchedule` (#2189). -/
theorem cadence_week_empty_rejected (w : cadence.WeekSchedule)
    (h : ∀ d < 7, (dayAt w d).overflow = false ∧ (dayAt w d).count = 0#usize) :
    cadence.check_week_cadence w = ok (some .EmptySchedule) :=
  spec_const_eq_ok (WP.spec_mono (check_week_cadence_spec w) (fun _ hr => hr.2.2 h))

/-- Invariant 1 (rejection: overflow / too frequent): if Sunday overflows (`> 8` firings in a day),
the weekly check rejects it with `TooFrequent` (#2189). -/
theorem cadence_week_overflow_rejected (w : cadence.WeekSchedule)
    (hov : (dayAt w 0).overflow = true) :
    cadence.check_week_cadence w = ok (some .TooFrequent) :=
  spec_const_eq_ok (WP.spec_mono (check_week_cadence_spec w) (fun _ hr => hr.2.1 hov))

/-- Invariant 1 (rejection: same-day gap `< 180`): any schedule with two same-day firings closer
than 180 minutes is never accepted (#2189). -/
theorem cadence_week_close_pair_rejected (w : cadence.WeekSchedule) (d i : Nat)
    (hd : d < 7) (hi : i + 1 < (dayAt w d).count.val)
    (hclose : slotVal (dayAt w d) (i + 1) < slotVal (dayAt w d) i + 180) :
    cadence.check_week_cadence w ≠ ok none := by
  intro hacc
  have hgap := ((cadence_week_accepted w hacc).2.1 d hd).2.2.2 i hi
  scalar_tac

/-- Invariant 1 (rejection: cross-day wrap-around `< 180`, including Saturday -> Sunday): any
schedule whose adjacent days violate the 180-minute boundary is never accepted (#2189). -/
theorem cadence_week_wrap_rejected (w : cadence.WeekSchedule) (d : Nat)
    (hd : d < 7) (ht : (dayAt w d).count.val > 0) (hn : (dayAt w ((d + 1) % 7)).count.val > 0)
    (hclose : (1440 - slotVal (dayAt w d) ((dayAt w d).count.val - 1)) +
      slotVal (dayAt w ((d + 1) % 7)) 0 < 180) :
    cadence.check_week_cadence w ≠ ok none := by
  intro hacc
  have hgap := (cadence_week_accepted w hacc).2.2 d hd ht hn
  scalar_tac

/-- Invariant 1 (rejection: Saturday -> Sunday wrap-around `< 180` returns `WrapAroundTooClose`)
when all days and Sunday..Saturday daytime gaps are valid (#2189). -/
theorem cadence_week_sat_sun_wrap_fault (w : cadence.WeekSchedule)
    (hdays : cadence.check_all_days w = ok none)
    (h01 : cadence.check_adjacent_day_gap (dayAt w 0) (dayAt w 1) = ok none)
    (h12 : cadence.check_adjacent_day_gap (dayAt w 1) (dayAt w 2) = ok none)
    (h23 : cadence.check_adjacent_day_gap (dayAt w 2) (dayAt w 3) = ok none)
    (h34 : cadence.check_adjacent_day_gap (dayAt w 3) (dayAt w 4) = ok none)
    (h45 : cadence.check_adjacent_day_gap (dayAt w 4) (dayAt w 5) = ok none)
    (h56 : cadence.check_adjacent_day_gap (dayAt w 5) (dayAt w 6) = ok none)
    (hsat : (dayAt w 6).count.val > 0) (hsun : (dayAt w 0).count.val > 0)
    (hsatle : (dayAt w 6).count.val ≤ 8)
    (hltv : slotVal (dayAt w 6) ((dayAt w 6).count.val - 1) < 1440)
    (hftv : slotVal (dayAt w 0) 0 < 1440)
    (hclose : (1440 - slotVal (dayAt w 6) ((dayAt w 6).count.val - 1)) +
      slotVal (dayAt w 0) 0 < 180) :
    cadence.check_week_cadence w = ok (some .WrapAroundTooClose) := by
  apply spec_const_eq_ok
  unfold cadence.check_week_cadence
  rw [hdays]
  simp only [bind_ok]
  step with has_any_firing_spec as ⟨b, hb⟩
  have hbt : b = true := hb.mpr ⟨0, by scalar_tac, hsun⟩
  simp only [hbt, ↓reduceIte]
  unfold cadence.check_all_cross_day_gaps
  step as ⟨d0, hd0⟩; have ha0 := dayAt_of_index w 0 d0 (by scalar_tac) (by simpa using hd0)
  step as ⟨d1, hd1⟩; have ha1 := dayAt_of_index w 1 d1 (by scalar_tac) (by simpa using hd1)
  rw [← ha0, ← ha1, h01]; simp only [bind_ok]
  step as ⟨d2, hd2⟩; have ha2 := dayAt_of_index w 2 d2 (by scalar_tac) (by simpa using hd2)
  rw [← ha2, h12]; simp only [bind_ok]
  step as ⟨d3, hd3⟩; have ha3 := dayAt_of_index w 3 d3 (by scalar_tac) (by simpa using hd3)
  rw [← ha3, h23]; simp only [bind_ok]
  step as ⟨d4, hd4⟩; have ha4 := dayAt_of_index w 4 d4 (by scalar_tac) (by simpa using hd4)
  rw [← ha4, h34]; simp only [bind_ok]
  step as ⟨d5, hd5⟩; have ha5 := dayAt_of_index w 5 d5 (by scalar_tac) (by simpa using hd5)
  rw [← ha5, h45]; simp only [bind_ok]
  step as ⟨d6, hd6⟩; have ha6 := dayAt_of_index w 6 d6 (by scalar_tac) (by simpa using hd6)
  rw [← ha6, h56]; simp only [bind_ok]
  refine WP.spec_mono (check_adjacent_day_gap_spec (dayAt w 6) (dayAt w 0)) ?_
  intro r hr
  exact hr.2 hsat hsatle hsun hltv hftv hclose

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

end workflows_domain
