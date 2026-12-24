import ThreadPoolDecision.Generated
import ThreadPoolDecision.Spec

/-! Refinement proofs for
`crates/actor/adaptor-std/src/thread_pool/thread_pool_decision.rs` (#2399), and what the
decisions keep in a pool of any size.

Source of specification (Quint):
`crates/actor/adaptor-std/specs/interface/std_thread_pool_contract.qnt`
(`startsThread`, `mayExpire`, `isFull`, `boundedSubmitOutcome`, `countsMatch`, `withinLimits`,
`queueHasThread`, `growsBeforeQueueing`, `queueWithinCapacity`, `noPrematureCallerRun`,
`overflowRunsOnCaller`, `floorIsKept`, `throttleMatches`). -/

namespace ThreadPoolDecision.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_adaptor_std
open ThreadPoolDecision.Spec

abbrev RustCount := thread_pool.thread_pool_decision.ThreadCount
abbrev RustSubmitDecision := thread_pool.submit_decision.SubmitDecision

/-- The count of the model that a Rust value stands for. -/
def view (c : RustCount) : Count := ⟨c.size.val, c.vacant.val⟩

/-- The submission outcome of the model that a Rust `SubmitDecision` stands for. -/
def viewSubmit : RustSubmitDecision → SubmitOutcome
  | .Rejected => .rejected
  | .StartThread => .startThread
  | .Queue => .queue
  | .RunOnCaller => .runOnCaller

/-! ### The Rust functions -/

/-- `NONE` is the count of a pool without a thread. -/
theorem none_spec : view thread_pool.thread_pool_decision.ThreadCount.NONE = ⟨0, 0⟩ := by
  unfold thread_pool.thread_pool_decision.ThreadCount.NONE
  rfl

/-- `added` refines `Count.added`. -/
theorem added_spec (c : RustCount) (kept : c.vacant.val ≤ c.size.val)
    (fits : c.size.val < Usize.max) :
    thread_pool.thread_pool_decision.ThreadCount.added c ⦃ r => view r = (view c).added ⦄ := by
  unfold thread_pool.thread_pool_decision.ThreadCount.added
  step as ⟨size, hsize⟩
  step as ⟨vacant, hvacant⟩
  simp [view, Count.added, hsize, hvacant]

/-- `occupied` refines `Count.occupied`. -/
theorem occupied_spec (c : RustCount) (some_vacant : c.vacant.val > 0) :
    thread_pool.thread_pool_decision.ThreadCount.occupied c
      ⦃ r => view r = (view c).occupied ⦄ := by
  unfold thread_pool.thread_pool_decision.ThreadCount.occupied
  step as ⟨vacant, hvacant⟩
  simp [view, Count.occupied, hvacant]

/-- `vacated` refines `Count.vacated`. -/
theorem vacated_spec (c : RustCount) (some_busy : c.vacant.val < c.size.val) :
    thread_pool.thread_pool_decision.ThreadCount.vacated c
      ⦃ r => view r = (view c).vacated ⦄ := by
  unfold thread_pool.thread_pool_decision.ThreadCount.vacated
  step as ⟨vacant, hvacant⟩
  simp [view, Count.vacated, hvacant]

/-- `removed` refines `Count.removed`. -/
theorem removed_spec (c : RustCount) (kept : c.vacant.val ≤ c.size.val)
    (some_vacant : c.vacant.val > 0) :
    thread_pool.thread_pool_decision.ThreadCount.removed c
      ⦃ r => view r = (view c).removed ⦄ := by
  unfold thread_pool.thread_pool_decision.ThreadCount.removed
  step as ⟨size, hsize⟩
  step as ⟨vacant, hvacant⟩
  simp [view, Count.removed, hsize, hvacant]

/-- `is_full` refines `isFull`. -/
theorem is_full_spec (c : RustCount) :
    thread_pool.thread_pool_decision.ThreadCount.is_full c
      ⦃ r => r = isFull (view c).vacant ⦄ := by
  unfold thread_pool.thread_pool_decision.ThreadCount.is_full isFull
  have h : c.vacant = 0#usize ↔ c.vacant.val = 0 := by constructor <;> intro h <;> scalar_tac
  simp only [WP.spec_ok]
  exact decide_eq_decide.mpr h

/-- `starts_thread` refines `startsThread`. -/
theorem starts_thread_spec (c : RustCount) (core : Std.Usize) :
    thread_pool.thread_pool_decision.ThreadCount.starts_thread c core
      ⦃ r => r = startsThread (view c).size core.val ⦄ := by
  unfold thread_pool.thread_pool_decision.ThreadCount.starts_thread startsThread
  split
  · rename_i below
    have below' : c.size.val < core.val := by scalar_tac
    simp [WP.spec_ok, view, below']
  · rename_i there
    have there' : ¬ c.size.val < core.val := by scalar_tac
    have h : c.size = 0#usize ↔ c.size.val = 0 := by constructor <;> intro h <;> scalar_tac
    simp only [WP.spec_ok, view, there', decide_false, Bool.false_or]
    exact decide_eq_decide.mpr h

/-- `may_expire` refines `mayExpire`. -/
theorem may_expire_spec (c : RustCount) (core : Std.Usize) (core_timeout : Bool) :
    thread_pool.thread_pool_decision.ThreadCount.may_expire c core core_timeout
      ⦃ r => r = mayExpire (view c).size core.val core_timeout ⦄ := by
  unfold thread_pool.thread_pool_decision.ThreadCount.may_expire mayExpire
  cases core_timeout
  · have h : c.size > core ↔ c.size.val > core.val := by constructor <;> intro h <;> scalar_tac
    simp [WP.spec_ok, view, h]
  · simp [WP.spec_ok]

/-- `decide_submit` refines `boundedSubmitOutcome` over the full `Usize`/`Option`/`Bool` domain. -/
theorem decide_submit_spec (c : RustCount) (shutdown : Bool)
    (core max_pool queued : Std.Usize) (queue_cap : Option Std.Usize) :
    thread_pool.thread_pool_decision.ThreadCount.decide_submit
      c shutdown core max_pool queued queue_cap
      ⦃ r => viewSubmit r = boundedSubmitOutcome
        shutdown (view c).size core.val max_pool.val queued.val (queue_cap.map (·.val)) ⦄ := by
  unfold thread_pool.thread_pool_decision.ThreadCount.decide_submit boundedSubmitOutcome
  cases shutdown
  · simp only [Bool.false_eq_true, ↓reduceIte]
    have hs := starts_thread_spec c core
    step with hs as ⟨b, hb⟩
    cases b
    · have hsf : startsThread (view c).size core.val = false := hb.symm
      simp only [hsf, Bool.false_eq_true, ↓reduceIte]
      cases queue_cap with
      | none =>
        simp [WP.spec_ok, viewSubmit]
      | some cap =>
        simp only [Option.map_some]
        by_cases hq : queued.val < cap.val
        · simp [WP.spec_ok, viewSubmit, hq]
        · simp only [hq, ↓reduceIte]
          by_cases hm : c.size.val < max_pool.val
          · simp [WP.spec_ok, view, viewSubmit, hq, hm]
          · simp [WP.spec_ok, view, viewSubmit, hq, hm]
    · have hst : startsThread (view c).size core.val = true := hb.symm
      simp [WP.spec_ok, viewSubmit, hst]
  · simp [WP.spec_ok, viewSubmit]

/-! ### A pool of any size -/

theorem limit_is_positive (core : Nat) : limitOf core > 0 := by
  unfold limitOf
  split <;> scalar_tac

/-- A thread starts only while the pool stays within its limit. -/
theorem growth_stays_within_the_limit (size core : Nat) (s : startsThread size core = true) :
    size + 1 ≤ limitOf core := by
  simp only [startsThread, Bool.or_eq_true, decide_eq_true_eq] at s
  unfold limitOf
  split <;> scalar_tac

/-- A task waits only in a pool that has a thread, and only once the core is there. -/
theorem a_queued_task_finds_the_core (size core : Nat) (s : startsThread size core = false) :
    size > 0 ∧ core ≤ size := by
  simp only [startsThread, Bool.or_eq_false_iff, decide_eq_false_iff_not] at s
  constructor <;> scalar_tac

/-- When the operating system refuses the thread after a panic, no task waits or some
are left behind. -/
theorem none_or_left_behind (queued : Nat) (otherwise : Prop) :
    queued = 0 ∨ otherwise ∨ decide (queued > 0) = true := by
  by_cases waits : queued > 0
  · exact Or.inr (Or.inr (decide_eq_true waits))
  · exact Or.inl (Nat.eq_zero_of_not_pos waits)

theorem step_keeps (core : Nat) (coreTimeout : Bool) (p q : Pool) (h : Sound core p)
    (s : Step core coreTimeout p q) : Sound core q := by
  obtain ⟨hs, hv, hl, hq, hg⟩ := h
  cases s
  case grows s =>
    refine ⟨?_, ?_, growth_stays_within_the_limit _ _ s,
      Or.inr (Or.inl (Nat.succ_pos p.count.size)),
      Or.imp_right (Or.imp_left Nat.le_succ_of_le) hg⟩ <;>
      simp only [Count.added] <;> scalar_tac
  case queues s =>
    obtain ⟨some_thread, core_there⟩ := a_queued_task_finds_the_core _ _ s
    exact ⟨hs, hv, hl, Or.inr (Or.inl some_thread), Or.inr (Or.inl core_there)⟩
  case takes i w =>
    refine ⟨?_, ?_, hl, Or.inr (Or.inl ?_), ?_⟩
    case refine_4 =>
      rcases hg with none | core_there | left
      · exact absurd none (Nat.ne_of_gt w)
      · exact Or.inr (Or.inl core_there)
      · simp only [left, Bool.true_and]
        exact none_or_left_behind _ _
    all_goals
      simp only [Count.occupied]
      scalar_tac
  case shrinks b =>
    refine ⟨?_, ?_, ?_, none_or_left_behind _ _, none_or_left_behind _ _⟩ <;>
      simp only [Count.vacated, Count.removed] <;> scalar_tac
  all_goals
    constructor <;>
      simp only [Count.occupied, Count.vacated, Count.removed] at * <;> scalar_tac

/-- Every state that a new pool reaches is sound. -/
theorem reachable_is_sound (core : Nat) (coreTimeout : Bool) (p : Pool)
    (r : Reachable core coreTimeout p) : Sound core p := by
  induction r with
  | new => exact ⟨rfl, rfl, Nat.zero_le _, Or.inl rfl, Or.inl rfl⟩
  | step _ s ih => exact step_keeps core coreTimeout _ _ ih s

/-- `queueHasThread`: while a task waits, the pool has a thread, unless the operating
system has refused the one after a panic. -/
theorem a_waiting_task_has_a_thread (core : Nat) (coreTimeout : Bool) (p : Pool)
    (r : Reachable core coreTimeout p) (whole : p.leftBehind = false) (waits : p.queued > 0) :
    p.busy + p.idle > 0 := by
  obtain ⟨hs, hv, hl, hq, hg⟩ := reachable_is_sound core coreTimeout p r
  simp only [whole, Bool.false_eq_true, or_false] at hq
  scalar_tac

/-- After such a refusal the next task brings a thread, also for the tasks that wait. -/
theorem an_empty_pool_grows (core : Nat) : startsThread 0 core = true := by
  simp [startsThread]

/-- `throttleMatches`: the answer is `getActiveCount >= getPoolSize`
(`AbstractDispatcher.scala:535`), also in a pool without a thread. -/
theorem full_is_the_formula_of_pekko (core : Nat) (coreTimeout : Bool) (p : Pool)
    (r : Reachable core coreTimeout p) :
    isFull p.count.vacant = decide (p.busy ≥ p.busy + p.idle) := by
  obtain ⟨hs, hv, hl, hq, hg⟩ := reachable_is_sound core coreTimeout p r
  unfold isFull
  have h : p.count.vacant = 0 ↔ p.busy ≥ p.busy + p.idle := by constructor <;> intro h <;> scalar_tac
  simp only [h]

/-- `floorIsKept`: a timeout leaves the core there when the core may not time out. -/
theorem a_timeout_keeps_the_core (size core : Nat) (m : mayExpire size core false = true) :
    core ≤ size - 1 := by
  simp only [mayExpire, Bool.false_or, decide_eq_true_eq] at m
  scalar_tac

/-- The counts of a pool never go below zero: whoever takes a thread away from the vacant
ones finds one there. So `occupied` and `removed` do not fail. -/
theorem an_idle_thread_is_counted (core : Nat) (coreTimeout : Bool) (p : Pool)
    (r : Reachable core coreTimeout p) (i : p.idle > 0) :
    p.count.vacant > 0 ∧ p.count.vacant ≤ p.count.size := by
  obtain ⟨hs, hv, hl, hq, hg⟩ := reachable_is_sound core coreTimeout p r
  constructor <;> scalar_tac

/-! ### Bounded submission properties (full input domain) -/

/-- A shut-down pool always rejects (`ThreadPoolBuilder.scala:316-321`). -/
theorem bounded_submit_closed_rejects
    (size core maxPool queued : Nat) (queueCap : Option Nat) :
    boundedSubmitOutcome true size core maxPool queued queueCap = .rejected := by
  simp [boundedSubmitOutcome]

/-- An open pool never rejects purely due to bounded-queue overflow (`SaneRejectedExecutionHandler`,
`ThreadPoolBuilder.scala:316-321`). -/
theorem bounded_submit_open_never_rejects
    (size core maxPool queued : Nat) (queueCap : Option Nat) :
    boundedSubmitOutcome false size core maxPool queued queueCap ≠ .rejected := by
  unfold boundedSubmitOutcome
  simp only [Bool.false_eq_true, ↓reduceIte]
  cases startsThread size core
  · simp only [Bool.false_eq_true, ↓reduceIte]
    cases queueCap with
    | none => intro h; cases h
    | some cap =>
      by_cases hq : queued < cap
      · simp [hq]
      · simp only [hq, ↓reduceIte]
        by_cases hm : size < maxPool <;> simp [hm]
  · simp

/-- An unbounded queue (`task-queue-size = -1`) never triggers caller-runs. -/
theorem bounded_submit_unbounded_never_runs_on_caller
    (closed : Bool) (size core maxPool queued : Nat) :
    boundedSubmitOutcome closed size core maxPool queued none ≠ .runOnCaller := by
  unfold boundedSubmitOutcome
  cases closed
  · cases startsThread size core <;> simp
  · simp

/-- Queueing into a bounded queue respects `cap`, requires an open pool, and happens only
once the core is reached (`queueWithinCapacity` and `growsBeforeQueueing`). -/
theorem bounded_submit_queue_respects_capacity
    (closed : Bool) (size core maxPool queued cap : Nat)
    (h : boundedSubmitOutcome closed size core maxPool queued (some cap) = .queue) :
    queued + 1 ≤ cap ∧ size > 0 ∧ core ≤ size ∧ closed = false := by
  unfold boundedSubmitOutcome at h
  cases closed
  · simp only [Bool.false_eq_true, ↓reduceIte] at h
    cases hs : startsThread size core
    · simp only [hs, Bool.false_eq_true, ↓reduceIte] at h
      by_cases hq : queued < cap
      · obtain ⟨hpos, hcore⟩ := a_queued_task_finds_the_core size core hs
        exact ⟨hq, hpos, hcore, rfl⟩
      · simp only [hq, ↓reduceIte] at h
        by_cases hm : size < maxPool <;> simp [hm] at h
    · simp [hs] at h
  · simp at h

/-- Starting a worker thread never exceeds `effectiveLimit core maxPool queueCap`
(`withinLimits`, `AbstractDispatcher.scala:567-593`). -/
theorem bounded_submit_growth_respects_max_pool
    (closed : Bool) (size core maxPool queued : Nat) (queueCap : Option Nat)
    (h : boundedSubmitOutcome closed size core maxPool queued queueCap = .startThread) :
    size + 1 ≤ effectiveLimit core maxPool queueCap ∧ closed = false := by
  unfold boundedSubmitOutcome effectiveLimit at *
  cases closed
  · simp only [Bool.false_eq_true, ↓reduceIte] at h
    cases hs : startsThread size core
    · simp only [hs, Bool.false_eq_true, ↓reduceIte] at h
      cases queueCap with
      | none => cases h
      | some cap =>
        by_cases hq : queued < cap
        · simp [hq] at h
        · simp only [hq, ↓reduceIte] at h
          by_cases hm : size < maxPool
          · exact ⟨Nat.le_trans hm (Nat.le_max_right _ _), rfl⟩
          · simp [hm] at h
    · have hlim := growth_stays_within_the_limit size core hs
      cases queueCap with
      | none => exact ⟨hlim, rfl⟩
      | some _ => exact ⟨Nat.le_trans hlim (Nat.le_max_left _ _), rfl⟩
  · simp at h

/-- Caller-runs occurs if and only if the pool is open, core is reached, the bounded queue
is at or above capacity, and the pool is at or above `maxPool` (`noPrematureCallerRun`,
`SaneRejectedExecutionHandler`, `ThreadPoolBuilder.scala:316-321`). -/
theorem bounded_submit_caller_runs_iff_saturated
    (closed : Bool) (size core maxPool queued cap : Nat) :
    boundedSubmitOutcome closed size core maxPool queued (some cap) = .runOnCaller ↔
      closed = false ∧ size > 0 ∧ core ≤ size ∧ cap ≤ queued ∧ maxPool ≤ size := by
  unfold boundedSubmitOutcome
  constructor
  · intro h
    cases closed
    · simp only [Bool.false_eq_true, ↓reduceIte] at h
      cases hs : startsThread size core
      · simp only [hs, Bool.false_eq_true, ↓reduceIte] at h
        by_cases hq : queued < cap
        · simp [hq] at h
        · simp only [hq, ↓reduceIte] at h
          by_cases hm : size < maxPool
          · simp [hm] at h
          · obtain ⟨hpos, hcore⟩ := a_queued_task_finds_the_core size core hs
            exact ⟨rfl, hpos, hcore, Nat.le_of_not_lt hq, Nat.le_of_not_lt hm⟩
      · simp [hs] at h
    · simp at h
  · rintro ⟨rfl, hpos, hcore, hq, hm⟩
    have hs : startsThread size core = false := by
      simp only [startsThread, Bool.or_eq_false_iff, decide_eq_false_iff_not]
      constructor <;> scalar_tac
    have hnq : ¬ queued < cap := Nat.not_lt.mpr hq
    have hnm : ¬ size < maxPool := Nat.not_lt.mpr hm
    simp [hs, hnq, hnm]

end ThreadPoolDecision.Proofs
