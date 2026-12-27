import ThreadPoolDecision.Generated
import ThreadPoolDecision.Spec

/-! Refinement proofs for
`crates/actor/adaptor-std/src/thread_pool/thread_pool_decision.rs` (#2399), and what the
decisions keep in a pool of any size.

Source of specification (Quint):
`crates/actor/adaptor-std/specs/interface/std_thread_pool_contract.qnt`
(`mayExpire`, `isFull`, `boundedSubmitOutcome`, `lookOutcome`, `countsMatch`, `withinLimits`,
`queueHasThread`, `growsBeforeQueueing`, `queueWithinCapacity`, `noPrematureCallerRun`,
`overflowRunsOnCaller`, `floorIsKept`, `throttleMatches`). -/

namespace ThreadPoolDecision.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_adaptor_std
open ThreadPoolDecision.Spec

abbrev RustCount := thread_pool.thread_pool_decision.ThreadCount
abbrev RustSubmitDecision := thread_pool.submit_decision.SubmitDecision
abbrev RustLookDecision := thread_pool.look_decision.LookDecision

/-- The count of the model that a Rust value stands for. -/
def view (c : RustCount) : Count := ⟨c.size.val, c.vacant.val⟩

/-- The submission outcome of the model that a Rust `SubmitDecision` stands for. -/
def viewSubmit : RustSubmitDecision → SubmitOutcome
  | .Rejected => .rejected
  | .StartThread => .startThread
  | .QueueAndStartThread => .queueAndStartThread
  | .Queue => .queue
  | .RunOnCaller => .runOnCaller

/-- The outcome of a look in the model that a Rust `LookDecision` stands for. -/
def viewLook : RustLookDecision → LookOutcome
  | .Run => .run
  | .End => .finish
  | .SleepForKeepAlive => .sleepForKeepAlive
  | .Sleep => .sleep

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

/-- `may_expire` refines `mayExpire`. -/
theorem may_expire_spec (c : RustCount) (core : Std.Usize) (core_timeout : Bool) :
    thread_pool.thread_pool_decision.ThreadCount.may_expire c core core_timeout
      ⦃ r => r = mayExpire (view c).size core.val core_timeout ⦄ := by
  unfold thread_pool.thread_pool_decision.ThreadCount.may_expire mayExpire
  cases core_timeout
  · have h : c.size > core ↔ c.size.val > core.val := by constructor <;> intro h <;> scalar_tac
    simp [WP.spec_ok, view, h]
  · simp [WP.spec_ok]

/-- `decide_look` refines `lookOutcome` over the full domain. -/
theorem decide_look_spec (c : RustCount) (waits shutdown timed_out : Bool)
    (core : Std.Usize) (core_timeout : Bool) :
    thread_pool.thread_pool_decision.ThreadCount.decide_look
      c waits shutdown timed_out core core_timeout
      ⦃ r => viewLook r =
        lookOutcome waits shutdown timed_out (view c).size core.val core_timeout ⦄ := by
  unfold thread_pool.thread_pool_decision.ThreadCount.decide_look lookOutcome
  cases waits
  · simp only [Bool.false_eq_true, ↓reduceIte]
    have he := may_expire_spec c core core_timeout
    step with he as ⟨b, hb⟩
    rw [← hb]
    cases shutdown <;> cases timed_out <;> cases b <;> simp [WP.spec_ok, viewLook]
  · simp [WP.spec_ok, viewLook]

/-- `decide_submit` refines `boundedSubmitOutcome` over the full `Usize`/`Option`/`Bool` domain. -/
theorem decide_submit_spec (c : RustCount) (shutdown : Bool)
    (core max_pool queued : Std.Usize) (queue_cap : Option Std.Usize) :
    thread_pool.thread_pool_decision.ThreadCount.decide_submit
      c shutdown core max_pool queued queue_cap
      ⦃ r => viewSubmit r = boundedSubmitOutcome
        shutdown (view c).size core.val max_pool.val queued.val (queue_cap.map (·.val)) ⦄ := by
  unfold thread_pool.thread_pool_decision.ThreadCount.decide_submit boundedSubmitOutcome hasRoom
  have hz : c.size = 0#usize ↔ c.size.val = 0 := by constructor <;> intro h <;> scalar_tac
  cases shutdown
  · by_cases hc : c.size.val < core.val
    · simp [WP.spec_ok, view, viewSubmit, hc]
    · by_cases h0 : c.size.val = 0
      · have hk : core.val = 0 := by scalar_tac
        by_cases hm : 0 < max_pool.val
        all_goals
          cases queue_cap with
          | none => simp [WP.spec_ok, view, viewSubmit, hz, h0, hk]
          | some cap =>
            by_cases hq : queued.val < cap.val <;>
              simp [WP.spec_ok, view, viewSubmit, hz, h0, hk, hm, hq]
      · by_cases hm : c.size.val < max_pool.val
        all_goals
          cases queue_cap with
          | none => simp [WP.spec_ok, view, viewSubmit, hc, hz, h0]
          | some cap =>
            by_cases hq : queued.val < cap.val <;>
              simp [WP.spec_ok, view, viewSubmit, hc, hz, h0, hm, hq]
  · simp [WP.spec_ok, viewSubmit]

/-! ### A look at the queue (full input domain) -/

/-- A thread runs a task exactly when one waits, also after the shutdown and after its time. -/
theorem a_look_runs_iff_a_task_waits
    (waits closed timedOut : Bool) (size core : Nat) (coreTimeout : Bool) :
    lookOutcome waits closed timedOut size core coreTimeout = .run ↔ waits = true := by
  unfold lookOutcome
  cases waits <;> cases closed <;> cases timedOut <;> cases mayExpire size core coreTimeout <;> simp

/-- A thread ends exactly when no task waits and the pool is closed, or its time is over and it
may end. -/
theorem a_look_ends_iff
    (waits closed timedOut : Bool) (size core : Nat) (coreTimeout : Bool) :
    lookOutcome waits closed timedOut size core coreTimeout = .finish ↔
      waits = false ∧
        (closed = true ∨ (timedOut = true ∧ (coreTimeout = true ∨ core < size))) := by
  unfold lookOutcome mayExpire
  by_cases h : core < size <;>
    cases waits <;> cases closed <;> cases timedOut <;> cases coreTimeout <;> simp [h]

/-- `closedPoolEnds`: nobody sleeps after the shutdown. -/
theorem a_look_never_sleeps_after_the_shutdown
    (waits timedOut : Bool) (size core : Nat) (coreTimeout : Bool) :
    lookOutcome waits true timedOut size core coreTimeout = .run ∨
      lookOutcome waits true timedOut size core coreTimeout = .finish := by
  cases waits <;> simp [lookOutcome]

/-- `quietPoolShrinks`: a thread sleeps without a time limit only in a pool that is not above its
core, and whose core may not time out. -/
theorem a_look_sleeps_for_good_only_in_the_core
    (waits closed timedOut : Bool) (size core : Nat) (coreTimeout : Bool)
    (h : lookOutcome waits closed timedOut size core coreTimeout = .sleep) :
    size ≤ core ∧ coreTimeout = false := by
  unfold lookOutcome mayExpire at h
  by_cases above : core < size <;>
    cases waits <;> cases closed <;> cases timedOut <;> cases coreTimeout <;>
      simp_all

/-! ### A pool of any size -/

theorem limit_is_positive (core : Nat) : limitOf core > 0 := by
  unfold limitOf
  split <;> scalar_tac

/-- A thread starts only while the pool stays within its limit. -/
theorem growth_stays_within_the_limit (size core : Nat) (s : size < core) :
    size + 1 ≤ limitOf core := by
  unfold limitOf
  split <;> scalar_tac

/-- A task gets a thread of its own below the core, or when a full queue lets the pool grow. -/
theorem bounded_submit_starts_iff
    (closed : Bool) (size core maxPool queued : Nat) (queueCap : Option Nat) :
    boundedSubmitOutcome closed size core maxPool queued queueCap = .startThread ↔
      closed = false ∧
        (size < core ∨ (hasRoom queued queueCap = false ∧ size < maxPool)) := by
  unfold boundedSubmitOutcome
  rcases Nat.eq_zero_or_pos size with rfl | some_thread
  · by_cases hc : 0 < core <;> by_cases hm : 0 < maxPool <;> cases closed <;>
      cases hasRoom queued queueCap <;> simp [hc, hm]
  · have h0 : size ≠ 0 := Nat.ne_of_gt some_thread
    by_cases hc : size < core <;> by_cases hm : size < maxPool <;> cases closed <;>
      cases hasRoom queued queueCap <;> simp [hc, h0, hm]

/-- A task goes to the queue together with the start of a thread exactly in an open pool that has
no core and no thread, and whose queue has room (#2629). Only there does the pool keep a task
whose thread the operating system refuses (`AbstractDispatcher.scala:527-537`). -/
theorem bounded_submit_queues_and_starts_iff
    (closed : Bool) (size core maxPool queued : Nat) (queueCap : Option Nat) :
    boundedSubmitOutcome closed size core maxPool queued queueCap = .queueAndStartThread ↔
      closed = false ∧ size = 0 ∧ core = 0 ∧ hasRoom queued queueCap = true := by
  unfold boundedSubmitOutcome
  rcases Nat.eq_zero_or_pos size with rfl | some_thread
  · by_cases hc : 0 < core <;> by_cases hm : 0 < maxPool <;> cases closed <;>
      cases hasRoom queued queueCap <;> simp [hc, hm] <;> scalar_tac
  · have h0 : size ≠ 0 := Nat.ne_of_gt some_thread
    by_cases hc : size < core <;> by_cases hm : size < maxPool <;> cases closed <;>
      cases hasRoom queued queueCap <;> simp [hc, h0, hm]

/-- A task waits for a thread that is there already, and only once the core is there. -/
theorem bounded_submit_queues_iff
    (closed : Bool) (size core maxPool queued : Nat) (queueCap : Option Nat) :
    boundedSubmitOutcome closed size core maxPool queued queueCap = .queue ↔
      closed = false ∧ size > 0 ∧ core ≤ size ∧ hasRoom queued queueCap = true := by
  unfold boundedSubmitOutcome
  rcases Nat.eq_zero_or_pos size with rfl | some_thread
  · by_cases hc : 0 < core <;> by_cases hm : 0 < maxPool <;> cases closed <;>
      cases hasRoom queued queueCap <;> simp [hc, hm]
  · have h0 : size ≠ 0 := Nat.ne_of_gt some_thread
    by_cases hc : size < core <;> by_cases hm : size < maxPool <;> cases closed <;>
      cases hasRoom queued queueCap <;> simp [hc, h0, hm] <;> scalar_tac

/-- When the operating system refuses the thread after a panic, no task waits or some
are left behind. -/
theorem none_or_left_behind (queued : Nat) (otherwise : Prop) :
    queued = 0 ∨ otherwise ∨ decide (queued > 0) = true := by
  by_cases waits : queued > 0
  · exact Or.inr (Or.inr (decide_eq_true waits))
  · exact Or.inl (Nat.eq_zero_of_not_pos waits)

/-- In a pool whose queue takes every task, a thread for one task starts only below the core. -/
theorem an_unbounded_pool_starts_below_its_core (size core maxPool queued : Nat)
    (o : boundedSubmitOutcome false size core maxPool queued none = .startThread) :
    size < core := by
  simpa [hasRoom] using (bounded_submit_starts_iff false size core maxPool queued none).mp o

theorem step_keeps (core : Nat) (coreTimeout : Bool) (p q : Pool) (h : Sound core p)
    (s : Step core coreTimeout p q) : Sound core q := by
  obtain ⟨hs, hv, hl, hq, hg⟩ := h
  cases s
  case grows o =>
    have below := an_unbounded_pool_starts_below_its_core _ _ _ _ o
    refine ⟨?_, ?_, growth_stays_within_the_limit _ _ below,
      Or.inr (Or.inl (Nat.succ_pos p.count.size)),
      Or.imp_right (Or.imp_left Nat.le_succ_of_le) hg⟩ <;>
      simp only [Count.added] <;> scalar_tac
  case queuesAndGrows o =>
    obtain ⟨_, none_there, no_core, _⟩ := (bounded_submit_queues_and_starts_iff ..).mp o
    refine ⟨?_, ?_, ?_, Or.inr (Or.inl (Nat.succ_pos p.count.size)), Or.inr (Or.inl ?_)⟩
    case refine_3 =>
      simp only [Count.added, none_there]
      exact limit_is_positive core
    all_goals
      simp only [Count.added]
      scalar_tac
  case keeps o =>
    exact ⟨hs, hv, hl, Or.inr (Or.inr rfl), Or.inr (Or.inr rfl)⟩
  case queues o =>
    obtain ⟨_, some_thread, core_there, _⟩ := (bounded_submit_queues_iff ..).mp o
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
system has refused one. -/
theorem a_waiting_task_has_a_thread (core : Nat) (coreTimeout : Bool) (p : Pool)
    (r : Reachable core coreTimeout p) (whole : p.leftBehind = false) (waits : p.queued > 0) :
    p.busy + p.idle > 0 := by
  obtain ⟨hs, hv, hl, hq, hg⟩ := reachable_is_sound core coreTimeout p r
  simp only [whole, Bool.false_eq_true, or_false] at hq
  scalar_tac

/-- After such a refusal the next task asks for a thread again, also for the tasks that wait. -/
theorem an_empty_pool_grows (core maxPool queued : Nat) (queueCap : Option Nat)
    (some_place : maxPool > 0) :
    boundedSubmitOutcome false 0 core maxPool queued queueCap = .startThread ∨
      boundedSubmitOutcome false 0 core maxPool queued queueCap = .queueAndStartThread := by
  unfold boundedSubmitOutcome
  by_cases hc : 0 < core <;> cases hasRoom queued queueCap <;> simp [hc, some_place]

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
  rcases Nat.eq_zero_or_pos size with rfl | some_thread
  · by_cases hc : 0 < core <;> by_cases hm : 0 < maxPool <;>
      cases hasRoom queued queueCap <;> simp [hc, hm]
  · have h0 : size ≠ 0 := Nat.ne_of_gt some_thread
    by_cases hc : size < core <;> by_cases hm : size < maxPool <;>
      cases hasRoom queued queueCap <;> simp [hc, h0, hm]

/-- An unbounded queue (`task-queue-size = -1`) never triggers caller-runs. -/
theorem bounded_submit_unbounded_never_runs_on_caller
    (closed : Bool) (size core maxPool queued : Nat) :
    boundedSubmitOutcome closed size core maxPool queued none ≠ .runOnCaller := by
  unfold boundedSubmitOutcome hasRoom
  rcases Nat.eq_zero_or_pos size with rfl | some_thread
  · by_cases hc : 0 < core <;> cases closed <;> simp [hc]
  · have h0 : size ≠ 0 := Nat.ne_of_gt some_thread
    by_cases hc : size < core <;> cases closed <;> simp [hc, h0]

/-- Queueing into a bounded queue respects `cap`, requires an open pool, and happens only
once the core is reached (`queueWithinCapacity` and `growsBeforeQueueing`). -/
theorem bounded_submit_queue_respects_capacity
    (closed : Bool) (size core maxPool queued cap : Nat)
    (h : boundedSubmitOutcome closed size core maxPool queued (some cap) = .queue ∨
      boundedSubmitOutcome closed size core maxPool queued (some cap) = .queueAndStartThread) :
    queued + 1 ≤ cap ∧ core ≤ size ∧ closed = false := by
  rcases h with h | h
  · obtain ⟨open_, _, core_there, room⟩ := (bounded_submit_queues_iff ..).mp h
    exact ⟨of_decide_eq_true room, core_there, open_⟩
  · obtain ⟨open_, _, no_core, room⟩ := (bounded_submit_queues_and_starts_iff ..).mp h
    exact ⟨of_decide_eq_true room, no_core ▸ Nat.zero_le _, open_⟩

/-- Starting a worker thread never exceeds `effectiveLimit core maxPool queueCap`
(`withinLimits`, `AbstractDispatcher.scala:567-593`). -/
theorem bounded_submit_growth_respects_max_pool
    (closed : Bool) (size core maxPool queued : Nat) (queueCap : Option Nat)
    (h : boundedSubmitOutcome closed size core maxPool queued queueCap = .startThread ∨
      boundedSubmitOutcome closed size core maxPool queued queueCap = .queueAndStartThread) :
    size + 1 ≤ effectiveLimit core maxPool queueCap ∧ closed = false := by
  have inner : limitOf core ≤ effectiveLimit core maxPool queueCap := by
    cases queueCap with
    | none => exact Nat.le_refl _
    | some _ => exact Nat.le_max_left _ _
  rcases h with h | h
  · obtain ⟨open_, below | ⟨full, room⟩⟩ := (bounded_submit_starts_iff ..).mp h
    · exact ⟨Nat.le_trans (growth_stays_within_the_limit size core below) inner, open_⟩
    · cases queueCap with
      | none => simp [hasRoom] at full
      | some _ => exact ⟨Nat.le_trans room (Nat.le_max_right _ _), open_⟩
  · obtain ⟨open_, none_there, _, _⟩ := (bounded_submit_queues_and_starts_iff ..).mp h
    exact ⟨none_there ▸ Nat.le_trans (limit_is_positive core) inner, open_⟩

/-- Caller-runs occurs if and only if the pool is open, core is reached, the bounded queue
is at or above capacity, and the pool is at or above `maxPool` (`noPrematureCallerRun`,
`SaneRejectedExecutionHandler`, `ThreadPoolBuilder.scala:316-321`). -/
theorem bounded_submit_caller_runs_iff_saturated
    (closed : Bool) (size core maxPool queued cap : Nat) :
    boundedSubmitOutcome closed size core maxPool queued (some cap) = .runOnCaller ↔
      closed = false ∧ core ≤ size ∧ cap ≤ queued ∧ maxPool ≤ size := by
  unfold boundedSubmitOutcome hasRoom
  rcases Nat.eq_zero_or_pos size with rfl | some_thread
  · by_cases hc : 0 < core <;> by_cases hm : 0 < maxPool <;> cases closed <;>
      by_cases hq : queued < cap <;> simp [hc, hm, hq] <;> scalar_tac
  · have h0 : size ≠ 0 := Nat.ne_of_gt some_thread
    by_cases hc : size < core <;> by_cases hm : size < maxPool <;> cases closed <;>
      by_cases hq : queued < cap <;> simp [hc, h0, hm, hq]
    scalar_tac

end ThreadPoolDecision.Proofs
