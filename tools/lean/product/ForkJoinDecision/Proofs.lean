import ForkJoinDecision.Generated
import ForkJoinDecision.Spec

/-! Refinement and starvation proofs for
`crates/actor/adaptor-std/src/thread_pool/fork_join_decision.rs` (#118, #2399, #2896).

Source of specification (Quint):
`crates/actor/adaptor-std/specs/impl/std_fork_join_executor_impl.qnt`
(`wakesPeer`, `signal` lazy startup, `prefersLocal`, `nextStreak`, `boundedWait`,
`workVisible`, `noSpareSignal`, arrival, and idle retirement), and
`crates/actor/adaptor-std/specs/interface/std_fork_join_blocking_contract.qnt`
(`atFullThrottle`, `defaultMinimumRunnable`, `effectiveLimit`, #2715), and
`crates/actor/adaptor-std/specs/impl/std_fork_join_handover_impl.qnt`
(`Gate`, `callsForWorker`, `nextInTurn`). -/

namespace ForkJoinDecision.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_adaptor_std
open ForkJoinDecision.Spec

/-- `wakes_peer` refines `wakesPeer`. -/
theorem wakes_peer_spec (pending asleep signalled : Std.Usize) :
    thread_pool.fork_join_decision.wakes_peer pending asleep signalled
      ⦃ r => r = wakesPeer pending.val asleep.val signalled.val ⦄ := by
  unfold thread_pool.fork_join_decision.wakes_peer wakesPeer
  split
  · rename_i ha
    have ha' : asleep.val > 0 := by scalar_tac
    by_cases hs : signalled.val < pending.val
    · have : signalled < pending := by scalar_tac
      simp [WP.spec_ok, ha', hs, this]
    · have : ¬ signalled < pending := by scalar_tac
      simp [WP.spec_ok, hs, this]
  · rename_i ha
    have ha' : ¬ asleep.val > 0 := by scalar_tac
    simp [WP.spec_ok, ha']

/-- `spawns_worker` refines `spawnsWorker` over the full `usize` domain without
overflowing `signalled + starting`. -/
theorem spawns_worker_spec (pending asleep signalled starting unspawned : Std.Usize) :
    thread_pool.fork_join_decision.spawns_worker pending asleep signalled starting unspawned
      ⦃ r => r = spawnsWorker pending.val asleep.val signalled.val starting.val unspawned.val ⦄ := by
  unfold thread_pool.fork_join_decision.spawns_worker spawnsWorker
  split
  · rename_i ha
    have ha' : asleep.val = 0 := by scalar_tac
    split
    · rename_i hu
      have hu' : unspawned.val > 0 := by scalar_tac
      split
      · rename_i hs
        have hs' : signalled.val < pending.val := by scalar_tac
        step as ⟨diff, hdiff⟩
        by_cases hst : signalled.val + starting.val < pending.val
        · have hlt : starting < diff := by scalar_tac
          simp [ha', hu', hst, hlt]
        · have hnlt : ¬ starting < diff := by scalar_tac
          simp [ha', hu', hst, hnlt]
      · rename_i hs
        have hs' : ¬ signalled.val + starting.val < pending.val := by scalar_tac
        simp [WP.spec_ok, ha', hu', hs']
    · rename_i hu
      have hu' : ¬ unspawned.val > 0 := by scalar_tac
      simp [WP.spec_ok, ha', hu']
  · rename_i ha
    have ha' : ¬ asleep.val = 0 := by scalar_tac
    simp [WP.spec_ok, ha']

/-- `prefers_local` refines `prefersLocal`. -/
theorem prefers_local_spec (own foreign streak : Std.Usize) :
    thread_pool.fork_join_decision.prefers_local own foreign streak
      ⦃ r => r = prefersLocal own.val foreign.val streak.val ⦄ := by
  unfold thread_pool.fork_join_decision.prefers_local prefersLocal
  split
  · rename_i ho
    have ho' : own.val > 0 := by scalar_tac
    split
    · rename_i hf
      have hf' : foreign.val = 0 := by scalar_tac
      simp [WP.spec_ok, ho', hf']
    · rename_i hf
      have hf' : ¬ foreign.val = 0 := by scalar_tac
      by_cases hs : streak.val < cap
      · have : streak < thread_pool.fork_join_decision.LOCAL_CLAIM_CAP := by
          simp only [cap] at hs
          unfold thread_pool.fork_join_decision.LOCAL_CLAIM_CAP
          scalar_tac
        simp [WP.spec_ok, ho', hs, this]
      · have : ¬ streak < thread_pool.fork_join_decision.LOCAL_CLAIM_CAP := by
          simp only [cap] at hs
          unfold thread_pool.fork_join_decision.LOCAL_CLAIM_CAP
          scalar_tac
        simp [WP.spec_ok, hf', hs, this]
  · rename_i ho
    have ho' : ¬ own.val > 0 := by scalar_tac
    simp [WP.spec_ok, ho']

/-- `next_streak` refines `nextStreak`, and never overflows. -/
theorem next_streak_spec (streak : Std.Usize) (from_local : Bool) :
    thread_pool.fork_join_decision.next_streak streak from_local
      ⦃ r => r.val = nextStreak streak.val from_local ⦄ := by
  unfold thread_pool.fork_join_decision.next_streak nextStreak
  cases from_local
  · simp [WP.spec_ok]
  · simp only [ite_true, Bool.true_eq_false, ite_false]
    split
    · rename_i hs
      have hs' : streak.val < cap := by
        unfold thread_pool.fork_join_decision.LOCAL_CLAIM_CAP at hs
        simp only [cap]
        scalar_tac
      simp only [hs', ite_true]
      step as ⟨r, hr⟩
      exact hr
    · rename_i hs
      have hs' : ¬ streak.val < cap := by
        unfold thread_pool.fork_join_decision.LOCAL_CLAIM_CAP at hs
        simp only [cap]
        scalar_tac
      simp only [hs', ite_false]
      unfold thread_pool.fork_join_decision.LOCAL_CLAIM_CAP
      simp [WP.spec_ok, cap]

/-- `at_full_throttle` refines `atFullThrottle` of the workers that are neither
blocked nor asleep, and never overflows. Counts that do not add up are not full. -/
theorem at_full_throttle_spec (arrived blocked asleep parallelism : Std.Usize) :
    thread_pool.fork_join_decision.at_full_throttle arrived blocked asleep parallelism
      ⦃ r => r = (decide (blocked.val + asleep.val ≤ arrived.val) &&
        atFullThrottle (arrived.val - blocked.val - asleep.val) parallelism.val) ⦄ := by
  unfold thread_pool.fork_join_decision.at_full_throttle atFullThrottle
  split
  · step as ⟨i, hi⟩
    split
    · step as ⟨i1, hi1⟩
      have hle : blocked.val + asleep.val ≤ arrived.val := by scalar_tac
      have hval : i1.val = arrived.val - blocked.val - asleep.val := by scalar_tac
      by_cases hp : i1 ≥ parallelism
      · have hp' : arrived.val - blocked.val - asleep.val ≥ parallelism.val := by scalar_tac
        simp [hle, hp, hp']
      · have hp' : ¬ arrived.val - blocked.val - asleep.val ≥ parallelism.val := by scalar_tac
        simp [hle, hp, hp']
    · have hle : ¬ blocked.val + asleep.val ≤ arrived.val := by scalar_tac
      simp [WP.spec_ok, hle]
  · have hle : ¬ blocked.val + asleep.val ≤ arrived.val := by scalar_tac
    simp [WP.spec_ok, hle]

/-- `default_minimum_runnable` refines `defaultMinimumRunnable`. -/
theorem default_minimum_runnable_spec (parallelism : Std.Usize) :
    thread_pool.fork_join_decision.default_minimum_runnable parallelism
      ⦃ r => r.val = defaultMinimumRunnable parallelism.val ⦄ := by
  unfold thread_pool.fork_join_decision.default_minimum_runnable defaultMinimumRunnable
  step as ⟨half, hhalf⟩
  split
  · simp only [WP.spec_ok]
    scalar_tac
  · split
    · simp only [WP.spec_ok]
      scalar_tac
    · simp only [WP.spec_ok]
      scalar_tac

/-- The value of a saturating sum of two `usize`. -/
theorem saturating_add_val (x y : Std.Usize) :
    (core.num.Usize.saturating_add x y).val = min Usize.max (x.val + y.val) := by
  have fits : min Usize.max (x.val + y.val) < 2 ^ UScalarTy.Usize.numBits :=
    Nat.lt_of_le_of_lt (Nat.min_le_left _ _) (by simp [Usize.max, Usize.numBits])
  simp only [core.num.Usize.saturating_add, UScalar.saturating_add, UScalar.max_USize_eq,
    UScalar.val, BitVec.toNat_ofNat]
  exact Nat.mod_eq_of_lt fits

/-- `effective_limit` refines `effectiveLimit` over the full `usize` domain, also
where `blocked + minimum_runnable` is above `usize::MAX` and where
`max_pool_size` is below `parallelism`. -/
theorem effective_limit_spec (parallelism max_pool_size minimum_runnable blocked : Std.Usize) :
    thread_pool.fork_join_decision.effective_limit parallelism max_pool_size minimum_runnable blocked
      ⦃ r => r.val = effectiveLimit parallelism.val max_pool_size.val minimum_runnable.val
        blocked.val ⦄ := by
  have sum_minimum := saturating_add_val blocked minimum_runnable
  have sum_parallelism := saturating_add_val blocked parallelism
  unfold thread_pool.fork_join_decision.effective_limit effectiveLimit
  simp only [lift]
  repeat' first
    | split
    | simp only [bind_ok]
  all_goals simp only [WP.spec_ok]
  all_goals scalar_tac

/-! ### How far a pool compensates for blocked workers

The statements are those of `minimum-runnable` and `maximum-pool-size` in Pekko
v2.0.0 `reference.conf:492-514`, for every number of workers. -/

/-- Without a blocked worker the pool keeps its parallelism. -/
theorem no_blocked_worker_keeps_parallelism (parallelism maxPool minRunnable : Nat) :
    effectiveLimit parallelism maxPool minRunnable 0 = parallelism := by
  simp [effectiveLimit]

/-- `minimum-runnable = 0` disables compensation, however many workers block. -/
theorem minimum_runnable_zero_disables_compensation (parallelism maxPool blocked : Nat) :
    effectiveLimit parallelism maxPool 0 blocked = parallelism := by
  simp [effectiveLimit]

/-- The limit stays between the parallelism and the maximum pool size, whichever
of the two is larger. -/
theorem limit_is_bounded (parallelism maxPool minRunnable blocked : Nat) :
    min parallelism maxPool ≤ effectiveLimit parallelism maxPool minRunnable blocked ∧
      effectiveLimit parallelism maxPool minRunnable blocked ≤ max parallelism maxPool := by
  unfold effectiveLimit
  split <;> constructor <;> scalar_tac

/-- While workers block, the pool has room for `minimum-runnable` others, at most
its parallelism, unless it is at its maximum size. -/
theorem compensation_keeps_the_minimum_runnable (parallelism maxPool minRunnable blocked : Nat)
    (blocks : blocked > 0) (enabled : minRunnable > 0) (workers : parallelism > 0) :
    blocked + min minRunnable parallelism ≤ effectiveLimit parallelism maxPool minRunnable blocked ∨
      effectiveLimit parallelism maxPool minRunnable blocked = maxPool := by
  unfold effectiveLimit
  split <;> scalar_tac

/-- The pool grows no further than it has to: a limit above the parallelism
leaves room for at most `minimum-runnable` workers beside the blocked ones. -/
theorem compensation_adds_no_spare_worker (parallelism maxPool minRunnable blocked : Nat)
    (raised : effectiveLimit parallelism maxPool minRunnable blocked > parallelism) :
    effectiveLimit parallelism maxPool minRunnable blocked ≤ blocked + minRunnable := by
  unfold effectiveLimit at *
  split at raised <;> split <;> scalar_tac

/-- One more blocked worker never lowers the limit, so a worker that blocks makes
no other worker surplus. -/
theorem blocking_never_lowers_the_limit (parallelism maxPool minRunnable blocked : Nat)
    (sized : parallelism ≤ maxPool) :
    effectiveLimit parallelism maxPool minRunnable blocked ≤
      effectiveLimit parallelism maxPool minRunnable (blocked + 1) := by
  unfold effectiveLimit
  split <;> split <;> scalar_tac

/-- Where the sum of `effective_limit` is above `usize::MAX`, the answer is
`max_pool_size`. -/
theorem effective_limit_saturates (parallelism max_pool_size minimum_runnable blocked : Std.Usize)
    (over : blocked.val + min minimum_runnable.val parallelism.val > Usize.max) :
    thread_pool.fork_join_decision.effective_limit parallelism max_pool_size minimum_runnable blocked
      ⦃ r => r = max_pool_size ⦄ := by
  apply WP.spec_mono (effective_limit_spec parallelism max_pool_size minimum_runnable blocked)
  intro r hr
  unfold effectiveLimit at hr
  split at hr <;> scalar_tac

/-! ### The word that shows the pool to those who do not hold its lock -/

/-- The extracted view as a `Gate`. -/
def gateOf (v : thread_pool.fork_join_decision.PoolView) : Gate :=
  { asleep := v.asleep.val, signalled := v.signalled.val, starting := v.starting.val,
    unspawned := v.unspawned.val, looking := v.looking, closed := v.closed,
    surplus := v.surplus, full := v.full }

/-- A count is shown as it is, or as the largest one that fits. -/
theorem shown_spec (count : Std.Usize) :
    thread_pool.fork_join_decision.shown count ⦃ r => r.val = min count.val countMax ⦄ := by
  unfold thread_pool.fork_join_decision.shown thread_pool.fork_join_decision.COUNT_MAX countMax
  split <;> simp only [WP.spec_ok, UScalar.cast_val_eq] <;> scalar_tac

theorem flag_spec (set : Bool) (place : Std.U64) :
    thread_pool.fork_join_decision.flag set place
      ⦃ r => r.val = if set then place.val else 0 ⦄ := by
  unfold thread_pool.fork_join_decision.flag
  cases set <;> simp [WP.spec_ok]

/-- `calls_for_worker` is `callsForWorker` for every view and every number of tasks. -/
theorem calls_for_worker_spec (view : thread_pool.fork_join_decision.PoolView)
    (waiting : Std.Usize) :
    thread_pool.fork_join_decision.calls_for_worker view waiting
      ⦃ b => b = callsForWorker (gateOf view) waiting.val ⦄ := by
  unfold thread_pool.fork_join_decision.calls_for_worker callsForWorker gateOf
  by_cases hl : view.looking = true
  · simp [hl, WP.spec_ok]
  · simp only [hl, Bool.false_eq_true, ite_false]
    step with wakes_peer_spec as ⟨w, hw⟩
    by_cases h : w = true
    · simp_all [WP.spec_ok]
    · simp only [h, Bool.false_eq_true, ite_false]
      apply WP.spec_mono (spawns_worker_spec waiting view.asleep view.signalled view.starting view.unspawned)
      intro r hr
      simp_all

/-- A worker that has served `served` takes a peer after it before one up to it, and the lower one first. -/
theorem turn_of_spec (peer served : Std.Usize) :
    thread_pool.fork_join_decision.turn_of peer served
      ⦃ t => t.1 = decide (peer.val ≤ served.val) ∧ t.2 = peer ⦄ := by
  unfold thread_pool.fork_join_decision.turn_of
  simp [WP.spec_ok]

/-- That order is the one in which the slots `0` to `last` come round after `served`. -/
theorem the_turn_goes_round (last served a b : Nat) (hs : served ≤ last) (ha : a ≤ last)
    (hb : b ≤ last) :
    slotsBefore last served a < slotsBefore last served b ↔
      (served < a ∧ b ≤ served) ∨ ((a ≤ served ↔ b ≤ served) ∧ a < b) := by
  unfold slotsBefore
  split <;> split <;> scalar_tac

/-! ### No foreign task waits behind more than `cap` local claims -/

/-- While foreign work waits, a worker that made `cap` local claims in a row
claims foreign work next. -/
theorem foreign_work_is_claimed_at_the_cap (own foreign streak : Nat)
    (waits : foreign > 0) (full : streak ≥ cap) :
    prefersLocal own foreign streak = false := by
  have h1 : ¬ foreign = 0 := Nat.ne_of_gt waits
  have h2 : ¬ streak < cap := Nat.not_lt.mpr full
  simp [prefersLocal, h1, h2]

/-- What one claim keeps: the passed-over claims never exceed the streak, and
the streak never exceeds the cap. -/
def Kept (c : Counters) : Prop := c.bypassed ≤ c.streak ∧ c.streak ≤ cap

theorem claim_keeps (c : Counters) (q : Claim) (h : Kept c) : Kept (claim c q) := by
  obtain ⟨hb, hs⟩ := h
  by_cases hl : prefersLocal q.own q.foreign c.streak = true
  · by_cases hf : q.foreign > 0
    · have hlt : c.streak < cap := by
        apply Nat.lt_of_not_ge
        intro hge
        rw [foreign_work_is_claimed_at_the_cap q.own q.foreign c.streak hf hge] at hl
        exact Bool.noConfusion hl
      simp only [Kept, claim, hl, nextStreak, hlt, hf, decide_true, Bool.and_self, ite_true,
        Bool.true_eq_false, ite_false]
      exact ⟨Nat.succ_le_succ hb, hlt⟩
    · simp only [Kept, claim, hl, hf, decide_false, Bool.and_false, Bool.false_eq_true, ite_false,
        Nat.zero_le, true_and, nextStreak, Bool.true_eq_false]
      by_cases hlt : c.streak < cap
      · simp only [hlt, ite_true]; exact hlt
      · simp only [hlt, ite_false]; exact Nat.le_refl cap
  · have hl' : prefersLocal q.own q.foreign c.streak = false := Bool.eq_false_iff.mpr hl
    simp [Kept, claim, hl', nextStreak]

/-- `boundedWait` holds after every sequence of claims, whatever the queues
hold at each of them: foreign work waits behind at most `cap` local claims. -/
theorem bounded_wait (claims : List Claim) :
    BoundedWait (claims.foldl claim ⟨0, 0⟩) := by
  have h : ∀ (qs : List Claim) (c : Counters), Kept c → Kept (qs.foldl claim c) := by
    intro qs
    induction qs with
    | nil => intro c hc; exact hc
    | cons q qs ih => intro c hc; exact ih (claim c q) (claim_keeps c q hc)
  have k := h claims ⟨0, 0⟩ ⟨Nat.le_refl 0, Nat.zero_le cap⟩
  exact Nat.le_trans k.1 k.2

/-! ### Signals and lazy worker lifecycle -/

/-- No signal is spare: a submission signals only when a worker sleeps, and only
when fewer signals are under way than tasks wait. -/
theorem a_signal_has_a_sleeper_and_a_task (pending asleep signalled : Nat)
    (wakes : wakesPeer pending asleep signalled = true) :
    asleep > 0 ∧ signalled + 1 ≤ pending := by
  simpa [wakesPeer] using wakes

/-- No lazy spawn is spare: a submission spawns only when no worker sleeps,
an unspawned slot exists, and fewer signals plus starting threads are under way
than tasks wait. -/
theorem a_spawn_needs_no_sleeper_and_has_a_task (pending asleep signalled starting unspawned : Nat)
    (spawns : spawnsWorker pending asleep signalled starting unspawned = true) :
    asleep = 0 ∧ unspawned > 0 ∧ signalled + starting + 1 ≤ pending := by
  simp only [spawnsWorker, Bool.and_eq_true, decide_eq_true_eq] at spawns
  obtain ⟨⟨ha, hu⟩, hlt⟩ := spawns
  exact ⟨ha, hu, hlt⟩

theorem enqueue_keeps (workers : Nat) (p : Pool) (h : Sound workers p) :
    Sound workers (enqueue p) := by
  obtain ⟨hw, ht, hs, hsl, hv⟩ := h
  unfold enqueue
  split
  · rename_i wakes
    obtain ⟨ha, hp⟩ := a_signal_has_a_sleeper_and_a_task _ _ _ wakes
    constructor <;> simp only at * <;> scalar_tac
  · rename_i no_wake
    split
    · rename_i spawns
      obtain ⟨ha, hg, hp⟩ := a_spawn_needs_no_sleeper_and_has_a_task _ _ _ _ _ spawns
      constructor <;> simp only at * <;> scalar_tac
    · rename_i no_spawn
      have hsl' : p.asleep = 0 ∨ p.pending + 1 ≤ p.signalled := by
        simp only [wakesPeer, Bool.and_eq_true, decide_eq_true_eq, not_and] at no_wake
        by_cases ha : p.asleep = 0
        · exact Or.inl ha
        · exact Or.inr (Nat.le_of_not_lt (no_wake (Nat.pos_of_ne_zero ha)))
      have hv' : (p.asleep = 0 ∧ p.gone = 0) ∨ p.pending + 1 ≤ p.signalled + p.starting := by
        cases hsl' with
        | inr hle => exact Or.inr (Nat.le_trans hle (Nat.le_add_right _ _))
        | inl ha =>
          simp only [spawnsWorker, Bool.and_eq_true, decide_eq_true_eq, not_and] at no_spawn
          by_cases hg : p.gone = 0
          · exact Or.inl ⟨ha, hg⟩
          · exact Or.inr (Nat.le_of_not_lt (no_spawn ⟨ha, Nat.pos_of_ne_zero hg⟩))
      exact ⟨hw, ht, hs, hsl', hv'⟩

/-- A notification that finds nobody blocked is not missed: every thread is on
its way already. -/
theorem notify_keeps (workers : Nat) (p : Pool) (h : Sound workers p) (u : p.unsent > 0) :
    Sound workers (notifyOne { p with unsent := p.unsent - 1 }) := by
  obtain ⟨hw, ht, hs, hsl, hv⟩ := h
  unfold notifyOne
  split <;> rename_i hb <;> constructor <;> simp only at * <;> scalar_tac

theorem step_keeps (workers : Nat) (p q : Pool) (h : Sound workers p) (s : Step p q) :
    Sound workers q := by
  cases s
  case submits => exact enqueue_keeps workers p h
  case notifies u => exact notify_keeps workers p h u
  all_goals
    obtain ⟨hw, ht, hs, hsl, hv⟩ := h
    constructor <;> simp only at * <;> scalar_tac

/-- Every state a pool of any size reaches is sound. -/
theorem reachable_is_sound (workers : Nat) (p : Pool) (h : Reachable workers p) :
    Sound workers p := by
  induction h with
  | start => exact ⟨by simp, by simp, Nat.le_refl 0, Or.inl rfl, Or.inr (Nat.zero_le _)⟩
  | step _ s ih => exact step_keeps workers _ _ ih s

/-- In every state a pool reaches while a task waits, a worker runs, a lazily
spawned worker is starting, or a signal has a notified thread or a notification
still to be sent. The pool is never all asleep or gone beside work. This does
not say that the task runs in the end: a callback that never returns also counts
as a running worker. -/
theorem waiting_work_has_a_worker (workers : Nat) (p : Pool) (some_workers : workers > 0)
    (h : Reachable workers p) (waits : p.pending > 0) :
    p.running > 0 ∨ p.starting > 0 ∨ (p.signalled > 0 ∧ p.notified + p.unsent > 0) := by
  obtain ⟨hw, ht, hs, hsl, hv⟩ := reachable_is_sound workers p h
  by_cases hr : p.running > 0
  · exact Or.inl hr
  · by_cases hst : p.starting > 0
    · exact Or.inr (Or.inl hst)
    · exact Or.inr (Or.inr (by constructor <;> scalar_tac))

/-- In every state a pool reaches while a worker sleeps without a signal, each
waiting task has a notified thread or a notification still to be sent. -/
theorem each_waiting_task_has_a_notification (workers : Nat) (p : Pool)
    (h : Reachable workers p) (sleeps : p.asleep > 0) :
    p.pending ≤ p.notified + p.unsent := by
  obtain ⟨hw, ht, hs, hsl, hv⟩ := reachable_is_sound workers p h
  scalar_tac

/-- In every state a pool reaches while any worker sleeps or is unspawned, each
waiting task has a notified thread, an unsent notification, or a starting thread. -/
theorem each_waiting_task_has_a_worker_on_its_way (workers : Nat) (p : Pool)
    (h : Reachable workers p) (idle : p.asleep > 0 ∨ p.gone > 0) :
    p.pending ≤ p.notified + p.unsent + p.starting := by
  obtain ⟨hw, ht, hs, hsl, hv⟩ := reachable_is_sound workers p h
  cases idle <;> scalar_tac

/-- A claim never has to wake anyone: in every state a pool reaches, the decision
asks for no signal. -/
theorem no_signal_is_owed (workers : Nat) (p : Pool) (h : Reachable workers p) :
    wakesPeer p.pending p.asleep p.signalled = false := by
  obtain ⟨hw, ht, hs, hsl, hv⟩ := reachable_is_sound workers p h
  cases hsl with
  | inl ha => simp [wakesPeer, ha]
  | inr hp => simp [wakesPeer, Nat.not_lt.mpr hp]

/-- A claim never has to lazily spawn a worker: in every state a pool reaches,
the decision asks for no spawn. -/
theorem no_spawn_is_owed (workers : Nat) (p : Pool) (h : Reachable workers p) :
    spawnsWorker p.pending p.asleep p.signalled p.starting p.gone = false := by
  obtain ⟨hw, ht, hs, hsl, hv⟩ := reachable_is_sound workers p h
  cases hv with
  | inl h0 => simp [spawnsWorker, h0.2]
  | inr hp => simp [spawnsWorker, Nat.not_lt.mpr hp]

end ForkJoinDecision.Proofs
