import ForkJoinDecision.Generated
import ForkJoinDecision.Spec

/-! Refinement and starvation proofs for
`crates/actor/adaptor-std/src/thread_pool/fork_join_decision.rs` (#118).

Source of specification (Quint):
`crates/actor/adaptor-std/specs/std_fork_join_executor.qnt`
(`wakesPeer`, `prefersLocal`, `nextStreak`, `boundedWait`, `workVisible`,
`noSpareSignal`). -/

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

/-! ### Signals -/

/-- No signal is spare: a submission signals only when a worker sleeps, and only
when fewer signals are under way than tasks wait. -/
theorem a_signal_has_a_sleeper_and_a_task (pending asleep signalled : Nat)
    (wakes : wakesPeer pending asleep signalled = true) :
    asleep > 0 ∧ signalled + 1 ≤ pending := by
  simpa [wakesPeer] using wakes

theorem enqueue_keeps (workers : Nat) (p : Pool) (h : Sound workers p) :
    Sound workers (enqueue p) := by
  obtain ⟨hw, ht, hs, hv⟩ := h
  unfold enqueue
  split
  · rename_i wakes
    obtain ⟨ha, hp⟩ := a_signal_has_a_sleeper_and_a_task _ _ _ wakes
    constructor <;> simp only at * <;> scalar_tac
  · rename_i quiet
    have hq : p.asleep = 0 ∨ p.pending + 1 ≤ p.signalled := by
      simp only [wakesPeer, Bool.and_eq_true, decide_eq_true_eq, not_and] at quiet
      by_cases ha : p.asleep = 0
      · exact Or.inl ha
      · exact Or.inr (Nat.le_of_not_lt (quiet (Nat.pos_of_ne_zero ha)))
    exact ⟨hw, ht, hs, hq⟩

/-- A notification that finds nobody blocked is not missed: every thread is on
its way already. -/
theorem notify_keeps (workers : Nat) (p : Pool) (h : Sound workers p) (u : p.unsent > 0) :
    Sound workers (notifyOne { p with unsent := p.unsent - 1 }) := by
  obtain ⟨hw, ht, hs, hv⟩ := h
  unfold notifyOne
  split <;> rename_i hb <;> constructor <;> simp only at * <;> scalar_tac

theorem step_keeps (workers : Nat) (p q : Pool) (h : Sound workers p) (s : Step p q) :
    Sound workers q := by
  cases s
  case submits => exact enqueue_keeps workers p h
  case notifies u => exact notify_keeps workers p h u
  all_goals
    obtain ⟨hw, ht, hs, hv⟩ := h
    constructor <;> simp only at * <;> scalar_tac

/-- Every state a pool of any size reaches is sound. -/
theorem reachable_is_sound (workers : Nat) (p : Pool) (h : Reachable workers p) :
    Sound workers p := by
  induction h with
  | start => exact ⟨by simp, by simp, Nat.le_refl 0, Or.inl rfl⟩
  | step _ s ih => exact step_keeps workers _ _ ih s

/-- In every state a pool reaches while a task waits, a worker runs, or a signal
has a notified thread or a notification still to be sent. The pool is never all
asleep beside work. This does not say that the task runs in the end: a callback
that never returns also counts as a running worker. -/
theorem waiting_work_has_a_worker (workers : Nat) (p : Pool) (some_workers : workers > 0)
    (h : Reachable workers p) (waits : p.pending > 0) :
    p.running > 0 ∨ (p.signalled > 0 ∧ p.notified + p.unsent > 0) := by
  obtain ⟨hw, ht, hs, hv⟩ := reachable_is_sound workers p h
  by_cases hr : p.running > 0
  · exact Or.inl hr
  · exact Or.inr (by constructor <;> scalar_tac)

/-- In every state a pool reaches while a worker sleeps without a signal, each
waiting task has a notified thread or a notification still to be sent. -/
theorem each_waiting_task_has_a_notification (workers : Nat) (p : Pool)
    (h : Reachable workers p) (sleeps : p.asleep > 0) :
    p.pending ≤ p.notified + p.unsent := by
  obtain ⟨hw, ht, hs, hv⟩ := reachable_is_sound workers p h
  scalar_tac

/-- A claim never has to wake anyone: in every state a pool reaches, the decision
asks for no signal. -/
theorem no_signal_is_owed (workers : Nat) (p : Pool) (h : Reachable workers p) :
    wakesPeer p.pending p.asleep p.signalled = false := by
  obtain ⟨hw, ht, hs, hv⟩ := reachable_is_sound workers p h
  cases hv with
  | inl ha => simp [wakesPeer, ha]
  | inr hp => simp [wakesPeer, Nat.not_lt.mpr hp]

end ForkJoinDecision.Proofs
