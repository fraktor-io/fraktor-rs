import ForkJoinDecision.Generated
import ForkJoinDecision.Spec

/-! Refinement and starvation proofs for
`crates/actor/adaptor-std/src/thread_pool/fork_join_decision.rs` (#118).

Source of specification (Quint):
`crates/actor/adaptor-std/specs/std_fork_join_executor.qnt`
(`wakesPeer`, `prefersLocal`, `nextStreak`, `boundedWait`, `coalesced`). -/

namespace ForkJoinDecision.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_adaptor_std
open ForkJoinDecision.Spec

/-- `wakes_peer` refines `wakesPeer`. -/
theorem wakes_peer_spec (pending asleep signalled : Std.Usize) :
    thread_pool.fork_join_decision.wakes_peer pending asleep signalled
      ⦃ r => r = wakesPeer pending.val asleep.val signalled.val ⦄ := by
  unfold thread_pool.fork_join_decision.wakes_peer wakesPeer
  split
  · rename_i hp
    have hp' : pending.val > 0 := by scalar_tac
    split
    · rename_i ha
      have ha' : asleep.val > 0 := by scalar_tac
      by_cases hs : signalled.val = 0
      · have : signalled = 0#usize := by scalar_tac
        simp [WP.spec_ok, hp', ha', this]
      · have : ¬ signalled = 0#usize := by scalar_tac
        simp [WP.spec_ok, hs, this]
    · rename_i ha
      have ha' : ¬ asleep.val > 0 := by scalar_tac
      simp [WP.spec_ok, ha']
  · rename_i hp
    have hp' : ¬ pending.val > 0 := by scalar_tac
    simp [WP.spec_ok, hp']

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

/-- `coalesced`: a decision to signal keeps at most one signal under way. -/
theorem signals_stay_coalesced (pending asleep signalled : Nat) (h : signalled ≤ 1) :
    (if wakesPeer pending asleep signalled then signalled + 1 else signalled) ≤ 1 := by
  by_cases hs : signalled = 0
  · subst hs
    split
    · exact Nat.le_refl 1
    · exact Nat.zero_le 1
  · simpa [wakesPeer, hs] using h

/-- `workVisible`: after the decision, waiting work beside a sleeping worker
has a signal under way. -/
theorem no_task_waits_beside_a_sleeper (pending asleep signalled : Nat)
    (waits : pending > 0) (sleeps : asleep > 0) :
    (if wakesPeer pending asleep signalled then signalled + 1 else signalled) > 0 := by
  by_cases hs : signalled = 0
  · simp [wakesPeer, waits, sleeps, hs]
  · simpa [wakesPeer, hs] using Nat.pos_of_ne_zero hs

end ForkJoinDecision.Proofs
