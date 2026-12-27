import ForkJoinQueueChoice.Generated
import ForkJoinQueueChoice.Spec

/-! Proofs about `is_served_before`
(`crates/actor/kernel-domain/src/executor/fork_join_decision.rs`, #101) against
the Spec translated from
`crates/actor/adaptor-std/specs/impl/std_fork_join_handover_impl.qnt`
(`nextForeign`, `nextInTurn`).

Every theorem about the Rust function holds for all stamps, all slots, and all
values of `served`, `u64::MAX` and `usize::MAX` included. `scan` is the loop of
`TaskQueues::oldest_foreign`, written by hand around the extracted function. The
theorems about it hold for any number of queues in any order. -/

namespace ForkJoinQueueChoice.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_kernel_domain
open ForkJoinQueueChoice.Spec

/-- A queue as the Rust function takes it. -/
abbrev Head := Std.U64 × Option Std.Usize

def queueOf (head : Head) : Queue := ⟨head.1.val, head.2.map (·.val)⟩

/-! ### Two workers with equally old tasks -/

theorem turn_iff (p q served : Nat) :
    (p ≠ q ∧ nextInTurn [p, q] served = some p) ↔
      (served < p ∧ q ≤ served) ∨ ((p ≤ served ↔ q ≤ served) ∧ p < q) := by
  unfold nextInTurn
  by_cases hp : served < p <;> by_cases hq : served < q <;>
    simp [hp, hq, List.min?] <;> scalar_tac

/-- The slots `0` to `last` have their turn in the order in which they come
round after `served`. -/
theorem the_turn_goes_round (last served p q : Nat) (hs : served ≤ last) (hp : p ≤ last)
    (hq : q ≤ last) :
    slotsBefore last served p < slotsBefore last served q ↔
      p ≠ q ∧ nextInTurn [p, q] served = some p := by
  rw [turn_iff]
  unfold slotsBefore
  split <;> split <;> scalar_tac

/-! ### `is_served_before` -/

/-- `is_served_before` answers for every input, and as `ServedBefore` does. -/
theorem is_served_before_spec (candidate chosen : Head) (served : Std.Usize) :
    executor.fork_join_decision.is_served_before candidate chosen served
      ⦃ r => r = true ↔ ServedBefore served.val (queueOf candidate) (queueOf chosen) ⦄ := by
  obtain ⟨s, w⟩ := candidate
  obtain ⟨t, v⟩ := chosen
  unfold executor.fork_join_decision.is_served_before
  by_cases hst : s = t
  · subst hst
    cases w <;> cases v
    · simp [WP.spec_ok, ServedBefore, queueOf]
    · simp [WP.spec_ok, ServedBefore, queueOf]
    · simp [WP.spec_ok, ServedBefore, queueOf]
    · rename_i p q
      simp only [ServedBefore, queueOf, Option.map_some, turn_iff]
      have after_or_not (peer : Std.Usize) :
          (served.val < peer.val ∧ ¬ peer.val ≤ served.val) ∨
            (¬ served.val < peer.val ∧ peer.val ≤ served.val) := by scalar_tac
      rcases after_or_not p with ⟨p1, p2⟩ | ⟨p1, p2⟩ <;>
        rcases after_or_not q with ⟨q1, q2⟩ | ⟨q1, q2⟩ <;>
        simp [WP.spec_ok, executor.fork_join_decision.turn_of, p1, p2, q2]
  · have hne : s.val ≠ t.val := by scalar_tac
    simp [WP.spec_ok, ServedBefore, queueOf, hne]

private theorem the_answer (candidate chosen : Head) (served : Std.Usize) :
    ∃ b, executor.fork_join_decision.is_served_before candidate chosen served = ok b ∧
      (b = true ↔ ServedBefore served.val (queueOf candidate) (queueOf chosen)) := by
  have total : ∃ b, executor.fork_join_decision.is_served_before candidate chosen served = ok b := by
    obtain ⟨s, w⟩ := candidate
    obtain ⟨t, v⟩ := chosen
    by_cases hst : s = t
    · cases w <;> cases v <;>
        simp [executor.fork_join_decision.is_served_before,
          executor.fork_join_decision.turn_of, hst]
      split <;> simp <;> scalar_tac
    · have hne : s.val ≠ t.val := by scalar_tac
      simp [executor.fork_join_decision.is_served_before, hne]
  obtain ⟨b, hb⟩ := total
  have spec := is_served_before_spec candidate chosen served
  rw [hb, WP.spec_ok] at spec
  exact ⟨b, hb, spec⟩

/-! ### `ServedBefore` orders the queues -/

/-- Of two different queues one is served before the other. -/
theorem one_of_two_queues_is_first (served : Nat) (a b : Queue) (h : a ≠ b) :
    ServedBefore served a b ∨ ServedBefore served b a := by
  obtain ⟨s, w⟩ := a
  obtain ⟨t, v⟩ := b
  cases w <;> cases v <;> simp_all only [ServedBefore, turn_iff, ne_eq, Queue.mk.injEq,
    Option.some.injEq, reduceCtorEq, and_true, and_false, or_false, not_false_eq_true] <;> scalar_tac

theorem not_both_first (served : Nat) (a b : Queue) (h : ServedBefore served a b) :
    ¬ ServedBefore served b a := by
  obtain ⟨s, w⟩ := a
  obtain ⟨t, v⟩ := b
  cases w <;> cases v <;> simp_all only [ServedBefore, turn_iff, and_true, and_false,
    or_false] <;> scalar_tac

theorem first_of_three (served : Nat) (a b c : Queue) (hab : ServedBefore served a b)
    (hbc : ServedBefore served b c) : ServedBefore served a c := by
  obtain ⟨s, w⟩ := a
  obtain ⟨t, v⟩ := b
  obtain ⟨u, x⟩ := c
  cases w <;> cases v <;> cases x <;> simp_all only [ServedBefore, turn_iff, and_true,
    and_false, or_false] <;> scalar_tac

/-! ### The scan over all queues -/

/-- The loop of `TaskQueues::oldest_foreign`: `chosen` starts as the outside
queue, and a lane takes its place when it is served before it. -/
def scan (served : Std.Usize) (chosen : Head) : List Head → Result Head
  | [] => ok chosen
  | lane :: rest => do
    let first ← executor.fork_join_decision.is_served_before lane chosen served
    if first then scan served lane rest else scan served chosen rest

/-- The scan ends with one of the queues, and no queue is served before it. -/
theorem no_queue_is_served_before_the_choice (served : Std.Usize) (lanes : List Head)
    (outside : Head) :
    ∃ r, scan served outside lanes = ok r ∧ r ∈ outside :: lanes ∧
      ∀ q ∈ outside :: lanes, ¬ ServedBefore served.val (queueOf q) (queueOf r) := by
  induction lanes generalizing outside with
  | nil =>
    refine ⟨outside, rfl, by simp, ?_⟩
    intro q hq h
    simp only [List.mem_singleton] at hq
    subst hq
    exact not_both_first _ _ _ h h
  | cons lane rest ih =>
    obtain ⟨b, hb, spec⟩ := the_answer lane outside served
    cases b with
    | true =>
      have first := spec.mp rfl
      obtain ⟨r, hr, mem, least⟩ := ih lane
      refine ⟨r, by simp [scan, hb, hr], List.mem_cons_of_mem _ mem, ?_⟩
      intro q hq h
      rcases List.mem_cons.mp hq with rfl | hq
      · exact least lane (by simp) (first_of_three _ _ _ _ first h)
      · exact least q hq h
    | false =>
      have later : ¬ ServedBefore served.val (queueOf lane) (queueOf outside) :=
        fun h => Bool.noConfusion (spec.mpr h)
      obtain ⟨r, hr, mem, least⟩ := ih outside
      refine ⟨r, by simp [scan, hb, hr], ?_, ?_⟩
      · rcases List.mem_cons.mp mem with h | h
        · simp [h]
        · simp [h]
      · intro q hq h
        rcases List.mem_cons.mp hq with rfl | hq
        · exact least _ (by simp) h
        rcases List.mem_cons.mp hq with rfl | hq
        · by_cases same : queueOf q = queueOf outside
          · exact least outside (by simp) (same ▸ h)
          · rcases one_of_two_queues_is_first served.val _ _ same with g | g
            · exact later g
            · exact least outside (by simp) (first_of_three _ _ _ _ g h)
        · exact least q (by simp [hq]) h

/-- No queue starts with an older task than the chosen one. -/
theorem the_choice_has_the_smallest_stamp (served : Std.Usize) (lanes : List Head)
    (outside : Head) :
    ∃ r, scan served outside lanes = ok r ∧ ∀ q ∈ outside :: lanes, r.1.val ≤ q.1.val := by
  obtain ⟨r, hr, _, least⟩ := no_queue_is_served_before_the_choice served lanes outside
  exact ⟨r, hr, fun q hq => Nat.le_of_not_lt fun h => least q hq (Or.inl h)⟩

/-- The outside queue is chosen whenever no lane starts with an older task, so
also when the lanes start with equally old ones. Before a lane is chosen, its
task has to be older than that of the outside queue. An empty lane shows
`u64::MAX`, so it is never chosen. -/
theorem a_lane_is_chosen_only_for_an_older_task (served : Std.Usize) (lanes : List Head)
    (stamp : Std.U64) (owned : ∀ lane ∈ lanes, lane.2.isSome) :
    ∃ r, scan served (stamp, none) lanes = ok r ∧ (r = (stamp, none) ∨ r.1.val < stamp.val) := by
  obtain ⟨r, hr, mem, least⟩ := no_queue_is_served_before_the_choice served lanes (stamp, none)
  refine ⟨r, hr, ?_⟩
  rcases List.mem_cons.mp mem with h | h
  · exact Or.inl h
  · obtain ⟨peer, hp⟩ := Option.isSome_iff_exists.mp (owned r h)
    have notFirst := least (stamp, none) (by simp)
    simp only [ServedBefore, queueOf, hp, Option.map_none, Option.map_some, and_true] at notFirst
    exact Or.inr (by scalar_tac)

/-- Of the workers whose tasks are as old as the chosen one, the chosen worker is
the next in turn. -/
theorem the_chosen_worker_is_next_in_turn (served : Std.Usize) (lanes : List Head)
    (outside : Head) :
    ∃ r, scan served outside lanes = ok r ∧
      ∀ p q : Std.Usize, r.2 = some p → (r.1, some q) ∈ lanes → p ≠ q →
        nextInTurn [p.val, q.val] served.val = some p.val := by
  obtain ⟨r, hr, _, least⟩ := no_queue_is_served_before_the_choice served lanes outside
  refine ⟨r, hr, ?_⟩
  intro p q hp hq hne
  have notFirst := least _ (List.mem_cons_of_mem _ hq)
  have differ : queueOf (r.1, some q) ≠ queueOf r := by
    simp only [queueOf, hp, Option.map_some, ne_eq, Queue.mk.injEq, Option.some.injEq, true_and]
    scalar_tac
  rcases one_of_two_queues_is_first served.val _ _ differ with h | h
  · exact absurd h notFirst
  · simp only [ServedBefore, queueOf, hp, Option.map_some, Nat.lt_irrefl, false_or,
      true_and] at h
    exact h.2

end ForkJoinQueueChoice.Proofs
