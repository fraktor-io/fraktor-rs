/-
Proofs about `CallingThreadQueueVisits`
(`crates/actor/kernel-domain/src/executor/calling_thread_queue_visits.rs`, #2882) against the Spec
translated from `crates/actor/kernel/specs/impl/calling_thread_queue_reclaim_impl.qnt`:

| `.qnt` | theorem |
|---|---|
| `initial` | `none_is_unvisited` |
| `enter`, `leave` | `number_after_spec`, `enter_counts_one_more`, `leave_counts_one_less` |
| `left` with a count of zero | `leave_on_a_count_of_zero_changes_nothing` |
| guard of `startSweep` | `may_sweep_iff`, `an_unended_visit_keeps_the_queue` |
| guard of `finish` | `may_forget_iff`, `a_visit_since_the_note_keeps_the_queue` |
| `forgotLive` stays false | `a_live_context_keeps_its_queue`, `a_host_that_cannot_tell_keeps_every_queue` |
| `keptUnused` stays false | `the_drained_queue_of_a_departed_context_goes` |
| `startsSweep` of `calling_thread_queue_sweep_impl.qnt` | `starts_sweep_iff`, `no_sweep_until_as_many_new_queues_as_the_last_one_left` |
| `isPaidFor`, `doesNotPileUp` of its contract | `each_registration_pays_for_two_looks`, `a_sweep_starts_before_the_queues_have_more_than_doubled` |

Every statement holds for all values of both counters, the largest ones included.
-/
import CallingThreadQueueVisits.Funs
import CallingThreadQueueVisits.Spec

namespace CallingThreadQueueVisits.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_kernel_domain CallingThreadQueueVisits.Spec

abbrev Visits := executor.calling_thread_queue_visits.CallingThreadQueueVisits

private theorem u64_saturating_add_val (x y : U64) :
    (core.num.U64.saturating_add x y).val = min U64.max (x.val + y.val) := by
  have hm : UScalar.max UScalarTy.U64 = U64.max := by simp [U64.max_eq]
  have hb : U64.max < 2 ^ 64 := by simp [U64.max_eq]
  simp only [UScalar.val, core.num.U64.saturating_add, UScalar.saturating_add, BitVec.toNat_ofNat]
  rw [hm]
  exact Nat.mod_eq_of_lt (Nat.lt_of_le_of_lt (Nat.min_le_left _ _) hb)

private theorem usize_saturating_add_val (x y : Std.Usize) :
    (core.num.Usize.saturating_add x y).val = min Usize.max (x.val + y.val) := by
  have fits : min Usize.max (x.val + y.val) < 2 ^ UScalarTy.Usize.numBits :=
    Nat.lt_of_le_of_lt (Nat.min_le_left _ _) (by simp [Usize.max, Usize.numBits])
  simp only [core.num.Usize.saturating_add, UScalar.saturating_add, UScalar.max_USize_eq,
    UScalar.val, BitVec.toNat_ofNat]
  exact Nat.mod_eq_of_lt fits

/- Informal: `saturating_add 1` adds one below the largest value and stays there. -/
theorem number_after_spec (latest : U64) :
    executor.calling_thread_queue_visits.CallingThreadQueueVisits.number_after latest ⦃ n =>
      NumberAfter latest.val U64.max n.val ⦄ := by
  unfold executor.calling_thread_queue_visits.CallingThreadQueueVisits.number_after NumberAfter
  have h := u64_saturating_add_val latest 1#u64
  simp only [WP.spec_ok]
  constructor <;> intro _ <;> scalar_tac

/- Informal: both counters of `NONE` are zero. -/
theorem none_is_unvisited :
    Counts executor.calling_thread_queue_visits.CallingThreadQueueVisits.NONE.visitors.val Usize.max 0 ∧
    executor.calling_thread_queue_visits.CallingThreadQueueVisits.NONE.last_visit.val = 0 := by
  simp [Counts, global_simps]

/- Informal: `enter` adds one to an exact count, which may reach the largest value, and leaves a
stopped count there. It notes the number of the visit. -/
theorem enter_counts_one_more (v : Visits) (number : U64) (unended : Nat)
    (h : Counts v.visitors.val Usize.max unended) :
    executor.calling_thread_queue_visits.CallingThreadQueueVisits.enter v number ⦃ after =>
      Counts after.visitors.val Usize.max (unended + 1) ∧ after.last_visit = number ⦄ := by
  unfold executor.calling_thread_queue_visits.CallingThreadQueueVisits.enter
  have hadd := usize_saturating_add_val v.visitors 1#usize
  simp only [lift, bind_ok, WP.spec_ok, Counts] at *
  refine ⟨?_, trivial⟩
  scalar_tac

/- Informal: below the largest value `leave` takes one from an exact count; a stopped count stays. -/
theorem leave_counts_one_less (v : Visits) (unended : Nat)
    (h : Counts v.visitors.val Usize.max (unended + 1)) :
    executor.calling_thread_queue_visits.CallingThreadQueueVisits.leave v ⦃ after =>
      Counts after.visitors.val Usize.max unended ∧ after.last_visit = v.last_visit ⦄ := by
  unfold executor.calling_thread_queue_visits.CallingThreadQueueVisits.leave
  simp only [Counts] at *
  split
  · simp only [WP.spec_ok]
    scalar_tac
  · split
    · simp only [WP.spec_ok]
      scalar_tac
    · step as ⟨left, hleft⟩
      scalar_tac

/- Informal: `leave` tests for zero first, and gives the visits back as they are. -/
theorem leave_on_a_count_of_zero_changes_nothing (v : Visits) (hzero : v.visitors.val = 0) :
    executor.calling_thread_queue_visits.CallingThreadQueueVisits.leave v = ok v := by
  have hvisitors : v.visitors = 0#usize := UScalar.eq_of_val_eq (by simpa using hzero)
  unfold executor.calling_thread_queue_visits.CallingThreadQueueVisits.leave
  simp only [hvisitors, ↓reduceIte]

/- Informal: only `Some(false)` reaches the comparison of the count with zero. -/
theorem may_sweep_iff (v : Visits) (isLive : Option Bool) :
    ∃ b, executor.calling_thread_queue_visits.CallingThreadQueueVisits.may_sweep v isLive = ok b ∧
      (b = true ↔ MaySweep isLive v.visitors.val) := by
  unfold executor.calling_thread_queue_visits.CallingThreadQueueVisits.may_sweep MaySweep
  rcases isLive with _ | _ | _
  · exact ⟨_, rfl, by simp⟩
  · exact ⟨_, rfl, by simp; scalar_tac⟩
  · exact ⟨_, rfl, by simp⟩

/- Informal: unfold the verdict of the sweep, then compare the two numbers as naturals. -/
theorem may_forget_iff (v noted : Visits) (isLive : Option Bool) (isDrained : Bool) :
    ∃ b, executor.calling_thread_queue_visits.CallingThreadQueueVisits.may_forget v noted isLive isDrained
        = ok b ∧
      (b = true ↔
        MayForget isLive v.visitors.val v.last_visit.val noted.last_visit.val U64.max isDrained) := by
  obtain ⟨sweeps, hsweeps, hiff⟩ := may_sweep_iff v isLive
  unfold executor.calling_thread_queue_visits.CallingThreadQueueVisits.may_forget MayForget
  rw [hsweeps, ← hiff]
  have hsame : v.last_visit = noted.last_visit ↔ v.last_visit.val = noted.last_visit.val :=
    ⟨fun h => by rw [h], fun h => UScalar.eq_of_val_eq h⟩
  have hlast : noted.last_visit ≠ core.num.U64.MAX ↔ noted.last_visit.val < U64.max := by
    have hmax : core.num.U64.MAX.val = U64.max := by
      simp [core.num.U64.MAX, U64.rMax, U64.max, U64.numBits, UScalarTy.numBits]
    have hle : noted.last_visit.val ≤ U64.max := by scalar_tac
    constructor
    · intro hne
      exact Nat.lt_of_le_of_ne hle fun h => hne (UScalar.eq_of_val_eq (by rw [h, hmax]))
    · intro hlt h
      rw [h, hmax] at hlt
      exact Nat.lt_irrefl _ hlt
  cases sweeps <;> cases isDrained <;> simp only [bind_ok, Bool.false_eq_true, ite_true, ite_false]
  · exact ⟨_, rfl, by simp⟩
  · exact ⟨_, rfl, by simp⟩
  · exact ⟨_, rfl, by simp⟩
  · split
    · rename_i heq
      exact ⟨_, rfl, by simp only [bne_iff_ne, hlast, hsame.mp heq, true_and]⟩
    · rename_i hne
      exact ⟨_, rfl, by simp only [Bool.false_eq_true, false_iff, not_and]; exact fun _ _ h => absurd (hsame.mpr h) hne⟩

/- Informal: a count of at least one unended visit is not zero, whether it is exact or has stopped. -/
theorem an_unended_visit_keeps_the_queue (v : Visits) (isLive : Option Bool) (unended : Nat)
    (h : Counts v.visitors.val Usize.max (unended + 1)) :
    executor.calling_thread_queue_visits.CallingThreadQueueVisits.may_sweep v isLive = ok false := by
  obtain ⟨b, hb, hiff⟩ := may_sweep_iff v isLive
  cases b
  · exact hb
  · have hzero := (hiff.mp rfl).2
    simp only [Counts] at h
    scalar_tac

/- Informal: a live context fails the first condition of the verdict. -/
theorem a_live_context_keeps_its_queue (v noted : Visits) (isDrained : Bool) :
    executor.calling_thread_queue_visits.CallingThreadQueueVisits.may_forget v noted (some true) isDrained
      = ok false := by
  obtain ⟨b, hb, hiff⟩ := may_forget_iff v noted (some true) isDrained
  cases b
  · exact hb
  · simp [MayForget, MaySweep] at hiff

/- Informal: so does a context of which the host knows nothing. -/
theorem a_host_that_cannot_tell_keeps_every_queue (v noted : Visits) (isDrained : Bool) :
    executor.calling_thread_queue_visits.CallingThreadQueueVisits.may_forget v noted none isDrained
      = ok false := by
  obtain ⟨b, hb, hiff⟩ := may_forget_iff v noted none isDrained
  cases b
  · exact hb
  · simp [MayForget, MaySweep] at hiff

/- Informal: the visit after the note has a larger number, or the largest one, which the verdict
refuses. Later visits only raise it. -/
theorem a_visit_since_the_note_keeps_the_queue (v noted : Visits) (latest : U64)
    (hnoted : noted.last_visit.val ≤ latest.val) (isLive : Option Bool) (isDrained : Bool) :
    ∃ n, executor.calling_thread_queue_visits.CallingThreadQueueVisits.number_after latest = ok n ∧
      (n.val ≤ v.last_visit.val →
        executor.calling_thread_queue_visits.CallingThreadQueueVisits.may_forget v noted isLive isDrained
          = ok false) := by
  have hafter := number_after_spec latest
  unfold executor.calling_thread_queue_visits.CallingThreadQueueVisits.number_after at *
  simp only [WP.spec_ok] at hafter
  refine ⟨_, rfl, fun hvisited => ?_⟩
  obtain ⟨b, hb, hiff⟩ := may_forget_iff v noted isLive isDrained
  cases b
  · exact hb
  · obtain ⟨_, _, hsame, hlast⟩ := hiff.mp rfl
    simp only [NumberAfter] at hafter
    scalar_tac

/- Informal: with every condition met, the verdict is `true`, so such a queue does not stay. -/
theorem the_drained_queue_of_a_departed_context_goes (v : Visits)
    (hunvisited : v.visitors.val = 0) (hnumber : v.last_visit.val < U64.max) :
    executor.calling_thread_queue_visits.CallingThreadQueueVisits.may_forget v v (some false) true
      = ok true := by
  obtain ⟨b, hb, hiff⟩ := may_forget_iff v v (some false) true
  have hall : b = true := hiff.mpr ⟨⟨rfl, hunvisited⟩, rfl, rfl, hnumber⟩
  rw [hb, hall]

/- Informal: `r - r / 2` is half of `r`, rounded up, so it is at most `n` exactly when `r ≤ 2 * n`.
The verdict multiplies nothing, so the largest numbers need no exception. -/
theorem starts_sweep_iff (registered newQueues : Usize) :
    executor.calling_thread_queue_visits.CallingThreadQueueVisits.starts_sweep registered newQueues
      ⦃ b => (b = true ↔ StartsSweep registered.val newQueues.val) ⦄ := by
  unfold executor.calling_thread_queue_visits.CallingThreadQueueVisits.starts_sweep StartsSweep
  simp only [global_simps]
  split
  · step as ⟨half, hhalf⟩
    step as ⟨rest, hrest⟩
    simp only [decide_eq_true_iff]
    constructor <;> intro <;> scalar_tac
  · simp only [WP.spec_ok, Bool.false_eq_true, false_iff, not_and]
    intro hge
    exact absurd hge (by scalar_tac)

/- Informal: a sweep left `kept` queues, and fewer have come since. Then the next registration
starts none, however large `kept` is. For `kept ≥ 2` this is the registration right after it. -/
theorem no_sweep_until_as_many_new_queues_as_the_last_one_left (registered newQueues : Usize)
    (kept : Nat) (hregistered : registered.val = kept + newQueues.val)
    (hfewer : newQueues.val < kept) :
    executor.calling_thread_queue_visits.CallingThreadQueueVisits.starts_sweep registered newQueues
      ⦃ b => b = false ⦄ := by
  apply WP.spec_mono (starts_sweep_iff registered newQueues)
  intro b hstarts
  cases b
  · rfl
  · have := (hstarts.mp rfl).2
    scalar_tac

/- Informal: below 16 the next sweep is at 16 at the latest. From 8 kept queues on, it starts when
as many new ones have come. -/
theorem a_sweep_starts_before_the_queues_have_more_than_doubled (kept : Nat) :
    ∃ newQueues, 0 < newQueues ∧ kept + newQueues ≤ max 16 (2 * kept) ∧
      StartsSweep (kept + newQueues) newQueues := by
  unfold StartsSweep
  by_cases hsmall : kept < 8
  · exact ⟨16 - kept, by scalar_tac, by scalar_tac, by scalar_tac, by scalar_tac⟩
  · exact ⟨kept, by scalar_tac, by scalar_tac, by scalar_tac, by scalar_tac⟩

/- Informal: the new queue brings two looks. A sweep looks at `registered` queues, and the verdict
says that twice the new ones cover them. So the cost of all sweeps follows the registrations,
whatever the live contexts and the short-lived ones do. -/
theorem each_registration_pays_for_two_looks (registered newQueues : Usize)
    (looks before registrations : Nat) (hnew : newQueues.val = before + 1)
    (hpaid : IsPaidFor looks before registrations) :
    executor.calling_thread_queue_visits.CallingThreadQueueVisits.starts_sweep registered newQueues
      ⦃ b => if b then IsPaidFor (looks + registered.val) 0 (registrations + 1)
        else IsPaidFor looks newQueues.val (registrations + 1) ⦄ := by
  apply WP.spec_mono (starts_sweep_iff registered newQueues)
  intro b hstarts
  unfold IsPaidFor at *
  cases b
  · simp only [Bool.false_eq_true, ite_false]
    scalar_tac
  · have := (hstarts.mp rfl).2
    simp only [ite_true]
    scalar_tac

end CallingThreadQueueVisits.Proofs
