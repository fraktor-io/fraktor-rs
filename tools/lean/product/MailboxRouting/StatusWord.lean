/-
Proofs about `MailboxStatusWord`
(`crates/actor/kernel-domain/src/dispatch/mailbox/mailbox_status_word.rs`, #2439), against the Spec
translated from `crates/actor/bundle/specs/mailbox_scheduling.qnt`:

| Quint spec | item | theorem |
|---|---|---|
| `mailbox_scheduling.qnt` | `initWith` | `status_new_refines` |
| `mailbox_scheduling.qnt` | `canBeScheduled` | `status_can_be_scheduled_refines` |
| `mailbox_scheduling.qnt` | what `canInvoke` asks of the status | `status_should_process_message_refines` |
| `mailbox_scheduling.qnt` | `fetchedOrIn` | `status_set_as_scheduled_won_refines`, `status_with_scheduled_refines` |
| `mailbox_scheduling.qnt` | `finishIdle` | `status_without_scheduled_refines` |
| `mailbox_scheduling.qnt` | `closeOutside`, `processSystem` with `Terminate` | `status_become_closed_won_refines`, `status_with_closed_refines` |
| `mailbox_scheduling.qnt` | `processSystem` with `Suspend` and `Resume`, `failInvoke` | `status_suspend_step_refines`, `status_resume_step_refines` |
| `mailbox_scheduling.qnt` | `atMostOneRunner`, `scheduledMatchesTheRun` | `status_word_gives_one_run_at_a_time` |
| `mailbox_scheduling.qnt` | `noInvokeAfterClose` | `status_word_stays_closed` |
| `MailboxStatusWord` | queries | `status_is_closed_refines`, `status_is_scheduled_refines`, `status_is_suspended_refines`, `status_suspend_count_refines` |

The word is `8 * suspends + 4 * unused + 2 * scheduled + closed`. The unused bit said until #2439
that a system message waits; the front of the list says it now, as in Pekko, and
`status_word_keeps_the_unused_bit_clear` proves that nothing sets the bit any more.

`MailboxStatus` makes each step with one atomic operation. The word of a mailbox is therefore the
new word after a list of steps, in the order in which the atomic cell took them, and a theorem about
every list of steps holds for every interleaving of the threads.
-/
import RestartHistory.Funs
import MailboxRouting.Spec
import MailboxRouting.WaitingRun

namespace MailboxRouting.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_kernel_domain
open MailboxRouting.Spec

abbrev StatusWord := dispatch.mailbox.mailbox_status_word.MailboxStatusWord

/-- What a word stands for. -/
def absStatus (w : StatusWord) : Status :=
  { closed := decide (w.val % 2 = 1)
    scheduled := decide (w.val / 2 % 2 = 1)
    unused := decide (w.val / 2 / 2 % 2 = 1)
    suspends := w.val / 2 / 2 / 2 }

/-! ## Bits as numbers -/

theorem and_not_two_mod (x : Nat) : (x &&& (2 ^ 32 - 3)) % 2 = x % 2 := by
  have h : (x &&& (2 ^ 32 - 3)) % 2 = 1 ↔ x % 2 = 1 := by simp [Nat.and_mod_two_eq_one]
  scalar_tac

theorem and_not_two_div (x : Nat) (h : x < 2 ^ 32) : (x &&& (2 ^ 32 - 3)) / 2 = 2 * (x / 2 / 2) := by
  rw [Nat.and_div_two, show (2 ^ 32 - 3) / 2 = 2 ^ 31 - 2 by decide]
  have hdiv : (x / 2 &&& (2 ^ 31 - 2)) / 2 = x / 2 / 2 := by
    rw [Nat.and_div_two, show (2 ^ 31 - 2) / 2 = 2 ^ 30 - 1 by decide, Nat.and_two_pow_sub_one_eq_mod]
    exact Nat.mod_eq_of_lt (by scalar_tac)
  have hmod : ¬ (x / 2 &&& (2 ^ 31 - 2)) % 2 = 1 := by simp [Nat.and_mod_two_eq_one]
  scalar_tac

theorem word_ne_zero (i : Std.U32) : (i != 0#u32) = decide (i.val ≠ 0) := by
  by_cases h : i = 0#u32
  · simp [h]
  · have hval : i.val ≠ 0 := fun hz => h (UScalar.eq_of_val_eq (by simpa using hz))
    simp [h, hval]

theorem word_eq_zero (i : Std.U32) : decide (i = 0#u32) = decide (i.val = 0) := by
  by_cases h : i = 0#u32
  · simp [h]
  · have hval : i.val ≠ 0 := fun hz => h (UScalar.eq_of_val_eq (by simpa using hz))
    simp [h, hval]

/-! ## Queries -/

/- Informal: bit 0 tells whether the mailbox is closed. -/
theorem status_is_closed_refines (w : StatusWord) :
    dispatch.mailbox.mailbox_status_word.MailboxStatusWord.is_closed w = ok (absStatus w).closed := by
  unfold dispatch.mailbox.mailbox_status_word.MailboxStatusWord.is_closed absStatus
  simp only [global_simps, lift, bind_ok, word_ne_zero]
  have hbit : (w &&& 1#u32).val = w.val % 2 := by simp [UScalar.val_and, Nat.and_one_is_mod]
  rw [hbit]
  simp

/- Informal: bit 1 tells whether a run is reserved. -/
theorem status_is_scheduled_refines (w : StatusWord) :
    dispatch.mailbox.mailbox_status_word.MailboxStatusWord.is_scheduled w = ok (absStatus w).scheduled := by
  unfold dispatch.mailbox.mailbox_status_word.MailboxStatusWord.is_scheduled absStatus
  simp only [global_simps, lift, bind_ok, word_ne_zero]
  have hbit : (w &&& 2#u32).val = 2 * (w.val / 2 % 2) := by simp [UScalar.val_and, and_two_eq]
  rw [hbit]
  simp

/- Informal: a mailbox is suspended while its count is above zero. -/
theorem status_is_suspended_refines (w : StatusWord) :
    dispatch.mailbox.mailbox_status_word.MailboxStatusWord.is_suspended w
      = ok (decide ((absStatus w).suspends ≠ 0)) := by
  unfold dispatch.mailbox.mailbox_status_word.MailboxStatusWord.is_suspended absStatus
  simp only [global_simps]
  congr 1
  apply decide_eq_decide.mpr
  constructor <;> intro h <;> scalar_tac

/- Informal: the bits from 3 up are the count of suspends. -/
theorem status_suspend_count_refines (w : StatusWord) :
    dispatch.mailbox.mailbox_status_word.MailboxStatusWord.suspend_count w
      ⦃ n => n.val = (absStatus w).suspends ⦄ := by
  unfold dispatch.mailbox.mailbox_status_word.MailboxStatusWord.suspend_count absStatus
  simp only [global_simps]
  step as ⟨n, hn⟩
  rw [hn]
  scalar_tac

/- Informal: a run takes a normal message only while every bit but the scheduled one is clear. -/
theorem status_should_process_message_refines (w : StatusWord) :
    dispatch.mailbox.mailbox_status_word.MailboxStatusWord.should_process_message w
      = ok (absStatus w).takesMessages := by
  unfold dispatch.mailbox.mailbox_status_word.MailboxStatusWord.should_process_message absStatus
    Status.takesMessages
  simp only [global_simps, lift, bind_ok, word_eq_zero]
  have hnot : (~~~ 2#u32 : Std.U32).val = 2 ^ 32 - 3 := by decide
  have hbits : (w &&& ~~~ 2#u32).val = w.val % 2 + 2 * (2 * (w.val / 2 / 2)) := by
    rw [UScalar.val_and, hnot]
    have hmod := and_not_two_mod w.val
    have hdiv := and_not_two_div w.val (by scalar_tac)
    scalar_tac
  rw [hbits]
  by_cases hclosed : w.val % 2 = 1 <;> by_cases hunused : w.val / 2 / 2 % 2 = 1 <;>
    by_cases hcount : w.val / 2 / 2 / 2 = 0 <;> simp [hclosed, hunused, hcount] <;> scalar_tac

/- Informal: whether a run would have work depends on the queues as in the model. -/
theorem status_can_be_scheduled_refines (w : StatusWord) (messages system : Bool) :
    dispatch.mailbox.mailbox_status_word.MailboxStatusWord.can_be_scheduled w messages system
      = ok ((absStatus w).canBeScheduled messages system) := by
  unfold dispatch.mailbox.mailbox_status_word.MailboxStatusWord.can_be_scheduled Status.canBeScheduled
  rw [status_is_closed_refines, status_is_suspended_refines]
  by_cases hcount : (absStatus w).suspends = 0 <;> cases (absStatus w).closed <;> cases messages <;>
    simp [hcount]

/- Informal: the caller whose step finds the closed and the scheduled bit clear gets the run. -/
theorem status_set_as_scheduled_won_refines (w : StatusWord) :
    dispatch.mailbox.mailbox_status_word.MailboxStatusWord.set_as_scheduled_won w
      = ok (absStatus w).wins := by
  unfold dispatch.mailbox.mailbox_status_word.MailboxStatusWord.set_as_scheduled_won absStatus Status.wins
  simp only [global_simps, lift, bind_ok, word_eq_zero]
  have hmask : (1#u32 ||| 2#u32 : Std.U32).val = 2 ^ 2 - 1 := by decide
  have hbits : (w &&& (1#u32 ||| 2#u32)).val = w.val % 2 + 2 * (w.val / 2 % 2) := by
    rw [UScalar.val_and, hmask, Nat.and_two_pow_sub_one_eq_mod]
    scalar_tac
  rw [hbits]
  by_cases hclosed : w.val % 2 = 1 <;> by_cases hscheduled : w.val / 2 % 2 = 1 <;>
    simp [hclosed, hscheduled]
  scalar_tac

/- Informal: the caller whose step finds the closed bit clear closes the mailbox. -/
theorem status_become_closed_won_refines (w : StatusWord) :
    dispatch.mailbox.mailbox_status_word.MailboxStatusWord.become_closed_won w
      = ok (!(absStatus w).closed) := by
  unfold dispatch.mailbox.mailbox_status_word.MailboxStatusWord.become_closed_won absStatus
  simp only [global_simps, lift, bind_ok, word_eq_zero]
  have hbit : (w &&& 1#u32).val = w.val % 2 := by simp [UScalar.val_and, Nat.and_one_is_mod]
  rw [hbit]
  by_cases hclosed : w.val % 2 = 1 <;> simp [hclosed]
  scalar_tac

/-! ## Steps -/

/- Informal: a new mailbox is open, idle, and not suspended. -/
theorem status_new_refines :
    dispatch.mailbox.mailbox_status_word.MailboxStatusWord.new ⦃ w => absStatus w = Status.start ⦄ := by
  unfold dispatch.mailbox.mailbox_status_word.MailboxStatusWord.new
  simp [absStatus, Status.start]

/- Informal: reserving a run sets the scheduled bit and nothing else. -/
theorem status_with_scheduled_refines (w : StatusWord) :
    dispatch.mailbox.mailbox_status_word.MailboxStatusWord.with_scheduled w
      ⦃ w' => absStatus w' = (absStatus w).after .reserve ⦄ := by
  unfold dispatch.mailbox.mailbox_status_word.MailboxStatusWord.with_scheduled
  simp only [global_simps, lift, bind_ok, WP.spec_ok]
  have hval : (w ||| 2#u32).val = w.val ||| 2 := by simp [UScalar.val_or]
  simp [absStatus, Status.after, hval, or_two_div, or_two_mod, or_one_div, or_one_mod]

/- Informal: the end of a run clears the scheduled bit and nothing else. -/
theorem status_without_scheduled_refines (w : StatusWord) :
    dispatch.mailbox.mailbox_status_word.MailboxStatusWord.without_scheduled w
      ⦃ w' => absStatus w' = (absStatus w).after .goIdle ⦄ := by
  unfold dispatch.mailbox.mailbox_status_word.MailboxStatusWord.without_scheduled
  simp only [global_simps, lift, bind_ok, WP.spec_ok]
  have hnot : (~~~ 2#u32 : Std.U32).val = 2 ^ 32 - 3 := by decide
  have hval : (w &&& ~~~ 2#u32).val = w.val &&& (2 ^ 32 - 3) := by rw [UScalar.val_and, hnot]
  generalize w &&& ~~~ 2#u32 = w' at hval ⊢
  have hmod : w'.val % 2 = w.val % 2 := by rw [hval]; exact and_not_two_mod w.val
  have hdiv : w'.val / 2 = 2 * (w.val / 2 / 2) := by
    rw [hval]
    exact and_not_two_div w.val (by scalar_tac)
  have hscheduled : ¬ w'.val / 2 % 2 = 1 := by scalar_tac
  have hrest : w'.val / 2 / 2 = w.val / 2 / 2 := by scalar_tac
  simp [absStatus, Status.after, hmod, hscheduled, hrest]

/- Informal: a close sets the closed bit and nothing else. -/
theorem status_with_closed_refines (w : StatusWord) :
    dispatch.mailbox.mailbox_status_word.MailboxStatusWord.with_closed w
      ⦃ w' => absStatus w' = (absStatus w).after .close ⦄ := by
  unfold dispatch.mailbox.mailbox_status_word.MailboxStatusWord.with_closed
  simp only [global_simps, lift, bind_ok, WP.spec_ok]
  have hval : (w ||| 1#u32).val = w.val ||| 1 := by simp [UScalar.val_or]
  simp [absStatus, Status.after, hval, or_one_div, or_one_mod]

/- Informal: a suspend adds one to the count, and tells whether it is the first. A closed mailbox and
a full count refuse it. -/
theorem status_suspend_step_refines (w : StatusWord) :
    dispatch.mailbox.mailbox_status_word.MailboxStatusWord.suspend_step w
      ⦃ o => o.map (fun next => (absStatus next.1, next.2)) = (absStatus w).suspended ⦄ := by
  unfold dispatch.mailbox.mailbox_status_word.MailboxStatusWord.suspend_step
  rw [status_is_closed_refines, status_is_suspended_refines]
  simp only [global_simps, lift, bind_ok]
  by_cases hclosed : (absStatus w).closed = true
  · simp [hclosed, Status.suspended]
  · have hadd := U32.checked_add_bv_spec w 8#u32
    cases hsum : U32.checked_add w 8#u32 with
    | none =>
      rw [hsum] at hadd
      have hfull : (absStatus w).suspends = Status.maxSuspends := by
        simp only [absStatus, Status.maxSuspends]
        scalar_tac
      simp [hclosed, hfull, Status.suspended]
    | some next =>
      rw [hsum] at hadd
      have hval : next.val = w.val + 8 := by scalar_tac
      have hroom : ¬ (absStatus w).suspends = Status.maxSuspends := by
        simp only [absStatus, Status.maxSuspends]
        scalar_tac
      have hclosedBit : next.val % 2 = w.val % 2 := by scalar_tac
      have hscheduledBit : next.val / 2 % 2 = w.val / 2 % 2 := by scalar_tac
      have hunusedBit : next.val / 2 / 2 % 2 = w.val / 2 / 2 % 2 := by scalar_tac
      have hcount : next.val / 2 / 2 / 2 = w.val / 2 / 2 / 2 + 1 := by scalar_tac
      have hnext : absStatus next = { absStatus w with suspends := (absStatus w).suspends + 1 } := by
        simp [absStatus, hclosedBit, hscheduledBit, hunusedBit, hcount]
      simp [hclosed, hroom, hnext, Status.suspended]

/- Informal: a resume takes one from the count, never below zero, and tells whether the count is zero
now. A closed mailbox refuses it. -/
theorem status_resume_step_refines (w : StatusWord) :
    dispatch.mailbox.mailbox_status_word.MailboxStatusWord.resume_step w
      ⦃ o => o.map (fun next => (absStatus next.1, next.2)) = (absStatus w).resumed ⦄ := by
  unfold dispatch.mailbox.mailbox_status_word.MailboxStatusWord.resume_step
  rw [status_is_closed_refines]
  simp only [global_simps, bind_ok]
  by_cases hclosed : (absStatus w).closed = true
  · simp [hclosed, Status.resumed]
  · by_cases hzero : w < 8#u32
    · have hcount : (absStatus w).suspends = 0 := by
        simp only [absStatus]
        scalar_tac
      have hopen : (absStatus w).closed = false := by simpa using hclosed
      simp [hclosed, hzero, hcount, Status.resumed]
      exact ⟨by scalar_tac, by rw [← hopen, ← hcount]⟩
    · simp only [hclosed, hzero, ite_false, Bool.false_eq_true]
      step as ⟨next, hnext⟩
      have hval : next.val + 8 = w.val := by scalar_tac
      have hclosedBit : next.val % 2 = w.val % 2 := by scalar_tac
      have hscheduledBit : next.val / 2 % 2 = w.val / 2 % 2 := by scalar_tac
      have hunusedBit : next.val / 2 / 2 % 2 = w.val / 2 / 2 % 2 := by scalar_tac
      have hcount : next.val / 2 / 2 / 2 = w.val / 2 / 2 / 2 - 1 := by scalar_tac
      have habs : absStatus next = { absStatus w with suspends := (absStatus w).suspends - 1 } := by
        simp [absStatus, hclosedBit, hscheduledBit, hunusedBit, hcount]
      have hlast : (next < 8#u32) ↔ (absStatus w).suspends - 1 = 0 := by
        simp only [absStatus]
        constructor <;> intro h <;> scalar_tac
      simp [hclosed, habs, hlast, Status.resumed]

/-! ## Every list of steps -/

/-- The word that one step stores. -/
def wordAfter (w : StatusWord) : StatusStep → Result StatusWord
  | .reserve => dispatch.mailbox.mailbox_status_word.MailboxStatusWord.with_scheduled w
  | .goIdle => dispatch.mailbox.mailbox_status_word.MailboxStatusWord.without_scheduled w
  | .close => dispatch.mailbox.mailbox_status_word.MailboxStatusWord.with_closed w
  | .suspend => do
    let next ← dispatch.mailbox.mailbox_status_word.MailboxStatusWord.suspend_step w
    ok ((next.map Prod.fst).getD w)
  | .resume => do
    let next ← dispatch.mailbox.mailbox_status_word.MailboxStatusWord.resume_step w
    ok ((next.map Prod.fst).getD w)

/- Informal: every step of the word is the step of the model. -/
theorem status_step_refines (w : StatusWord) (step : StatusStep) :
    wordAfter w step ⦃ w' => absStatus w' = (absStatus w).after step ⦄ := by
  cases step with
  | reserve => exact status_with_scheduled_refines w
  | goIdle => exact status_without_scheduled_refines w
  | close => exact status_with_closed_refines w
  | suspend =>
    apply WP.spec_bind (status_suspend_step_refines w)
    intro next hnext
    simp only [WP.spec_ok, Status.after, ← hnext]
    cases next <;> simp
  | resume =>
    apply WP.spec_bind (status_resume_step_refines w)
    intro next hnext
    simp only [WP.spec_ok, Status.after, ← hnext]
    cases next <;> simp

/- Informal: a property that every step keeps holds after every list of steps. -/
theorem status_steps_keep (keeps : Status → Prop) (steps : List StatusStep)
    (hstep : ∀ m, ∀ step ∈ steps, keeps m → keeps (m.after step)) (w : StatusWord)
    (h : keeps (absStatus w)) :
    steps.foldlM wordAfter w ⦃ w' => keeps (absStatus w') ⦄ := by
  induction steps generalizing w with
  | nil => exact (WP.spec_ok w).mpr h
  | cons step rest ih =>
    rw [List.foldlM_cons]
    apply WP.spec_bind (status_step_refines w step)
    intro w' hw'
    apply ih
    · intro m s hs
      exact hstep m s (List.mem_cons_of_mem step hs)
    · rw [hw']
      exact hstep _ step List.mem_cons_self h

/- Informal: once the mailbox has closed, it is closed after every further step, and no caller gets a
run any more. -/
theorem status_word_stays_closed (w : StatusWord) (steps : List StatusStep)
    (hclosed : dispatch.mailbox.mailbox_status_word.MailboxStatusWord.is_closed w = ok true) :
    steps.foldlM wordAfter w ⦃ w' =>
      dispatch.mailbox.mailbox_status_word.MailboxStatusWord.is_closed w' = ok true ∧
        dispatch.mailbox.mailbox_status_word.MailboxStatusWord.set_as_scheduled_won w' = ok false ⦄ := by
  have hstart : (absStatus w).closed = true := by
    rw [status_is_closed_refines] at hclosed
    simpa using hclosed
  apply WP.spec_mono (status_steps_keep (fun m => m.closed = true) steps _ w hstart)
  · intro w' hw'
    rw [status_is_closed_refines, status_set_as_scheduled_won_refines]
    simp [hw', Status.wins]
  · intro m step _ hm
    cases step <;> simp [Status.after, Status.suspended, Status.resumed, hm]

/- Informal: from the step that gave somebody the run until the end of that run, no other caller gets
one. -/
theorem status_word_gives_one_run_at_a_time (w : StatusWord) (steps : List StatusStep)
    (hrun : dispatch.mailbox.mailbox_status_word.MailboxStatusWord.is_scheduled w = ok true)
    (hnoEnd : StatusStep.goIdle ∉ steps) :
    steps.foldlM wordAfter w ⦃ w' =>
      dispatch.mailbox.mailbox_status_word.MailboxStatusWord.set_as_scheduled_won w' = ok false ⦄ := by
  have hstart : (absStatus w).scheduled = true := by
    rw [status_is_scheduled_refines] at hrun
    simpa using hrun
  apply WP.spec_mono (status_steps_keep (fun m => m.scheduled = true) steps _ w hstart)
  · intro w' hw'
    rw [status_set_as_scheduled_won_refines]
    simp [hw', Status.wins]
  · intro m step hmem hm
    cases step with
    | goIdle => exact absurd hmem hnoEnd
    | reserve => rfl
    | close => simpa [Status.after] using hm
    | suspend =>
      simp only [Status.after, Status.suspended]
      split <;> simp [hm]
    | resume =>
      simp only [Status.after, Status.resumed]
      split <;> simp [hm]

/- Informal: the bit that said until #2439 that a system message waits stays clear. -/
theorem status_word_keeps_the_unused_bit_clear (steps : List StatusStep) :
    (do
      let w ← dispatch.mailbox.mailbox_status_word.MailboxStatusWord.new
      steps.foldlM wordAfter w) ⦃ w' => (absStatus w').unused = false ⦄ := by
  apply WP.spec_bind status_new_refines
  intro w hw
  apply status_steps_keep (fun m => m.unused = false) steps
  · intro m step _ hm
    cases step with
    | reserve | goIdle | close => simpa [Status.after] using hm
    | suspend =>
      simp only [Status.after, Status.suspended]
      split <;> simp [hm]
    | resume =>
      simp only [Status.after, Status.resumed]
      split <;> simp [hm]
  · rw [hw]
    rfl

end MailboxRouting.Proofs
