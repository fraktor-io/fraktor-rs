/-
Proofs about `WaitingRunWord` (`crates/actor/kernel-domain/src/dispatch/mailbox/`, Issue #105), against
the Spec translated from `crates/actor/kernel/specs/impl/dispatcher_direct_run_impl.qnt`:

| Quint spec | item | theorem |
|---|---|---|
| `dispatcher_direct_run_impl.qnt` | `start` | `waiting_run_new_refines` |
| `dispatcher_direct_run_impl.qnt` | `submitted`, the run it leaves | `waiting_run_left_refines` |
| `dispatcher_direct_run_impl.qnt` | `ranBox`, `refusedTwice`, `died`, `closedMailbox`, `shutSystem` | `waiting_run_taken_refines`, `waiting_run_take_refines` |
| `dispatcher_direct_run_impl.qnt` | `sharesBalanced`: a run gives its share up once | `waiting_run_of_two_takers_one_gets_it` |
| `dispatcher_direct_run_impl.qnt` | `oneRunPerMailbox` | `waiting_run_left_is_taken_once` |
| the actor comes into the table, which the model has no step for | `Spec.lean` | `waiting_run_enter_table_refines` |
| `WaitingRunWord` | queries | `waiting_run_is_waiting_refines`, `waiting_run_is_in_table_refines` |

The word is `2 * inTable + waits`. The atomic shell applies `left`, `taken` and `enter_table` as one
read-modify-write each, and a taker reads from the old word whether a run waited. The theorems hold for
every word of 32 bits, also for one with bits that the kernel never sets, which no step changes
(`waiting_run_steps_leave_the_other_bits`).
-/
import RestartHistory.Funs
import MailboxRouting.Spec

namespace MailboxRouting.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_kernel_domain
open MailboxRouting.Spec

abbrev RustWaitingRunWord := dispatch.mailbox.waiting_run_word.WaitingRunWord

/-- What a word stands for. -/
def absWaitingRun (w : RustWaitingRunWord) : WaitingRun :=
  { waiting := decide (w.val % 2 = 1)
    inTable := decide (w.val / 2 % 2 = 1) }

/-! ## Bits as numbers -/

theorem or_one_div (x : Nat) : (x ||| 1) / 2 = x / 2 := by
  rw [Nat.or_div_two]; simp

theorem or_one_mod (x : Nat) : (x ||| 1) % 2 = 1 :=
  Nat.or_mod_two_eq_one.mpr (Or.inr rfl)

theorem or_two_div (x : Nat) : (x ||| 2) / 2 = x / 2 ||| 1 := by
  rw [Nat.or_div_two]

theorem or_two_mod (x : Nat) : (x ||| 2) % 2 = x % 2 := by
  have h : (x ||| 2) % 2 = 1 ↔ x % 2 = 1 := by simp [Nat.or_mod_two_eq_one]
  scalar_tac

theorem and_two_eq (x : Nat) : x &&& 2 = 2 * (x / 2 % 2) := by
  have hdiv : (x &&& 2) / 2 = x / 2 % 2 := by rw [Nat.and_div_two]; simp
  have hmod : ¬ (x &&& 2) % 2 = 1 := by simp [Nat.and_mod_two_eq_one]
  scalar_tac

theorem and_not_one_eq (x : Nat) (h : x < 2 ^ 32) : x &&& (2 ^ 32 - 2) = 2 * (x / 2) := by
  have hdiv : (x &&& (2 ^ 32 - 2)) / 2 = x / 2 := by
    rw [Nat.and_div_two, show (2 ^ 32 - 2) / 2 = 2 ^ 31 - 1 by decide, Nat.and_two_pow_sub_one_eq_mod]
    exact Nat.mod_eq_of_lt (by scalar_tac)
  have hmod : ¬ (x &&& (2 ^ 32 - 2)) % 2 = 1 := by simp [Nat.and_mod_two_eq_one]
  scalar_tac

/-! ## Queries -/

/- Informal: bit 0 tells whether a run waits. -/
theorem waiting_run_is_waiting_refines (w : RustWaitingRunWord) :
    dispatch.mailbox.waiting_run_word.WaitingRunWord.is_waiting w
      ⦃ b => b = (absWaitingRun w).waiting ⦄ := by
  unfold dispatch.mailbox.waiting_run_word.WaitingRunWord.is_waiting absWaitingRun
  simp only [global_simps, lift, bind_ok, WP.spec_ok]
  have hbit : (w &&& 1#u32).val = w.val % 2 := by simp [UScalar.val_and, Nat.and_one_is_mod]
  by_cases h : w.val % 2 = 1
  · have hne : (w &&& 1#u32) ≠ 0#u32 := by
      intro he
      rw [he, h] at hbit
      exact absurd hbit (by decide)
    simp [h, hne]
  · have heq : (w &&& 1#u32) = 0#u32 := UScalar.eq_of_val_eq (by rw [hbit]; scalar_tac)
    simp [h, heq]

/- Informal: bit 1 tells whether the actor is in the table. -/
theorem waiting_run_is_in_table_refines (w : RustWaitingRunWord) :
    dispatch.mailbox.waiting_run_word.WaitingRunWord.is_in_table w
      ⦃ b => b = (absWaitingRun w).inTable ⦄ := by
  unfold dispatch.mailbox.waiting_run_word.WaitingRunWord.is_in_table absWaitingRun
  simp only [global_simps, lift, bind_ok, WP.spec_ok]
  have hbit : (w &&& 2#u32).val = 2 * (w.val / 2 % 2) := by simp [UScalar.val_and, and_two_eq]
  by_cases h : w.val / 2 % 2 = 1
  · have hne : (w &&& 2#u32) ≠ 0#u32 := by
      intro he
      rw [he, h] at hbit
      exact absurd hbit (by decide)
    simp [h, hne]
  · have heq : (w &&& 2#u32) = 0#u32 := UScalar.eq_of_val_eq (by rw [hbit]; scalar_tac)
    simp [h, heq]

/-! ## Transitions -/

/- Informal: a new mailbox keeps no run, and its actor is not in the table. -/
theorem waiting_run_new_refines :
    dispatch.mailbox.waiting_run_word.WaitingRunWord.new
      ⦃ w => absWaitingRun w = WaitingRun.start ⦄ := by
  unfold dispatch.mailbox.waiting_run_word.WaitingRunWord.new
  simp [absWaitingRun, WaitingRun.start]

/- Informal: the value of the word after each step. -/
theorem waiting_run_enter_table_value (w : RustWaitingRunWord) :
    dispatch.mailbox.waiting_run_word.WaitingRunWord.enter_table w ⦃ w' => w'.val = w.val ||| 2 ⦄ := by
  unfold dispatch.mailbox.waiting_run_word.WaitingRunWord.enter_table
  simp only [global_simps, lift, bind_ok, WP.spec_ok]
  simp [UScalar.val_or]

theorem waiting_run_left_value (w : RustWaitingRunWord) :
    dispatch.mailbox.waiting_run_word.WaitingRunWord.left w ⦃ w' => w'.val = w.val ||| 1 ⦄ := by
  unfold dispatch.mailbox.waiting_run_word.WaitingRunWord.left
  simp only [global_simps, lift, bind_ok, WP.spec_ok]
  simp [UScalar.val_or]

theorem waiting_run_taken_value (w : RustWaitingRunWord) :
    dispatch.mailbox.waiting_run_word.WaitingRunWord.taken w ⦃ w' => w'.val = 2 * (w.val / 2) ⦄ := by
  unfold dispatch.mailbox.waiting_run_word.WaitingRunWord.taken
  simp only [global_simps, lift, bind_ok, WP.spec_ok]
  have hnot : (~~~ 1#u32 : Std.U32).val = 2 ^ 32 - 2 := by decide
  rw [UScalar.val_and, hnot]
  exact and_not_one_eq w.val (by scalar_tac)

/- Informal: coming into the table changes nothing else. -/
theorem waiting_run_enter_table_refines (w : RustWaitingRunWord) :
    dispatch.mailbox.waiting_run_word.WaitingRunWord.enter_table w
      ⦃ w' => absWaitingRun w' = (absWaitingRun w).committed ⦄ := by
  apply WP.spec_mono (waiting_run_enter_table_value w)
  intro w' hval
  simp [absWaitingRun, WaitingRun.committed, hval, or_two_div, or_two_mod, or_one_mod]

/- Informal: a run is left in the mailbox, and whether the actor is in the table stays as it is. -/
theorem waiting_run_left_refines (w : RustWaitingRunWord) :
    dispatch.mailbox.waiting_run_word.WaitingRunWord.left w
      ⦃ w' => absWaitingRun w' = (absWaitingRun w).kept ⦄ := by
  apply WP.spec_mono (waiting_run_left_value w)
  intro w' hval
  simp [absWaitingRun, WaitingRun.kept, hval, or_one_div, or_one_mod]

/- Informal: taking the waiting run changes nothing else. -/
theorem waiting_run_taken_refines (w : RustWaitingRunWord) :
    dispatch.mailbox.waiting_run_word.WaitingRunWord.taken w
      ⦃ w' => absWaitingRun w' = (absWaitingRun w).emptied ⦄ := by
  apply WP.spec_mono (waiting_run_taken_value w)
  intro w' hval
  have hdiv : w'.val / 2 = w.val / 2 := by scalar_tac
  have hmod : ¬ w'.val % 2 = 1 := by scalar_tac
  simp [absWaitingRun, WaitingRun.emptied, hdiv, hmod]

/- Informal: no step touches the bits that have no meaning. -/
theorem waiting_run_steps_leave_the_other_bits (w : RustWaitingRunWord) :
    dispatch.mailbox.waiting_run_word.WaitingRunWord.enter_table w ⦃ w' => w'.val / 2 / 2 = w.val / 2 / 2 ⦄ ∧
    dispatch.mailbox.waiting_run_word.WaitingRunWord.left w ⦃ w' => w'.val / 2 / 2 = w.val / 2 / 2 ⦄ ∧
    dispatch.mailbox.waiting_run_word.WaitingRunWord.taken w ⦃ w' => w'.val / 2 / 2 = w.val / 2 / 2 ⦄ := by
  refine ⟨?_, ?_, ?_⟩
  · apply WP.spec_mono (waiting_run_enter_table_value w)
    intro w' hval
    rw [hval, or_two_div, or_one_div]
  · apply WP.spec_mono (waiting_run_left_value w)
    intro w' hval
    rw [hval, or_one_div]
  · apply WP.spec_mono (waiting_run_taken_value w)
    intro w' hval
    scalar_tac

/- Informal: a run waits only in the mailbox of an actor in the table, from the first state on and
after every step that comes into the table or takes a run. Leaving a run keeps it exactly while the
actor is in the table, which is why the kernel leaves a run only there. -/
theorem waiting_run_start_valid : WaitingRun.start.Valid := by
  simp [WaitingRun.Valid, WaitingRun.start]

theorem waiting_run_steps_keep_valid (m : WaitingRun) :
    m.committed.Valid ∧ (m.kept.Valid ↔ m.inTable = true) ∧ m.emptied.Valid := by
  simp [WaitingRun.Valid, WaitingRun.committed, WaitingRun.kept, WaitingRun.emptied]

/-! ## Takers -/

/-- What the atomic shell does for a taker: it reads whether a run waits and takes it, in one step. -/
def take (w : RustWaitingRunWord) : Result (Bool × RustWaitingRunWord) := do
  let found ← dispatch.mailbox.waiting_run_word.WaitingRunWord.is_waiting w
  let left ← dispatch.mailbox.waiting_run_word.WaitingRunWord.taken w
  ok (found, left)

/- Informal: whoever takes the run gets it exactly when one waits, and leaves none. -/
theorem waiting_run_take_refines (w : RustWaitingRunWord) :
    take w ⦃ r => (r.1, absWaitingRun r.2) = (absWaitingRun w).taken ⦄ := by
  unfold take
  apply WP.spec_bind (waiting_run_is_waiting_refines w)
  intro found hfound
  apply WP.spec_bind (waiting_run_taken_refines w)
  intro left hleft
  simp only [WP.spec_ok]
  rw [hfound, hleft, WaitingRun.taken]

/- Informal: a close, the thread that runs the mailbox and the drop of the refused or lost task all
take. Of two of them, in whichever order they come, the second finds nothing, so a run is never run
twice and gives its share of the live work up at most once. -/
theorem waiting_run_of_two_takers_one_gets_it (w : RustWaitingRunWord) :
    (do
      let first ← take w
      let second ← take first.2
      ok (first.1, second.1))
      ⦃ r => r.1 = (absWaitingRun w).waiting ∧ r.2 = false ⦄ := by
  apply WP.spec_bind (waiting_run_take_refines w)
  intro first hfirst
  apply WP.spec_bind (waiting_run_take_refines first.2)
  intro second hsecond
  simp only [WP.spec_ok]
  simp only [WaitingRun.taken, Prod.mk.injEq] at hfirst hsecond
  refine ⟨hfirst.1, ?_⟩
  rw [hsecond.1, hfirst.2, WaitingRun.emptied]

/- Informal: a run that the holder of the scheduled bit has left is there for the next taker, whatever
the word was before. -/
theorem waiting_run_left_is_taken_once (w : RustWaitingRunWord) :
    (do
      let kept ← dispatch.mailbox.waiting_run_word.WaitingRunWord.left w
      take kept)
      ⦃ r => r.1 = true ∧ absWaitingRun r.2 = (absWaitingRun w).emptied ⦄ := by
  apply WP.spec_bind (waiting_run_left_refines w)
  intro kept hkept
  apply WP.spec_mono (waiting_run_take_refines kept)
  intro r hr
  simp only [WaitingRun.taken, Prod.mk.injEq] at hr
  rw [hr.1, hr.2, hkept]
  simp [WaitingRun.kept, WaitingRun.emptied]

end MailboxRouting.Proofs
