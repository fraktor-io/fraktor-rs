/-
Proofs about `WaitingRunWord` and `RunNumber`
(`crates/actor/kernel-domain/src/dispatch/mailbox/`, Issue #105), against the Spec translated from
`crates/actor/kernel/specs/impl/dispatcher_direct_run_impl.qnt`:

| Quint spec | item | theorem |
|---|---|---|
| `dispatcher_direct_run_impl.qnt` | `start` | `waiting_run_new_refines` |
| `dispatcher_direct_run_impl.qnt` | `submitted`, the number and the run it leaves | `waiting_run_draw_refines`, `waiting_run_leave_refines` |
| `dispatcher_direct_run_impl.qnt` | `ranBox` | `waiting_run_box_takes_the_run_that_waits` |
| `dispatcher_direct_run_impl.qnt` | `closedMailbox`, `shutSystem` | `waiting_run_taken_refines` |
| `dispatcher_direct_run_impl.qnt` | `refusedTwice` | `waiting_run_claim_takes_exactly_its_run`, `waiting_run_claim_refines` |
| `dispatcher_direct_run_impl.qnt` | `refusalTakesItsOwn` | `waiting_run_old_number_claims_nothing` |
| the actor comes into the table, which the model has no step for | `Spec.lean` | `waiting_run_enter_table_refines` |
| `WaitingRunWord` | queries | `waiting_run_is_waiting_refines`, `waiting_run_is_in_table_refines`, `waiting_run_number_refines` |

The word is `4 * last + 2 * inTable + waits`. The atomic shell applies `taken` and `enter_table` as
one read-modify-write each. A thread of an executor, which knows no number (#2480), and a close apply
`taken` and read from the old word whether a run waited. A claim of a refused sender is a compare-and-swap that expects
`WaitingRunWord::waiting`, so it succeeds exactly when the word is that one.

A number has 62 bits. The theorems that draw one assume that the mailbox has not run 2 ^ 62 times.
-/
import RestartHistory.Funs
import MailboxRouting.Spec

namespace MailboxRouting.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_kernel_domain
open MailboxRouting.Spec

abbrev RustWaitingRunWord := dispatch.mailbox.waiting_run_word.WaitingRunWord
abbrev RustRunNumber := dispatch.mailbox.run_number.RunNumber

/-- What a word stands for. -/
def absWaitingRun (w : RustWaitingRunWord) : WaitingRun :=
  { last := w.val / 2 / 2
    waiting := if w.val % 2 = 1 then some (w.val / 2 / 2) else none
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

theorem and_not_one_eq (x : Nat) (h : x < 2 ^ 64) : x &&& (2 ^ 64 - 2) = 2 * (x / 2) := by
  have hdiv : (x &&& (2 ^ 64 - 2)) / 2 = x / 2 := by
    rw [Nat.and_div_two, show (2 ^ 64 - 2) / 2 = 2 ^ 63 - 1 by decide, Nat.and_two_pow_sub_one_eq_mod]
    exact Nat.mod_eq_of_lt (by scalar_tac)
  have hmod : ¬ (x &&& (2 ^ 64 - 2)) % 2 = 1 := by simp [Nat.and_mod_two_eq_one]
  scalar_tac

/-! ## Queries -/

/- Informal: bit 0 tells whether a run waits. -/
theorem waiting_run_is_waiting_refines (w : RustWaitingRunWord) :
    dispatch.mailbox.waiting_run_word.WaitingRunWord.is_waiting w
      ⦃ b => b = (absWaitingRun w).waiting.isSome ⦄ := by
  unfold dispatch.mailbox.waiting_run_word.WaitingRunWord.is_waiting absWaitingRun
  simp only [global_simps, lift, bind_ok, WP.spec_ok]
  have hbit : (w &&& 1#u64).val = w.val % 2 := by simp [UScalar.val_and, Nat.and_one_is_mod]
  by_cases h : w.val % 2 = 1
  · have hne : (w &&& 1#u64) ≠ 0#u64 := by
      intro he
      rw [he, h] at hbit
      exact absurd hbit (by decide)
    simp [h, hne]
  · have heq : (w &&& 1#u64) = 0#u64 := UScalar.eq_of_val_eq (by rw [hbit]; scalar_tac)
    simp [h, heq]

/- Informal: bit 1 tells whether the actor is in the table. -/
theorem waiting_run_is_in_table_refines (w : RustWaitingRunWord) :
    dispatch.mailbox.waiting_run_word.WaitingRunWord.is_in_table w
      ⦃ b => b = (absWaitingRun w).inTable ⦄ := by
  unfold dispatch.mailbox.waiting_run_word.WaitingRunWord.is_in_table absWaitingRun
  simp only [global_simps, lift, bind_ok, WP.spec_ok]
  have hbit : (w &&& 2#u64).val = 2 * (w.val / 2 % 2) := by simp [UScalar.val_and, and_two_eq]
  by_cases h : w.val / 2 % 2 = 1
  · have hne : (w &&& 2#u64) ≠ 0#u64 := by
      intro he
      rw [he, h] at hbit
      exact absurd hbit (by decide)
    simp [h, hne]
  · have heq : (w &&& 2#u64) = 0#u64 := UScalar.eq_of_val_eq (by rw [hbit]; scalar_tac)
    simp [h, heq]

/- Informal: the other bits are the last number drawn. -/
theorem waiting_run_number_refines (w : RustWaitingRunWord) :
    dispatch.mailbox.waiting_run_word.WaitingRunWord.number w
      ⦃ n => n.val = (absWaitingRun w).last ⦄ := by
  unfold dispatch.mailbox.waiting_run_word.WaitingRunWord.number
    dispatch.mailbox.run_number.RunNumber.new absWaitingRun
  simp only [global_simps]
  step as ⟨i, hi⟩
  rw [hi]
  scalar_tac

/-! ## Transitions -/

/- Informal: a new mailbox has drawn no number, keeps no run, and its actor is not in the table. -/
theorem waiting_run_new_refines :
    dispatch.mailbox.waiting_run_word.WaitingRunWord.new
      ⦃ w => absWaitingRun w = WaitingRun.start ⦄ := by
  unfold dispatch.mailbox.waiting_run_word.WaitingRunWord.new
  simp [absWaitingRun, WaitingRun.start]

/- Informal: coming into the table changes nothing else. -/
theorem waiting_run_enter_table_refines (w : RustWaitingRunWord) :
    dispatch.mailbox.waiting_run_word.WaitingRunWord.enter_table w
      ⦃ w' => absWaitingRun w' = (absWaitingRun w).committed ⦄ := by
  unfold dispatch.mailbox.waiting_run_word.WaitingRunWord.enter_table
  simp only [global_simps, lift, bind_ok, WP.spec_ok]
  have hval : (w ||| 2#u64).val = w.val ||| 2 := by simp [UScalar.val_or]
  simp [absWaitingRun, WaitingRun.committed, hval, or_two_div, or_two_mod, or_one_div, or_one_mod]

/- Informal: a word that is four more has drawn one more number and is the same otherwise. -/
theorem abs_waiting_run_add_unit (w w' : RustWaitingRunWord) (h : w'.val = w.val + 4)
    (hfree : (absWaitingRun w).waiting = none) :
    absWaitingRun w' = (absWaitingRun w).drawn := by
  have hbit : ¬ w.val % 2 = 1 := by
    intro hone
    simp [absWaitingRun, hone] at hfree
  have hlast : w'.val / 2 / 2 = w.val / 2 / 2 + 1 := by scalar_tac
  have hwaits : ¬ w'.val % 2 = 1 := by scalar_tac
  have htable : w'.val / 2 % 2 = w.val / 2 % 2 := by scalar_tac
  simp [absWaitingRun, WaitingRun.drawn, hlast, hwaits, htable, hbit]

/- Informal: drawing a number moves the last number up by one and leaves the other two parts. -/
theorem waiting_run_draw_refines (w : RustWaitingRunWord) (h : (absWaitingRun w).last + 1 < 2 ^ 62)
    (hfree : (absWaitingRun w).waiting = none) :
    dispatch.mailbox.waiting_run_word.WaitingRunWord.draw w
      ⦃ w' => absWaitingRun w' = (absWaitingRun w).drawn ⦄ := by
  have hlast : w.val / 2 / 2 + 1 < 2 ^ 62 := h
  unfold dispatch.mailbox.waiting_run_word.WaitingRunWord.draw
  simp only [global_simps]
  step as ⟨i, hi⟩
  exact abs_waiting_run_add_unit w i (by simpa using hi) hfree

/- Informal: a run is left under the next number, and only while the actor is in the table. -/
theorem waiting_run_leave_refines (w : RustWaitingRunWord) (h : (absWaitingRun w).last + 1 < 2 ^ 62)
    (hfree : (absWaitingRun w).waiting = none) :
    dispatch.mailbox.waiting_run_word.WaitingRunWord.leave w
      ⦃ o => o.map absWaitingRun = (absWaitingRun w).kept ⦄ := by
  unfold dispatch.mailbox.waiting_run_word.WaitingRunWord.leave
  apply WP.spec_bind (waiting_run_is_in_table_refines w)
  intro b hb
  by_cases htable : (absWaitingRun w).inTable = true
  · rw [hb, htable]
    simp only [ite_true]
    apply WP.spec_bind (waiting_run_draw_refines w h hfree)
    intro d hd
    simp only [global_simps, lift, bind_ok, WP.spec_ok]
    have hval : (d ||| 1#u64).val = d.val ||| 1 := by simp [UScalar.val_or]
    have hdlast : d.val / 2 / 2 = (absWaitingRun w).last + 1 := congrArg WaitingRun.last hd
    have hdtable : decide (d.val / 2 % 2 = 1) = true := (congrArg WaitingRun.inTable hd).trans htable
    simp only [Option.map_some, WaitingRun.kept, htable, ite_true, Option.some.injEq]
    simp only [absWaitingRun] at hdlast ⊢
    simp [hval, or_one_div, or_one_mod, hdlast, hdtable]
  · have hfalse : (absWaitingRun w).inTable = false := by simpa using htable
    rw [hb, hfalse]
    simp [WaitingRun.kept, hfalse]

/- Informal: taking the waiting run changes nothing else. -/
theorem waiting_run_taken_refines (w : RustWaitingRunWord) :
    dispatch.mailbox.waiting_run_word.WaitingRunWord.taken w
      ⦃ w' => absWaitingRun w' = (absWaitingRun w).emptied ⦄ := by
  unfold dispatch.mailbox.waiting_run_word.WaitingRunWord.taken
  simp only [global_simps, lift, bind_ok, WP.spec_ok]
  have hnot : (~~~ 1#u64 : Std.U64).val = 2 ^ 64 - 2 := by decide
  have hval : (w &&& ~~~ 1#u64).val = 2 * (w.val / 2) := by
    rw [UScalar.val_and, hnot]
    exact and_not_one_eq w.val (by scalar_tac)
  generalize w &&& ~~~ 1#u64 = w' at hval ⊢
  have hdiv : w'.val / 2 = w.val / 2 := by scalar_tac
  have hmod : ¬ w'.val % 2 = 1 := by scalar_tac
  simp [absWaitingRun, WaitingRun.emptied, hdiv, hmod]

/- Informal: a waiting run has the last number drawn and an actor in the table, from the first
state on and after every step. -/
theorem waiting_run_start_valid : WaitingRun.start.Valid := by
  simp [WaitingRun.Valid, WaitingRun.start]

theorem waiting_run_steps_keep_valid (m : WaitingRun) (h : m.Valid) :
    m.committed.Valid ∧ (m.waiting = none → m.drawn.Valid) ∧
      (∀ m', m.kept = some m' → m'.Valid) ∧ m.emptied.Valid := by
  refine ⟨?_, ?_, ?_, ?_⟩
  · intro n hn
    exact ⟨(h n hn).1, rfl⟩
  · intro hfree n hn
    rw [WaitingRun.drawn, hfree] at hn
    exact absurd hn (by simp)
  · intro m' hkept n hn
    by_cases htable : m.inTable = true
    · simp only [WaitingRun.kept, htable, ite_true, Option.some.injEq] at hkept
      subst hkept
      simp only [Option.some.injEq] at hn
      exact ⟨hn.symm, rfl⟩
    · simp [WaitingRun.kept, htable] at hkept
  · intro n hn
    exact absurd hn (by simp [WaitingRun.emptied])

/-! ## Claims -/

/- Informal: the abstraction loses nothing, so two words that stand for the same state are the same
word. -/
theorem abs_waiting_run_injective (a b : RustWaitingRunWord) (h : absWaitingRun a = absWaitingRun b) :
    a = b := by
  have hlast : a.val / 2 / 2 = b.val / 2 / 2 := congrArg WaitingRun.last h
  have hwaits : (a.val % 2 = 1) ↔ (b.val % 2 = 1) := by
    have hsome := congrArg (fun m => m.waiting.isSome) h
    by_cases ha : a.val % 2 = 1 <;> by_cases hb : b.val % 2 = 1 <;>
      simp [absWaitingRun, ha, hb] at hsome ⊢
  have htable : (a.val / 2 % 2 = 1) ↔ (b.val / 2 % 2 = 1) := by
    have hbool : decide (a.val / 2 % 2 = 1) = decide (b.val / 2 % 2 = 1) := congrArg WaitingRun.inTable h
    simpa using hbool
  exact UScalar.eq_of_val_eq (by scalar_tac)

/- Informal: the word that a claim expects is the one of a mailbox in which run `n` waits. -/
theorem waiting_run_waiting_refines (n : RustRunNumber) (h : n.val < 2 ^ 62) :
    dispatch.mailbox.waiting_run_word.WaitingRunWord.waiting n
      ⦃ e => absWaitingRun e = { last := n.val, waiting := some n.val, inTable := true } ⦄ := by
  unfold dispatch.mailbox.waiting_run_word.WaitingRunWord.waiting
    dispatch.mailbox.run_number.RunNumber.get
  simp only [global_simps, bind_ok]
  step as ⟨i1, h1⟩
  step as ⟨i2, h2⟩
  step as ⟨i3, h3⟩
  have hval : i3.val = 4 * n.val + 3 := by scalar_tac
  have hlast : i3.val / 2 / 2 = n.val := by scalar_tac
  have hwaits : i3.val % 2 = 1 := by scalar_tac
  have htable : i3.val / 2 % 2 = 1 := by scalar_tac
  simp [absWaitingRun, hlast, hwaits, htable]

/- Informal: a compare-and-swap that expects `waiting n` succeeds exactly while run `n` waits. -/
theorem waiting_run_claim_takes_exactly_its_run (w : RustWaitingRunWord) (n : RustRunNumber)
    (h : n.val < 2 ^ 62) (hvalid : (absWaitingRun w).Valid) :
    dispatch.mailbox.waiting_run_word.WaitingRunWord.waiting n
      ⦃ e => w = e ↔ (absWaitingRun w).waiting = some n.val ⦄ := by
  apply WP.spec_mono (waiting_run_waiting_refines n h)
  intro e he
  constructor
  · intro heq
    rw [heq, he]
  · intro hwaits
    obtain ⟨hlast, htable⟩ := hvalid n.val hwaits
    apply abs_waiting_run_injective
    rw [he, hlast, ← htable, ← hlast, ← hwaits, hlast]

/- Informal: the word a claim that succeeds stores is the old one without the waiting run. -/
theorem waiting_run_claim_refines (w : RustWaitingRunWord) (n : RustRunNumber) (h : n.val < 2 ^ 62)
    (hvalid : (absWaitingRun w).Valid) (hwaits : (absWaitingRun w).waiting = some n.val) :
    (do
      let expected ← dispatch.mailbox.waiting_run_word.WaitingRunWord.waiting n
      dispatch.mailbox.waiting_run_word.WaitingRunWord.taken expected)
      ⦃ w' => absWaitingRun w' = (absWaitingRun w).emptied ⦄ := by
  apply WP.spec_bind (waiting_run_claim_takes_exactly_its_run w n h hvalid)
  intro e he
  rw [← he.mpr hwaits]
  exact waiting_run_taken_refines w

/- Informal: a thread that knows no number gets the run that waits, whichever it is, and leaves none.
It gets nothing exactly when no run waits. The last number and the table stay as they are. -/
theorem waiting_run_box_takes_the_run_that_waits (w : RustWaitingRunWord) :
    (do
      let found ← dispatch.mailbox.waiting_run_word.WaitingRunWord.is_waiting w
      let left ← dispatch.mailbox.waiting_run_word.WaitingRunWord.taken w
      ok (found, left))
      ⦃ r => (r.1 = true ↔ ∃ n, (absWaitingRun w).waiting = some n) ∧
        (absWaitingRun r.2).waiting = none ∧
        (absWaitingRun r.2).last = (absWaitingRun w).last ∧
        (absWaitingRun r.2).inTable = (absWaitingRun w).inTable ⦄ := by
  apply WP.spec_bind (waiting_run_is_waiting_refines w)
  intro found hfound
  apply WP.spec_bind (waiting_run_taken_refines w)
  intro left hleft
  simp only [WP.spec_ok]
  rw [hfound, hleft]
  exact ⟨Option.isSome_iff_exists, rfl, rfl, rfl⟩

/- Informal: a refused sender with an old number finds nothing, whatever the mailbox did since. -/
theorem waiting_run_old_number_claims_nothing (w : RustWaitingRunWord) (n : RustRunNumber)
    (hvalid : (absWaitingRun w).Valid) (hold : n.val < (absWaitingRun w).last) :
    dispatch.mailbox.waiting_run_word.WaitingRunWord.waiting n ⦃ e => w ≠ e ⦄ := by
  have hbound : (absWaitingRun w).last < 2 ^ 62 := by
    simp only [absWaitingRun]
    scalar_tac
  apply WP.spec_mono (waiting_run_claim_takes_exactly_its_run w n (Nat.lt_trans hold hbound) hvalid)
  intro e he heq
  have hlast := (hvalid n.val (he.mp heq)).1
  exact Nat.lt_irrefl _ (hlast ▸ hold)

end MailboxRouting.Proofs
