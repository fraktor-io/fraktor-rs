import NumericRead.Generated
import NumericRead.Spec
/-
Proofs about the extracted `NumericReadVerdict::decide` of `fraktor-actor-kernel-domain`.

Source: `crates/actor/kernel-domain/specs/interface/byte_string_reads_contract.qnt`, the action `read`
and the invariants `valueOnlyInside` and `errorOnlyPastTheEnd`. Every theorem holds for every length,
offset and size of a `usize`, a size of 0 included.

Outline: `decide` compares `offset` with `len - size` once `size ≤ len`, and that is `offset + size ≤
len` over the natural numbers. If `size > len`, the read passes the end at every offset.
-/

namespace NumericRead.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_kernel_domain NumericRead.Spec
open bytes.numeric_read_verdict

/-- The answer that a verdict of the kernel stands for in a read from `offset` on. -/
def answerFrom (offset : Usize) : NumericReadVerdict → Answer
  | .Readable => .valueAt offset.val
  | .OutOfBounds => .outOfBounds

/-- The extracted verdict is `answerOf`, and it never fails. -/
theorem decide_refines (len offset size : Usize) :
    NumericReadVerdict.decide len offset size
      ⦃ v => answerFrom offset v = answerOf len.val offset.val size.val ⦄ := by
  unfold NumericReadVerdict.decide
  split
  · step as ⟨room, hRoom⟩
    split
    · have hInside : ¬ offset.val + size.val > len.val := by scalar_tac
      simp [WP.spec_ok, answerFrom, answerOf, hInside]
    · have hPast : offset.val + size.val > len.val := by scalar_tac
      simp [WP.spec_ok, answerFrom, answerOf, hPast]
  · have hPast : offset.val + size.val > len.val := by scalar_tac
    simp [WP.spec_ok, answerFrom, answerOf, hPast]

/-- The verdict keeps both invariants of the contract. -/
theorem decide_keeps_the_invariants (len offset size : Usize) :
    NumericReadVerdict.decide len offset size
      ⦃ v => valueOnlyInside len.val offset.val size.val (answerFrom offset v) ∧
        errorOnlyPastTheEnd len.val offset.val size.val (answerFrom offset v) ⦄ := by
  apply WP.spec_mono (decide_refines len offset size)
  intro v hAnswer
  rw [hAnswer]
  unfold valueOnlyInside errorOnlyPastTheEnd answerOf
  split
  · rename_i hPast
    exact ⟨fun _ h => by simp at h, fun _ => hPast⟩
  · rename_i hInside
    refine ⟨fun first h => ?_, fun h => by simp at h⟩
    simp only [Answer.valueAt.injEq] at h
    exact ⟨h.symm, h ▸ Nat.le_of_not_lt hInside⟩

/-- Too few bytes: a read of more bytes than there are is out of bounds at every offset. -/
theorem insufficient_data_is_out_of_bounds (len offset size : Usize) (hShort : len.val < size.val) :
    NumericReadVerdict.decide len offset size ⦃ v => v = .OutOfBounds ⦄ := by
  apply WP.spec_mono (decide_refines len offset size)
  intro v hAnswer
  have hPast : offset.val + size.val > len.val := by scalar_tac
  cases v
  · simp [answerFrom, answerOf, hPast] at hAnswer
  · rfl

/-- An extreme offset: when the end does not fit in a `usize`, the read is out of bounds. -/
theorem extreme_offset_is_out_of_bounds (len offset size : Usize)
    (hWraps : Usize.max < offset.val + size.val) :
    NumericReadVerdict.decide len offset size ⦃ v => v = .OutOfBounds ⦄ := by
  apply WP.spec_mono (decide_refines len offset size)
  intro v hAnswer
  have hPast : offset.val + size.val > len.val := by scalar_tac
  cases v
  · simp [answerFrom, answerOf, hPast] at hAnswer
  · rfl

/-- The last bytes are readable: a read that ends exactly at the end is not refused. -/
theorem read_up_to_the_end_is_readable (len offset size : Usize)
    (hEnd : offset.val + size.val = len.val) :
    NumericReadVerdict.decide len offset size ⦃ v => v = .Readable ⦄ := by
  apply WP.spec_mono (decide_refines len offset size)
  intro v hAnswer
  cases v
  · rfl
  · simp [answerFrom, answerOf, hEnd] at hAnswer

end NumericRead.Proofs
