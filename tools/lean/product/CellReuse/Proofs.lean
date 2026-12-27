/-
Proofs about `CellReuse::is_reused`
(`crates/stream/kernel-domain/src/interpreter/cell_reuse.rs`, #101) against the Spec translated from
`crates/stream/kernel/specs/impl/connection_cell_impl.qnt`:

| `.qnt` | theorem |
|---|---|
| `isReused` | `reuses_exactly_what_the_spec_says` |

The other theorems name the sizes at the two boundaries, and the largest size there is.

The first theorem holds for every `usize` and has no hypothesis. It also says that the function
always returns.
-/
import CellReuse.Generated
import CellReuse.Spec

namespace CellReuse.Proofs

open Aeneas Aeneas.Std Result fraktor_stream_kernel_domain CellReuse.Spec

/-- `is_reused` ends without a panic and answers `answer`. -/
def Answers (size : Usize) (answer : Bool) : Prop :=
  interpreter.cell_reuse.CellReuse.is_reused size = ok answer

/- Informal: both comparisons of the function are those of the Spec, on the value of the size. -/
theorem reuses_exactly_what_the_spec_says (size : Usize) :
    ∃ answer, Answers size answer ∧ (answer = true ↔ IsReused size.val) := by
  unfold Answers interpreter.cell_reuse.CellReuse.is_reused
    interpreter.cell_reuse.MAX_ELEMENT_SIZE IsReused
  split
  · exact ⟨_, rfl, by simp only [decide_eq_true_eq]; scalar_tac⟩
  · exact ⟨_, rfl, by simp only [Bool.false_eq_true, false_iff]; scalar_tac⟩

private theorem answers_true (size : Usize) (h : IsReused size.val) : Answers size true := by
  obtain ⟨answer, heq, hiff⟩ := reuses_exactly_what_the_spec_says size
  rwa [hiff.mpr h] at heq

private theorem answers_false (size : Usize) (h : ¬ IsReused size.val) : Answers size false := by
  obtain ⟨answer, heq, hiff⟩ := reuses_exactly_what_the_spec_says size
  have hfalse : answer = false := by
    cases answer
    · rfl
    · exact absurd (hiff.mp rfl) h
  rwa [hfalse] at heq

/- Informal: the lower boundary, below which there is no memory to keep. -/
theorem an_element_without_a_size_is_not_reused : Answers 0#usize false :=
  answers_false _ (by unfold IsReused; scalar_tac)

/- Informal: every size from one byte to the limit, both included. -/
theorem one_to_64_bytes_are_reused (size : Usize) (hlow : 1 ≤ size.val) (hhigh : size.val ≤ 64) :
    Answers size true :=
  answers_true _ (by unfold IsReused; scalar_tac)

/- Informal: every size above the limit, from 65 bytes on. -/
theorem from_65_bytes_on_nothing_is_reused (size : Usize) (h : 65 ≤ size.val) :
    Answers size false :=
  answers_false _ (by unfold IsReused; scalar_tac)

/- Informal: the largest size is above the limit on every platform, as a `usize` has at least 32
bits here. -/
theorem the_largest_size_is_not_reused (size : Usize) (h : size.val = Usize.max) :
    Answers size false :=
  from_65_bytes_on_nothing_is_reused _ (by scalar_tac)

end CellReuse.Proofs
