import StreamDomain.Funs

/-
How `take`, `drop` and `zipWithIndex` count the elements that pass them, proved for every signed count, every
index and every number of elements.

| Theorem | Quint spec | Quint invariant / action / operator |
|---|---|---|
| `starts_with_the_count` | `crates/stream/kernel/specs/interface/element_selection_contract.qnt` | `initialOf`, `countOf` |
| `nothing_is_left_iff_the_count_is_not_positive` | `crates/stream/kernel/specs/interface/element_selection_contract.qnt` | `pulled`, `taken` (`after.left <= 0`) |
| `one_element_is_counted_iff_one_was_left` | `crates/stream/kernel/specs/interface/element_selection_contract.qnt` | `dropped`, `taken` |
| `exactly_the_first_elements_are_counted` | `crates/stream/kernel/specs/interface/element_selection_contract.qnt` | `passes`, `onlyTheSelectedElementsPass` |
| `nothing_is_left_once_the_count_is_reached` | `crates/stream/kernel/specs/interface/element_selection_contract.qnt` | `takeEndsWithItsLastElement` |
| `the_first_index_is_zero` | `crates/stream/kernel/specs/interface/element_selection_contract.qnt` | `initialOf` |
| `an_element_gets_the_index_and_the_next_one_follows` | `crates/stream/kernel/specs/interface/element_selection_contract.qnt` | `indexed` |
| `the_indices_count_the_elements` | `crates/stream/kernel/specs/interface/element_selection_contract.qnt` | `outputOf`, `onlyTheSelectedElementsPass` |
-/

namespace StreamDomain.Proofs

open Aeneas Aeneas.Std Result fraktor_stream_domain

abbrev ElementsLeft := counting.elements_left.ElementsLeft
abbrev ElementIndex := counting.element_index.ElementIndex

/-- What fulfils a total specification returns a value. -/
private theorem returns_of_spec {α} {m : Result α} {p : α → Prop} (h : WP.spec m p) :
    ∃ value, m = ok value ∧ p value := by
  cases m with
  | ret value => exact ⟨value, rfl, (WP.spec_ok value).mp h⟩
  | vis e k => exact absurd h (by simp)
  | div => exact absurd h (by simp)

/- Informal: `private var left: Long = count` (`Ops.scala:358,387`). -/
theorem starts_with_the_count (count : I64) :
    counting.elements_left.ElementsLeft.new count = ok { left := count } := rfl

/- Informal: `take` completes when `left <= 0` (`Ops.scala:365,369-370`), so for a negative count as well. -/
theorem nothing_is_left_iff_the_count_is_not_positive (s : ElementsLeft) :
    counting.elements_left.ElementsLeft.is_empty s = ok (decide (s.left.val ≤ 0)) := by
  unfold counting.elements_left.ElementsLeft.is_empty
  simp

/- Informal: an element is counted while `left > 0`, and only then `left` falls by one
(`Ops.scala:361-364,390-393`). The subtraction never overflows. -/
theorem one_element_is_counted_iff_one_was_left (s : ElementsLeft) :
    ∃ after, counting.elements_left.ElementsLeft.count_one s = ok (decide (0 < s.left.val), after) ∧
      after.left.val = if 0 < s.left.val then s.left.val - 1 else s.left.val := by
  unfold counting.elements_left.ElementsLeft.count_one
  by_cases h : 0 < s.left.val
  · have hgt : s.left > 0#i64 := by scalar_tac
    obtain ⟨i, hi, hval⟩ := returns_of_spec
      (I64.sub_spec (x := s.left) (y := 1#i64) (by scalar_tac) (by scalar_tac))
    exact ⟨{ left := i }, by simp [hgt, h, hi], by simp [h]; scalar_tac⟩
  · have hle : ¬ s.left > 0#i64 := by scalar_tac
    exact ⟨s, by simp [hle, h], by simp [h]⟩

/-- Counts `n` elements, and collects the answers. -/
def countMany : Nat → ElementsLeft → Result (List Bool × ElementsLeft)
  | 0, s => ok ([], s)
  | n + 1, s => do
    let (answer, next) ← counting.elements_left.ElementsLeft.count_one s
    let (answers, last) ← countMany n next
    ok (answer :: answers, last)

/-- `n` elements are answered as the count says, and the rest of the count is left. -/
theorem counting_many (n : Nat) (s : ElementsLeft) :
    ∃ last, countMany n s = ok ((List.range n).map (fun i : Nat => decide ((i : Int) < s.left.val)), last) ∧
      (last.left.val ≤ 0 ↔ s.left.val ≤ n) := by
  induction n generalizing s with
  | zero => exact ⟨s, by simp [countMany], by simp⟩
  | succ n ih =>
    obtain ⟨next, hone, hleft⟩ := one_element_is_counted_iff_one_was_left s
    obtain ⟨last, hmany, hlast⟩ := ih next
    refine ⟨last, ?_, ?_⟩
    · have hanswers : (List.range n).map (fun i : Nat => decide ((i : Int) < next.left.val)) =
          (List.range n).map ((fun i : Nat => decide ((i : Int) < s.left.val)) ∘ Nat.succ) := by
        apply List.map_congr_left
        intro i _
        simp only [Function.comp, decide_eq_decide, hleft]
        split <;> grind
      rw [hanswers] at hmany
      simp [countMany, hone, hmany, List.range_succ_eq_map]
    · rw [hlast, hleft]
      split <;> grind

/- Informal: from the count of the user on, exactly the elements with a position below the count are counted.
`take` emits those (`Ops.scala:361-364`) and `drop` drops them (`Ops.scala:390-393`). A count of zero or less counts
none (`FlowDropSpec.scala:38-46`, `FlowTakeSpec.scala:46-56`). -/
theorem exactly_the_first_elements_are_counted (count : I64) (n : Nat) :
    ∃ last, (do let s ← counting.elements_left.ElementsLeft.new count; countMany n s) =
      ok ((List.range n).map (fun i : Nat => decide ((i : Int) < count.val)), last) := by
  obtain ⟨last, h, _⟩ := counting_many n { left := count }
  exact ⟨last, by simpa [starts_with_the_count] using h⟩

/- Informal: behind `n` elements nothing is left exactly when the count is at most `n`, so `take` ends with
its last element and not before (`Ops.scala:365`). -/
theorem nothing_is_left_once_the_count_is_reached (count : I64) (n : Nat) :
    (do
      let s ← counting.elements_left.ElementsLeft.new count
      let (_, last) ← countMany n s
      counting.elements_left.ElementsLeft.is_empty last) = ok (decide (count.val ≤ n)) := by
  obtain ⟨last, h, hlast⟩ := counting_many n { left := count }
  simp [starts_with_the_count, h, nothing_is_left_iff_the_count_is_not_positive, hlast]

/- Informal: `private var index = 0L` (`ZipWithIndex.scala:37`). -/
theorem the_first_index_is_zero :
    counting.element_index.ElementIndex.new = ok { index := 0#i64 } := rfl

/- Informal: the element gets the index as it is, and then `index += 1` wraps as a `Long` does
(`ZipWithIndex.scala:39-40`). -/
theorem an_element_gets_the_index_and_the_next_one_follows (s : ElementIndex) :
    ∃ after, counting.element_index.ElementIndex.advance s = ok (s.index, after) ∧
      after.index.val = Int.bmod (s.index.val + 1) (2 ^ 64) := by
  refine ⟨{ index := core.num.I64.wrapping_add s.index 1#i64 }, by
    simp [counting.element_index.ElementIndex.advance, lift], ?_⟩
  rw [core.num.I64.wrapping_add_val_eq]
  rfl

/-- Gives `n` elements their indices. -/
def indexMany : Nat → ElementIndex → Result (List I64 × ElementIndex)
  | 0, s => ok ([], s)
  | n + 1, s => do
    let (index, next) ← counting.element_index.ElementIndex.advance s
    let (indices, last) ← indexMany n next
    ok (index :: indices, last)

/-- The indices go on from `start`, modulo the range of a `Long`. -/
theorem indexing_many (n : Nat) (start : Int) (s : ElementIndex) (h : s.index.val = Int.bmod start (2 ^ 64)) :
    ∃ indices last, indexMany n s = ok (indices, last) ∧
      indices.map (·.val) = (List.range n).map (fun i : Nat => Int.bmod (start + (i : Int)) (2 ^ 64)) := by
  induction n generalizing s start with
  | zero => exact ⟨[], s, rfl, rfl⟩
  | succ n ih =>
    obtain ⟨next, hone, hnext⟩ := an_element_gets_the_index_and_the_next_one_follows s
    have hstart : next.index.val = Int.bmod (start + 1) (2 ^ 64) := by
      rw [hnext, h, Int.bmod_add_bmod]
    obtain ⟨indices, last, hmany, hindices⟩ := ih (start + 1) next hstart
    refine ⟨s.index :: indices, last, by simp [indexMany, hone, hmany], ?_⟩
    simp only [List.map_cons, hindices, h, List.range_succ_eq_map, List.map_map]
    congr 1
    · simp
    · apply List.map_congr_left
      intro i _
      simp only [Function.comp, Nat.succ_eq_add_one, Nat.cast_add, Nat.cast_one]
      congr 1
      ring

/- Informal: the element with the number `i` gets the index `i`, starting at zero, as a `Long`
(`ZipWithIndex.scala:37-41`). -/
theorem the_indices_count_the_elements (n : Nat) :
    ∃ indices last, (do let s ← counting.element_index.ElementIndex.new; indexMany n s) = ok (indices, last) ∧
      indices.map (·.val) = (List.range n).map (fun i : Nat => Int.bmod (i : Int) (2 ^ 64)) := by
  obtain ⟨indices, last, h, hi⟩ := indexing_many n 0 { index := 0#i64 } (by simp)
  exact ⟨indices, last, by simpa [the_first_index_is_zero] using h, by simpa using hi⟩

end StreamDomain.Proofs
