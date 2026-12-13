import HeavyQueueGuard
/-
Proofs about `RoundRobinCursor` (`crates/fraktor-actor-typed-domain/src/routing/round_robin_cursor.rs`,
#2626) against `RoundRobinCursor.Spec`, translated from
`crates/fraktor-actor-typed/specs/typed_pool_router.qnt`: `selectIdx` and the `nextIdx' = idx + 1`
of the action `route`, `firstDiffIndex` and `updatedIdx` of the action `handleTerminated`, and the
invariant `cursorBounded`. `no_skip_on_removal` states the run `keepsRoutingAfterStopTest`
(Pekko v2.0.0 `RoutingLogicSpec.scala:47-61`, "not skip one on removal") for any sorted routees.
-/
import RoundRobinCursor.Generated
import RoundRobinCursor.Spec

namespace RoundRobinCursor.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_typed_domain

abbrev Cursor := routing.round_robin_cursor.RoundRobinCursor

/-! ## Spec lemmas -/

theorem first_diff_index_nil_right {α : Type _} [DecidableEq α] (current : List α) :
    Spec.firstDiffIndex current [] = 0 := by
  cases current <;> rfl

/- Informal: past the common prefix of `i` equal entries, the count goes on from the `i`-th. -/
theorem first_diff_index_drop {α : Type _} [DecidableEq α] (current updated : List α) (i : Nat)
    (hc : i < current.length) (hu : i < updated.length) :
    Spec.firstDiffIndex (current.drop i) (updated.drop i) =
      if current[i] = updated[i] then Spec.firstDiffIndex (current.drop (i + 1)) (updated.drop (i + 1)) + 1
      else 0 := by
  rw [List.drop_eq_getElem_cons hc, List.drop_eq_getElem_cons hu]
  rfl

theorem updated_idx_le (cursor firstDiff : Nat) : Spec.updatedIdx cursor firstDiff ≤ cursor := by
  unfold Spec.updatedIdx
  split <;> agrind

/- Informal: removing the entry at `p` from a list without duplicates keeps the first `p` entries
and changes the `p`-th, since the entry after it differs from it. -/
theorem first_diff_index_erase {α : Type _} [DecidableEq α] :
    ∀ (routees : List α) (p : Nat), routees.Nodup → p < routees.length →
      Spec.firstDiffIndex routees (routees.eraseIdx p) = p := by
  intro routees
  induction routees with
  | nil => intro p _ hp; simp at hp
  | cons a rest ih =>
    intro p hNodup hp
    cases p with
    | zero =>
      cases rest with
      | nil => rfl
      | cons b rest' =>
        have hab : a ≠ b := by
          intro h
          simp_all
        simp [Spec.firstDiffIndex, List.eraseIdx, hab]
    | succ q =>
      have hNodup' : rest.Nodup := (List.nodup_cons.mp hNodup).2
      have hq : q < rest.length := by simp at hp; agrind
      simp [Spec.firstDiffIndex, List.eraseIdx, ih q hNodup' hq]

/- Informal: the removed entry lies before the cursor, so the cursor steps back once and points
at the entry that followed it before. -/
theorem no_skip_on_removal {α : Type _} [DecidableEq α] (routees : List α) (p cursor : Nat)
    (hNodup : routees.Nodup) (hp : p < cursor) (hCursor : cursor < routees.length) :
    ∃ (h : Spec.updatedIdx cursor (Spec.firstDiffIndex routees (routees.eraseIdx p)) <
        (routees.eraseIdx p).length),
      (routees.eraseIdx p)[Spec.updatedIdx cursor (Spec.firstDiffIndex routees (routees.eraseIdx p))] =
        routees[cursor] := by
  have hfd := first_diff_index_erase routees p hNodup (by agrind)
  have hIdx : Spec.updatedIdx cursor (Spec.firstDiffIndex routees (routees.eraseIdx p)) = cursor - 1 := by
    rw [hfd]
    unfold Spec.updatedIdx
    simp [hp]
  have hLen : (routees.eraseIdx p).length = routees.length - 1 := by
    rw [List.length_eraseIdx]
    simp [show p < routees.length by agrind]
  refine ⟨by rw [hIdx, hLen]; agrind, ?_⟩
  simp only [hIdx]
  rw [List.getElem_eraseIdx_of_ge (h := by agrind)]
  · congr 1
    agrind
  · exact Nat.le_sub_one_of_lt hp

/-! ## Refinement of the Rust cursor -/

/- Informal: both branches select `selected`, and `selected + 1` fits since `selected` is `0` or
below `routee_count`. -/
theorem select_refines (self : Cursor) (count : Usize) :
    routing.round_robin_cursor.RoundRobinCursor.select self count ⦃ r =>
      r.1.val = Spec.selectIdx self.next_index.val count.val ∧
        r.2.next_index.val = Spec.selectNext self.next_index.val count.val ⦄ := by
  unfold routing.round_robin_cursor.RoundRobinCursor.select Spec.selectNext Spec.selectIdx
  split
  · rename_i hPast
    have hPast' : self.next_index.val ≥ count.val := by scalar_tac
    step*
  · rename_i hBefore
    have hBefore' : ¬ self.next_index.val ≥ count.val := by scalar_tac
    step*

/- Informal: with at least one routee, `selectIdx` is below the count and the cursor stops at
most at the count. -/
theorem select_in_bounds (self : Cursor) (count : Usize) (hCount : 0 < count.val) :
    routing.round_robin_cursor.RoundRobinCursor.select self count ⦃ r =>
      r.1.val < count.val ∧ Spec.CursorBounded r.2.next_index.val count.val ⦄ := by
  apply WP.spec_mono (select_refines self count)
  intro r ⟨hIdx, hNext⟩
  unfold Spec.CursorBounded
  rw [hNext, hIdx]
  unfold Spec.selectNext Spec.selectIdx
  split <;> constructor <;> agrind

/- Informal: induction on the entries of `current` left from `index`; the loop counts the equal
entries from `index`, which is `firstDiffIndex` of the rest of both lists. -/
theorem first_diff_index_loop_refines {R : Type} [DecidableEq R] (inst : core.cmp.PartialEq R R)
    (hEq : ∀ a b, inst.eq a b = ok (decide (a = b))) (current updated : Slice R) :
    ∀ (n : Nat) (index : Usize), current.length - index.val = n → index.val ≤ current.length →
      routing.round_robin_cursor.RoundRobinCursor.first_diff_index_loop inst current updated index ⦃ r =>
        r.val = index.val + Spec.firstDiffIndex (current.val.drop index.val) (updated.val.drop index.val) ⦄ := by
  intro n
  induction n with
  | zero =>
    intro index hn hLe
    rw [routing.round_robin_cursor.RoundRobinCursor.first_diff_index_loop]
    dsimp only
    have hPast : ¬ (index < Slice.len current) := by scalar_tac
    have hDrop : current.val.drop index.val = [] := List.drop_eq_nil_of_le (by scalar_tac)
    simp only [hPast, ↓reduceIte, WP.spec_ok, hDrop]
    simp [Spec.firstDiffIndex]
  | succ k ih =>
    intro index hn hLe
    rw [routing.round_robin_cursor.RoundRobinCursor.first_diff_index_loop]
    dsimp only
    have hInCurrent : index < Slice.len current := by scalar_tac
    simp only [hInCurrent, ↓reduceIte]
    split
    · rename_i hInUpdated
      have hc : index.val < current.val.length := by scalar_tac
      have hu : index.val < updated.val.length := by scalar_tac
      step as ⟨a, ha⟩
      step as ⟨b, hb⟩
      rw [hEq]
      simp only [bind_ok]
      have hStep := first_diff_index_drop current.val updated.val index.val hc hu
      split
      · rename_i hSame
        have hab : current.val[index.val] = updated.val[index.val] := by
          simp only [decide_eq_true_eq] at hSame
          rw [← ha, ← hb]
          exact hSame
        step as ⟨index1, hIndex1⟩
        apply WP.spec_mono (ih index1 (by scalar_tac) (by scalar_tac))
        intro r hr
        rw [hr, hStep, hIndex1]
        simp only [hab, ↓reduceIte]
        agrind
      · rename_i hDiffer
        have hab : ¬ current.val[index.val] = updated.val[index.val] := by
          simp only [decide_eq_true_eq] at hDiffer
          rw [← ha, ← hb]
          exact hDiffer
        simp only [WP.spec_ok]
        rw [hStep]
        simp [hab]
    · rename_i hPastUpdated
      have hDrop : updated.val.drop index.val = [] := List.drop_eq_nil_of_le (by scalar_tac)
      simp only [WP.spec_ok]
      rw [hDrop, first_diff_index_nil_right]
      simp

/- Informal: the loop starts at index 0, where the rest of both lists is the lists. -/
theorem first_diff_index_refines {R : Type} [DecidableEq R] (inst : core.cmp.PartialEq R R)
    (hEq : ∀ a b, inst.eq a b = ok (decide (a = b))) (current updated : Slice R) :
    routing.round_robin_cursor.RoundRobinCursor.first_diff_index inst current updated ⦃ r =>
      r.val = Spec.firstDiffIndex current.val updated.val ⦄ := by
  unfold routing.round_robin_cursor.RoundRobinCursor.first_diff_index
  apply WP.spec_mono
    (first_diff_index_loop_refines inst hEq current updated (current.length - (0#usize).val) 0#usize rfl
      (by simp))
  intro r hr
  simpa using hr

/- Informal: `routees_updated` computes `firstDiffIndex` and steps back as `updatedIdx` does. -/
theorem routees_updated_refines {R : Type} [DecidableEq R] (inst : core.cmp.PartialEq R R)
    (hEq : ∀ a b, inst.eq a b = ok (decide (a = b))) (self : Cursor) (current updated : Slice R) :
    routing.round_robin_cursor.RoundRobinCursor.routees_updated inst self current updated ⦃ c =>
      c.next_index.val =
        Spec.updatedIdx self.next_index.val (Spec.firstDiffIndex current.val updated.val) ⦄ := by
  unfold routing.round_robin_cursor.RoundRobinCursor.routees_updated
  step with first_diff_index_refines inst hEq current updated as ⟨firstDiff, hFirstDiff⟩
  unfold Spec.updatedIdx
  split
  · rename_i hBehind
    have hBehind' : self.next_index.val > Spec.firstDiffIndex current.val updated.val := by scalar_tac
    step*
  · rename_i hAhead
    have hAhead' : ¬ self.next_index.val > Spec.firstDiffIndex current.val updated.val := by scalar_tac
    simp [hAhead']

/- Informal: `updatedIdx` never moves the cursor forward, so any bound of `cursorBounded` survives
the update. -/
theorem routees_updated_keeps_cursor_bounded {R : Type} [DecidableEq R] (inst : core.cmp.PartialEq R R)
    (hEq : ∀ a b, inst.eq a b = ok (decide (a = b))) (self : Cursor) (current updated : Slice R)
    (bound : Nat) (hBounded : Spec.CursorBounded self.next_index.val bound) :
    routing.round_robin_cursor.RoundRobinCursor.routees_updated inst self current updated ⦃ c =>
      c.next_index.val ≤ self.next_index.val ∧ Spec.CursorBounded c.next_index.val bound ⦄ := by
  apply WP.spec_mono (routees_updated_refines inst hEq self current updated)
  intro c hc
  have hLe := updated_idx_le self.next_index.val (Spec.firstDiffIndex current.val updated.val)
  unfold Spec.CursorBounded at *
  constructor <;> agrind

end RoundRobinCursor.Proofs
