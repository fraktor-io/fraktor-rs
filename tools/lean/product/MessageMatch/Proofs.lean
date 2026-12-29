-- SPDX-License-Identifier: Apache-2.0
import MessageMatch.Funs
import MessageMatch.Spec

/-! `crates/actor-testkit/bundle/specs/interface/message_match_contract.qnt`,
action `check` and `invariant`. A search needs a witness in the remaining
suffix. Each outer scan appends exactly the positions with no witness, so
two empty outputs are equivalent to mutual coverage. -/
namespace MessageMatch.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_domain.collections.message_mismatch MessageMatch.Spec

private theorem unmatched_cons {α : Type} (p : α → Bool) (x : α) (xs : List α) (i : Nat) :
    unmatched p i (x :: xs) =
      if p x then unmatched p (i + 1) xs else i :: unmatched p (i + 1) xs := by
  cases h : p x <;> simp [unmatched, List.zipIdx_cons, h]

private theorem unmatched_nil {α : Type} (p : α → Bool) (xs : List α) (i : Nat) :
    unmatched p i xs = [] ↔ ∀ x ∈ xs, p x = true := by
  induction xs generalizing i with
  | nil => simp [unmatched]
  | cons x xs ih => cases h : p x <;> simp [unmatched_cons, h, ih]

private theorem search {α : Type} (xs : Slice α) (p : α → Bool)
    (run : Usize → Result Bool)
    (body : ∀ i, run i = do
      if i < Slice.len xs then
        let x ← Slice.index_usize xs i
        if p x then ok true else
          let j ← i + 1#usize
          run j
      else ok false) :
    ∀ (n : Nat) (i : Usize), i.val + n = xs.val.length →
      run i ⦃ b => b = (xs.val.drop i.val).any p ⦄ := by
  intro n
  induction n with
  | zero =>
    intro i hi
    have stop : ¬ i < Slice.len xs := by scalar_tac
    rw [body, List.drop_eq_nil_of_le (by scalar_tac)]
    simp [stop, WP.spec_ok]
  | succ n ih =>
    intro i hi
    have go : i < Slice.len xs := by scalar_tac
    have h : i.val < xs.val.length := by scalar_tac
    rw [body, List.drop_eq_getElem_cons h]
    simp only [go, ↓reduceIte]
    apply WP.spec_bind (Slice.index_usize_spec xs i h)
    intro x hx
    rw [← hx]
    cases hit : p x
    · simp only [Bool.false_eq_true, ↓reduceIte]
      step as ⟨next, hn⟩
      apply WP.spec_mono (ih next (by scalar_tac))
      intro b hb
      simp [hb, hn, hit]
    · simp [WP.spec_ok, hit]

private abbrev Indices := alloc.vec.Vec Usize

private theorem collect {α : Type} (xs : Slice α) (p : α → Bool) (test : α → Result Bool)
    (test_ok : ∀ x, test x ⦃ b => b = p x ⦄)
    (run : Indices → Usize → Result Indices)
    (body : ∀ acc i, run acc i = do
      if i < Slice.len xs then
        let x ← Slice.index_usize xs i
        let hit ← test x
        let out ← if hit then ok acc else alloc.vec.Vec.push acc i
        let j ← i + 1#usize
        run out j
      else ok acc) :
    ∀ (n : Nat) (acc : Indices) (i : Usize), i.val + n = xs.val.length → acc.val.length ≤ i.val →
      run acc i ⦃ out => out.val.map (·.val) = acc.val.map (·.val) ++ unmatched p i.val (xs.val.drop i.val) ⦄ := by
  intro n
  induction n with
  | zero =>
    intro acc i hi _
    have stop : ¬ i < Slice.len xs := by scalar_tac
    rw [body, List.drop_eq_nil_of_le (by scalar_tac)]
    simp [stop, WP.spec_ok, unmatched]
  | succ n ih =>
    intro acc i hi bound
    have go : i < Slice.len xs := by scalar_tac
    have h : i.val < xs.val.length := by scalar_tac
    rw [body, List.drop_eq_getElem_cons h, unmatched_cons]
    simp only [go, ↓reduceIte]
    apply WP.spec_bind (Slice.index_usize_spec xs i h)
    intro x hx
    apply WP.spec_bind (test_ok x)
    intro hit hh
    rw [← hx, ← hh]
    cases hit
    · simp only [Bool.false_eq_true, ↓reduceIte]
      apply WP.spec_bind (alloc.vec.Vec.push_spec acc i (by scalar_tac))
      intro acc' ha
      step as ⟨next, hn⟩
      apply WP.spec_mono (ih acc' next (by scalar_tac) (by rw [ha, List.length_append]; simp; scalar_tac))
      intro out ho
      simp [ho, ha, hn]
    · simp only [↓reduceIte, bind_ok]
      step as ⟨next, hn⟩
      apply WP.spec_mono (ih acc next (by scalar_tac) (by scalar_tac))
      intro out ho
      simp [ho, hn]

variable {M E : Type}

/-- The adapter supplies message equality. Model every pure binary relation,
including ones for which symmetry, reflexivity or transitivity do not hold. -/
def comparison : core.ops.function.Fn (M → E → Bool) (M × E) Bool where
  FnMutInst := {
    FnOnceInst := { call_once := fun eq pair => ok (eq pair.1 pair.2) }
    call_mut := fun eq pair => ok (eq pair.1 pair.2, eq)
  }
  call := fun eq pair => ok (eq pair.1 pair.2)

private theorem any_result (eq : M → E → Bool) (m : M) (xs : Slice E) :
    MessageMismatch.any_of comparison m xs eq ⦃ b => b = xs.val.any (eq m) ⦄ := by
  have body := search xs (eq m) (MessageMismatch.any_of_loop comparison m xs eq)
  have result := body (by
    intro i
    rw [MessageMismatch.any_of_loop]
    simp only [comparison, bind_ok]) xs.val.length 0#usize (by simp)
  simpa [MessageMismatch.any_of] using result

private theorem received_result (eq : M → E → Bool) (e : E) (ys : Slice M) :
    MessageMismatch.was_received comparison e ys eq ⦃ b => b = ys.val.any (fun m => eq m e) ⦄ := by
  have body := search ys (fun m => eq m e) (MessageMismatch.was_received_loop comparison e ys eq)
  have result := body (by
    intro i
    rw [MessageMismatch.was_received_loop]
    simp only [comparison, bind_ok]) ys.val.length 0#usize (by simp)
  simpa [MessageMismatch.was_received] using result

theorem any_of_refines (eq : M → E → Bool) (m : M) (xs : Slice E) :
    MessageMismatch.any_of comparison m xs eq ⦃ b => b = true ↔ AnyOf eq m xs.val ⦄ := by
  apply WP.spec_mono (any_result eq m xs)
  intro b hb
  rw [hb, List.any_eq_true]
  rfl

private theorem missing_result (eq : M → E → Bool) (xs : Slice E) (ys : Slice M) :
    MessageMismatch.all_of_loop0 comparison xs ys eq (alloc.vec.Vec.new Usize) 0#usize
      ⦃ v => v.val.map (·.val) = unmatched (fun e => ys.val.any (fun m => eq m e)) 0 xs.val ⦄ := by
  have scan := collect xs (fun e => ys.val.any (fun m => eq m e))
    (fun e => MessageMismatch.was_received comparison e ys eq) (fun e => received_result eq e ys)
    (MessageMismatch.all_of_loop0 comparison xs ys eq)
  have result := scan (by intro acc i; rw [MessageMismatch.all_of_loop0])
    xs.val.length (alloc.vec.Vec.new Usize) 0#usize (by simp) (by simp)
  simpa using result

private theorem unexpected_result (eq : M → E → Bool) (xs : Slice E) (ys : Slice M) :
    MessageMismatch.all_of_loop1 comparison xs ys eq (alloc.vec.Vec.new Usize) 0#usize
      ⦃ v => v.val.map (·.val) = unmatched (fun m => xs.val.any (eq m)) 0 ys.val ⦄ := by
  have scan := collect ys (fun m => xs.val.any (eq m))
    (fun m => MessageMismatch.any_of comparison m xs eq) (fun m => any_result eq m xs)
    (MessageMismatch.all_of_loop1 comparison xs ys eq)
  have result := scan (by intro acc i; rw [MessageMismatch.all_of_loop1])
    ys.val.length (alloc.vec.Vec.new Usize) 0#usize (by simp) (by simp)
  simpa using result

/-- Success means mutual coverage. Failure reports both ordered differences,
even when only one side has an unmatched entry. -/
theorem all_of_refines (eq : M → E → Bool) (xs : Slice E) (ys : Slice M) :
    MessageMismatch.all_of comparison xs ys eq ⦃ result =>
      (result = none ↔ AllOf eq xs.val ys.val) ∧
      ∀ diff, result = some diff →
        diff.missing.val.map (·.val) = unmatched (fun e => ys.val.any (fun m => eq m e)) 0 xs.val ∧
        diff.unexpected.val.map (·.val) = unmatched (fun m => xs.val.any (eq m)) 0 ys.val ⦄ := by
  unfold MessageMismatch.all_of
  apply WP.spec_bind (missing_result eq xs ys)
  intro missing hm
  apply WP.spec_bind (unexpected_result eq xs ys)
  intro unexpected hu
  have both : AllOf eq xs.val ys.val ↔ missing.length = 0 ∧ unexpected.length = 0 := by
    change _ ↔ missing.val.length = 0 ∧ unexpected.val.length = 0
    rw [List.length_eq_zero_iff, List.length_eq_zero_iff,
      ← List.map_eq_nil_iff (f := fun x : Usize => x.val),
      ← List.map_eq_nil_iff (l := unexpected.val) (f := fun x : Usize => x.val), hm, hu]
    simp only [unmatched_nil, AllOf, AnyOf, List.any_eq_true]
  apply WP.spec_bind (alloc.vec.Vec.is_empty.spec missing)
  intro empty he
  by_cases h : missing.length = 0
  · simp only [he, h, ↓reduceIte]
    apply WP.spec_bind (alloc.vec.Vec.is_empty.spec unexpected)
    intro empty' he'
    by_cases h' : unexpected.length = 0 <;> simp [WP.spec_ok, he', both, h, h', hm, hu]
  · simp [WP.spec_ok, he, both, h, hm, hu]

end MessageMatch.Proofs
