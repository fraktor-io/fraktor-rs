/-
Proofs about `HashRingUpdate` (`crates/actor-typed/domain/src/routing/hash_ring_update.rs`, #3167)
against `HashRingUpdate.Spec`, which states the two set differences of Pekko v2.0.0
`RoutingLogic.scala:111-116`. The action `routeKey` of
`crates/actor-typed/kernel/specs/interface/typed_pool_router_contract.qnt` rests on them: a ring that is
kept is the ring of the updated routees, so a key keeps its owner.
-/
import HashRingUpdate.Generated
import HashRingUpdate.Spec

namespace HashRingUpdate.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_typed_domain

abbrev Update := routing.hash_ring_update.HashRingUpdate

/-! ## Spec lemmas -/

theorem unchanged_iff_same_paths {α : Type _} [DecidableEq α] (current updated : List α) :
    Spec.Unchanged current updated ↔ ∀ path, path ∈ current ↔ path ∈ updated := by
  simp only [Spec.Unchanged, Spec.leaving, Spec.arriving, Spec.diff, List.filter_eq_nil_iff,
    decide_eq_true_eq, Decidable.not_not]
  exact ⟨fun h path => ⟨h.1 path, h.2 path⟩, fun h => ⟨fun p => (h p).mp, fun p => (h p).mpr⟩⟩

/- Informal: the first of two ascending lists with the same members is the least member of both,
so the heads are equal, and the rests have the same members again. -/
theorem ascending_ext {α : Type _} (lt : α → α → Prop) (hIrrefl : ∀ a, ¬ lt a a)
    (hTrans : ∀ a b c, lt a b → lt b c → lt a c) :
    ∀ current updated : List α, Spec.Ascending lt current → Spec.Ascending lt updated →
      (∀ path, path ∈ current ↔ path ∈ updated) → current = updated := by
  intro current
  induction current with
  | nil =>
    intro updated _ _ hSame
    cases updated with
    | nil => rfl
    | cons b rest => exact absurd ((hSame b).mpr (by simp)) (by simp)
  | cons a rest ih =>
    intro updated hc hu hSame
    cases updated with
    | nil => exact absurd ((hSame a).mp (by simp)) (by simp)
    | cons b rest' =>
      obtain ⟨ha, hrest⟩ := List.pairwise_cons.mp hc
      obtain ⟨hb, hrest'⟩ := List.pairwise_cons.mp hu
      have hab : a = b := by
        rcases List.mem_cons.mp ((hSame a).mp (by simp)) with h | h
        · exact h
        · rcases List.mem_cons.mp ((hSame b).mpr (by simp)) with h' | h'
          · exact h'.symm
          · exact absurd (hTrans _ _ _ (hb a h) (ha b h')) (hIrrefl b)
      subst hab
      have hTail : ∀ path, path ∈ rest ↔ path ∈ rest' := by
        intro path
        constructor
        · intro h
          rcases List.mem_cons.mp ((hSame path).mp (List.mem_cons_of_mem _ h)) with h' | h'
          · subst h'; exact absurd (ha _ h) (hIrrefl _)
          · exact h'
        · intro h
          rcases List.mem_cons.mp ((hSame path).mpr (List.mem_cons_of_mem _ h)) with h' | h'
          · subst h'; exact absurd (hb _ h) (hIrrefl _)
          · exact h'
      rw [ih rest' hrest hrest' hTail]

/-! ## Refinement of the Rust judgment -/

/- Informal: from equal prefixes of length `index`, the loop stops at a `common` with equal
prefixes, and there either a list ends or the next entries differ. -/
theorem common_prefix_len_loop_spec {P : Type} [DecidableEq P] (inst : core.cmp.PartialEq P P)
    (hEq : ∀ a b, inst.eq a b = ok (decide (a = b))) (current updated : Slice P) :
    ∀ (n : Nat) (index : Usize), current.length - index.val = n →
      index.val ≤ current.length → index.val ≤ updated.length →
      current.val.take index.val = updated.val.take index.val →
      routing.hash_ring_update.HashRingUpdate.common_prefix_len_loop inst current updated index ⦃ r =>
        r.val ≤ current.length ∧ r.val ≤ updated.length ∧
          current.val.take r.val = updated.val.take r.val ∧
          (r.val < current.length → r.val < updated.length →
            current.val[r.val]? ≠ updated.val[r.val]?) ⦄ := by
  intro n
  induction n with
  | zero =>
    intro index hn hc hu hPrefix
    rw [routing.hash_ring_update.HashRingUpdate.common_prefix_len_loop]
    dsimp only
    have hPast : ¬ (index < Slice.len current) := by scalar_tac
    simp only [hPast, ↓reduceIte, WP.spec_ok]
    exact ⟨hc, hu, hPrefix, fun h => absurd h (by scalar_tac)⟩
  | succ k ih =>
    intro index hn hc hu hPrefix
    rw [routing.hash_ring_update.HashRingUpdate.common_prefix_len_loop]
    dsimp only
    have hInCurrent : index < Slice.len current := by scalar_tac
    simp only [hInCurrent, ↓reduceIte]
    split
    · rename_i hInUpdated
      have hc' : index.val < current.val.length := by scalar_tac
      have hu' : index.val < updated.val.length := by scalar_tac
      step as ⟨a, ha⟩
      step as ⟨b, hb⟩
      rw [hEq]
      simp only [bind_ok]
      split
      · rename_i hSame
        have hab : current.val[index.val] = updated.val[index.val] := by
          simp only [decide_eq_true_eq] at hSame
          rw [← ha, ← hb]
          exact hSame
        step as ⟨index1, hIndex1⟩
        apply ih index1 (by scalar_tac) (by scalar_tac) (by scalar_tac)
        rw [hIndex1, List.take_succ_eq_append_getElem hc', List.take_succ_eq_append_getElem hu',
          hPrefix, hab]
      · rename_i hDiffer
        have hab : ¬ current.val[index.val] = updated.val[index.val] := by
          simp only [decide_eq_true_eq] at hDiffer
          rw [← ha, ← hb]
          exact hDiffer
        simp only [WP.spec_ok]
        refine ⟨hc, hu, hPrefix, fun _ _ => ?_⟩
        rw [List.getElem?_eq_getElem hc', List.getElem?_eq_getElem hu']
        simpa using hab
    · rename_i hPastUpdated
      simp only [WP.spec_ok]
      exact ⟨hc, hu, hPrefix, fun _ h => absurd h (by scalar_tac)⟩

/- Informal: the ring is kept exactly when both lists of paths are the same list. -/
theorem keeps_iff_equal {P : Type} [DecidableEq P] (inst : core.cmp.PartialEq P P)
    (hEq : ∀ a b, inst.eq a b = ok (decide (a = b))) (current updated : Slice P) :
    routing.hash_ring_update.HashRingUpdate.between inst current updated ⦃ r =>
      r = .Keep ↔ current.val = updated.val ⦄ := by
  unfold routing.hash_ring_update.HashRingUpdate.between
    routing.hash_ring_update.HashRingUpdate.common_prefix_len
  step with common_prefix_len_loop_spec inst hEq current updated
    (current.length - (0#usize).val) 0#usize rfl (by simp) (by simp) (by simp)
    as ⟨common, hc, hu, hPrefix, hStop⟩
  have hNotEqual : (common.val < current.length ∨ common.val < updated.length) →
      ¬ current.val = updated.val := by
    intro hShort h
    have hLen : current.length = updated.length := congrArg List.length h
    exact hStop (by scalar_tac) (by scalar_tac) (by rw [h])
  split
  · rename_i hCurrent
    split
    · rename_i hUpdated
      have h1 : common.val = current.val.length := by scalar_tac
      have h2 : common.val = updated.val.length := by scalar_tac
      have h : current.val = updated.val := by
        have hAllCurrent : current.val.take common.val = current.val := by
          rw [h1, List.take_length]
        have hAllUpdated : updated.val.take common.val = updated.val := by
          rw [h2, List.take_length]
        rw [← hAllCurrent, hPrefix, hAllUpdated]
      simp [h]
    · rename_i hUpdated
      simpa using hNotEqual (Or.inr (by scalar_tac))
  · rename_i hCurrent
    simpa using hNotEqual (Or.inl (by scalar_tac))

/- Informal: for the keys of two sorted maps, the ring is kept exactly when both set differences
of `routeesUpdated` are empty. -/
theorem keeps_iff_unchanged {P : Type} [DecidableEq P] (inst : core.cmp.PartialEq P P)
    (hEq : ∀ a b, inst.eq a b = ok (decide (a = b))) (lt : P → P → Prop) (hIrrefl : ∀ a, ¬ lt a a)
    (hTrans : ∀ a b c, lt a b → lt b c → lt a c) (current updated : Slice P)
    (hCurrent : Spec.Ascending lt current.val) (hUpdated : Spec.Ascending lt updated.val) :
    routing.hash_ring_update.HashRingUpdate.between inst current updated ⦃ r =>
      r = .Keep ↔ Spec.Unchanged current.val updated.val ⦄ := by
  apply WP.spec_mono (keeps_iff_equal inst hEq current updated)
  intro r hr
  rw [hr, unchanged_iff_same_paths]
  exact ⟨fun h path => by rw [h],
    ascending_ext lt hIrrefl hTrans current.val updated.val hCurrent hUpdated⟩

/- Informal: a path that only one of the lists has makes a new ring, whatever the order of the
lists is. -/
theorem rebuilds_on_changed_membership {P : Type} [DecidableEq P] (inst : core.cmp.PartialEq P P)
    (hEq : ∀ a b, inst.eq a b = ok (decide (a = b))) (current updated : Slice P)
    (hChanged : ¬ Spec.Unchanged current.val updated.val) :
    routing.hash_ring_update.HashRingUpdate.between inst current updated ⦃ r => r = .Rebuild ⦄ := by
  apply WP.spec_mono (keeps_iff_equal inst hEq current updated)
  intro r hr
  cases r with
  | Rebuild => rfl
  | Keep =>
    refine absurd ?_ hChanged
    rw [unchanged_iff_same_paths, hr.mp rfl]
    exact fun _ => Iff.rfl

/- Informal: with no routee before, the ring is kept exactly when there is none after either. -/
theorem empty_ring_keeps_iff_no_routees {P : Type} [DecidableEq P] (inst : core.cmp.PartialEq P P)
    (hEq : ∀ a b, inst.eq a b = ok (decide (a = b))) (current updated : Slice P)
    (hEmpty : current.val = []) :
    routing.hash_ring_update.HashRingUpdate.between inst current updated ⦃ r =>
      r = .Keep ↔ updated.val = [] ⦄ := by
  apply WP.spec_mono (keeps_iff_equal inst hEq current updated)
  intro r hr
  rw [hr, hEmpty]
  exact eq_comm

/- Informal: with no routee after, the ring is kept exactly when there was none before either. -/
theorem no_routees_keep_iff_empty_ring {P : Type} [DecidableEq P] (inst : core.cmp.PartialEq P P)
    (hEq : ∀ a b, inst.eq a b = ok (decide (a = b))) (current updated : Slice P)
    (hEmpty : updated.val = []) :
    routing.hash_ring_update.HashRingUpdate.between inst current updated ⦃ r =>
      r = .Keep ↔ current.val = [] ⦄ := by
  apply WP.spec_mono (keeps_iff_equal inst hEq current updated)
  intro r hr
  rw [hr, hEmpty]

/- Informal: `current` and `updated` are the entries of the old and the new `pathToRefs`. Giving
each path any other actor reference keeps the ring. -/
theorem keeps_when_only_references_change {P R : Type} [DecidableEq P]
    (inst : core.cmp.PartialEq P P) (hEq : ∀ a b, inst.eq a b = ok (decide (a = b)))
    (entries : List (P × R)) (replacement : P × R → R) (current updated : Slice P)
    (hCurrent : current.val = entries.map Prod.fst)
    (hUpdated : updated.val = (entries.map (fun e => (e.1, replacement e))).map Prod.fst) :
    routing.hash_ring_update.HashRingUpdate.between inst current updated ⦃ r => r = .Keep ⦄ := by
  apply WP.spec_mono (keeps_iff_equal inst hEq current updated)
  intro r hr
  apply hr.mpr
  rw [hCurrent, hUpdated, List.map_map]
  rfl

/- Informal: whatever a ring is made of, following the judgment leaves the ring of the updated
paths, so a kept ring is never stale. No order of the paths is asked for. -/
theorem ring_follows_updated_paths {P Ring : Type} [DecidableEq P]
    (inst : core.cmp.PartialEq P P) (hEq : ∀ a b, inst.eq a b = ok (decide (a = b)))
    (ringOf : List P → Ring) (current updated : Slice P) :
    routing.hash_ring_update.HashRingUpdate.between inst current updated ⦃ r =>
      (match r with
        | .Keep => ringOf current.val
        | .Rebuild => ringOf updated.val) = ringOf updated.val ⦄ := by
  apply WP.spec_mono (keeps_iff_equal inst hEq current updated)
  intro r hr
  cases r with
  | Rebuild => rfl
  | Keep => exact congrArg ringOf (hr.mp rfl)

end HashRingUpdate.Proofs
