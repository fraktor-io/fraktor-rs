import HeavyQueueGuard
import ExtensionRegistration.Funs
import ExtensionRegistration.Spec

/-!
Refinement of `prepares`, `keepFirst` and `joinPreparations` in
`crates/fraktor-actor/specs/extension_registry.qnt` by the preparation order of
`crates/fraktor-actor-kernel-domain/src/extension/preparation_order.rs`, which
`bootJoined` joins with `then` and `prepend_to`, and the properties
`joinedRunsFirstPreparations` relies on: the left order stays in front, each
extension keeps its first preparation itself, the selection order is kept, and
no extension is prepared twice.
-/

namespace ExtensionRegistration.Preparation

open Aeneas Aeneas.Std Result fraktor_actor_kernel_domain
open ExtensionRegistration.Spec

section Model

variable {K S : Type} [DecidableEq K]

theorem prepares_append (first later : List (K × S)) (key : K) :
    Prepares (first ++ later) key = (Prepares first key || Prepares later key) := by
  simp [Prepares, List.any_append]

theorem prepares_eq_find_isSome (order : List (K × S)) (key : K) :
    Prepares order key = (order.find? (fun step => decide (step.1 = key))).isSome := by
  unfold Prepares
  induction order with
  | nil => simp
  | cons head tail ih =>
    by_cases same : head.1 = key
    · simp [same]
    · simp [same, ih]

theorem join_cons (first : List (K × S)) (step : K × S) (rest : List (K × S)) :
    JoinPreparations first (step :: rest) = JoinPreparations (KeepFirst first step) rest := rfl

theorem join_append (first later more : List (K × S)) :
    JoinPreparations first (later ++ more) = JoinPreparations (JoinPreparations first later) more := by
  simp [JoinPreparations, List.foldl_append]

/-- The left order stays in front, unchanged: its preparations win. -/
theorem join_keeps_left_in_front (first later : List (K × S)) :
    List.IsPrefix first (JoinPreparations first later) := by
  induction later generalizing first with
  | nil => exact List.prefix_refl first
  | cons step rest ih =>
    rw [join_cons]
    refine List.IsPrefix.trans ?_ (ih (KeepFirst first step))
    unfold KeepFirst
    split
    · exact List.prefix_refl first
    · exact List.prefix_append first [step]

/-- The joined preparations keep the order they were selected in. -/
theorem join_keeps_selection_order (first later : List (K × S)) :
    List.Sublist (JoinPreparations first later) (first ++ later) := by
  induction later generalizing first with
  | nil => simp [JoinPreparations]
  | cons step rest ih =>
    rw [join_cons]
    refine (ih (KeepFirst first step)).trans ?_
    unfold KeepFirst
    split
    · exact (List.sublist_append_right [step] rest |>.append_left first).trans
        (by simp [List.Sublist.refl])
    · simp

/-- Each extension keeps its first preparation itself. -/
theorem join_keeps_first_preparation (first later : List (K × S)) (key : K) :
    (JoinPreparations first later).find? (fun step => decide (step.1 = key)) =
      (first ++ later).find? (fun step => decide (step.1 = key)) := by
  induction later generalizing first with
  | nil => simp [JoinPreparations]
  | cons step rest ih =>
    rw [join_cons, ih]
    unfold KeepFirst
    split
    · rename_i prepared
      by_cases same : step.1 = key
      · have found : (first.find? (fun s => decide (s.1 = key))).isSome := by
          rw [← prepares_eq_find_isSome, ← same]; exact prepared
        obtain ⟨hit, hhit⟩ := Option.isSome_iff_exists.mp found
        simp [List.find?_append, hhit]
      · simp [List.find?_append, same]
    · simp

/-- Joining never prepares an extension twice. -/
theorem join_prepares_each_extension_once (first later : List (K × S))
    (unique : (first.map Prod.fst).Nodup) :
    ((JoinPreparations first later).map Prod.fst).Nodup := by
  induction later generalizing first with
  | nil => simpa [JoinPreparations] using unique
  | cons step rest ih =>
    rw [join_cons]
    apply ih
    unfold KeepFirst
    split
    · exact unique
    · rename_i absent
      have : step.1 ∉ first.map Prod.fst := by
        intro mem
        apply absent
        obtain ⟨other, hother, hkey⟩ := List.mem_map.mp mem
        simp only [Prepares, List.any_eq_true, decide_eq_true_eq]
        exact ⟨other, hother, hkey⟩
      rw [List.map_append, List.map_singleton, List.nodup_append_comm, List.singleton_append]
      exact List.Nodup.cons this unique

theorem join_length_le (first later : List (K × S)) :
    (JoinPreparations first later).length ≤ first.length + later.length := by
  have := (join_keeps_selection_order first later).length_le
  simpa using this

end Model

section Rust

variable {K S : Type} [DecidableEq K]

abbrev RustOrder (K S : Type) := extension.preparation_order.PreparationOrder K S

/-- The extension identities are compared exactly, as `TypeId` is. -/
def ExactIdentity (eqK : core.cmp.PartialEq K K) : Prop :=
  ∀ left right, eqK.eq left right = ok (decide (left = right))

variable (copyK : core.marker.Copy K) (eqK : core.cmp.PartialEq K K) (copyS : core.marker.Copy S)

omit [DecidableEq K] in
theorem new_refines (key : K) (step : S) :
    extension.preparation_order.PreparationOrder.new copyK eqK copyS key step ⦃ order =>
      order.steps.val = [(key, step)] ⦄ := by
  unfold extension.preparation_order.PreparationOrder.new
  step*

private theorem prepares_loop_refines (exact : ExactIdentity eqK) (order : RustOrder K S) (key : K) :
    ∀ index : Usize, index.val ≤ order.steps.length →
      Prepares (order.steps.val.take index.val) key = false →
      extension.preparation_order.PreparationOrder.prepares_loop eqK order key index ⦃ found =>
        found = Prepares order.steps.val key ⦄ := by
  intro index bound unseen
  unfold extension.preparation_order.PreparationOrder.prepares_loop
  refine loop.spec_decr_nat (fun index : Usize => order.steps.length - index.val)
    (fun index => index.val ≤ order.steps.length ∧
      Prepares (order.steps.val.take index.val) key = false) _ _ _ ?_ ⟨bound, unseen⟩
  intro index ⟨bound, unseen⟩
  unfold extension.preparation_order.PreparationOrder.prepares_loop.body
  by_cases inside : index.val < order.steps.length
  · have hlt : index < alloc.vec.Vec.len order.steps := by scalar_tac
    simp only [hlt, ite_true]
    step as ⟨current, prepare, hpair⟩
    have extended : order.steps.val.take (index.val + 1) = order.steps.val.take index.val ++ [(current, prepare)] := by
      rw [List.take_succ_eq_append_getElem inside]
      congr 2
      exact hpair.symm
    have hmem : (current, prepare) ∈ order.steps.val := by
      convert List.getElem_mem inside using 1
    simp only [exact current key, bind_ok]
    by_cases same : current = key
    · have hit : Prepares order.steps.val key = true := by
        simp only [Prepares, List.any_eq_true, decide_eq_true_eq]
        exact ⟨_, hmem, same⟩
      simp only [same, decide_true, ite_true, WP.spec_ok, hit]
    · simp only [same, decide_false, Bool.false_eq_true, ite_false]
      step as ⟨next, hnext⟩
      refine ⟨by scalar_tac, ?_, by scalar_tac⟩
      rw [hnext, extended, prepares_append, unseen]
      simp [Prepares, same]
  · have hge : ¬ index < alloc.vec.Vec.len order.steps := by scalar_tac
    have whole : order.steps.val.take index.val = order.steps.val := by
      apply List.take_of_length_le
      scalar_tac
    simp only [hge, ite_false, WP.spec_ok]
    rw [← whole]
    exact unseen.symm

theorem prepares_refines (exact : ExactIdentity eqK) (order : RustOrder K S) (key : K) :
    extension.preparation_order.PreparationOrder.prepares copyK eqK copyS order key ⦃ found =>
      found = Prepares order.steps.val key ⦄ := by
  unfold extension.preparation_order.PreparationOrder.prepares
  exact prepares_loop_refines eqK exact order key 0#usize (by simp) (by simp [Prepares])

private theorem then_loop_refines (exact : ExactIdentity eqK) (first later : RustOrder K S)
    (room : first.steps.length + later.steps.length ≤ Usize.max) :
    ∀ (self : RustOrder K S) (index : Usize), index.val ≤ later.steps.length →
      self.steps.val = JoinPreparations first.steps.val (later.steps.val.take index.val) →
      extension.preparation_order.PreparationOrder.then_loop copyK eqK copyS self later index ⦃ joined =>
        joined.steps.val = JoinPreparations first.steps.val later.steps.val ⦄ := by
  intro self index bound joinedSoFar
  unfold extension.preparation_order.PreparationOrder.then_loop
  refine loop.spec_decr_nat (fun state : RustOrder K S × Usize => later.steps.length - state.2.val)
    (fun state => state.2.val ≤ later.steps.length ∧
      state.1.steps.val = JoinPreparations first.steps.val (later.steps.val.take state.2.val)) _ _ _ ?_
    ⟨bound, joinedSoFar⟩
  rintro ⟨self, index⟩ ⟨bound, joinedSoFar⟩
  unfold extension.preparation_order.PreparationOrder.then_loop.body
  by_cases inside : index.val < later.steps.length
  · have hlt : index < alloc.vec.Vec.len later.steps := by scalar_tac
    have taken : (later.steps.val.take index.val).length = index.val := by
      simp only [List.length_take]; scalar_tac
    have short : self.steps.val.length < Usize.max := by
      have := join_length_le first.steps.val (later.steps.val.take index.val)
      rw [← joinedSoFar, taken] at this
      simp only [alloc.vec.Vec.length] at room
      scalar_tac
    simp only [hlt, ite_true]
    step as ⟨current, prepare, hpair⟩
    have extended : later.steps.val.take (index.val + 1) = later.steps.val.take index.val ++ [(current, prepare)] := by
      rw [List.take_succ_eq_append_getElem inside]
      congr 2
      exact hpair.symm
    apply WP.spec_bind (prepares_refines copyK eqK copyS exact self current)
    intro found hfound
    rw [hfound]
    by_cases prepared : Prepares self.steps.val current = true
    · simp only [prepared, ite_true]
      step as ⟨next, hnext⟩
      refine ⟨by scalar_tac, ?_, by scalar_tac⟩
      rw [hnext, extended, join_append, ← joinedSoFar]
      simp [JoinPreparations, KeepFirst, prepared]
    · simp only [prepared, Bool.false_eq_true, ite_false]
      step as ⟨pushed, hpushed⟩
      step as ⟨next, hnext⟩
      refine ⟨by scalar_tac, ?_, by scalar_tac⟩
      rw [hpushed, hnext, extended, join_append, ← joinedSoFar]
      simp [JoinPreparations, KeepFirst, prepared]
  · have hge : ¬ index < alloc.vec.Vec.len later.steps := by scalar_tac
    have whole : later.steps.val.take index.val = later.steps.val := by
      apply List.take_of_length_le
      scalar_tac
    simp only [hge, ite_false]
    simpa [whole] using joinedSoFar

/-- `then` keeps the preparations of `self` and adds those of `later` for
extensions not prepared yet, as `joinPreparations` does. -/
theorem then_refines (exact : ExactIdentity eqK) (first later : RustOrder K S)
    (room : first.steps.length + later.steps.length ≤ Usize.max) :
    extension.preparation_order.PreparationOrder.then copyK eqK copyS first later ⦃ joined =>
      joined.steps.val = JoinPreparations first.steps.val later.steps.val ⦄ := by
  unfold extension.preparation_order.PreparationOrder.then
  exact then_loop_refines copyK eqK copyS exact first later room first 0#usize (by simp)
    (by simp [JoinPreparations])

/-- `prepend_to` puts its own preparations ahead of the selected ones. -/
theorem prepend_to_refines (exact : ExactIdentity eqK) (first : RustOrder K S) (selected : Option (RustOrder K S))
    (room : ∀ order, selected = some order → first.steps.length + order.steps.length ≤ Usize.max) :
    extension.preparation_order.PreparationOrder.prepend_to copyK eqK copyS first selected ⦃ joined =>
      joined.steps.val = JoinPreparations first.steps.val ((selected.map (·.steps.val)).getD []) ⦄ := by
  unfold extension.preparation_order.PreparationOrder.prepend_to
  cases selected with
  | none => simp [JoinPreparations, WP.spec_ok]
  | some order => simpa using then_refines copyK eqK copyS exact first order (room order rfl)

omit [DecidableEq K] in
theorem steps_refines (order : RustOrder K S) :
    extension.preparation_order.PreparationOrder.impl.steps copyK eqK copyS order ⦃ steps =>
      steps.val = order.steps.val ⦄ := by
  simp [extension.preparation_order.PreparationOrder.impl.steps, alloc.vec.Vec.deref]

/-- In both joins the left order wins: it stays in front, each extension keeps
its first preparation itself, the selection order is kept, and an order
without a repeated extension never gains one. -/
theorem then_keeps_first_preparations (exact : ExactIdentity eqK) (first later : RustOrder K S)
    (room : first.steps.length + later.steps.length ≤ Usize.max) :
    extension.preparation_order.PreparationOrder.then copyK eqK copyS first later ⦃ joined =>
      List.IsPrefix first.steps.val joined.steps.val ∧
      (∀ key, joined.steps.val.find? (fun step => decide (step.1 = key)) =
        (first.steps.val ++ later.steps.val).find? (fun step => decide (step.1 = key))) ∧
      List.Sublist joined.steps.val (first.steps.val ++ later.steps.val) ∧
      ((first.steps.val.map Prod.fst).Nodup → (joined.steps.val.map Prod.fst).Nodup) ⦄ := by
  apply WP.spec_mono (then_refines copyK eqK copyS exact first later room)
  intro joined hjoined
  rw [hjoined]
  exact ⟨join_keeps_left_in_front _ _, join_keeps_first_preparation _ _, join_keeps_selection_order _ _,
    join_prepares_each_extension_once _ _⟩

theorem prepend_to_keeps_first_preparations (exact : ExactIdentity eqK) (first selected : RustOrder K S)
    (room : first.steps.length + selected.steps.length ≤ Usize.max) :
    extension.preparation_order.PreparationOrder.prepend_to copyK eqK copyS first (some selected) ⦃ joined =>
      List.IsPrefix first.steps.val joined.steps.val ∧
      (∀ key, joined.steps.val.find? (fun step => decide (step.1 = key)) =
        (first.steps.val ++ selected.steps.val).find? (fun step => decide (step.1 = key))) ∧
      List.Sublist joined.steps.val (first.steps.val ++ selected.steps.val) ∧
      ((first.steps.val.map Prod.fst).Nodup → (joined.steps.val.map Prod.fst).Nodup) ⦄ := by
  simpa [extension.preparation_order.PreparationOrder.prepend_to] using
    then_keeps_first_preparations copyK eqK copyS exact first selected room

omit [DecidableEq K] in
/-- A new order prepares its one extension once. -/
theorem new_prepares_once (key : K) (step : S) :
    extension.preparation_order.PreparationOrder.new copyK eqK copyS key step ⦃ order =>
      (order.steps.val.map Prod.fst).Nodup ⦄ := by
  apply WP.spec_mono (new_refines copyK eqK copyS key step)
  intro order horder
  simp [horder]

end Rust

end ExtensionRegistration.Preparation
