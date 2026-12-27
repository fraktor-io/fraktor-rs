import RestartHistory.Funs
import DeploySetting.MergeSpec

/-! Proofs about `MergeShape::hides_fallback` (`crates/actor/kernel-domain/src/actor/merge_shape.rs`,
#3128), by which `DeploymentValue::over` of the actor kernel drops a fallback or keeps it as a layer.
The inputs are not restricted: each of the four shapes, with every lowest value and with none. -/

namespace DeploySetting.MergeProofs

open Aeneas Aeneas.Std Result fraktor_actor_kernel_domain DeploySetting.MergeSpec

abbrev Shape := actor.merge_shape.MergeShape

/-- The layer that a value alone is. A delayed merge is no layer. -/
def layerOf : Shape → Option Layer
  | .Scalar => some .scalar
  | .Object => some .object
  | .Substitution => some .substitution
  | .DelayedMerge => none

/-- The lowest layer of a value: of a delayed merge the lowest one it has, else the value itself. -/
def lowestLayer (shape : Shape) (lowest : Option Shape) : Option Layer :=
  match layerOf shape with
  | some layer => some layer
  | none => lowest.bind layerOf

theorem hides_fallback_total (shape : Shape) (lowest : Option Shape) :
    ∃ hides, actor.merge_shape.MergeShape.hides_fallback shape lowest = ok hides ∧
      (hides = true ↔ lowestLayer shape lowest = some .scalar) := by
  rcases lowest with _ | _ | _ | _ | _ <;> cases shape <;>
    simp [actor.merge_shape.MergeShape.hides_fallback, lowestLayer, layerOf]

theorem worth_append (upper lower : List Val) :
    worth (upper ++ lower) = upper.foldr over (worth lower) := by
  simp [worth, List.foldr_append]

/- Informal: whatever stands above, the merge ends at the scalar at the bottom. -/
theorem scalar_at_the_bottom_hides (above : List Layer) :
    HidesEveryFallback (above ++ [.scalar]) := by
  induction above with
  | nil =>
    intro vals hvals fallback
    match vals, hvals with
    | [_], ⟨⟨_, rfl⟩, _⟩ => rfl
  | cons layer rest ih =>
    intro vals hvals fallback
    match vals, hvals with
    | val :: more, ⟨_, hmore⟩ =>
      have h := ih more hmore fallback
      simp only [worth, List.cons_append, List.foldr_cons] at h ⊢
      rw [h]

/- Informal: resolve every substitution to an empty object. Then the stack is worth an empty object, and an
object with a key below it shows. -/
theorem no_scalar_lets_a_fallback_through (stack : List Layer) (hne : stack ≠ [])
    (hno : ∀ layer ∈ stack, layer ≠ .scalar) : ¬HidesEveryFallback stack := by
  have resolves : Resolves stack (stack.map fun _ => Val.object []) := by
    clear hne
    induction stack with
    | nil => trivial
    | cons layer rest ih =>
      refine ⟨?_, ih fun l hl => hno l (List.mem_cons_of_mem _ hl)⟩
      cases layer with
      | scalar => exact absurd rfl (hno _ List.mem_cons_self)
      | object => exact ⟨[], rfl⟩
      | substitution => trivial
  have shows (keys : List String) (layers : List Layer) :
      (layers.map fun _ => Val.object []).foldr over (.object keys) = .object keys := by
    induction layers with
    | nil => rfl
    | cons _ rest ih =>
      simp only [List.map_cons, List.foldr_cons]
      rw [ih]
      rfl
  have alone (layers : List Layer) (h : layers ≠ []) :
      worth (layers.map fun _ => Val.object []) = .object [] := by
    induction layers with
    | nil => exact absurd rfl h
    | cons _ rest ih =>
      cases rest with
      | nil => rfl
      | cons next more =>
        have := ih (by simp)
        simp only [worth, List.map_cons, List.foldr_cons] at this ⊢
        rw [this]
        rfl
  intro hides
  have h := hides _ resolves (.object ["k"])
  rw [worth_append, alone stack hne] at h
  have hk : worth [.object ["k"]] = .object ["k"] := rfl
  rw [hk, shows] at h
  simp at h

/-- `hides_fallback` answers `true` exactly when no resolution lets a fallback through. `above` holds the
layers above the lowest one; `over_keeps_stacks` shows that none of them is a scalar. -/
theorem hides_fallback_iff (shape : Shape) (lowest : Option Shape) (above : List Layer) (base : Layer)
    (hbase : lowestLayer shape lowest = some base) (habove : ∀ layer ∈ above, layer ≠ .scalar) :
    ∃ hides, actor.merge_shape.MergeShape.hides_fallback shape lowest = ok hides ∧
      (hides = true ↔ HidesEveryFallback (above ++ [base])) := by
  obtain ⟨hides, hok, hiff⟩ := hides_fallback_total shape lowest
  refine ⟨hides, hok, hiff.trans ?_⟩
  rw [hbase]
  constructor
  · rintro h
    cases h
    exact scalar_at_the_bottom_hides above
  · intro h
    by_cases heq : base = .scalar
    · rw [heq]
    exfalso
    refine no_scalar_lets_a_fallback_through (above ++ [base]) (by simp) ?_ h
    intro layer hmem
    rcases List.mem_append.mp hmem with hin | hin
    · exact habove layer hin
    · rw [List.mem_singleton.mp hin]
      exact heq

/-- `DeploymentValue::over` puts the layers of the fallback below a stack that does not hide them. No scalar
stands above the lowest layer afterwards, when none did in the two stacks. -/
theorem over_keeps_stacks (above fallbackAbove : List Layer) (base fallbackBase : Layer)
    (habove : ∀ layer ∈ above, layer ≠ .scalar) (hbase : base ≠ .scalar)
    (hfallback : ∀ layer ∈ fallbackAbove, layer ≠ .scalar) :
    ∃ joined, above ++ [base] ++ (fallbackAbove ++ [fallbackBase]) = joined ++ [fallbackBase] ∧
      ∀ layer ∈ joined, layer ≠ .scalar := by
  refine ⟨above ++ [base] ++ fallbackAbove, by simp, ?_⟩
  intro layer hmem
  simp only [List.mem_append, List.mem_singleton] at hmem
  rcases hmem with (h | rfl) | h
  · exact habove layer h
  · exact hbase
  · exact hfallback layer h

/-- Negative control: a stack does not hide a fallback because one of its layers is an object. -/
theorem refutes_mutant_object_hides : ¬HidesEveryFallback [.substitution, .object] :=
  no_scalar_lets_a_fallback_through _ (by simp) (by simp)

end DeploySetting.MergeProofs
