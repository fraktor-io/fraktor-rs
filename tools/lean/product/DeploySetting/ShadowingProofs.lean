import RestartHistory.Funs
import DeploySetting.ShadowingSpec

/-! Proofs about `SettingShape::on_path` and `SettingShadowing::decide`
(`crates/actor/kernel-domain/src/actor/setting_shape.rs` and `setting_shadowing.rs`, #2931), by which
`SettingTree::{hides, yield_to}` of the actor kernel choose what survives
`DeploymentSection::with_fallback` (`Deployer.scala:112`). The inputs are not restricted: every tree,
every path (the empty one too), and both kinds of setting.

`walk` repeats the loop of `SettingTree::hides`, whose map the kernel owns, over the extracted
decisions. `walk_hides_iff` compares it with `Hides`, which speaks about whole paths. -/

namespace DeploySetting.ShadowingProofs

open Aeneas Aeneas.Std Result fraktor_actor_kernel_domain DeploySetting.ShadowingSpec

abbrev Shape := actor.setting_shape.SettingShape
abbrev Shadowing := actor.setting_shadowing.SettingShadowing

def toHeld : Shape → Held
  | .Value => .value
  | .Object => .object

theorem on_path_refines (is_last_key is_object : Bool) :
    ∃ shape, actor.setting_shape.SettingShape.on_path is_last_key is_object = ok shape ∧
      (toHeld shape = .value ↔ is_last_key = true ∧ is_object = false) := by
  cases is_last_key <;> cases is_object <;> exact ⟨_, rfl, by simp [toHeld]⟩

theorem visible_iff_not_held (preferred : Option Shape) (fallback : Shape) :
    actor.setting_shadowing.SettingShadowing.decide preferred fallback = ok .Visible ↔
      preferred = none := by
  rcases preferred with _ | _ | _ <;> cases fallback <;>
    simp [actor.setting_shadowing.SettingShadowing.decide]

theorem merged_iff_both_objects (preferred : Option Shape) (fallback : Shape) :
    actor.setting_shadowing.SettingShadowing.decide preferred fallback = ok .Merged ↔
      preferred.map toHeld = some .object ∧ toHeld fallback = .object := by
  rcases preferred with _ | _ | _ <;> cases fallback <;>
    simp [actor.setting_shadowing.SettingShadowing.decide, toHeld]

theorem hidden_iff_held_and_not_both_objects (preferred : Option Shape) (fallback : Shape) :
    actor.setting_shadowing.SettingShadowing.decide preferred fallback = ok .Hidden ↔
      ∃ held, preferred.map toHeld = some held ∧ ¬(held = .object ∧ toHeld fallback = .object) := by
  rcases preferred with _ | _ | _ <;> cases fallback <;>
    simp [actor.setting_shadowing.SettingShadowing.decide, toHeld]

/-- `Node::shape` of the kernel. -/
def shape : Conf → Shape
  | .value => .Value
  | .object _ => .Object

/-- The loop of `SettingTree::hides`, with the extracted decisions at each key. -/
def walk (entries : String → Option Conf) : List String → Bool → Result Bool
  | [], _ => ok false
  | key :: rest, is_object => do
    let fallback ← actor.setting_shape.SettingShape.on_path rest.isEmpty is_object
    let verdict ← actor.setting_shadowing.SettingShadowing.decide ((entries key).map shape) fallback
    match verdict with
    | .Visible => ok false
    | .Hidden => ok true
    | .Merged =>
      match entries key with
      | some (.object inner) => walk inner rest is_object
      | _ => ok false

/- Informal: a hiding place is the first key, or lies beneath it when the preferred configuration
holds an object there. -/
theorem hides_cons (entries : String → Option Conf) (key : String) (rest : List String)
    (is_object : Bool) :
    Hides entries (key :: rest) is_object ↔
      (∃ held, heldAt entries [key] = some held ∧
        ¬(held = .object ∧ heldOnWay (key :: rest) [key] is_object = .object)) ∨
      ∃ inner, entries key = some (.object inner) ∧ Hides inner rest is_object := by
  constructor
  · rintro ⟨at_, hne, hpre, held, hheld, hnot⟩
    obtain _ | ⟨k, tail⟩ := at_
    · exact absurd rfl hne
    obtain ⟨rfl, htail⟩ := List.cons_prefix_cons.mp hpre
    by_cases ht : tail = []
    · subst ht
      exact .inl ⟨held, hheld, hnot⟩
    · right
      cases he : entries k with
      | none => simp [heldAt, he] at hheld
      | some conf =>
        cases conf with
        | value => simp [heldAt, he, ht] at hheld
        | object inner =>
          refine ⟨inner, rfl, tail, ht, htail, held, ?_, ?_⟩
          · simpa [heldAt, he] using hheld
          · simpa [heldOnWay] using hnot
  · rintro (⟨held, hheld, hnot⟩ | ⟨inner, he, at_, hne, hpre, held, hheld, hnot⟩)
    · exact ⟨[key], by simp, by simp, held, hheld, hnot⟩
    · refine ⟨key :: at_, by simp, List.cons_prefix_cons.mpr ⟨rfl, hpre⟩, held, ?_, ?_⟩
      · simpa [heldAt, he] using hheld
      · simpa [heldOnWay] using hnot

theorem not_hides_nil (entries : String → Option Conf) (is_object : Bool) :
    ¬Hides entries [] is_object := by
  rintro ⟨at_, hne, hpre, _⟩
  exact hne (List.prefix_nil.mp hpre)

theorem walk_hides_iff (path : List String) (is_object : Bool) (entries : String → Option Conf) :
    ∃ hidden, walk entries path is_object = ok hidden ∧
      (hidden = true ↔ Hides entries path is_object) := by
  induction path generalizing entries with
  | nil => exact ⟨false, rfl, by simp [not_hides_nil]⟩
  | cons key rest ih =>
    rw [hides_cons]
    cases he : entries key with
    | none =>
      refine ⟨false, ?_, by simp [heldAt, he]⟩
      cases rest <;> cases is_object <;>
        simp [walk, he, actor.setting_shape.SettingShape.on_path,
          actor.setting_shadowing.SettingShadowing.decide]
    | some conf =>
      cases conf with
      | value =>
        refine ⟨true, ?_, by simp [heldAt, he]⟩
        cases rest <;> cases is_object <;>
          simp [walk, he, shape, actor.setting_shape.SettingShape.on_path,
            actor.setting_shadowing.SettingShadowing.decide]
      | object inner =>
        obtain ⟨hidden, hwalk, hiff⟩ := ih inner
        cases rest with
        | nil =>
          cases is_object
          · refine ⟨true, ?_, by simp [heldAt, he, heldOnWay]⟩
            simp [walk, he, shape, actor.setting_shape.SettingShape.on_path,
              actor.setting_shadowing.SettingShadowing.decide]
          · refine ⟨false, ?_, by simp [heldAt, he, heldOnWay, not_hides_nil]⟩
            simp [walk, he, shape, actor.setting_shape.SettingShape.on_path,
              actor.setting_shadowing.SettingShadowing.decide]
        | cons next more =>
          refine ⟨hidden, ?_, ?_⟩
          · simpa [walk, he, shape, actor.setting_shape.SettingShape.on_path,
              actor.setting_shadowing.SettingShadowing.decide] using hwalk
          · simp [heldAt, he, heldOnWay, hiff]

/- Informal: `yield_to` asks with the two sides exchanged, about what the preferred path holds. -/
theorem merged_symm (a b : Shape) :
    actor.setting_shadowing.SettingShadowing.decide (some a) b =
      actor.setting_shadowing.SettingShadowing.decide (some b) a := by
  cases a <;> cases b <;> rfl

/-- Negative control: a preferred value that is no object hides only what has its own path. -/
theorem refutes_mutant_same_path_only :
    Hides (fun _ => some .value) ["dispatcher", "name"] false ∧
      heldAt (fun _ => some .value) ["dispatcher", "name"] = none := by
  refine ⟨⟨["dispatcher"], by simp, by simp, .value, by simp [heldAt], by simp⟩, by simp [heldAt]⟩

end DeploySetting.ShadowingProofs
