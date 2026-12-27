import RestartHistory.Funs
import DeploySetting.RetentionSpec

/-! Proofs about `SettingRetention::decide` (`crates/actor/kernel-domain/src/actor/setting_retention.rs`,
#3128), by which `SettingTree::adopt` of the actor kernel chooses the value that enters a merge that waits for
a substitution (`Deployer.scala:112`). The inputs are not restricted: no setting and each of the four shapes,
with every answer of the comparison, also for a setting that waits. -/

namespace DeploySetting.RetentionProofs

open Aeneas Aeneas.Std Result fraktor_actor_kernel_domain DeploySetting.RetentionSpec

abbrev Shape := actor.merge_shape.MergeShape
abbrev Retention := actor.setting_retention.SettingRetention

/-- `Node::merge_shape` of the kernel. -/
def shape {α : Type} : Written α → Shape
  | .scalar _ => .Scalar
  | .object _ => .Object
  | .substitution _ => .Substitution
  | .delayedMerge _ => .DelayedMerge

theorem decide_total (written : Option Shape) (reads_as_field : Bool) :
    ∃ retention, actor.setting_retention.SettingRetention.decide written reads_as_field = ok retention := by
  rcases written with _ | _ | _ | _ | _ <;> cases reads_as_field <;>
    simp [actor.setting_retention.SettingRetention.decide]

/- Informal: `waiting` is what the comparison answers for a setting that waits. It does not matter. -/
theorem kept_iff {α : Type} (written : Option (Written α)) (holds : α → Bool) (waiting : Bool) :
    actor.setting_retention.SettingRetention.decide (written.map shape)
        (written.any fun setting => (readsAs holds setting).getD waiting) = ok .Kept ↔
      ∃ setting, written = some setting ∧ ¬Contradicts holds setting := by
  rcases written with _ | (c | c | c | c)
  · simp [actor.setting_retention.SettingRetention.decide]
  · cases h : holds c <;>
      simp [actor.setting_retention.SettingRetention.decide, shape, readsAs, Contradicts, h]
  · cases h : holds c <;>
      simp [actor.setting_retention.SettingRetention.decide, shape, readsAs, Contradicts, h]
  · simp [actor.setting_retention.SettingRetention.decide, shape, readsAs, Contradicts]
  · simp [actor.setting_retention.SettingRetention.decide, shape, readsAs, Contradicts]

/-- `SettingTree::adopt` at the path of the field, with the extracted decision. -/
def adopt {α : Type} (written : Option (Written α)) (holds : α → Bool) (waiting : Bool)
    (form : Written α) : Result (Written α) := do
  let retention ← actor.setting_retention.SettingRetention.decide (written.map shape)
    (written.any fun setting => (readsAs holds setting).getD waiting)
  match retention with
  | .Kept => ok (written.getD form)
  | .Replaced => ok form

theorem adopt_enters {α : Type} (written : Option (Written α)) (holds : α → Bool) (waiting : Bool)
    (form : Written α) :
    ∃ entered, adopt written holds waiting form = ok entered ∧ Enters written holds form entered := by
  obtain ⟨retention, hdecide⟩ := decide_total (written.map shape)
    (written.any fun setting => (readsAs holds setting).getD waiting)
  have hkept := kept_iff written holds waiting
  rw [hdecide] at hkept
  cases retention with
  | Kept =>
    obtain ⟨setting, rfl, hnot⟩ := hkept.mp rfl
    refine ⟨setting, by rw [adopt, hdecide]; simp, by simp, ?_, ?_⟩
    · rintro _ ⟨⟩ _
      rfl
    · rintro _ ⟨⟩ h
      exact absurd h hnot
  | Replaced =>
    refine ⟨form, by rw [adopt, hdecide]; simp, fun _ => rfl, ?_, fun _ _ _ => rfl⟩
    intro setting hw hnot
    have := hkept.mpr ⟨setting, hw, hnot⟩
    simp at this

/- Informal: the demands leave no choice, so `adopt_enters` says which value enters. -/
theorem enters_unique {α : Type} (written : Option (Written α)) (holds : α → Bool)
    (form first second : Written α) (h₁ : Enters written holds form first)
    (h₂ : Enters written holds form second) : first = second := by
  cases written with
  | none => rw [h₁.nothing_written rfl, h₂.nothing_written rfl]
  | some setting =>
    by_cases h : Contradicts holds setting
    · rw [h₁.field_counts _ rfl h, h₂.field_counts _ rfl h]
    · rw [h₁.written_stays _ rfl h, h₂.written_stays _ rfl h]

/-- Negative control: a setting that always stays hides a field that was set later. -/
theorem refutes_mutant_always_kept :
    ¬Enters (some (.scalar "5s")) (· == "8s") (.scalar "8s") (.scalar "5s") := by
  intro h
  have := h.field_counts _ rfl (by simp [Contradicts, readsAs])
  simp at this

/-- Negative control: the value of a field that always enters loses a substitution. -/
theorem refutes_mutant_always_replaced :
    ¬Enters (some (.substitution "${b}")) (· == "8s") (.scalar "8s") (.scalar "8s") := by
  intro h
  have := h.written_stays _ rfl (by simp [Contradicts, readsAs])
  simp at this

end DeploySetting.RetentionProofs
