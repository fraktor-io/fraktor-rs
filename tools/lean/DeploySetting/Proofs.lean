import HeavyQueueGuard
import RestartHistory.Funs
import DeploySetting.Spec

/-! Proofs about `DeploySetting::{with_fallback, given_or, name}`
(`crates/fraktor-actor-kernel-domain/src/actor/deploy_setting.rs`, #1358), the rule each member of
`Deploy.withFallback` and each key of `DeploymentSection::with_fallback` goes through, against the
Spec translated from `crates/fraktor-actor/specs/deploy_fallback.qnt`:

| `deploy_fallback.qnt`                                     | theorem                                      |
|-----------------------------------------------------------|----------------------------------------------|
| `configWithFallback`                                      | `with_fallback_refines`                      |
| `givenOr` (dispatcher, mailbox)                           | `name_with_fallback_refines`                 |
| `givenSettingsWin` (dispatcher, mailbox: given or empty)  | `given_name_wins`                            |
| `givenSettingsWin` (scope: given or unset)                | `given_setting_wins`, `unset_setting_keeps`  |
| `givenSettingsWin` (config: same key, one-sided key)      | `given_key_wins`                             |
| `givenSettingsWin` (neither gives)                        | `neither_given_is_unset`                     |
| layering consecutive deployments                          | `with_fallback_assoc`                        |
| the configuration a parser filled the defaults into       | `given_or_reads_the_fallback`                |
| `objWithFallback` (`resizer` objects key by key)          | `with_fallback_nested_refines`               |
| mutant `mutantEmptyNameOverrides`                         | `refutes_mutant_empty_name_overrides`        |
| mutant `mutantWholeObject`                                | `refutes_mutant_whole_object`                |
-/

namespace DeploySetting.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_kernel_domain DeploySetting.Spec

abbrev Setting (α : Type) := actor.deploy_setting.DeploySetting α

/-- Abstraction from Rust `DeploySetting<T>` to the `.qnt`'s optional value: `None` is unset. -/
def toOption {α : Type} : Setting α → Option α
  | .NotGiven => none
  | .Given value => some value

/-- Abstraction from a dispatcher or mailbox name to the `.qnt`'s string, where `""` is unset. -/
def toName : Setting String → String
  | .NotGiven => ""
  | .Given value => value

theorem with_fallback_refines {α : Type} (preferred fallback : Setting α) :
    ∃ out, actor.deploy_setting.DeploySetting.with_fallback preferred fallback = ok out ∧
      toOption out = configWithFallback (toOption preferred) (toOption fallback) := by
  cases preferred <;> exact ⟨_, rfl, rfl⟩

theorem given_setting_wins {α : Type} (value : α) (fallback : Setting α) :
    actor.deploy_setting.DeploySetting.with_fallback (.Given value) fallback = ok (.Given value) := by
  rfl

theorem unset_setting_keeps {α : Type} (fallback : Setting α) :
    actor.deploy_setting.DeploySetting.with_fallback .NotGiven fallback = ok fallback := by
  rfl

theorem neither_given_is_unset {α : Type} :
    actor.deploy_setting.DeploySetting.with_fallback (T := α) .NotGiven .NotGiven = ok .NotGiven := by
  rfl

theorem with_fallback_assoc {α : Type} (a b c : Setting α) :
    (do
      let ab ← actor.deploy_setting.DeploySetting.with_fallback a b
      actor.deploy_setting.DeploySetting.with_fallback ab c) =
    (do
      let bc ← actor.deploy_setting.DeploySetting.with_fallback b c
      actor.deploy_setting.DeploySetting.with_fallback a bc) := by
  cases a <;> cases b <;> cases c <;> simp [actor.deploy_setting.DeploySetting.with_fallback]

theorem given_key_wins {α : Type} (deployed prior layered : Setting α)
    (h : actor.deploy_setting.DeploySetting.with_fallback deployed prior = ok layered) :
    givenKeyWins (toOption deployed) (toOption prior) (toOption layered) := by
  cases deployed <;> simp_all [actor.deploy_setting.DeploySetting.with_fallback, givenKeyWins, toOption] <;>
    subst_vars <;> simp [toOption]

theorem given_or_reads_the_fallback {α : Type} (setting : Setting α) (default : α) :
    actor.deploy_setting.DeploySetting.given_or setting default =
      ok ((toOption setting).getD default) := by
  cases setting <;> rfl

/- Informal: `name` turns an empty given name into unset, so layering a name over the props' name is
`givenOr` of the `.qnt`, the empty string being unset on both sides. -/
theorem name_with_fallback_refines (preferred fallback : String) :
    ∃ named out,
      actor.deploy_setting.DeploySettingString.name (.Given preferred) = ok named ∧
      actor.deploy_setting.DeploySetting.with_fallback named
          (if fallback = "" then .NotGiven else .Given fallback) = ok out ∧
      toName out = givenOr preferred fallback := by
  by_cases hp : preferred = "" <;> by_cases hf : fallback = "" <;>
    simp [actor.deploy_setting.DeploySettingString.name, alloc.string.String.is_empty,
      actor.deploy_setting.DeploySetting.with_fallback, givenOr, toName, hp, hf]

theorem given_name_wins (deployed prior : String) :
    ∃ named out,
      actor.deploy_setting.DeploySettingString.name (.Given deployed) = ok named ∧
      actor.deploy_setting.DeploySetting.with_fallback named
          (if prior = "" then .NotGiven else .Given prior) = ok out ∧
      givenNameWins deployed prior (toName out) := by
  obtain ⟨named, out, h1, h2, h3⟩ := name_with_fallback_refines deployed prior
  refine ⟨named, out, h1, h2, ?_⟩
  simp only [givenNameWins, h3, givenOr]
  by_cases h : deployed = "" <;> simp [h]

/- Informal: `with_fallback_nested` calls `layer` exactly when both settings are given, and is
`objWithFallback` of the `.qnt` with that layering. -/
theorem with_fallback_nested_refines {α L : Type} (inst : core.ops.function.FnOnce L (α × α) α)
    (layer : L) (merge : α → α → α)
    (hlayer : ∀ mine theirs, inst.call_once layer (mine, theirs) = ok (merge mine theirs))
    (preferred fallback : Setting α) :
    ∃ out, actor.deploy_setting.DeploySetting.with_fallback_nested inst preferred fallback layer = ok out ∧
      toOption out = objWithFallback merge (toOption preferred) (toOption fallback) := by
  cases preferred <;> cases fallback <;>
    simp [actor.deploy_setting.DeploySetting.with_fallback_nested, objWithFallback, toOption, hlayer]

theorem refutes_mutant_whole_object :
    mutantWholeObject (some [2]) (some [9]) ≠ objWithFallback (· ++ ·) (some [2]) (some [9]) := by
  decide

theorem refutes_mutant_empty_name_overrides :
    mutantEmptyNameOverrides "" "props-mailbox" ≠ givenOr "" "props-mailbox" := by
  decide

end DeploySetting.Proofs
