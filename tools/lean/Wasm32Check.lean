-- SPDX-License-Identifier: Apache-2.0
import Wasm32Check.Funs

open Aeneas Aeneas.Std Result
namespace wasm32_check_domain

/-- Every package and mode gets exactly one verdict: `verdict` is a function and never fails. -/
theorem total (p : Package) : ∃ v, verdict p = ok v := by
  obtain ⟨role, mode, s⟩ := p
  cases role with
  | none => exact ⟨_, rfl⟩
  | some r => cases r <;> cases mode <;> cases s <;> exact ⟨_, rfl⟩

/-- A package is unclassified exactly when its name has no role. -/
theorem unclassified_iff (p : Package) : verdict p = ok Verdict.Unclassified ↔ p.role = none := by
  obtain ⟨role, mode, s⟩ := p
  cases role with
  | none => simp [verdict]
  | some r => cases r <;> cases mode <;> cases s <;> simp [verdict]

/-- Layers and adaptors without a host runtime compile in both modes, whatever their features. -/
theorem layer_checks (m : Mode) (s : Bool) : verdict ⟨some Role.Layer, m, s⟩ = ok Verdict.Check := rfl

theorem adaptor_checks (m : Mode) (s : Bool) : verdict ⟨some Role.Adaptor, m, s⟩ = ok Verdict.Check := rfl

/-- A bundle without its default features always compiles. -/
theorem bundle_without_defaults_checks (s : Bool) :
    verdict ⟨some Role.Bundle, Mode.NoDefault, s⟩ = ok Verdict.Check := rfl

/-- A package compiles exactly when it is a layer, an adaptor without a host runtime, or a bundle
outside a default mode that turns on std. -/
theorem check_iff (p : Package) :
    verdict p = ok Verdict.Check ↔
      p.role = some Role.Layer ∨ p.role = some Role.Adaptor ∨
        (p.role = some Role.Bundle ∧ ¬(p.mode = Mode.Default ∧ p.std_default = true)) := by
  obtain ⟨role, mode, s⟩ := p
  cases role with
  | none => simp [verdict]
  | some r => cases r <;> cases mode <;> cases s <;> simp [verdict]

/-- An exclusion always carries a reason, and the reason is the package's role: a host adaptor, a
testkit, or a bundle whose default mode turns on std. -/
theorem exclude_iff (p : Package) (r : Reason) :
    verdict p = ok (Verdict.Exclude r) ↔
      (p.role = some Role.HostAdaptor ∧ r = Reason.HostAdaptor) ∨
        (p.role = some Role.Testkit ∧ r = Reason.Testkit) ∨
          (p.role = some Role.Bundle ∧ p.mode = Mode.Default ∧ p.std_default = true ∧ r = Reason.StdBundle) := by
  obtain ⟨role, mode, s⟩ := p
  cases role with
  | none => simp [verdict]
  | some x => cases x <;> cases mode <;> cases s <;> cases r <;> simp [verdict]

/-- A layer or an adaptor without a host runtime is never excluded. -/
theorem layer_never_excluded (m : Mode) (s : Bool) (r : Reason) :
    verdict ⟨some Role.Layer, m, s⟩ ≠ ok (Verdict.Exclude r) ∧
      verdict ⟨some Role.Adaptor, m, s⟩ ≠ ok (Verdict.Exclude r) := by
  simp [verdict]

/-- The report names getrandom before mio, and no cause when neither is reached. -/
theorem cause_getrandom_first (net : Bool) : cause true net = ok (some Cause.Getrandom) := by
  cases net <;> rfl

theorem cause_mio (net : Bool) :
    cause false net = ok (if net then some Cause.MioNet else none) := by
  cases net <;> rfl

end wasm32_check_domain
