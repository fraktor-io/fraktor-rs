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

/-- A bundle without its default features always compiles, whatever its dependencies reach. -/
theorem bundle_without_defaults_checks (h : Bool) :
    verdict ⟨some Role.Bundle, Mode.NoDefault, h⟩ = ok Verdict.Check := rfl

/-- A bundle's default mode follows its dependency graph, not its feature names: it compiles unless
the graph reaches a host adaptor. -/
theorem bundle_default_follows_graph (h : Bool) :
    verdict ⟨some Role.Bundle, Mode.Default, h⟩ =
      ok (if h then Verdict.Exclude Reason.HostBundle else Verdict.Check) := by
  cases h <;> rfl

/-- A testkit follows its dependency graph, not its name: in either mode it compiles unless the
graph reaches a host adaptor. -/
theorem testkit_follows_graph (m : Mode) (h : Bool) :
    verdict ⟨some Role.Testkit, m, h⟩ =
      ok (if h then Verdict.Exclude Reason.HostTestkit else Verdict.Check) := by
  cases m <;> cases h <;> rfl

/-- A package compiles exactly when it is a layer, an adaptor without a host runtime, a testkit
whose graph reaches no host adaptor, or a bundle outside a default mode whose graph reaches one. -/
theorem check_iff (p : Package) :
    verdict p = ok Verdict.Check ↔
      p.role = some Role.Layer ∨ p.role = some Role.Adaptor ∨
        (p.role = some Role.Testkit ∧ p.reaches_host = false) ∨
          (p.role = some Role.Bundle ∧ ¬(p.mode = Mode.Default ∧ p.reaches_host = true)) := by
  obtain ⟨role, mode, s⟩ := p
  cases role with
  | none => simp [verdict]
  | some r => cases r <;> cases mode <;> cases s <;> simp [verdict]

/-- An exclusion always carries a reason: the package is a host adaptor, or a testkit or a bundle's
default mode whose graph reaches a host adaptor. Only a host adaptor is excluded by its role
alone. -/
theorem exclude_iff (p : Package) (r : Reason) :
    verdict p = ok (Verdict.Exclude r) ↔
      (p.role = some Role.HostAdaptor ∧ r = Reason.HostAdaptor) ∨
        (p.role = some Role.Testkit ∧ p.reaches_host = true ∧ r = Reason.HostTestkit) ∨
          (p.role = some Role.Bundle ∧ p.mode = Mode.Default ∧ p.reaches_host = true ∧ r = Reason.HostBundle) := by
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
theorem cause_getrandom_first (mio : Bool) : cause true mio = ok (some Cause.Getrandom) := by
  cases mio <;> rfl

theorem cause_mio (mio : Bool) :
    cause false mio = ok (if mio then some Cause.Mio else none) := by
  cases mio <;> rfl

end wasm32_check_domain
