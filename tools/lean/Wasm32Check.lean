-- SPDX-License-Identifier: Apache-2.0
import Wasm32Check.Funs

open Aeneas Aeneas.Std Result
namespace wasm32_check_domain

/-- Every package and mode gets exactly one verdict: `verdict` is a function and never fails. -/
theorem total (p : Package) : ∃ v, verdict p = ok v := by
  obtain ⟨role, mode, h, c⟩ := p
  cases role with
  | none => exact ⟨_, rfl⟩
  | some r => cases r <;> cases mode <;> cases h <;> cases c <;> exact ⟨_, rfl⟩

/-- A package is unclassified exactly when its name has no role. -/
theorem unclassified_iff (p : Package) : verdict p = ok Verdict.Unclassified ↔ p.role = none := by
  obtain ⟨role, mode, h, c⟩ := p
  cases role with
  | none => simp [verdict]
  | some r => cases r <;> cases mode <;> cases h <;> cases c <;> simp [verdict]

/-- Layers compile in both modes, whatever their dependencies reach. -/
theorem layer_checks (m : Mode) (h c : Bool) : verdict ⟨some Role.Layer, m, h, c⟩ = ok Verdict.Check := rfl

/-- An adaptor without a host runtime follows native C reachability (`zstd-sys`, #2013). -/
theorem adaptor_follows_graph (m : Mode) (h c : Bool) :
    verdict ⟨some Role.Adaptor, m, h, c⟩ =
      ok (if c then Verdict.Exclude Reason.NativeC else Verdict.Check) := by
  cases c <;> rfl

/-- A bundle without its default features compiles unless its graph reaches `zstd-sys` (#2013). -/
theorem bundle_without_defaults_follows_graph (h c : Bool) :
    verdict ⟨some Role.Bundle, Mode.NoDefault, h, c⟩ =
      ok (if c then Verdict.Exclude Reason.NativeC else Verdict.Check) := by
  cases c <;> rfl

/-- A bundle's default mode follows its dependency graph: host adaptor takes precedence over
native C (`zstd-sys`, #2013), and otherwise it compiles. -/
theorem bundle_default_follows_graph (h c : Bool) :
    verdict ⟨some Role.Bundle, Mode.Default, h, c⟩ =
      ok (if h then Verdict.Exclude Reason.HostBundle
          else if c then Verdict.Exclude Reason.NativeC
          else Verdict.Check) := by
  cases h <;> cases c <;> rfl

/-- A testkit follows its dependency graph, not its name: in either mode a host adaptor takes
precedence over native C (`zstd-sys`, #2013), and otherwise it compiles. -/
theorem testkit_follows_graph (m : Mode) (h c : Bool) :
    verdict ⟨some Role.Testkit, m, h, c⟩ =
      ok (if h then Verdict.Exclude Reason.HostTestkit
          else if c then Verdict.Exclude Reason.NativeC
          else Verdict.Check) := by
  cases m <;> cases h <;> cases c <;> rfl

/-- A package compiles exactly when it is a layer, an adaptor not reaching native C, a testkit
reaching neither a host adaptor nor native C, or a bundle outside a host-reaching default mode that
does not reach native C. -/
theorem check_iff (p : Package) :
    verdict p = ok Verdict.Check ↔
      p.role = some Role.Layer ∨
        (p.role = some Role.Adaptor ∧ p.reaches_native_c = false) ∨
        (p.role = some Role.Testkit ∧ p.reaches_host = false ∧ p.reaches_native_c = false) ∨
        (p.role = some Role.Bundle ∧ ¬(p.mode = Mode.Default ∧ p.reaches_host = true) ∧
          p.reaches_native_c = false) := by
  obtain ⟨role, mode, h, c⟩ := p
  cases role with
  | none => simp [verdict]
  | some r => cases r <;> cases mode <;> cases h <;> cases c <;> simp [verdict]

/-- An exclusion always carries a reason: a host adaptor by role alone, a testkit or default bundle
reaching a host adaptor, or an adaptor, non-host testkit, or bundle outside a host-reaching default
mode that reaches `zstd-sys` (#2013). -/
theorem exclude_iff (p : Package) (r : Reason) :
    verdict p = ok (Verdict.Exclude r) ↔
      (p.role = some Role.HostAdaptor ∧ r = Reason.HostAdaptor) ∨
        (p.role = some Role.Testkit ∧ p.reaches_host = true ∧ r = Reason.HostTestkit) ∨
        (p.role = some Role.Bundle ∧ p.mode = Mode.Default ∧ p.reaches_host = true ∧
          r = Reason.HostBundle) ∨
        (p.reaches_native_c = true ∧ r = Reason.NativeC ∧
          (p.role = some Role.Adaptor ∨
            (p.role = some Role.Testkit ∧ p.reaches_host = false) ∨
            (p.role = some Role.Bundle ∧ ¬(p.mode = Mode.Default ∧ p.reaches_host = true)))) := by
  obtain ⟨role, mode, h, c⟩ := p
  cases role with
  | none => simp [verdict]
  | some x => cases x <;> cases mode <;> cases h <;> cases c <;> cases r <;> simp [verdict]

/-- A layer is never excluded, even if its graph reaches a host adaptor or native C. -/
theorem layer_never_excluded (m : Mode) (h c : Bool) (r : Reason) :
    verdict ⟨some Role.Layer, m, h, c⟩ ≠ ok (Verdict.Exclude r) := by
  simp [verdict]

/-- The report names getrandom first, then mio, then zstd-sys, and no cause when none is reached. -/
theorem cause_getrandom_first (mio zstd_sys : Bool) :
    cause true mio zstd_sys = ok (some Cause.Getrandom) := by
  cases mio <;> cases zstd_sys <;> rfl

theorem cause_mio_before_zstd_sys (zstd_sys : Bool) :
    cause false true zstd_sys = ok (some Cause.Mio) := by
  cases zstd_sys <;> rfl

theorem cause_zstd_sys (zstd_sys : Bool) :
    cause false false zstd_sys = ok (if zstd_sys then some Cause.ZstdSys else none) := by
  cases zstd_sys <;> rfl

end wasm32_check_domain
