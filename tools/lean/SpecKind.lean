-- SPDX-License-Identifier: Apache-2.0
import SpecKind.Funs

/-
tools/xtask/specs/spec_kind.qnt (#1191): the decisions of `xtask spec-kind` over the
extraction of `tools/xtask/spec-kind-domain`.

| Theorem | Quint |
|---|---|
| `interface_needs_black_box` | `interfaceNeedsExternal`, `interfaceNeedsLibraries`, `replayFindingsEarned` |
| `weaker_kinds_admit_all` | `replayFindingsEarned` |
| `library_crate_public` | `surface` over `LIBRARIES` |
| `replay_surface_spec`, `one_internal_item_denies_interface` | `surface`, `interfaceNeedsLibraries` |
| `undeclared_rejected` | `everySpecDeclared` |
| `hint_total` | every code `found` reports has one `fix:` line |
-/
open Aeneas Aeneas.Std Result

namespace spec_kind_domain

/-- An interface spec admits exactly the external replays that name public API only. -/
theorem interface_needs_black_box (h : host.Host) (s : surface.Surface) :
    replay_verdict .Interface h s = ok .Allowed ↔ (h = .External ∧ s = .Public) := by
  cases h <;> cases s <;> simp [replay_verdict]

/-- A `boundary` or `impl` spec admits every replay in this step. -/
theorem weaker_kinds_admit_all (k : kind.Kind) (hk : k ≠ .Interface)
    (h : host.Host) (s : surface.Surface) :
    replay_verdict k h s = ok .Allowed := by
  cases k <;> cases h <;> cases s <;> simp_all [replay_verdict]

/-- A library crate under `crates/` is public API; a tool or the examples package is not. -/
theorem library_crate_public :
    package_surface .Library = ok .Public ∧ package_surface .Other = ok .Internal :=
  ⟨rfl, rfl⟩

/-- From index `i` with accumulator `acc`, the loop gives `Internal` when an item from `i` on is
internal, and `acc` otherwise. Stated as two implications, so no decidable membership is needed.
Induction on the number of items left. -/
theorem replay_surface_loop_spec (items : Slice surface.Surface) :
    ∀ (k : Nat) (acc : surface.Surface) (i : Usize), i.val + k = items.val.length →
      replay_surface_loop items acc i ⦃ r =>
        (surface.Surface.Internal ∈ items.val.drop i.val → r = .Internal) ∧
        (surface.Surface.Internal ∉ items.val.drop i.val → r = acc) ⦄ := by
  intro k
  induction k with
  | zero =>
    intro acc i hi
    rw [replay_surface_loop]
    have hnot : ¬ (i < Slice.len items) := by scalar_tac
    have hdrop : items.val.drop i.val = [] := List.drop_eq_nil_of_le (by scalar_tac)
    simp [hnot, hdrop]
  | succ k ih =>
    intro acc i hi
    rw [replay_surface_loop]
    have hlt : i < Slice.len items := by scalar_tac
    have hlt_nat : i.val < items.val.length := by scalar_tac
    have hidx : Slice.index_usize items i = ok (items.val[i.val]'hlt_nat) := by
      simp [Slice.index_usize, hlt_nat]
    simp only [hlt, ↓reduceIte, hidx, bind_ok]
    cases hx : items.val[i.val]'hlt_nat with
    | Public =>
      simp only [bind_ok]
      step as ⟨ i1, hi1 ⟩
      have hi1' : i1.val = i.val + 1 := by scalar_tac
      refine WP.spec_mono (ih acc i1 (by scalar_tac)) ?_
      intro r hr
      rw [hi1'] at hr
      rw [List.drop_eq_getElem_cons hlt_nat, hx]
      simpa using hr
    | Internal =>
      simp only [bind_ok]
      step as ⟨ i1, hi1 ⟩
      have hi1' : i1.val = i.val + 1 := by scalar_tac
      refine WP.spec_mono (ih .Internal i1 (by scalar_tac)) ?_
      intro r hr
      rw [hi1'] at hr
      have hr_int : r = .Internal := by
        rcases Classical.em (surface.Surface.Internal ∈ items.val.drop (i.val + 1)) with hm | hm
        · exact hr.1 hm
        · exact hr.2 hm
      rw [List.drop_eq_getElem_cons hlt_nat, hx]
      exact ⟨fun _ => hr_int, fun hn => absurd (List.mem_cons.mpr (Or.inl rfl)) hn⟩

/-- A replay is internal when one of the packages it names is, and public otherwise. -/
theorem replay_surface_spec (items : Slice surface.Surface) :
    replay_surface items ⦃ r =>
      (surface.Surface.Internal ∈ items.val → r = .Internal) ∧
      (surface.Surface.Internal ∉ items.val → r = .Public) ⦄ := by
  unfold replay_surface
  refine WP.spec_mono (replay_surface_loop_spec items items.val.length .Public 0#usize (by simp)) ?_
  intro r hr
  simpa using hr

/-- One package off the public surface is enough to reject an external replay of an interface spec. -/
theorem one_internal_item_denies_interface (items : Slice surface.Surface)
    (hi : surface.Surface.Internal ∈ items.val) :
    replay_surface items ⦃ r => replay_verdict .Interface .External r = ok .InterfaceReplayOffSurface ⦄ := by
  refine WP.spec_mono (replay_surface_spec items) ?_
  intro r hr
  rw [hr.1 hi]
  rfl

/-- A spec passes the header check exactly when it declares a kind. -/
theorem undeclared_rejected (d : declared.Declared) :
    header_verdict d = ok .Allowed ↔ d ≠ .Undeclared := by
  cases d <;> simp [header_verdict]

/-- `Allowed` has no hint and every rejection has one. -/
theorem hint_total (v : verdict.Verdict) :
    (v = .Allowed → hint v = ok none) ∧ (v ≠ .Allowed → ∃ r, hint v = ok (some r)) := by
  cases v <;> simp [hint]

end spec_kind_domain
