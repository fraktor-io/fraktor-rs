-- SPDX-License-Identifier: Apache-2.0
import SpecKind.Funs

/-
tools/xtask/specs/spec_kind.qnt (#1191) and tools/xtask/specs/spec_separation.qnt (#2745): the
decisions of `xtask spec-kind` over the extraction of `tools/xtask/spec-kind-domain`.

| Theorem | Quint |
|---|---|
| `interface_needs_black_box` | `interfaceNeedsExternal`, `interfaceNeedsLibraries`, `replayFindingsEarned` |
| `weaker_kinds_admit_all` | `replayFindingsEarned` |
| `library_crate_public` | `surface` over `LIBRARIES` |
| `replay_surface_spec`, `one_internal_item_denies_interface` | `surface`, `interfaceNeedsLibraries` |
| `undeclared_rejected` | `everySpecDeclared` |
| `hint_total` | every code `found` reports has one `fix:` line |
| `sign_counts_by_kind` | the kind of each shape in `SHAPES` |
| `finding_weights`, `spec_weight_spec` | `HINTS`, `ERRORS`, `certain`, `errors` |
| `judged_by_the_rule` | every invariant of `spec_separation` on one change |
| `no_row_for_a_spec_of_the_base` | `noRowForASpecOfMain` |
| `certain_finding_needs_a_row` | `certainNeedsARow` |
| `row_without_a_finding_fails` | `everyRowStandsForAFinding` |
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
    header_verdict d = ok .Allowed ↔ ∃ k, d = .Kind k := by
  cases d <;> simp [header_verdict]

/-- `Allowed` has no hint and every rejection has one. -/
theorem hint_total (v : verdict.Verdict) :
    (v = .Allowed → hint v = ok none) ∧ (v ≠ .Allowed → ∃ r, hint v = ok (some r)) := by
  cases v <;> simp [hint]

/-- A missing contract counts against the two internal kinds, every other sign against `interface`. -/
theorem sign_counts_by_kind (k : kind.Kind) (s : sign.Sign) :
    sign_verdict k s = ok .Allowed ↔ (k = .Interface ↔ s = .NoContract) := by
  cases k <;> cases s <;> simp [sign_verdict]

/-! ## The list, written as docs/design/spec-kind.md section 5 says it -/

/-- The findings that need a row. -/
def certain : List verdict.Verdict :=
  [.InterfaceReplayInCrate, .InterfaceReplayOffSurface, .HiddenItem, .NoContractForm, .NoContractAbove]

/-- The findings that go by names. -/
def hints : List verdict.Verdict := [.StateNotSeen, .NoPekkoLines]

/-- The findings that no row excuses. -/
def errors : List verdict.Verdict := [.CautionNotApproved, .KindUndeclared, .KindUnreadable]

/-- What a spec needs to pass, given its findings, its row and what the base has for it. A spec that
is gone has no findings. -/
structure Passes (found : List verdict.Verdict) (line : row.Row) (before : base.Base) : Prop where
  /-- No row excuses an error. -/
  no_error : ¬ ∃ f ∈ found, f ∈ errors
  /-- The line of the list has a known form. -/
  readable : line ≠ .Broken
  /-- A certain finding needs a row. -/
  certain_listed : (∃ f ∈ found, f ∈ certain) → line ≠ .Absent
  /-- A row stands for a finding. -/
  row_used : line ≠ .Absent → ∃ f ∈ found, f ≠ .Allowed
  /-- A spec that the base has without a row gets none. -/
  no_new_row : before = .Known .Absent → line = .Absent
  /-- A row goes only together with the last finding. -/
  row_stays : (∃ r, before = .Known r ∧ r ≠ .Absent) → (∃ f ∈ found, f ≠ .Allowed) → line ≠ .Absent
  /-- A new row has a reason, and a row keeps the reason it has. -/
  reasoned : before = .NewSpec ∨ before = .Known .Reasoned → line ≠ .Bare

/-- Every finding weighs what the list it is in says. -/
theorem finding_weights (f : verdict.Verdict) :
    (finding_weight f = ok .Fatal ↔ f ∈ errors) ∧ (finding_weight f = ok .Certain ↔ f ∈ certain) ∧
    (finding_weight f = ok .Hint ↔ f ∈ hints) ∧ (finding_weight f = ok .Free ↔ f = .Allowed) := by
  cases f <;> simp [finding_weight, errors, certain, hints]

/-- The order of the weights. -/
def rank : weight.Weight → Nat
  | .Free => 0
  | .Hint => 1
  | .Certain => 2
  | .Fatal => 3

/-- From index `i` with accumulator `acc`, the loop gives the heaviest of `acc` and the findings
from `i` on. Induction on the number of findings left. -/
theorem spec_weight_loop_spec (found : Slice verdict.Verdict) :
    ∀ (k : Nat) (acc : weight.Weight) (i : Usize), i.val + k = found.val.length →
      spec_weight_loop found acc i ⦃ r =>
        rank acc ≤ rank r ∧
        (∀ f ∈ found.val.drop i.val, ∀ w, finding_weight f = ok w → rank w ≤ rank r) ∧
        (r = acc ∨ ∃ f ∈ found.val.drop i.val, finding_weight f = ok r) ⦄ := by
  intro k
  induction k with
  | zero =>
    intro acc i hi
    rw [spec_weight_loop]
    have hnot : ¬ (i < Slice.len found) := by scalar_tac
    have hdrop : found.val.drop i.val = [] := List.drop_eq_nil_of_le (by scalar_tac)
    simp [hnot, hdrop]
  | succ k ih =>
    intro acc i hi
    rw [spec_weight_loop]
    have hlt : i < Slice.len found := by scalar_tac
    have hlt_nat : i.val < found.val.length := by scalar_tac
    have hidx : Slice.index_usize found i = ok (found.val[i.val]'hlt_nat) := by
      simp [Slice.index_usize, hlt_nat]
    obtain ⟨w, hw⟩ : ∃ w, finding_weight (found.val[i.val]'hlt_nat) = ok w := by
      cases found.val[i.val]'hlt_nat <;> simp [finding_weight]
    obtain ⟨m, hm, hacc, hwm, hor⟩ :
        ∃ m, heavier acc w = ok m ∧ rank acc ≤ rank m ∧ rank w ≤ rank m ∧ (m = acc ∨ m = w) := by
      cases acc <;> cases w <;> simp [heavier, rank]
    simp only [hlt, ↓reduceIte, hidx, bind_ok, hw, hm]
    step as ⟨ i1, hi1 ⟩
    have hi1' : i1.val = i.val + 1 := by scalar_tac
    refine WP.spec_mono (ih m i1 (by scalar_tac)) ?_
    intro r ⟨hr, hall, hex⟩
    rw [hi1'] at hall hex
    rw [List.drop_eq_getElem_cons hlt_nat]
    refine ⟨Nat.le_trans hacc hr, ?_, ?_⟩
    · intro f hf w' hw'
      rcases List.mem_cons.mp hf with rfl | hf
      · rw [hw] at hw'
        have hww' : w = w' := by simpa using hw'
        subst hww'
        exact Nat.le_trans hwm hr
      · exact hall f hf w' hw'
    · rcases hex with rfl | ⟨f, hf, hfr⟩
      · rcases hor with rfl | rfl
        · exact .inl rfl
        · exact .inr ⟨_, List.mem_cons_self, hw⟩
      · exact .inr ⟨f, List.mem_cons_of_mem _ hf, hfr⟩

/-- A spec weighs as much as its heaviest finding, for a list of findings of any length. -/
theorem spec_weight_spec (found : Slice verdict.Verdict) :
    spec_weight found ⦃ w =>
      ((∃ f ∈ found.val, f ∈ errors) ↔ w = .Fatal) ∧
      ((∃ f ∈ found.val, f ∈ certain) → w = .Certain ∨ w = .Fatal) ∧
      (w = .Certain → ∃ f ∈ found.val, f ∈ certain) ∧
      ((∃ f ∈ found.val, f ≠ .Allowed) ↔ w ≠ .Free) ⦄ := by
  unfold spec_weight
  refine WP.spec_mono (spec_weight_loop_spec found found.val.length .Free 0#usize (by simp)) ?_
  intro w ⟨_, hall, hex⟩
  replace hall : ∀ f ∈ found.val, ∀ v, finding_weight f = ok v → rank v ≤ rank w := by simpa using hall
  replace hex : w = .Free ∨ ∃ f ∈ found.val, finding_weight f = ok w := by simpa using hex
  refine ⟨⟨?_, ?_⟩, ?_, ?_, ⟨?_, ?_⟩⟩
  · rintro ⟨f, hf, he⟩
    have := hall f hf _ ((finding_weights f).1.mpr he)
    cases w <;> simp_all [rank]
  · rintro rfl
    rcases hex with h | ⟨f, hf, h⟩
    · cases h
    · exact ⟨f, hf, (finding_weights f).1.mp h⟩
  · rintro ⟨f, hf, hc⟩
    have := hall f hf _ ((finding_weights f).2.1.mpr hc)
    cases w <;> simp_all [rank]
  · rintro rfl
    rcases hex with h | ⟨f, hf, h⟩
    · cases h
    · exact ⟨f, hf, (finding_weights f).2.1.mp h⟩
  · rintro ⟨f, hf, hne⟩ rfl
    obtain ⟨v, hv⟩ : ∃ v, finding_weight f = ok v := by cases f <;> simp [finding_weight]
    have := hall f hf v hv
    cases v <;> simp_all [rank]
    exact hne ((finding_weights f).2.2.2.mp hv)
  · intro hne
    rcases hex with h | ⟨f, hf, h⟩
    · exact absurd h hne
    · refine ⟨f, hf, ?_⟩
      rintro rfl
      exact hne (by simpa [finding_weight] using h.symm)

/-- For every list of findings, every row and every base, a spec without a row is clear exactly when
the rule lets it pass, and a spec with a row is listed exactly then. -/
theorem judged_by_the_rule (found : Slice verdict.Verdict) (line : row.Row) (before : base.Base) :
    spec_verdict found line before ⦃ v =>
      (v = .Clear ↔ Passes found.val line before ∧ line = .Absent) ∧
      (v = .Listed ↔ Passes found.val line before ∧ line ≠ .Absent) ⦄ := by
  have hpasses : Passes found.val line before ↔
      (¬ ∃ f ∈ found.val, f ∈ errors) ∧ line ≠ .Broken ∧
      ((∃ f ∈ found.val, f ∈ certain) → line ≠ .Absent) ∧
      (line ≠ .Absent → ∃ f ∈ found.val, f ≠ .Allowed) ∧
      (before = .Known .Absent → line = .Absent) ∧
      ((∃ r, before = .Known r ∧ r ≠ .Absent) → (∃ f ∈ found.val, f ≠ .Allowed) → line ≠ .Absent) ∧
      (before = .NewSpec ∨ before = .Known .Reasoned → line ≠ .Bare) :=
    ⟨fun ⟨a, b, c, d, e, f, g⟩ => ⟨a, b, c, d, e, f, g⟩, fun ⟨a, b, c, d, e, f, g⟩ => ⟨a, b, c, d, e, f, g⟩⟩
  unfold spec_verdict
  refine WP.spec_bind (spec_weight_spec found) ?_
  intro w ⟨herr, hup, hcert, hany⟩
  rw [hpasses, herr, hany]
  generalize (∃ f ∈ found.val, f ∈ certain) = has_certain at hup hcert ⊢
  rcases before with _ | _ | old
  · cases w <;> cases line <;> simp_all [list_verdict]
  · cases w <;> cases line <;> simp_all [list_verdict]
  · cases w <;> cases line <;> cases old <;> simp_all [list_verdict]

/-- A spec that the base has without a row passes only without one. -/
theorem no_row_for_a_spec_of_the_base (found : Slice verdict.Verdict) (line : row.Row)
    (hrow : line ≠ .Absent) :
    spec_verdict found line (.Known .Absent) ⦃ v => v ≠ .Clear ∧ v ≠ .Listed ⦄ := by
  refine WP.spec_mono (judged_by_the_rule found line _) ?_
  intro v ⟨hclear, hlisted⟩
  exact ⟨fun h => hrow (hclear.mp h).2, fun h => hrow ((hlisted.mp h).1.no_new_row rfl)⟩

/-- A spec with a certain finding does not pass without a row, whatever else is found. -/
theorem certain_finding_needs_a_row (found : Slice verdict.Verdict) (before : base.Base)
    (hfound : ∃ f ∈ found.val, f ∈ certain) :
    spec_verdict found .Absent before ⦃ v => v ≠ .Clear ∧ v ≠ .Listed ⦄ := by
  refine WP.spec_mono (judged_by_the_rule found .Absent before) ?_
  intro v ⟨hclear, hlisted⟩
  exact ⟨fun h => (hclear.mp h).1.certain_listed hfound rfl, fun h => (hlisted.mp h).2 rfl⟩

/-- A row does not pass when its spec is gone or has no finding left. -/
theorem row_without_a_finding_fails (found : Slice verdict.Verdict) (line : row.Row)
    (before : base.Base) (hfound : ∀ f ∈ found.val, f = .Allowed) (hrow : line ≠ .Absent) :
    spec_verdict found line before ⦃ v => v ≠ .Clear ∧ v ≠ .Listed ⦄ := by
  refine WP.spec_mono (judged_by_the_rule found line before) ?_
  intro v ⟨hclear, hlisted⟩
  refine ⟨fun h => hrow (hclear.mp h).2, fun h => ?_⟩
  obtain ⟨f, hf, hne⟩ := (hlisted.mp h).1.row_used hrow
  exact hne (hfound f hf)

end spec_kind_domain
