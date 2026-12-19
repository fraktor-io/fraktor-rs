-- SPDX-License-Identifier: Apache-2.0
import SpecKind.Funs

/-
tools/xtask/specs/spec_kind.qnt (#1191): the decisions of `xtask spec-kind` over the
extraction of `tools/xtask/spec-kind-domain`.

| Theorem | Quint |
|---|---|
| `interface_needs_black_box` | `interfaceNeedsExternal`, `interfaceNeedsLibraries`, `replayFindingsEarned` |
| `verdict_matches_claim` | `replayCode`, `provesInterface` |
| `understated_iff_proves_interface` | `noUnderstatedKind`, `understatedEarned` |
| `library_crate_public` | `surface` over `LIBRARIES` |
| `replay_surface_spec`, `one_internal_item_denies_interface` | `surface`, `interfaceNeedsLibraries` |
| `undeclared_rejected` | `everySpecDeclared` |
| `run_passes_spec` | `passesIffClean` (`Check` mode only) |
| `driven_surface_public`, `test_support_not_counted`, `support_verdict_iff`, `undeclared_support_counts`, `misdeclared_support_counts` | `supportNotCounted`, `misdeclaredReported` (`spec_kind_support.qnt`) |
| `pair_verdict_spec`, `one_own_variable_distinguishes` | `undistinguished`, `pairDistinguished` |
| `contract_invariant_verdict_spec`, `one_impl_variable_rejects_the_contract_invariant` | `contractReadsImpl`, `contractInvariantOwn` |
| `contract_invariant_scope_spec`, `empty_invariant_rejected` | `contractInvariantEmpty` |
| `pair_link_verdict_allowed`, `broken_link_rejected`, `contract_name_needs_declaration` | `oneSidedReported`, `danglingReported`, `kindsReported`, `undeclaredSplitReported`, `unmatchedReported` (`spec_kind_pair.qnt`) |
| `hint_total` | every code `found` reports has one `fix:` line |
-/
open Aeneas Aeneas.Std Result

namespace spec_kind_domain

/-- An interface spec admits exactly the external replays that name public API only. -/
theorem interface_needs_black_box (h : host.Host) (s : surface.Surface) :
    replay_verdict .Interface h s = ok .Allowed ↔ (h = .External ∧ s = .Public) := by
  cases h <;> cases s <;> simp [replay_verdict]

/-- Only an external replay through public API proves `interface`, and a replay is allowed exactly
when the spec claims `interface` if and only if the replay proves it. A spec can neither claim more
than its replays prove nor less. -/
theorem verdict_matches_claim (k : kind.Kind) (h : host.Host) (s : surface.Surface) :
    replay_verdict k h s = ok .Allowed ↔ (k = .Interface ↔ (h = .External ∧ s = .Public)) := by
  cases k <;> cases h <;> cases s <;> simp [replay_verdict]

/-- A `boundary` or `impl` spec is reported as understated exactly for a replay that proves
`interface`, and admits every other replay. -/
theorem understated_iff_proves_interface (k : kind.Kind) (hk : k ≠ .Interface)
    (h : host.Host) (s : surface.Surface) :
    replay_verdict k h s = ok .KindUnderstated ↔ (h = .External ∧ s = .Public) := by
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

/-- In `Check` mode a run passes exactly when it has no finding; in `Warn` mode it passes whatever
it found. An input the command cannot read never reaches this decision. -/
theorem run_passes_spec (clean : Bool) :
    run_passes .Check clean = ok clean ∧ run_passes .Warn clean = ok true := by
  simp [run_passes]

/-- A replay proves a public surface only when it drives a library crate: one that names only
test-support crates is internal. -/
theorem driven_surface_public (s : surface.Surface) (b : Bool) :
    driven_surface s b = ok .Public ↔ (s = .Public ∧ b = true) := by
  cases s <;> cases b <;> simp [driven_surface]

/-- A test-support crate does not count against an external replay of an interface spec. -/
theorem test_support_not_counted : package_surface .TestSupport = ok .Public := rfl

/-- A test-support declaration holds exactly when the crate is unpublished, a dev-dependency only,
and free of library crates. -/
theorem support_verdict_iff (f : support.Support) :
    support_verdict f = ok .Allowed ↔
      (f.unpublished = true ∧ f.dev_only = true ∧ f.no_product_dependency = true) := by
  rcases f with ⟨u, d, n⟩
  cases u <;> cases d <;> cases n <;> simp [support_verdict]

/-- A package that does not declare the role counts as any other package. -/
theorem undeclared_support_counts : support_class none = ok .Other := rfl

/-- A declaration that does not hold leaves the crate counted as any other package. -/
theorem misdeclared_support_counts (f : support.Support)
    (h : ¬ (f.unpublished = true ∧ f.dev_only = true ∧ f.no_product_dependency = true)) :
    support_class (some f) = ok .Other := by
  rcases f with ⟨u, d, n⟩
  cases u <;> cases d <;> cases n <;> simp_all [support_class, support_verdict]

/-- From index `i` with accumulator `acc`, the loop gives `Allowed` when an item from `i` on is
the `impl` spec's own, and `acc` otherwise. Induction on the number of items left. -/
theorem pair_verdict_loop_spec (items : Slice seen.Seen) :
    ∀ (k : Nat) (acc : verdict.Verdict) (i : Usize), i.val + k = items.val.length →
      pair_verdict_loop items acc i ⦃ r =>
        (seen.Seen.Own ∈ items.val.drop i.val → r = .Allowed) ∧
        (seen.Seen.Own ∉ items.val.drop i.val → r = acc) ⦄ := by
  intro k
  induction k with
  | zero =>
    intro acc i hi
    rw [pair_verdict_loop]
    have hnot : ¬ (i < Slice.len items) := by scalar_tac
    have hdrop : items.val.drop i.val = [] := List.drop_eq_nil_of_le (by scalar_tac)
    simp [hnot, hdrop]
  | succ k ih =>
    intro acc i hi
    rw [pair_verdict_loop]
    have hlt : i < Slice.len items := by scalar_tac
    have hlt_nat : i.val < items.val.length := by scalar_tac
    have hidx : Slice.index_usize items i = ok (items.val[i.val]'hlt_nat) := by
      simp [Slice.index_usize, hlt_nat]
    simp only [hlt, ↓reduceIte, hidx, bind_ok]
    cases hx : items.val[i.val]'hlt_nat with
    | Shared =>
      simp only [bind_ok]
      step as ⟨ i1, hi1 ⟩
      have hi1' : i1.val = i.val + 1 := by scalar_tac
      refine WP.spec_mono (ih acc i1 (by scalar_tac)) ?_
      intro r hr
      rw [hi1'] at hr
      rw [List.drop_eq_getElem_cons hlt_nat, hx]
      simpa using hr
    | Own =>
      simp only [bind_ok]
      step as ⟨ i1, hi1 ⟩
      have hi1' : i1.val = i.val + 1 := by scalar_tac
      refine WP.spec_mono (ih .Allowed i1 (by scalar_tac)) ?_
      intro r hr
      rw [hi1'] at hr
      have hr_allowed : r = .Allowed := by
        rcases Classical.em (seen.Seen.Own ∈ items.val.drop (i.val + 1)) with hm | hm
        · exact hr.1 hm
        · exact hr.2 hm
      rw [List.drop_eq_getElem_cons hlt_nat, hx]
      exact ⟨fun _ => hr_allowed, fun hn => absurd (List.mem_cons.mpr (Or.inl rfl)) hn⟩

/-- A dimension of a contract pair is distinguished exactly when the `impl` spec has a variable of
its own in it; shared variables alone, or none at all, are rejected. -/
theorem pair_verdict_spec (items : Slice seen.Seen) :
    pair_verdict items ⦃ r =>
      (seen.Seen.Own ∈ items.val → r = .Allowed) ∧
      (seen.Seen.Own ∉ items.val → r = .PairUndistinguished) ⦄ := by
  unfold pair_verdict
  refine WP.spec_mono (pair_verdict_loop_spec items items.val.length .PairUndistinguished 0#usize (by simp)) ?_
  intro r hr
  simpa using hr

/-- One variable of its own is enough, however many the contract shares. -/
theorem one_own_variable_distinguishes (items : Slice seen.Seen) (ho : seen.Seen.Own ∈ items.val) :
    pair_verdict items ⦃ r => r = .Allowed ⦄ :=
  WP.spec_mono (pair_verdict_spec items) (fun _ hr => hr.1 ho)

/-- From index `i` with accumulator `acc`, the loop gives `ContractInvariantReadsImpl` when an item
from `i` on is a variable of the `impl` spec, and `acc` otherwise. Induction on the number of items
left. -/
theorem contract_invariant_verdict_loop_spec (items : Slice seen.Seen) :
    ∀ (k : Nat) (acc : verdict.Verdict) (i : Usize), i.val + k = items.val.length →
      contract_invariant_verdict_loop items acc i ⦃ r =>
        (seen.Seen.Shared ∈ items.val.drop i.val → r = .ContractInvariantReadsImpl) ∧
        (seen.Seen.Shared ∉ items.val.drop i.val → r = acc) ⦄ := by
  intro k
  induction k with
  | zero =>
    intro acc i hi
    rw [contract_invariant_verdict_loop]
    have hnot : ¬ (i < Slice.len items) := by scalar_tac
    have hdrop : items.val.drop i.val = [] := List.drop_eq_nil_of_le (by scalar_tac)
    simp [hnot, hdrop]
  | succ k ih =>
    intro acc i hi
    rw [contract_invariant_verdict_loop]
    have hlt : i < Slice.len items := by scalar_tac
    have hlt_nat : i.val < items.val.length := by scalar_tac
    have hidx : Slice.index_usize items i = ok (items.val[i.val]'hlt_nat) := by
      simp [Slice.index_usize, hlt_nat]
    simp only [hlt, ↓reduceIte, hidx, bind_ok]
    cases hx : items.val[i.val]'hlt_nat with
    | Own =>
      simp only [bind_ok]
      step as ⟨ i1, hi1 ⟩
      have hi1' : i1.val = i.val + 1 := by scalar_tac
      refine WP.spec_mono (ih acc i1 (by scalar_tac)) ?_
      intro r hr
      rw [hi1'] at hr
      rw [List.drop_eq_getElem_cons hlt_nat, hx]
      simpa using hr
    | Shared =>
      simp only [bind_ok]
      step as ⟨ i1, hi1 ⟩
      have hi1' : i1.val = i.val + 1 := by scalar_tac
      refine WP.spec_mono (ih .ContractInvariantReadsImpl i1 (by scalar_tac)) ?_
      intro r hr
      rw [hi1'] at hr
      have hr_read : r = .ContractInvariantReadsImpl := by
        rcases Classical.em (seen.Seen.Shared ∈ items.val.drop (i.val + 1)) with hm | hm
        · exact hr.1 hm
        · exact hr.2 hm
      rw [List.drop_eq_getElem_cons hlt_nat, hx]
      exact ⟨fun _ => hr_read, fun hn => absurd (List.mem_cons.mpr (Or.inl rfl)) hn⟩

/-- The contract's invariant is allowed exactly when it reads no state variable of the `impl` spec. -/
theorem contract_invariant_verdict_spec (items : Slice seen.Seen) :
    contract_invariant_verdict items ⦃ r =>
      (seen.Seen.Shared ∈ items.val → r = .ContractInvariantReadsImpl) ∧
      (seen.Seen.Shared ∉ items.val → r = .Allowed) ⦄ := by
  unfold contract_invariant_verdict
  refine WP.spec_mono (contract_invariant_verdict_loop_spec items items.val.length .Allowed 0#usize (by simp)) ?_
  intro r hr
  simpa using hr

/-- One variable of the `impl` spec in the contract's invariant is enough to reject it, `on`
included. -/
theorem one_impl_variable_rejects_the_contract_invariant (items : Slice seen.Seen)
    (hs : seen.Seen.Shared ∈ items.val) :
    contract_invariant_verdict items ⦃ r => r = .ContractInvariantReadsImpl ⦄ :=
  WP.spec_mono (contract_invariant_verdict_spec items) (fun _ hr => hr.1 hs)

/-- From index `i` with accumulator `acc`, the loop gives `Allowed` when an item from `i` on is a
state variable of the contract, and `acc` otherwise. Induction on the number of items left. -/
theorem contract_invariant_scope_loop_spec (items : Slice seen.Seen) :
    ∀ (k : Nat) (acc : verdict.Verdict) (i : Usize), i.val + k = items.val.length →
      contract_invariant_scope_loop items acc i ⦃ r =>
        (seen.Seen.Own ∈ items.val.drop i.val → r = .Allowed) ∧
        (seen.Seen.Own ∉ items.val.drop i.val → r = acc) ⦄ := by
  intro k
  induction k with
  | zero =>
    intro acc i hi
    rw [contract_invariant_scope_loop]
    have hnot : ¬ (i < Slice.len items) := by scalar_tac
    have hdrop : items.val.drop i.val = [] := List.drop_eq_nil_of_le (by scalar_tac)
    simp [hnot, hdrop]
  | succ k ih =>
    intro acc i hi
    rw [contract_invariant_scope_loop]
    have hlt : i < Slice.len items := by scalar_tac
    have hlt_nat : i.val < items.val.length := by scalar_tac
    have hidx : Slice.index_usize items i = ok (items.val[i.val]'hlt_nat) := by
      simp [Slice.index_usize, hlt_nat]
    simp only [hlt, ↓reduceIte, hidx, bind_ok]
    cases hx : items.val[i.val]'hlt_nat with
    | Shared =>
      simp only [bind_ok]
      step as ⟨ i1, hi1 ⟩
      have hi1' : i1.val = i.val + 1 := by scalar_tac
      refine WP.spec_mono (ih acc i1 (by scalar_tac)) ?_
      intro r hr
      rw [hi1'] at hr
      rw [List.drop_eq_getElem_cons hlt_nat, hx]
      simpa using hr
    | Own =>
      simp only [bind_ok]
      step as ⟨ i1, hi1 ⟩
      have hi1' : i1.val = i.val + 1 := by scalar_tac
      refine WP.spec_mono (ih .Allowed i1 (by scalar_tac)) ?_
      intro r hr
      rw [hi1'] at hr
      have hr_allowed : r = .Allowed := by
        rcases Classical.em (seen.Seen.Own ∈ items.val.drop (i.val + 1)) with hm | hm
        · exact hr.1 hm
        · exact hr.2 hm
      rw [List.drop_eq_getElem_cons hlt_nat, hx]
      exact ⟨fun _ => hr_allowed, fun hn => absurd (List.mem_cons.mpr (Or.inl rfl)) hn⟩

/-- The contract's invariant constrains something exactly when it reads a state variable of the
contract; `true`, which reads none, is rejected. -/
theorem contract_invariant_scope_spec (items : Slice seen.Seen) :
    contract_invariant_scope items ⦃ r =>
      (seen.Seen.Own ∈ items.val → r = .Allowed) ∧
      (seen.Seen.Own ∉ items.val → r = .ContractInvariantEmpty) ⦄ := by
  unfold contract_invariant_scope
  refine WP.spec_mono
    (contract_invariant_scope_loop_spec items items.val.length .ContractInvariantEmpty 0#usize (by simp)) ?_
  intro r hr
  simpa using hr

/-- An invariant that names no variable at all is empty. -/
theorem empty_invariant_rejected (items : Slice seen.Seen) (h : items.val = []) :
    contract_invariant_scope items ⦃ r => r = .ContractInvariantEmpty ⦄ :=
  WP.spec_mono (contract_invariant_scope_spec items) (fun _ hr => hr.2 (by simp [h]))

/-- A declared pair is allowed exactly when both halves name each other and the pair is one
`interface` contract and one `impl` mechanism. -/
theorem pair_link_verdict_allowed (l : link.Link) (a b : declared.Declared) :
    pair_link_verdict l a b = ok .Allowed ↔
      (l = .Mutual ∧ ((a = .Kind .Interface ∧ b = .Kind .Impl) ∨ (a = .Kind .Impl ∧ b = .Kind .Interface))) := by
  rcases l with _ | _ | _ <;> rcases a with (_ | _ | _) | _ <;> rcases b with (_ | _ | _) | _ <;>
    simp [pair_link_verdict]

/-- A one-sided or dangling declaration is rejected whatever the kinds. -/
theorem broken_link_rejected (a b : declared.Declared) :
    pair_link_verdict .OneSided a b = ok .PairOneSided ∧ pair_link_verdict .Dangling a b = ok .PairDangling := by
  rcases a with (_ | _ | _) | _ <;> rcases b with (_ | _ | _) | _ <;> simp [pair_link_verdict]

/-- A `<stem>_contract.qnt` outside a declared pair is rejected: undeclared beside its mechanism,
unmatched without one. -/
theorem contract_name_needs_declaration (beside : Bool) :
    contract_name_verdict true beside = ok .Allowed ∧
      contract_name_verdict false true = ok .PairUndeclared ∧
      contract_name_verdict false false = ok .PairUnmatched := by
  cases beside <;> simp [contract_name_verdict]

/-- `Allowed` has no hint and every rejection has one. -/
theorem hint_total (v : verdict.Verdict) :
    (v = .Allowed → hint v = ok none) ∧ (v ≠ .Allowed → ∃ r, hint v = ok (some r)) := by
  cases v <;> simp [hint]

end spec_kind_domain
