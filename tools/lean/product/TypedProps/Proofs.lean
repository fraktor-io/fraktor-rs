import TypedProps.Generated
import TypedProps.Model

/-! Formal proofs of `Props` chain lookup, first-wins override precedence,
`EmptyProps` termination, `filterNot` / `allOf` consistency, and direct
correspondence with the Aeneas-extracted Rust `PropsLookup` functions in
`crates/actor-typed/domain/src/props/props_lookup.rs` (#1337, #3844).

Source Quint specification:
`crates/actor-typed/kernel/specs/interface/typed_props_spawn_contract.qnt`
(module `typed_props_spawn`, invariant `invariant`):
* `emptyResolvesToDefault`:
  - `empty_has_no_dispatcher`, `empty_resolves_to_default`,
    `empty_has_no_mailbox`, `empty_all_dispatchers_nil`,
    `rust_first_index_of_empty`, `rust_count_of_empty`,
    `rust_resolve_dispatcher_code_empty`
* `firstWinsDispatcher`:
  - `prepend_dispatcher_first_wins`, `prepend_dispatcher_overrides_previous`,
    `prepend_mailbox_first_wins`, `rust_first_index_of_head_match`,
    `rust_resolve_dispatcher_code_head_match`
* `mailboxDoesNotShadowDispatcher`:
  - `prepend_mailbox_does_not_shadow_dispatcher`,
    `prepend_mailbox_preserves_resolved_dispatcher`,
    `prepend_dispatcher_does_not_shadow_mailbox`,
    `only_dispatchers_preserves_resolution`,
    `rust_resolve_dispatcher_code_skips_mailbox_head`
* `filterNotClearsDispatchers`:
  - `without_dispatchers_removes_all_dispatchers`,
    `without_dispatchers_resolves_to_default`,
    `without_dispatchers_preserves_mailboxes`
* `allOf` & Rust `PropsLookup::resolve_dispatcher_code` correspondence:
  - `first_dispatcher_matches_head_of_all_dispatchers`,
    `resolve_dispatcher_code_agrees`,
    `rust_resolve_dispatcher_code_matches_model`
* `Props.firstOrElse` and `Props.allOf` (`Props.scala:104-131`) for every chain:
  - `rust_first_index_of_finds_first`, `rust_count_of_matches_all_of`
* Negative-control refutations:
  - `second_dispatcher_cannot_override_head`,
    `mailbox_head_cannot_clear_dispatcher` -/

namespace TypedProps.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_typed_domain
open props.props_entry_kind props.props_lookup

deriving instance DecidableEq for PropsEntryKind

private lemma props_entry_kind_eq_self (a : PropsEntryKind) :
    PropsEntryKind.Insts.CoreCmpPartialEqPropsEntryKind.eq a a = ok true := by
  cases a <;>
    simp [PropsEntryKind.Insts.CoreCmpPartialEqPropsEntryKind.eq, PropsEntryKind.read_discriminant]

/-! ### 1. `EmptyProps` termination -/

theorem empty_has_no_dispatcher :
    firstDispatcher empty = none := by
  rfl

theorem empty_resolves_to_default :
    resolveDispatcher empty = .default := by
  rfl

theorem empty_has_no_mailbox :
    firstMailbox empty = none := by
  rfl

theorem empty_all_dispatchers_nil :
    allDispatchers empty = [] := by
  rfl

/-! ### 2. First-wins precedence on prepend -/

theorem prepend_dispatcher_first_wins (d : DispatcherSelector) (chain : PropsChain) :
    firstDispatcher (withDispatcher d chain) = some d := by
  rfl

theorem prepend_dispatcher_overrides_previous (d : DispatcherSelector) (chain : PropsChain) :
    resolveDispatcher (withDispatcher d chain) = d := by
  rfl

theorem prepend_mailbox_first_wins (m : MailboxSelector) (chain : PropsChain) :
    firstMailbox (withMailbox m chain) = some m := by
  rfl

/-! ### 3. Cross-category non-interference -/

theorem prepend_mailbox_does_not_shadow_dispatcher (m : MailboxSelector) (chain : PropsChain) :
    firstDispatcher (withMailbox m chain) = firstDispatcher chain := by
  rfl

theorem prepend_mailbox_preserves_resolved_dispatcher (m : MailboxSelector) (chain : PropsChain) :
    resolveDispatcher (withMailbox m chain) = resolveDispatcher chain := by
  rfl

theorem prepend_dispatcher_does_not_shadow_mailbox (d : DispatcherSelector) (chain : PropsChain) :
    firstMailbox (withDispatcher d chain) = firstMailbox chain := by
  rfl

theorem only_dispatchers_preserves_resolution (chain : PropsChain) :
    resolveDispatcher (onlyDispatchers chain) = resolveDispatcher chain := by
  induction chain with
  | nil => rfl
  | cons head tail ih =>
    cases head with
    | dispatcher d => rfl
    | mailbox m =>
      simp only [onlyDispatchers, resolveDispatcher, firstDispatcher] at ih ⊢
      exact ih

/-! ### 4. `filterNot` and `allOf` consistency -/

theorem first_dispatcher_matches_head_of_all_dispatchers (chain : PropsChain) :
    firstDispatcher chain = (allDispatchers chain).head? := by
  induction chain with
  | nil => rfl
  | cons head tail ih =>
    cases head with
    | dispatcher d => rfl
    | mailbox m => exact ih

theorem without_dispatchers_removes_all_dispatchers (chain : PropsChain) :
    allDispatchers (withoutDispatchers chain) = [] := by
  induction chain with
  | nil => rfl
  | cons head tail ih =>
    cases head with
    | dispatcher _ => exact ih
    | mailbox _ => exact ih

theorem without_dispatchers_resolves_to_default (chain : PropsChain) :
    resolveDispatcher (withoutDispatchers chain) = .default := by
  unfold resolveDispatcher
  rw [first_dispatcher_matches_head_of_all_dispatchers]
  rw [without_dispatchers_removes_all_dispatchers]
  rfl

theorem without_dispatchers_preserves_mailboxes (chain : PropsChain) :
    allMailboxes (withoutDispatchers chain) = allMailboxes chain := by
  induction chain with
  | nil => rfl
  | cons head tail ih =>
    cases head with
    | dispatcher _ => exact ih
    | mailbox m =>
      simp only [withoutDispatchers, allMailboxes]
      exact congrArg (m :: ·) ih

/-! ### 5. Algebraic model correspondence -/

theorem resolve_dispatcher_code_agrees (chain : PropsChain) :
    resolveDispatcherCode (chain.map entryDispatcherCode) =
      dispatcherKindCode (resolveDispatcher chain) := by
  induction chain with
  | nil => rfl
  | cons head tail ih =>
    cases head with
    | dispatcher d =>
      cases d <;> rfl
    | mailbox m =>
      simp only [List.map, entryDispatcherCode, resolveDispatcherCode, bne_self_eq_false,
        Bool.false_eq_true, ↓reduceIte, resolveDispatcher, firstDispatcher] at ih ⊢
      exact ih

/-! ### 6. Direct proofs on Aeneas-extracted Rust `PropsLookup` -/

theorem rust_first_index_of_empty (kinds : Slice PropsEntryKind) (target : PropsEntryKind)
    (hlist : kinds.val = []) :
    PropsLookup.first_index_of kinds target = ok none := by
  unfold PropsLookup.first_index_of PropsLookup.first_index_of_loop
  have hnotlt : ¬ (0#usize < Slice.len kinds) := by
    have hlen : kinds.val.length = 0 := by simp [hlist]
    scalar_tac
  simp [hnotlt]

theorem rust_first_index_of_head_match (kinds : Slice PropsEntryKind)
    (head : PropsEntryKind) (tail : List PropsEntryKind) (target : PropsEntryKind)
    (hlist : kinds.val = head :: tail) (hhead : head = target) :
    PropsLookup.first_index_of kinds target = ok (some 0#usize) := by
  unfold PropsLookup.first_index_of PropsLookup.first_index_of_loop
  have hlen : 0 < kinds.val.length := by simp [hlist]
  have hlt : 0#usize < Slice.len kinds := by scalar_tac
  have hidx : Slice.index_usize kinds 0#usize = ok head := by
    simp [Slice.index_usize, hlist]
  simp [hlt, hidx, hhead, props_entry_kind_eq_self]

theorem rust_count_of_empty (kinds : Slice PropsEntryKind) (target : PropsEntryKind)
    (hlist : kinds.val = []) :
    PropsLookup.count_of kinds target = ok 0#usize := by
  unfold PropsLookup.count_of PropsLookup.count_of_loop
  have hnotlt : ¬ (0#usize < Slice.len kinds) := by
    have hlen : kinds.val.length = 0 := by simp [hlist]
    scalar_tac
  simp [hnotlt]

private lemma props_entry_kind_eq_iff (a b : PropsEntryKind) :
    PropsEntryKind.Insts.CoreCmpPartialEqPropsEntryKind.eq a b = ok (decide (a = b)) := by
  cases a <;> cases b <;>
    simp [PropsEntryKind.Insts.CoreCmpPartialEqPropsEntryKind.eq, PropsEntryKind.read_discriminant]

/-- What `first_index_of` answers: the place where `Props.firstOrElse`
(`Props.scala:104-113`) ends its walk, or no place where it reaches `EmptyProps`. -/
def IsFirstIndex (kinds : List PropsEntryKind) (target : PropsEntryKind) : Option Nat → Prop
  | none => ∀ j : Nat, kinds[j]? ≠ some target
  | some i => kinds[i]? = some target ∧ ∀ j : Nat, j < i → kinds[j]? ≠ some target

private theorem rust_first_index_of_loop_finds_first
    (kinds : Slice PropsEntryKind) (target : PropsEntryKind) :
    ∀ (k : Nat) (i : Usize), i.val + k = kinds.val.length →
      (∀ j : Nat, j < i.val → kinds.val[j]? ≠ some target) →
      PropsLookup.first_index_of_loop kinds target i ⦃ r =>
        IsFirstIndex kinds.val target (r.map (·.val)) ⦄ := by
  intro k
  induction k with
  | zero =>
    intro i hi hBefore
    unfold PropsLookup.first_index_of_loop
    have hnotlt : ¬ (i < Slice.len kinds) := by scalar_tac
    simp only [hnotlt, ↓reduceIte, WP.spec_ok, Option.map_none, IsFirstIndex]
    intro j
    by_cases hj : j < i.val
    · exact hBefore j hj
    · have hLen : kinds.val.length ≤ j := by scalar_tac
      simp [List.getElem?_eq_none hLen]
  | succ k ih =>
    intro i hi hBefore
    unfold PropsLookup.first_index_of_loop
    have hlt : i < Slice.len kinds := by scalar_tac
    have hltNat : i.val < kinds.val.length := by scalar_tac
    have hidx : Slice.index_usize kinds i = ok (kinds.val[i.val]'hltNat) := by
      simp [Slice.index_usize, hltNat]
    have hget : kinds.val[i.val]? = some (kinds.val[i.val]'hltNat) := List.getElem?_eq_getElem hltNat
    by_cases hMatch : (kinds.val[i.val]'hltNat) = target
    · simp only [hlt, ↓reduceIte, hidx, bind_ok, props_entry_kind_eq_iff, hMatch, decide_true,
        WP.spec_ok, Option.map_some, IsFirstIndex]
      exact ⟨by rw [hget, hMatch], hBefore⟩
    · simp only [hlt, ↓reduceIte, hidx, bind_ok, props_entry_kind_eq_iff, hMatch, decide_false,
        Bool.false_eq_true]
      step as ⟨ i2, hi2 ⟩
      apply ih i2 (by scalar_tac)
      intro j hj
      by_cases hji : j = i.val
      · subst hji
        rw [hget]
        simpa using hMatch
      · exact hBefore j (by scalar_tac)

/-- `first_index_of` ends where `Props.firstOrElse` ends, for every chain. -/
theorem rust_first_index_of_finds_first (kinds : Slice PropsEntryKind) (target : PropsEntryKind) :
    PropsLookup.first_index_of kinds target ⦃ r =>
      IsFirstIndex kinds.val target (r.map (·.val)) ⦄ := by
  unfold PropsLookup.first_index_of
  exact rust_first_index_of_loop_finds_first kinds target kinds.val.length 0#usize
    (by scalar_tac) (by simp)

/-- `Props.allOf` (`Props.scala:123-131`): the nodes of one kind, in order. -/
def allOf (kinds : List PropsEntryKind) (target : PropsEntryKind) : List PropsEntryKind :=
  kinds.filter (fun kind => decide (kind = target))

private theorem rust_count_of_loop_matches_all_of
    (kinds : Slice PropsEntryKind) (target : PropsEntryKind) :
    ∀ (k : Nat) (i count : Usize), i.val + k = kinds.val.length → count.val ≤ i.val →
      PropsLookup.count_of_loop kinds target i count ⦃ r =>
        r.val = count.val + (allOf (kinds.val.drop i.val) target).length ⦄ := by
  intro k
  induction k with
  | zero =>
    intro i count hi _
    unfold PropsLookup.count_of_loop
    have hnotlt : ¬ (i < Slice.len kinds) := by scalar_tac
    have hdrop : kinds.val.drop i.val = [] := by
      rw [List.drop_eq_nil_iff]
      scalar_tac
    simp [hnotlt, hdrop, allOf]
  | succ k ih =>
    intro i count hi hCount
    unfold PropsLookup.count_of_loop
    have hlt : i < Slice.len kinds := by scalar_tac
    have hltNat : i.val < kinds.val.length := by scalar_tac
    have hidx : Slice.index_usize kinds i = ok (kinds.val[i.val]'hltNat) := by
      simp [Slice.index_usize, hltNat]
    have hdrop : kinds.val.drop i.val = (kinds.val[i.val]'hltNat) :: kinds.val.drop (i.val + 1) :=
      List.drop_eq_getElem_cons hltNat
    by_cases hMatch : (kinds.val[i.val]'hltNat) = target
    · simp only [hlt, ↓reduceIte, hidx, bind_ok, props_entry_kind_eq_iff, hMatch, decide_true]
      step as ⟨ count1, hCount1 ⟩
      step as ⟨ i2, hi2 ⟩
      eapply WP.spec_mono (ih i2 count1 (by scalar_tac) (by scalar_tac))
      intro r hr
      rw [hr, hdrop, hi2, hCount1]
      simp only [allOf, List.filter_cons, hMatch, decide_true, ↓reduceIte, List.length_cons]
      scalar_tac
    · simp only [hlt, ↓reduceIte, hidx, bind_ok, props_entry_kind_eq_iff, hMatch, decide_false,
        Bool.false_eq_true]
      step as ⟨ i2, hi2 ⟩
      eapply WP.spec_mono (ih i2 count (by scalar_tac) (by scalar_tac))
      intro r hr
      rw [hr, hdrop, hi2]
      simp only [allOf, List.filter_cons, hMatch, decide_false, Bool.false_eq_true, ↓reduceIte]

/-- `count_of` counts the nodes that `Props.allOf` retrieves, for every chain. -/
theorem rust_count_of_matches_all_of (kinds : Slice PropsEntryKind) (target : PropsEntryKind) :
    PropsLookup.count_of kinds target ⦃ r => r.val = (allOf kinds.val target).length ⦄ := by
  unfold PropsLookup.count_of
  have h := rust_count_of_loop_matches_all_of kinds target kinds.val.length 0#usize 0#usize
    (by scalar_tac) (by scalar_tac)
  simpa using h

theorem rust_resolve_dispatcher_code_empty (codes : Slice Std.U8) (hlist : codes.val = []) :
    PropsLookup.resolve_dispatcher_code codes = ok PropsLookup.DISPATCHER_DEFAULT := by
  unfold PropsLookup.resolve_dispatcher_code PropsLookup.resolve_dispatcher_code_loop
  have hnotlt : ¬ (0#usize < Slice.len codes) := by
    have hlen : codes.val.length = 0 := by simp [hlist]
    scalar_tac
  simp [hnotlt]

theorem rust_resolve_dispatcher_code_head_match (codes : Slice Std.U8)
    (head : Std.U8) (tail : List Std.U8)
    (hlist : codes.val = head :: tail) (hne : head ≠ PropsLookup.DISPATCHER_NONE) :
    PropsLookup.resolve_dispatcher_code codes = ok head := by
  unfold PropsLookup.resolve_dispatcher_code PropsLookup.resolve_dispatcher_code_loop
  have hlen : 0 < codes.val.length := by simp [hlist]
  have hlt : 0#usize < Slice.len codes := by scalar_tac
  have hidx : Slice.index_usize codes 0#usize = ok head := by
    simp [Slice.index_usize, hlist]
  have hval_ne : head.val ≠ PropsLookup.DISPATCHER_NONE.val := by
    intro h
    exact hne (UScalar.eq_of_val_eq h)
  simp [hlt, hidx, hval_ne]

private theorem rust_resolve_dispatcher_code_loop_matches_model (codes : Slice Std.U8) :
    ∀ (k : Nat) (i : Usize),
      i.val + k = codes.val.length →
      PropsLookup.resolve_dispatcher_code_loop codes i ⦃ r =>
        r.val = resolveDispatcherCode ((codes.val.drop i.val).map (·.val)) ⦄ := by
  intro k
  induction k with
  | zero =>
    intro i hi
    unfold PropsLookup.resolve_dispatcher_code_loop
    have hnotlt : ¬ (i < Slice.len codes) := by scalar_tac
    have hdrop : codes.val.drop i.val = [] := by
      rw [List.drop_eq_nil_iff]
      scalar_tac
    simp [hnotlt, hdrop, resolveDispatcherCode, PropsLookup.DISPATCHER_DEFAULT]
  | succ k ih =>
    intro i hi
    unfold PropsLookup.resolve_dispatcher_code_loop
    have hlt : i < Slice.len codes := by scalar_tac
    have hlt_nat : i.val < codes.val.length := by scalar_tac
    have hidx : Slice.index_usize codes i = ok (codes.val[i.val]'hlt_nat) := by
      simp [Slice.index_usize, hlt_nat]
    have hdrop_cons : codes.val.drop i.val = (codes.val[i.val]'hlt_nat) :: codes.val.drop (i.val + 1) :=
      List.drop_eq_getElem_cons hlt_nat
    by_cases hne : (codes.val[i.val]'hlt_nat) = PropsLookup.DISPATCHER_NONE
    · have hval_zero : (codes.val[i.val]'hlt_nat).val = 0 := by
        simp [hne, PropsLookup.DISPATCHER_NONE]
      simp [hlt, hidx, hne]
      step as ⟨ i2, hi2 ⟩
      have hi2_sum : i2.val + k = codes.val.length := by scalar_tac
      have hrec := ih i2 hi2_sum
      eapply WP.spec_mono hrec
      intro r hr
      rw [← List.map_drop, hdrop_cons, List.map_cons, resolveDispatcherCode]
      simp [hval_zero, ← hi2, hr]
    · have hval_nz : (codes.val[i.val]'hlt_nat).val ≠ 0 := by
        intro hz
        apply hne
        apply UScalar.eq_of_val_eq
        simpa [PropsLookup.DISPATCHER_NONE] using hz
      have hval_ne : (codes.val[i.val]'hlt_nat).val ≠ PropsLookup.DISPATCHER_NONE.val := by
        simpa [PropsLookup.DISPATCHER_NONE] using hval_nz
      simp [hlt, hidx, hval_ne]
      rw [← List.map_drop, hdrop_cons, List.map_cons, resolveDispatcherCode]
      simp [bne_iff_ne, hval_nz]

theorem rust_resolve_dispatcher_code_matches_model (codes : Slice Std.U8) :
    PropsLookup.resolve_dispatcher_code codes ⦃ r =>
      r.val = resolveDispatcherCode (codes.val.map (·.val)) ⦄ := by
  unfold PropsLookup.resolve_dispatcher_code
  have h := rust_resolve_dispatcher_code_loop_matches_model codes codes.val.length 0#usize (by scalar_tac)
  simpa using h

theorem rust_resolve_dispatcher_code_skips_mailbox_head (codes : Slice Std.U8) (d : Std.U8)
    (hlist : codes.val = [PropsLookup.DISPATCHER_NONE, d])
    (hne : d ≠ PropsLookup.DISPATCHER_NONE) :
    PropsLookup.resolve_dispatcher_code codes ⦃ r => r = d ⦄ := by
  have hspec := rust_resolve_dispatcher_code_matches_model codes
  eapply WP.spec_mono hspec
  intro r hval
  apply UScalar.eq_of_val_eq
  rw [hval, hlist]
  have hdnz : d.val ≠ 0 := by
    intro hz
    apply hne
    apply UScalar.eq_of_val_eq
    simpa [PropsLookup.DISPATCHER_NONE] using hz
  simp [PropsLookup.DISPATCHER_NONE, resolveDispatcherCode, bne_iff_ne, hdnz]

/-! ### 7. Negative-control refutations -/

theorem second_dispatcher_cannot_override_head (d1 d2 : DispatcherSelector) (h : d1 ≠ d2)
    (tail : PropsChain) :
    resolveDispatcher (withDispatcher d1 (withDispatcher d2 tail)) ≠ d2 := by
  simp only [prepend_dispatcher_overrides_previous]
  exact h

theorem mailbox_head_cannot_clear_dispatcher (m : MailboxSelector) (path : String) :
    resolveDispatcher (withMailbox m (withDispatcher (.fromConfig path) empty)) ≠ .default := by
  simp [withMailbox, withDispatcher, resolveDispatcher, firstDispatcher]

end TypedProps.Proofs
