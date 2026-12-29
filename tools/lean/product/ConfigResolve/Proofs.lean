-- SPDX-License-Identifier: Apache-2.0
import ConfigResolve.Spec

/-! Formal proofs for `fraktor-config-domain::resolve` (`VisitStack`, `ResolveVerdict`,
`ExpansionBudget`, #1012; `CycleVerdict`, #3186; `CycleCut`, `FieldOutcome`, #3128; `StackWindow`,
`LookupVisibility`, #1015; `ReferenceChain`, #3501; `PathWalk`, #3512;
`ObjectCarriers`, #3513; `StackExhaustion`, #3531; `StackScope`, `CopyForm`, #3541;
`NamedField`, `CycleEnd`, `ReferenceVisits`, `ValueShape`, #3568; `CopiedEntry`, #3632;
`CopiedReading`, #3631, #3649; `BackReference`, `WholeReading`, #3668).

The visibility proofs formalize `runObject`, `childReadsFinal`, `runList`, `elementsReadFinal`, `ownListLooksBack`,
`lookBack`, `selfRefReadsBelow`, `pathReadsFinal`, `pathKeepsLookBack`, `entryAddsItsElementOnce`,
`entryKeepsBelow`, `otherStacksKeepTheirLayers`, `ownStackIsReadOnce`, `copiedAppendAddsItsElementOnce`,
`copiedAppendClosesNoCycle`, `identityLayerChangesNothing`, `stackReadToItsEndAddsNothing`, `cycleHasAReference`,
`optionalMissingRemoves` and `mergeStackOrder` in
`crates/config/kernel/specs/interface/config_resolution_contract.qnt`.

Covers the theorems of `ConfigResolve` that `docs/design/config-forward-specs.md` lists, and those of `CycleCut` and
`FieldOutcome`. -/

open Aeneas Aeneas.Std Result

namespace fraktor_config_domain
open resolve.cycle_cut resolve.cycle_verdict resolve.expansion_budget resolve.expansion_error
  resolve.field_outcome resolve.resolve_verdict resolve.stack_window
  resolve.visit_error resolve.visit_stack

/-- Whether `node` occurs in the active prefix `[0, min len MAX_CAPACITY)` of `s`. -/
def isMember (s : VisitStack) (node : Std.U32) : Prop :=
  ∃ j : Nat, j < min s.len.val VisitStack.MAX_CAPACITY.val ∧
    ∃ h : j < s.entries.val.length, s.entries.val[j]'h = node

private theorem array_index_ok {α : Type} {n : Std.Usize} (a : Array α n) (i : Std.Usize)
    (hlt : i.val < a.val.length) :
    Array.index_usize a i = ok (a.val[i.val]'hlt) := by
  simp [Array.index_usize, List.getElem?_eq_getElem hlt]

private theorem array_update_ok {α : Type} {n : Std.Usize} (a : Array α n) (i : Std.Usize) (v : α)
    (hlt : i.val < a.val.length) :
    Array.update a i v = ok (a.set i v) := by
  simp [Array.update]
  rw [List.getElem?_eq_getElem hlt]
  rfl

private theorem contains_loop_spec (a : Array Std.U32 64#usize) (node : Std.U32)
    (limit : Std.Usize) (hlim : limit.val ≤ a.val.length) :
    ∀ (k : Nat) (i : Std.Usize),
      i.val + k = limit.val →
      VisitStack.contains_loop a node limit i ⦃ b =>
        b = true ↔ ∃ j : Nat, i.val ≤ j ∧ j < limit.val ∧
          ∃ h : j < a.val.length, a.val[j]'h = node ⦄ := by
  intro k
  induction k with
  | zero =>
    intro i hi
    rw [VisitStack.contains_loop]
    have hnot : ¬ (i < limit) := by scalar_tac
    simp only [hnot, ↓reduceIte, WP.spec_ok]
    constructor
    · intro h; cases h
    · rintro ⟨j, hij, hjlt, _⟩; exfalso; scalar_tac
  | succ k ih =>
    intro i hi
    rw [VisitStack.contains_loop]
    have hlt : i < limit := by scalar_tac
    have hlt_a : i.val < a.val.length := by scalar_tac
    have hidx := array_index_ok a i hlt_a
    simp only [hlt, ↓reduceIte, hidx, bind_ok]
    by_cases heq : a.val[i.val]'hlt_a = node
    · simp only [heq, ↓reduceIte, WP.spec_ok]
      constructor
      · intro _; exact ⟨i.val, Nat.le_refl _, by scalar_tac, hlt_a, heq⟩
      · intro _; trivial
    · simp only [heq, ↓reduceIte]
      step as ⟨i2, hi2⟩
      refine WP.spec_mono (ih i2 (by scalar_tac)) ?_
      intro b hb
      constructor
      · intro hbt
        obtain ⟨j, hj1, hj2, hja, hjeq⟩ := hb.mp hbt
        exact ⟨j, by scalar_tac, hj2, hja, hjeq⟩
      · rintro ⟨j, hj1, hj2, hja, hjeq⟩
        apply hb.mpr
        by_cases hji : j = i.val
        · subst hji; exact absurd hjeq heq
        · exact ⟨j, by scalar_tac, hj2, hja, hjeq⟩

private theorem contains_spec (s : VisitStack) (node : Std.U32) :
    VisitStack.contains s node ⦃ b => b = true ↔ isMember s node ⦄ := by
  unfold VisitStack.contains
  have hmax : VisitStack.MAX_CAPACITY.val = 64 := by
    unfold VisitStack.MAX_CAPACITY; rfl
  have hlen_a : s.entries.val.length = 64 := s.entries.property
  by_cases hle : s.len <= VisitStack.MAX_CAPACITY
  · simp only [hle, ↓reduceIte, bind_ok]
    have hlim : s.len.val ≤ s.entries.val.length := by scalar_tac
    refine WP.spec_mono (contains_loop_spec s.entries node s.len hlim s.len.val 0#usize (by scalar_tac)) ?_
    intro b hb
    constructor
    · intro hbt
      obtain ⟨j, _, hjlt, hja, hjeq⟩ := hb.mp hbt
      exact ⟨j, by scalar_tac, hja, hjeq⟩
    · rintro ⟨j, hjlt, hja, hjeq⟩
      exact hb.mpr ⟨j, by scalar_tac, by scalar_tac, hja, hjeq⟩
  · simp only [hle, ↓reduceIte, bind_ok]
    have hlim : VisitStack.MAX_CAPACITY.val ≤ s.entries.val.length := by scalar_tac
    refine WP.spec_mono
      (contains_loop_spec s.entries node VisitStack.MAX_CAPACITY hlim
        VisitStack.MAX_CAPACITY.val 0#usize (by scalar_tac)) ?_
    intro b hb
    constructor
    · intro hbt
      obtain ⟨j, _, hjlt, hja, hjeq⟩ := hb.mp hbt
      exact ⟨j, by scalar_tac, hja, hjeq⟩
    · rintro ⟨j, hjlt, hja, hjeq⟩
      exact hb.mpr ⟨j, by scalar_tac, by scalar_tac, hja, hjeq⟩

private theorem push_spec (s : VisitStack) (node : Std.U32) :
    VisitStack.push s node ⦃ res =>
      match res.1 with
      | .Ok () =>
          s.len.val < s.capacity.val ∧ s.len.val < VisitStack.MAX_CAPACITY.val ∧
          res.2.entries = s.entries.set s.len node ∧
          res.2.len.val = s.len.val + 1 ∧ res.2.capacity = s.capacity
      | .Err _ => res.2 = s ⦄ := by
  unfold VisitStack.push
  refine WP.spec_bind (contains_spec s node) ?_
  intro b _
  cases b with
  | true => simp only [↓reduceIte, WP.spec_ok]
  | false =>
    simp only [Bool.false_eq_true, ↓reduceIte]
    by_cases hcap : s.len >= s.capacity
    · simp only [hcap, ↓reduceIte, WP.spec_ok]
    · simp only [hcap, ↓reduceIte]
      by_cases hmax : s.len >= VisitStack.MAX_CAPACITY
      · simp only [hmax, ↓reduceIte, WP.spec_ok]
      · simp only [hmax, ↓reduceIte]
        have hlt_a : s.len.val < s.entries.val.length := by
          have hm : VisitStack.MAX_CAPACITY.val = 64 := by unfold VisitStack.MAX_CAPACITY; rfl
          have ha : s.entries.val.length = 64 := s.entries.property
          scalar_tac
        have hupd := array_update_ok s.entries s.len node hlt_a
        simp only [hupd, bind_ok]
        step as ⟨i, hi⟩
        exact ⟨by scalar_tac, by scalar_tac, by scalar_tac⟩

/-- `VisitStack::push` rejects with `VisitError::Cycle` if and only if `node` is already on the
    stack, leaving the stack unchanged on rejection. -/
theorem push_rejects_iff_member (s : VisitStack) (node : Std.U32) :
    VisitStack.push s node ⦃ res =>
      (res.1 = .Err .Cycle ↔ isMember s node) ∧
      (res.1 = .Err .Cycle → res.2 = s) ⦄ := by
  unfold VisitStack.push
  refine WP.spec_bind (contains_spec s node) ?_
  intro b hb
  cases b with
  | true =>
    simp only [↓reduceIte, WP.spec_ok]
    exact ⟨⟨fun _ => hb.mp rfl, fun _ => trivial⟩, fun _ => trivial⟩
  | false =>
    have hnotmem : ¬ isMember s node := by
      intro hm; have htf := hb.mpr hm; cases htf
    simp only [Bool.false_eq_true, ↓reduceIte]
    by_cases hcap : s.len >= s.capacity
    · simp only [hcap, ↓reduceIte, WP.spec_ok]
      simp [hnotmem]
    · simp only [hcap, ↓reduceIte]
      by_cases hmax : s.len >= VisitStack.MAX_CAPACITY
      · simp only [hmax, ↓reduceIte, WP.spec_ok]
        simp [hnotmem]
      · simp only [hmax, ↓reduceIte]
        have hlt_a : s.len.val < s.entries.val.length := by
          have hm : VisitStack.MAX_CAPACITY.val = 64 := by unfold VisitStack.MAX_CAPACITY; rfl
          have ha : s.entries.val.length = 64 := s.entries.property
          scalar_tac
        have hupd := array_update_ok s.entries s.len node hlt_a
        simp only [hupd, bind_ok]
        step as ⟨i, hi⟩
        simp [hnotmem]

/-- `VisitStack::push` never lets depth exceed either the configured capacity or `MAX_CAPACITY`. -/
theorem push_depth_le_capacity (s : VisitStack) (node : Std.U32) :
    VisitStack.push s node ⦃ res =>
      match res.1 with
      | .Ok () =>
          res.2.len.val ≤ res.2.capacity.val ∧ res.2.len.val ≤ VisitStack.MAX_CAPACITY.val
      | .Err _ => res.2 = s ⦄ := by
  refine WP.spec_mono (push_spec s node) ?_
  intro ⟨r, s1⟩ hr
  cases r with
  | Err _ => exact hr
  | Ok _ =>
    rcases hr with ⟨h1, h2, _, h4, h5⟩
    exact ⟨by scalar_tac, by scalar_tac⟩

/-- Popping immediately after a successful `push` returns the pushed node and restores the active
    stack prefix, length, and capacity. -/
theorem pop_push_id (s : VisitStack) (node : Std.U32) :
    (do let (r, s1) ← VisitStack.push s node
        match r with
        | .Ok () => VisitStack.pop s1
        | .Err _ => ok (none, s1)) ⦃ res =>
      match res.1 with
      | some popped =>
          popped = node ∧ res.2.len = s.len ∧ res.2.capacity = s.capacity ∧
          res.2.entries.val.take s.len.val = s.entries.val.take s.len.val
      | none => res.2 = s ⦄ := by
  refine WP.spec_bind (push_spec s node) ?_
  intro ⟨r, s1⟩ hr
  cases r with
  | Err _ =>
    change ok (none, s1) ⦃ _ ⦄
    rw [WP.spec_ok]
    exact hr
  | Ok _ =>
    change VisitStack.pop s1 ⦃ _ ⦄
    dsimp only at hr
    rcases hr with ⟨_, hlt_max, hentries, hlen1, hcap1⟩
    have hm : VisitStack.MAX_CAPACITY.val = 64 := by unfold VisitStack.MAX_CAPACITY; rfl
    have ha : s.entries.val.length = 64 := s.entries.property
    unfold VisitStack.pop
    have hne0 : ¬ (s1.len = 0#usize) := by scalar_tac
    have hngt : ¬ (s1.len > VisitStack.MAX_CAPACITY) := by scalar_tac
    simp only [hne0, hngt, ↓reduceIte]
    step as ⟨next_len, hnext⟩
    have hnl_eq : next_len = s.len := by scalar_tac
    have hset_len : s1.entries.val.length = 64 := s1.entries.property
    have hlt_set : next_len.val < s1.entries.val.length := by
      rw [hnl_eq, hset_len, ← hm]; exact hlt_max
    have hidx := array_index_ok s1.entries next_len hlt_set
    have hupd2 := array_update_ok s1.entries next_len 0#u32 hlt_set
    simp only [hidx, bind_ok, hupd2, WP.spec_ok]
    refine ⟨?_, hnl_eq, hcap1, ?_⟩
    · simp [hentries, hnl_eq, Array.set_val_eq, List.getElem_set_self]
    · apply List.ext_getElem
      · simp [Array.set_val_eq, hset_len, ha]
      · intro j hj1 hj2
        have hjlt : j < s.len.val := by
          simp only [List.length_take] at hj2
          exact Nat.lt_of_lt_of_le hj2 (Nat.min_le_left _ _)
        simp only [List.getElem_take, hentries, Array.set_val_eq, hnl_eq]
        rw [List.getElem_set_ne (Nat.ne_of_gt hjlt), List.getElem_set_ne (Nat.ne_of_gt hjlt)]

/-- An optional substitution (`${?path}`) never yields an error verdict regardless of tree or
    environment presence. -/
theorem optional_missing_not_error (tree_present use_env_fallback env_present : Bool) :
    (do let v ← ResolveVerdict.decide true tree_present use_env_fallback env_present
        ResolveVerdict.is_error v) = ok false := by
  cases tree_present <;> cases use_env_fallback <;> cases env_present <;>
    simp [ResolveVerdict.decide, ResolveVerdict.is_error]

/-- A required substitution (`${path}`) that is absent from both the tree and any active
    environment fallback never yields a value. -/
theorem required_missing_not_value (use_env_fallback env_present : Bool)
    (hno_env : use_env_fallback = false ∨ env_present = false) :
    (do let v ← ResolveVerdict.decide false false use_env_fallback env_present
        ResolveVerdict.yields_value v) = ok false := by
  cases use_env_fallback <;> cases env_present <;>
    simp_all [ResolveVerdict.decide, ResolveVerdict.yields_value]

private theorem consume_of_exhausted (b : ExpansionBudget) (hb : b.exhausted = true)
    (added_bytes added_steps : Std.U64) :
    ExpansionBudget.consume b added_bytes added_steps = ok (.Err .Exhausted, b) := by
  unfold ExpansionBudget.consume
  simp [hb]

/-- `ExpansionBudget::consume` is monotone in bytes and never allows `bytes` to exceed `max_bytes`. -/
theorem expansion_bytes_le_max (b : ExpansionBudget) (added_bytes added_steps : Std.U64) :
    ExpansionBudget.consume b added_bytes added_steps ⦃ res =>
      match res.1 with
      | .Ok () => b.bytes.val ≤ res.2.bytes.val ∧ res.2.bytes.val ≤ res.2.max_bytes.val
      | .Err _ => res.2.bytes = b.bytes ⦄ := by
  unfold ExpansionBudget.consume
  cases hexh : b.exhausted with
  | true => simp only [↓reduceIte, WP.spec_ok]
  | false =>
    simp only [Bool.false_eq_true, ↓reduceIte]
    by_cases hb : b.bytes > b.max_bytes
    · simp only [hb, ↓reduceIte, WP.spec_ok]
    · simp only [hb, ↓reduceIte]
      step as ⟨rem_b, hrem_b⟩
      by_cases hab : added_bytes > rem_b
      · simp only [hab, ↓reduceIte, WP.spec_ok]
      · simp only [hab, ↓reduceIte]
        by_cases hs : b.steps > b.max_steps
        · simp only [hs, ↓reduceIte, WP.spec_ok]
        · simp only [hs, ↓reduceIte]
          step as ⟨rem_s, hrem_s⟩
          by_cases has : added_steps > rem_s
          · simp only [has, ↓reduceIte, WP.spec_ok]
          · simp only [has, ↓reduceIte]
            step as ⟨nb, hnb⟩
            step as ⟨ns, hns⟩
            exact ⟨by scalar_tac, by scalar_tac⟩

/-- `ExpansionBudget::consume` is monotone in steps and never allows `steps` to exceed `max_steps`. -/
theorem expansion_steps_le_max (b : ExpansionBudget) (added_bytes added_steps : Std.U64) :
    ExpansionBudget.consume b added_bytes added_steps ⦃ res =>
      match res.1 with
      | .Ok () => b.steps.val ≤ res.2.steps.val ∧ res.2.steps.val ≤ res.2.max_steps.val
      | .Err _ => res.2.steps = b.steps ⦄ := by
  unfold ExpansionBudget.consume
  cases hexh : b.exhausted with
  | true => simp only [↓reduceIte, WP.spec_ok]
  | false =>
    simp only [Bool.false_eq_true, ↓reduceIte]
    by_cases hb : b.bytes > b.max_bytes
    · simp only [hb, ↓reduceIte, WP.spec_ok]
    · simp only [hb, ↓reduceIte]
      step as ⟨rem_b, hrem_b⟩
      by_cases hab : added_bytes > rem_b
      · simp only [hab, ↓reduceIte, WP.spec_ok]
      · simp only [hab, ↓reduceIte]
        by_cases hs : b.steps > b.max_steps
        · simp only [hs, ↓reduceIte, WP.spec_ok]
        · simp only [hs, ↓reduceIte]
          step as ⟨rem_s, hrem_s⟩
          by_cases has : added_steps > rem_s
          · simp only [has, ↓reduceIte, WP.spec_ok]
          · simp only [has, ↓reduceIte]
            step as ⟨nb, hnb⟩
            step as ⟨ns, hns⟩
            exact ⟨by scalar_tac, by scalar_tac⟩

/-- Once `ExpansionBudget::consume` rejects a request, `exhausted` becomes `true` and every
    subsequent `consume` fails with `ExpansionError::Exhausted` without mutating the budget. -/
theorem expansion_exhaust_sticky (b : ExpansionBudget)
    (added_bytes added_steps next_bytes next_steps : Std.U64) :
    ExpansionBudget.consume b added_bytes added_steps ⦃ res =>
      match res.1 with
      | .Ok () => True
      | .Err _ =>
          res.2.exhausted = true ∧
          ExpansionBudget.consume res.2 next_bytes next_steps = ok (.Err .Exhausted, res.2) ⦄ := by
  rw [ExpansionBudget.consume]
  cases hexh : b.exhausted with
  | true =>
    simp only [↓reduceIte]
    rw [WP.spec_ok]
    exact ⟨hexh, consume_of_exhausted b hexh next_bytes next_steps⟩
  | false =>
    simp only [Bool.false_eq_true, ↓reduceIte]
    by_cases hb : b.bytes > b.max_bytes
    · simp only [hb, ↓reduceIte]
      rw [WP.spec_ok]
      exact ⟨rfl, consume_of_exhausted _ rfl next_bytes next_steps⟩
    · simp only [hb, ↓reduceIte]
      step as ⟨rem_b, hrem_b⟩
      by_cases hab : added_bytes > rem_b
      · simp only [hab, ↓reduceIte]
        rw [WP.spec_ok]
        exact ⟨rfl, consume_of_exhausted _ rfl next_bytes next_steps⟩
      · simp only [hab, ↓reduceIte]
        by_cases hs : b.steps > b.max_steps
        · simp only [hs, ↓reduceIte]
          rw [WP.spec_ok]
          exact ⟨rfl, consume_of_exhausted _ rfl next_bytes next_steps⟩
        · simp only [hs, ↓reduceIte]
          step as ⟨rem_s, hrem_s⟩
          by_cases has : added_steps > rem_s
          · simp only [has, ↓reduceIte]
            rw [WP.spec_ok]
            exact ⟨rfl, consume_of_exhausted _ rfl next_bytes next_steps⟩
          · simp only [has, ↓reduceIte]
            step as ⟨nb, hnb⟩
            step as ⟨ns, hns⟩

/-- Whether `target` stands strictly between the two ends of `chain`. The ends of a cycle that a
    lookup reports are the two visits of the target that came twice. -/
def IsInside (chain : List Std.Usize) (target : Std.Usize) : Prop :=
  ∃ (first last : Std.Usize) (inner : List Std.Usize),
    chain = first :: (inner ++ [last]) ∧ target ∈ inner

private theorem isInside_iff_index (chain : List Std.Usize) (target : Std.Usize) :
    IsInside chain target ↔
      ∃ j : Nat, 1 ≤ j ∧ j < chain.length - 1 ∧ ∃ h : j < chain.length, chain[j]'h = target := by
  constructor
  · rintro ⟨first, last, inner, rfl, hmem⟩
    obtain ⟨j, hj, hjeq⟩ := List.getElem_of_mem hmem
    refine ⟨j + 1, by simp, by simp; exact hj, by simp; exact Nat.le_of_lt hj, ?_⟩
    simp [List.getElem_append_left hj, hjeq]
  · rintro ⟨j, hj1, hjlt, hj, hjeq⟩
    cases chain with
    | nil => simp at hj
    | cons first rest =>
      cases j with
      | zero => simp at hj1
      | succ j =>
        have hlt : j < rest.length - 1 := by simp at hjlt; scalar_tac
        have hne : rest ≠ [] := by
          rintro rfl
          simp at hlt
        refine ⟨first, rest.getLast hne, rest.dropLast, by rw [List.dropLast_append_getLast], ?_⟩
        rw [List.mem_iff_getElem]
        refine ⟨j, by simpa using hlt, ?_⟩
        simpa [List.getElem_dropLast] using hjeq

private theorem slice_index_ok {α : Type} (s : Slice α) (i : Std.Usize)
    (hlt : i.val < s.val.length) :
    Slice.index_usize s i = ok (s.val[i.val]'hlt) := by
  simp [Slice.index_usize, List.getElem?_eq_getElem hlt]

private theorem is_inside_loop_spec (target : Std.Usize) (chain : Slice Std.Usize)
    (last : Std.Usize) (hlast : last.val ≤ chain.val.length) :
    ∀ (k : Nat) (i : Std.Usize), last.val - i.val = k →
      CycleVerdict.is_inside_loop target chain last i ⦃ b =>
        b = true ↔ ∃ j : Nat, i.val ≤ j ∧ j < last.val ∧
          ∃ h : j < chain.val.length, chain.val[j]'h = target ⦄ := by
  intro k
  induction k with
  | zero =>
    intro i hi
    rw [CycleVerdict.is_inside_loop]
    have hnot : ¬ (i < last) := by scalar_tac
    simp only [hnot, ↓reduceIte, WP.spec_ok]
    constructor
    · intro h; cases h
    · rintro ⟨j, hij, hjlt, _⟩; exfalso; scalar_tac
  | succ k ih =>
    intro i hi
    rw [CycleVerdict.is_inside_loop]
    have hlt : i < last := by scalar_tac
    have hlt_c : i.val < chain.val.length := by scalar_tac
    have hidx := slice_index_ok chain i hlt_c
    simp only [hlt, ↓reduceIte, hidx, bind_ok]
    by_cases heq : chain.val[i.val]'hlt_c = target
    · simp only [heq, ↓reduceIte, WP.spec_ok]
      constructor
      · intro _; exact ⟨i.val, Nat.le_refl _, by scalar_tac, hlt_c, heq⟩
      · intro _; trivial
    · simp only [heq, ↓reduceIte]
      step as ⟨i2, hi2⟩
      refine WP.spec_mono (ih i2 (by scalar_tac)) ?_
      intro b hb
      constructor
      · intro hbt
        obtain ⟨j, hj1, hj2, hjc, hjeq⟩ := hb.mp hbt
        exact ⟨j, by scalar_tac, hj2, hjc, hjeq⟩
      · rintro ⟨j, hj1, hj2, hjc, hjeq⟩
        apply hb.mpr
        by_cases hji : j = i.val
        · subst hji; exact absurd hjeq heq
        · exact ⟨j, by scalar_tac, hj2, hjc, hjeq⟩

private theorem is_inside_spec (target : Std.Usize) (chain : Slice Std.Usize) :
    CycleVerdict.is_inside target chain ⦃ b => b = true ↔ IsInside chain.val target ⦄ := by
  unfold CycleVerdict.is_inside
  rw [isInside_iff_index]
  by_cases hnil : chain.val.length = 0
  · have hempty : core.slice.Slice.is_empty chain = ok true := by
      simp [core.slice.Slice.is_empty, List.length_eq_zero_iff.mp hnil]
    simp only [hempty, bind_ok, ↓reduceIte, WP.spec_ok]
    constructor
    · intro h; cases h
    · rintro ⟨j, _, _, hj, _⟩; exfalso; scalar_tac
  · have hempty : core.slice.Slice.is_empty chain = ok false := by
      have hne : chain.val ≠ [] := fun h => hnil (by simp [h])
      simp [core.slice.Slice.is_empty, hne]
    simp only [hempty, bind_ok, Bool.false_eq_true, ↓reduceIte]
    step as ⟨last, hlast⟩
    have hlen : last.val = chain.val.length - 1 := by scalar_tac
    refine WP.spec_mono (is_inside_loop_spec target chain last (by scalar_tac) _ 1#usize rfl) ?_
    intro b hb
    rw [hb, hlen]
    rfl

/-- For every chain, also an empty or an open one, `CycleVerdict::decide` ends without a panic, and
    the cycle is a missing value exactly at an optional link whose target stands strictly inside the
    chain (`HOCON.md:714-717`, `HOCON.md:851-853`). -/
theorem cycle_omits_iff_optional_inside (optional : Bool) (target : Std.Usize)
    (chain : Slice Std.Usize) :
    CycleVerdict.decide optional target chain ⦃ v =>
      (v = .OmitLink ↔ optional = true ∧ IsInside chain.val target) ∧
      (v = .ReportCycle ↔ ¬ (optional = true ∧ IsInside chain.val target)) ⦄ := by
  unfold CycleVerdict.decide
  cases optional with
  | false => simp only [Bool.false_eq_true, ↓reduceIte, WP.spec_ok]; simp
  | true =>
    simp only [↓reduceIte]
    refine WP.spec_bind (is_inside_spec target chain) ?_
    intro b hb
    cases b with
    | true =>
      have hin := hb.mp rfl
      simp only [↓reduceIte, WP.spec_ok]
      simp [hin]
    | false =>
      have hout : ¬ IsInside chain.val target := fun h => by cases hb.mpr h
      simp only [Bool.false_eq_true, ↓reduceIte, WP.spec_ok]
      simp [hout]

/-- A cycle of a lookup that went over the targets `lead`, then `first`, then `inner`, and came back
    to `first`. No target is active twice (`push_rejects_iff_member`). The optional links to `inner`
    are part of the cycle and drop out of it. The optional links to `lead` and the one that reached
    `first` only lead into the cycle, which stays an error
    (`ConfigSubstitutionTest.scala:242-268`, `throwOnOptionalReferenceToNonOptionalCycle`). -/
theorem cycle_separates_inner_from_leading_links (lead inner : List Std.Usize) (first : Std.Usize)
    (hactive : (lead ++ first :: inner).Nodup) (chain : Slice Std.Usize)
    (hchain : chain.val = first :: (inner ++ [first])) (target : Std.Usize) :
    CycleVerdict.decide true target chain ⦃ v =>
      (target ∈ inner → v = .OmitLink) ∧
      (target ∈ lead ∨ target = first → v = .ReportCycle) ⦄ := by
  have hiff : IsInside chain.val target ↔ target ∈ inner := by
    rw [hchain]
    constructor
    · rintro ⟨f, l, mid, heq, hmem⟩
      obtain ⟨_, htail⟩ := List.cons.inj heq
      rw [(List.append_inj' htail rfl).1]
      exact hmem
    · intro hmem; exact ⟨first, first, inner, rfl, hmem⟩
  refine WP.spec_mono (cycle_omits_iff_optional_inside true target chain) ?_
  rintro v ⟨homit, hreport⟩
  refine ⟨fun hmem => homit.mpr ⟨rfl, hiff.mpr hmem⟩, fun hout => hreport.mpr ?_⟩
  rintro ⟨_, hin⟩
  have hmem := hiff.mp hin
  rw [List.nodup_append] at hactive
  obtain ⟨_, htail, hdisj⟩ := hactive
  rcases hout with hlead | rfl
  · exact hdisj target hlead target (List.mem_cons_of_mem _ hmem) rfl
  · exact (List.nodup_cons.mp htail).1 hmem

/-- A required link never drops out of a cycle, for every target and every chain. -/
theorem cycle_required_link_reports (target : Std.Usize) (chain : Slice Std.Usize) :
    CycleVerdict.decide false target chain = ok .ReportCycle := by
  simp [CycleVerdict.decide]

/-- The mark after references met a cycle at each of `places`, in this order. -/
def cutAll : List Std.Usize → CycleCut → Result CycleCut
  | [], mark => ok mark
  | place :: places, mark => do
    let next ← CycleCut.cut mark place
    cutAll places next

/-- Every place that `mark` still knows is `floor` or above it. -/
def cutsFrom (mark : CycleCut) (floor : Nat) : Prop :=
  ∀ lowest : Std.Usize, mark.lowest = some lowest → floor ≤ lowest.val

private theorem cut_spec (mark : CycleCut) (place : Std.Usize) :
    ∃ next, CycleCut.cut mark place = ok next ∧
      ∀ floor : Nat, cutsFrom next floor ↔ cutsFrom mark floor ∧ floor ≤ place.val := by
  obtain ⟨lowest⟩ := mark
  cases lowest with
  | none => exact ⟨_, rfl, fun floor => by simp [cutsFrom]⟩
  | some lowest =>
    by_cases h : lowest <= place
    · refine ⟨⟨some lowest⟩, by simp [CycleCut.cut, h], fun floor => ?_⟩
      have hle : lowest.val ≤ place.val := by scalar_tac
      simp only [cutsFrom, Option.some.injEq, forall_eq']
      exact ⟨fun hf => ⟨hf, Nat.le_trans hf hle⟩, And.left⟩
    · refine ⟨⟨some place⟩, by simp [CycleCut.cut, h], fun floor => ?_⟩
      have hle : place.val ≤ lowest.val := by scalar_tac
      simp only [cutsFrom, Option.some.injEq, forall_eq']
      exact ⟨fun hf => ⟨Nat.le_trans hf hle, hf⟩, And.right⟩

private theorem cut_all_spec (places : List Std.Usize) :
    ∀ mark : CycleCut, ∃ last, cutAll places mark = ok last ∧
      ∀ floor : Nat, cutsFrom last floor ↔
        cutsFrom mark floor ∧ ∀ place ∈ places, floor ≤ place.val := by
  induction places with
  | nil => exact fun mark => ⟨mark, rfl, fun floor => by simp⟩
  | cons place places ih =>
    intro mark
    obtain ⟨next, hnext, hcut⟩ := cut_spec mark place
    obtain ⟨last, hlast, hall⟩ := ih next
    refine ⟨last, by simp [cutAll, hnext, hlast], fun floor => ?_⟩
    rw [hall, hcut, List.forall_mem_cons, and_assoc]

private theorem end_visit_spec (mark : CycleCut) (place : Std.Usize) :
    ∃ final rest, CycleCut.end_visit mark place = ok (final, rest) ∧
      (final = true ↔ cutsFrom mark place.val) ∧
      rest = if final then ⟨none⟩ else mark := by
  obtain ⟨lowest⟩ := mark
  cases lowest with
  | none => exact ⟨true, ⟨none⟩, rfl, by simp [cutsFrom], rfl⟩
  | some lowest =>
    by_cases h : lowest < place
    · have hlt : lowest.val < place.val := by scalar_tac
      exact ⟨false, ⟨some lowest⟩, by simp [CycleCut.end_visit, h],
        by simp [cutsFrom, Nat.not_le.mpr hlt], rfl⟩
    · have hle : place.val ≤ lowest.val := by scalar_tac
      exact ⟨true, ⟨none⟩, by simp [CycleCut.end_visit, h], by simp [cutsFrom, hle], rfl⟩

/-- An omission of the field at `place` is final exactly when no reference met a cycle at a field below it on
    the visit stack, whatever cycles were met and in whatever order. HOCON.md:714-716 of config v1.4.9: the
    target of such a reference counts as missing because it is still being evaluated. -/
theorem omission_final_iff_no_cut_below (places : List Std.Usize) (place : Std.Usize) :
    ∃ mark final rest, (do let fresh ← CycleCut.new; cutAll places fresh) = ok mark ∧
      CycleCut.end_visit mark place = ok (final, rest) ∧
      (final = true ↔ ∀ cut ∈ places, place.val ≤ cut.val) := by
  obtain ⟨mark, hmark, hall⟩ := cut_all_spec places ⟨none⟩
  obtain ⟨final, rest, hend, hfinal, _⟩ := end_visit_spec mark place
  refine ⟨mark, final, rest, by simp [CycleCut.new, hmark], hend, ?_⟩
  rw [hfinal, hall]
  simp [cutsFrom]

/-- Ending the visit of a field loses no cycle that matters: every field `outer` that is at or below it on the
    visit stack, and so ends later, gets the answer that it would have got before. -/
theorem end_visit_keeps_outer_answers (mark : CycleCut) (place outer : Std.Usize)
    (inside : outer.val ≤ place.val) :
    ∃ final rest answer after before, CycleCut.end_visit mark place = ok (final, rest) ∧
      CycleCut.end_visit rest outer = ok (answer, after) ∧
      CycleCut.end_visit mark outer = ok (answer, before) := by
  obtain ⟨final, rest, hend, hfinal, hrest⟩ := end_visit_spec mark place
  obtain ⟨answer, after, hafter, hanswer, _⟩ := end_visit_spec rest outer
  obtain ⟨expected, before, hbefore, hexpected, _⟩ := end_visit_spec mark outer
  have same : answer = expected := by
    rw [Bool.eq_iff_iff, hanswer, hexpected]
    cases final with
    | false => simp [hrest]
    | true =>
      have hmark := hfinal.mp rfl
      simp only [hrest, ite_true]
      exact ⟨fun _ lowest h => Nat.le_trans inside (hmark lowest h), fun _ => by simp [cutsFrom]⟩
  exact ⟨final, rest, answer, after, before, hend, hafter, same ▸ hbefore⟩

/-- Two parts of an evaluation that keep a mark each, and join them, answer every end of a visit as one mark does that
    all their cycles went into. So no part hides a cycle of the other one. -/
theorem join_answers_as_one_mark (first second : List Std.Usize) (place : Std.Usize) :
    ∃ left right joined final rest, (do let fresh ← CycleCut.new; cutAll first fresh) = ok left ∧
      (do let fresh ← CycleCut.new; cutAll second fresh) = ok right ∧ CycleCut.join left right = ok joined ∧
      CycleCut.end_visit joined place = ok (final, rest) ∧
      (final = true ↔ ∀ cut ∈ first ++ second, place.val ≤ cut.val) := by
  obtain ⟨left, hleft, hfirst⟩ := cut_all_spec first ⟨none⟩
  obtain ⟨right, hright, hsecond⟩ := cut_all_spec second ⟨none⟩
  have hjoin : ∃ joined, CycleCut.join left right = ok joined ∧
      ∀ floor : Nat, cutsFrom joined floor ↔ cutsFrom left floor ∧ cutsFrom right floor := by
    obtain ⟨lowest⟩ := right
    cases lowest with
    | none => exact ⟨left, rfl, fun floor => by simp [cutsFrom]⟩
    | some lowest =>
      obtain ⟨joined, hcut, hiff⟩ := cut_spec left lowest
      exact ⟨joined, hcut, fun floor => by rw [hiff]; simp [cutsFrom]⟩
  obtain ⟨joined, hjoined, hboth⟩ := hjoin
  obtain ⟨final, rest, hend, hfinal, _⟩ := end_visit_spec joined place
  refine ⟨left, right, joined, final, rest, by simp [CycleCut.new, hleft], by simp [CycleCut.new, hright], hjoined,
    hend, ?_⟩
  rw [hfinal, hboth, hfirst, hsecond, List.forall_mem_append]
  simp [cutsFrom]

/-- The mark after `lookups`, in this order. Each one has the field on the visit stack that it looked back in, or none,
    and whether it found a value there. -/
def lookBackAll : List (Option Std.Usize × Bool) → CycleCut → Result CycleCut
  | [], mark => ok mark
  | (field, found) :: lookups, mark => do
    let next ← CycleCut.look_back mark field found
    lookBackAll lookups next

private theorem look_back_spec (mark : CycleCut) (field : Option Std.Usize) (found : Bool) :
    ∃ next, CycleCut.look_back mark field found = ok next ∧
      ∀ floor : Nat, cutsFrom next floor ↔
        cutsFrom mark floor ∧ ∀ place, field = some place → found = false → floor ≤ place.val := by
  cases field with
  | none => exact ⟨mark, rfl, fun floor => by simp⟩
  | some place =>
    cases found with
    | true => exact ⟨mark, rfl, fun floor => by simp⟩
    | false =>
      obtain ⟨next, hcut, hiff⟩ := cut_spec mark place
      exact ⟨next, by simp [CycleCut.look_back, hcut], fun floor => by simp [hiff]⟩

private theorem look_back_all_spec (lookups : List (Option Std.Usize × Bool)) :
    ∀ mark : CycleCut, ∃ last, lookBackAll lookups mark = ok last ∧
      ∀ floor : Nat, cutsFrom last floor ↔
        cutsFrom mark floor ∧ ∀ place, (some place, false) ∈ lookups → floor ≤ place.val := by
  induction lookups with
  | nil => exact fun mark => ⟨mark, rfl, fun floor => by simp⟩
  | cons lookup lookups ih =>
    obtain ⟨field, found⟩ := lookup
    intro mark
    obtain ⟨next, hnext, hone⟩ := look_back_spec mark field found
    obtain ⟨last, hlast, hall⟩ := ih next
    refine ⟨last, by simp [lookBackAll, hnext, hlast], fun floor => ?_⟩
    rw [hall, hone, and_assoc]
    refine and_congr_right fun _ => ⟨fun h place hmem => ?_, fun h => ⟨fun place hf hn => ?_, fun place hmem => ?_⟩⟩
    · rcases List.mem_cons.mp hmem with heq | htail
      · exact h.1 place (Prod.mk.inj heq).1.symm (Prod.mk.inj heq).2.symm
      · exact h.2 place htail
    · exact h place (by simp [hf, hn])
    · exact h place (List.mem_cons_of_mem _ hmem)

/-- For all lookups and every field: an omission of the field at `place` is final exactly when no lookup looked back in
    vain in a field below it on the visit stack. HOCON.md:714-716,839-853 of config v1.4.9: such a lookup has a missing
    value because of the cycle, and the field that it looked back in still gets its value. This is
    `objectReachesReference` of `crates/config/kernel/specs/interface/config_include_cycle_contract.qnt` (#3636). -/
theorem omission_final_iff_no_failed_look_back_below (lookups : List (Option Std.Usize × Bool)) (place : Std.Usize) :
    ∃ mark final rest, (do let fresh ← CycleCut.new; lookBackAll lookups fresh) = ok mark ∧
      CycleCut.end_visit mark place = ok (final, rest) ∧
      (final = true ↔ ∀ field, (some field, false) ∈ lookups → place.val ≤ field.val) := by
  obtain ⟨mark, hmark, hall⟩ := look_back_all_spec lookups ⟨none⟩
  obtain ⟨final, rest, hend, hfinal, _⟩ := end_visit_spec mark place
  refine ⟨mark, final, rest, by simp [CycleCut.new, hmark], hend, ?_⟩
  rw [hfinal, hall]
  simp [cutsFrom]

/-- The evaluation of a field is remembered exactly when a later one gives the same: it is a value without
    substitutions, or an omission that no cycle below the field on the visit stack decided. -/
theorem memoized_iff_settled (outcome : FieldOutcome) (places : List Std.Usize)
    (place : Std.Usize) :
    ∃ mark final rest kept, (do let fresh ← CycleCut.new; cutAll places fresh) = ok mark ∧
      CycleCut.end_visit mark place = ok (final, rest) ∧
      FieldOutcome.is_memoized outcome final = ok kept ∧
      (kept = true ↔ outcome = .Resolved ∨
        (outcome = .Omitted ∧ ∀ cut ∈ places, place.val ≤ cut.val)) := by
  obtain ⟨mark, final, rest, hmark, hend, hfinal⟩ := omission_final_iff_no_cut_below places place
  cases outcome with
  | Resolved => exact ⟨mark, final, rest, true, hmark, hend, rfl, by simp⟩
  | Unresolved => exact ⟨mark, final, rest, false, hmark, hend, rfl, by simp⟩
  | Omitted => exact ⟨mark, final, rest, final, hmark, hend, rfl, by simp [hfinal]⟩

/-- A reference that looks back from layer `current` of a merge stack reads exactly the layers that were defined
    before it, for every stack and every place, also one past its end, where there are none. A stack lists the
    winning layer first, so an earlier definition has a higher index. HOCON.md:701-704 of config v1.4.9: the field
    and all fields which override it are removed from the lookup document. The two ends always cut a valid slice
    out of the stack. -/
theorem window_strictly_below (current len : Std.Usize) :
    ∃ window start stop, StackWindow.below current len = ok window ∧
      StackWindow.impl.start window = ok start ∧ StackWindow.impl.end window = ok stop ∧
      start.val ≤ stop.val ∧ stop.val ≤ len.val ∧
      ∀ index : Nat, (start.val ≤ index ∧ index < stop.val) ↔ (current.val < index ∧ index < len.val) := by
  by_cases h : current < len
  · have hlt : current.val < len.val := by scalar_tac
    have hadd := Std.Usize.add_spec (x := current) (y := 1#usize) (by scalar_tac)
    cases hnext : (current + 1#usize : Result Std.Usize) with
    | ret next =>
      have hval : next.val = current.val + 1 := by simpa [hnext] using hadd
      refine ⟨⟨next, len⟩, next, len, by simp [StackWindow.below, h, hnext], rfl, rfl,
        hval ▸ hlt, Nat.le_refl _, fun index => ?_⟩
      rw [hval, Nat.succ_le_iff]
    | _ => simp [hnext] at hadd
  · have hge : len.val ≤ current.val := by scalar_tac
    refine ⟨⟨len, len⟩, len, len, by simp [StackWindow.below, h], rfl, rfl,
      Nat.le_refl _, Nat.le_refl _, fun index => ⟨fun read => ?_, fun earlier => ?_⟩⟩
    · exact absurd read.2 (Nat.not_lt.mpr read.1)
    · exact absurd (Nat.lt_trans earlier.1 earlier.2) (Nat.not_lt.mpr hge)

/-- A reference that looks back never reads its own layer or one that was defined later, so a self-reference is no
    cycle by itself. HOCON.md:745-747 of config v1.4.9: it resolves to the earlier value. -/
theorem window_excludes_current (current len : Std.Usize) :
    ∃ window start stop, StackWindow.below current len = ok window ∧
      StackWindow.impl.start window = ok start ∧ StackWindow.impl.end window = ok stop ∧
      ∀ index : Nat, index ≤ current.val → ¬ (start.val ≤ index ∧ index < stop.val) := by
  obtain ⟨window, start, stop, hbelow, hstart, hstop, _, _, hread⟩ := window_strictly_below current len
  exact ⟨window, start, stop, hbelow, hstart, hstop, fun index own_or_later read =>
    Nat.not_lt.mpr own_or_later ((hread index).mp read).1⟩

open resolve.around_layer resolve.copy_form resolve.cycle.back_reference resolve.cycle.copied_entry
  resolve.cycle.copied_reading resolve.cycle.whole_reading
  resolve.cycle.cycle_end
  resolve.lookup_visibility resolve.named_field resolve.object_carriers resolve.path_walk
  resolve.cycle.reference_visits resolve.stack_exhaustion resolve.stack_scope resolve.reference_chain Visibility

/-- Apply the extracted accumulator from the outermost layer inward. -/
def lookupLayers (boundary : Std.Usize) : List Layer → Result LookupVisibility
  | [] => LookupVisibility.new boundary
  | l :: ls => do
    let state ← lookupLayers boundary ls
    state.observe l.place l.covers l.contained l.reference

-- Induct on the innermost layer. Only a covering layer can replace the source, and only a
-- strictly contained substitution can replace the nested candidate. Memo safety is universal.
private theorem lookup_layers_spec (boundary : Std.Usize) (layers : List Layer) :
    ∃ state, lookupLayers boundary layers = ok state ∧ state.chain_start = boundary ∧
      state.below = source boundary layers ∧ state.inside = nested boundary layers ∧
      (state.final_value = true ↔ reusable layers) := by
  induction layers with
  | nil =>
    refine ⟨⟨boundary, none, none, true⟩, rfl, rfl, rfl, rfl, ?_⟩
    simp [reusable]
  | cons l ls ih =>
    obtain ⟨s, hs, ho, hb, hi, hm⟩ := ih
    rcases l with ⟨place, covers, contained, reference⟩
    simp only [lookupLayers, hs, bind_ok]
    unfold source at hb ⊢
    unfold nested at hi ⊢
    unfold reusable at hm ⊢
    cases covers <;> cases contained <;> cases reference <;>
      simp [LookupVisibility.observe, ho, hb, hi, hm, ge_iff_le] <;>
      split <;> simp [*] <;> scalar_tac

/-- The three visibility decisions agree with the innermost relevant layers and the condition
    on every covering field, for arbitrary stacks, prefix relations, indices and boundaries. -/
theorem lookup_visibility_spec (boundary : Std.Usize) (layers : List Layer) :
    ∃ state final, lookupLayers boundary layers = ok state ∧
      state.looks_back_from = ok (source boundary layers) ∧
      state.active_layer_inside = ok (nested boundary layers) ∧
      state.reads_final_value = ok final ∧ (final = true ↔ reusable layers) := by
  obtain ⟨s, hs, _, hb, hi, hm⟩ := lookup_layers_spec boundary layers
  exact ⟨s, s.final_value, hs, by rw [← hb]; rfl, by rw [← hi]; rfl, rfl, hm⟩

/-- For arbitrary stacks: an entry takes the remembered value of its path exactly when it stands where every reader sees
    it, when the value was made of the append in the entry, or when no covering field is under substitution. -/
theorem entry_reuse_spec (boundary : Std.Usize) (layers : List Layer) (isFinalReading isSameAppend : Bool) :
    ∃ state reuses, lookupLayers boundary layers = ok state ∧
      state.reuses_entry isFinalReading isSameAppend = ok reuses ∧
      (reuses = true ↔ isFinalReading = true ∨ isSameAppend = true ∨ reusable layers) := by
  obtain ⟨state, final, hs, _, _, hfinal, hiff⟩ := lookup_visibility_spec boundary layers
  refine ⟨state, isFinalReading || isSameAppend || final, hs, ?_, by simp [hiff, or_assoc]⟩
  cases isFinalReading <;> cases isSameAppend <;> simp [LookupVisibility.reuses_entry, hfinal]

/-- Upon entering an object its children can see all definitions, regardless of how many
    layers the substitution chain traversed to reach it (`childReadsFinal`). Neither the field nor an
    object around it is read below such a layer. -/
theorem child_reads_final (boundary : Std.Usize) (layers : List Layer)
    (outer : ∀ l ∈ layers, l.place < boundary) :
    ∃ state, lookupLayers boundary layers = ok state ∧
      state.looks_back_from = ok none ∧ state.active_layer_inside = ok none := by
  obtain ⟨s, _, hs, hb, hi, _⟩ := lookup_visibility_spec boundary layers
  have hsource : source boundary layers = none := by
    unfold source
    cases h : layers.find? Layer.covers with
    | none => rfl
    | some l =>
      have hlt := outer l (List.mem_of_find?_eq_some h)
      simp
      intro _
      scalar_tac
  have hnested : nested boundary layers = none := by
    unfold nested
    rw [Option.map_eq_none_iff, List.find?_eq_none]
    intro l hl
    have hlt := outer l hl
    simp
    intro _ _ _
    scalar_tac
  exact ⟨s, hs, by rw [hb, hsource], by rw [hi, hnested]⟩

/-- Apply the extracted transitions from the root of a document inward. -/
def walk : List Step → Result ReferenceChain
  | [] => ReferenceChain.new
  | .reference depth :: way => do let c ← walk way; c.follow depth
  | .object depth :: way => do let c ← walk way; c.enter_object depth
  | .list :: way => do let c ← walk way; c.enter_list

/-- On every way through references, objects and lists, the chain starts where the innermost object
    or the value of the innermost list does. -/
theorem reference_chain_spec (way : List Step) :
    ∃ c, walk way = ok c ∧ ReferenceChain.impl.start c = ok (chainStart way) ∧
      ReferenceChain.impl.reentry_start c = ok (reentryStart way) := by
  suffices h : ∃ c, walk way = ok c ∧ c.start = chainStart way ∧ c.value_start = ownLayers way ∧
      c.reentry_start = reentryStart way by
    obtain ⟨c, hc, hs, _, hr⟩ := h
    exact ⟨c, hc, by rw [← hs]; rfl, by rw [← hr]; rfl⟩
  induction way with
  | nil => exact ⟨⟨0#usize, 0#usize, 0#usize⟩, rfl, rfl, rfl, rfl⟩
  | cons step way ih =>
    obtain ⟨c, hc, hs, hv, hr⟩ := ih
    cases step with
    | reference depth =>
      exact ⟨{ c with value_start := depth, reentry_start := c.start }, by simp [walk, hc, ReferenceChain.follow],
        hs, rfl, hs⟩
    | object depth =>
      exact ⟨{ c with start := depth, value_start := depth }, by simp [walk, hc, ReferenceChain.enter_object],
        rfl, rfl, hr⟩
    | list =>
      exact ⟨{ c with start := c.value_start }, by simp [walk, hc, ReferenceChain.enter_list], hv, hv, hr⟩

/-- The elements of a list that a reference led to read no layer that was active at the reference
    (`elementsReadFinal`), on every way to that reference and however deep the lists are nested. -/
theorem referenced_list_reads_final (way : List Step) (depth : Std.Usize) (lists : Nat)
    (layers : List Layer) (outer : ∀ l ∈ layers, l.place < depth) :
    ∃ c start state,
      walk (.list :: (List.replicate lists .list ++ .reference depth :: way)) = ok c ∧
      ReferenceChain.impl.start c = ok start ∧ lookupLayers start layers = ok state ∧
      state.looks_back_from = ok none ∧ state.active_layer_inside = ok none := by
  obtain ⟨c, hc, hs, _⟩ :=
    reference_chain_spec (.list :: (List.replicate lists .list ++ .reference depth :: way))
  have hown : ∀ n : Nat, ownLayers (List.replicate n .list ++ .reference depth :: way) = depth := by
    intro n
    induction n with
    | zero => rfl
    | succ n ih => simpa [List.replicate_succ, ownLayers] using ih
  have hstart : chainStart (.list :: (List.replicate lists .list ++ .reference depth :: way)) = depth :=
    hown lists
  rw [hstart] at hs
  obtain ⟨state, hl, hb, hi⟩ := child_reads_final depth layers outer
  exact ⟨c, depth, state, hc, hs, hl, hb, hi⟩

/-- A list in the concatenation of a field looks back with the field (`ownListLooksBack`): the layer
    of a value that a reference led to stays visible to the elements of a list in that value. -/
theorem own_list_looks_back (way : List Step) (depth : Std.Usize) (l : Layer) (layers : List Layer)
    (own : depth ≤ l.place) (covers : l.covers = true) (reference : l.reference = true) :
    ∃ c start state, walk (.list :: .reference depth :: way) = ok c ∧
      ReferenceChain.impl.start c = ok start ∧ lookupLayers start (l :: layers) = ok state ∧
      state.looks_back_from = ok (some l.place) := by
  obtain ⟨c, hc, hs, _⟩ := reference_chain_spec (.list :: .reference depth :: way)
  obtain ⟨state, _, hl, hb, _⟩ := lookup_visibility_spec depth (l :: layers)
  refine ⟨c, depth, state, hc, hs, hl, ?_⟩
  rw [hb]
  simp [source, covers, reference]
  scalar_tac

/-- Apply the extracted transitions from the start of a path expression inward. -/
def pathWalk (start : Std.Usize) : List Std.Usize → Result PathWalk
  | [] => PathWalk.new start
  | depth :: children => do let w ← pathWalk start children; w.enter_child depth

/-- After any sequence of children, also one whose depths go up and down, the walk has left exactly the layers
    from its start up to the depth at which it entered the current child. -/
theorem path_walk_spec (start : Std.Usize) (children : List Std.Usize) (place : Std.Usize) :
    ∃ w left, pathWalk start children = ok w ∧ w.has_left place = ok left ∧
      (left = true ↔ start ≤ place ∧ ∃ depth, children.head? = some depth ∧ place < depth) := by
  suffices h : ∃ w, pathWalk start children = ok w ∧ w.start = start ∧
      w.left = children.head?.getD start by
    obtain ⟨w, hw, hs, hl⟩ := h
    refine ⟨w, decide (start ≤ place) && decide (place < children.head?.getD start), hw, ?_, ?_⟩
    · simp only [PathWalk.has_left, hs, hl]
      split <;> simp [*]
    · cases children with
      | nil => simp
      | cons depth children => simp
  cases children with
  | nil => exact ⟨⟨start, start⟩, rfl, rfl, rfl⟩
  | cons depth children =>
    suffices h : ∀ children, ∃ w, pathWalk start children = ok w ∧ w.start = start by
      obtain ⟨w, hw, hs⟩ := h children
      exact ⟨{ w with left := depth }, by simp [pathWalk, hw, PathWalk.enter_child], hs, rfl⟩
    intro children
    induction children with
    | nil => exact ⟨⟨start, start⟩, rfl, rfl⟩
    | cons next children ih =>
      obtain ⟨w, hw, hs⟩ := ih
      exact ⟨{ w with left := next }, by simp [pathWalk, hw, PathWalk.enter_child], hs⟩

/-- One way through a document only adds layers. On such a way the walk leaves behind every layer that it added
    before it went on into any of the children, and no other one. -/
theorem path_walk_leaves_layers_of_parents (start : Std.Usize) (children : List Std.Usize)
    (adds : children.Pairwise (· ≥ ·)) (place : Std.Usize) :
    ∃ w left, pathWalk start children = ok w ∧ w.has_left place = ok left ∧
      (left = true ↔ LeftBehind start children place) := by
  obtain ⟨w, left, hw, hl, hiff⟩ := path_walk_spec start children place
  refine ⟨w, left, hw, hl, hiff.trans (and_congr_right fun _ => ?_)⟩
  cases children with
  | nil => simp
  | cons depth children =>
    have hle := (List.pairwise_cons.mp adds).1
    constructor
    · rintro ⟨d, hd, hlt⟩
      exact ⟨d, by simp at hd; simp [hd], hlt⟩
    · rintro ⟨d, hd, hlt⟩
      refine ⟨depth, rfl, ?_⟩
      rcases List.mem_cons.mp hd with rfl | hd
      · exact hlt
      · have := hle d hd
        scalar_tac

/-- The lookup that skips the layers which the walk has left, from the outermost layer inward. -/
def lookupInWalk (boundary : Std.Usize) (w : PathWalk) : List Layer → Result LookupVisibility
  | [] => LookupVisibility.new boundary
  | l :: ls => do
    let state ← lookupInWalk boundary w ls
    let left ← w.has_left l.place
    if left then ok state else state.observe l.place l.covers l.contained l.reference

private theorem lookup_in_walk_spec (boundary : Std.Usize) (w : PathWalk) (isLeft : Std.Usize → Bool)
    (hleft : ∀ place, w.has_left place = ok (isLeft place)) (layers : List Layer) :
    lookupInWalk boundary w layers = lookupLayers boundary (layers.filter fun l => !isLeft l.place) := by
  induction layers with
  | nil => rfl
  | cons l ls ih =>
    obtain ⟨state, hs, _⟩ := lookup_layers_spec boundary (ls.filter fun l => !isLeft l.place)
    cases h : isLeft l.place <;> simp [lookupInWalk, lookupLayers, ih, hleft, h, hs]

/-- A path that goes on into a child looks back from none of the layers that it added on the way, whatever fields
    and references they have (`pathReadsFinal`). HOCON.md:684-691: an object with a substitution inside it is not
    self-referential. -/
theorem path_reads_final (boundary start depth : Std.Usize) (children : List Std.Usize)
    (layers : List Layer) (way : ∀ l ∈ layers, l.place < depth) :
    ∃ w state found, pathWalk start (depth :: children) = ok w ∧ lookupInWalk boundary w layers = ok state ∧
      state.looks_back_from = ok found ∧ ∀ place, found = some place → place < start := by
  have hwalk := path_walk_spec start (depth :: children)
  obtain ⟨w, _, hw, _⟩ := hwalk start
  have hleft : ∀ place, w.has_left place = ok (decide (start ≤ place) && decide (place < depth)) := by
    intro place
    obtain ⟨w', left, hw', hl, hiff⟩ := hwalk place
    obtain rfl : w = w' := by simpa [hw] using hw'
    rw [hl]
    congr 1
    rw [Bool.eq_iff_iff, hiff]
    simp
  obtain ⟨state, _, hs, hb, _⟩ := lookup_visibility_spec boundary
    (layers.filter fun l => !(decide (start ≤ l.place) && decide (l.place < depth)))
  refine ⟨w, state, _, hw, by rw [lookup_in_walk_spec boundary w _ hleft, hs], hb, fun place hplace => ?_⟩
  unfold source at hplace
  rw [Option.map_eq_some_iff] at hplace
  obtain ⟨l, hl, rfl⟩ := hplace
  have hmem := List.mem_of_find?_eq_some (Option.filter_eq_some_iff.mp hl).1
  rw [List.mem_filter] at hmem
  obtain ⟨hin, hkept⟩ := hmem
  have := way l hin
  simp only [Bool.not_eq_true', Bool.and_eq_false_iff, decide_eq_false_iff_not] at hkept
  scalar_tac

/-- The layers from before a walk are seen in it as they are seen without it, however far it goes, so the path of a
    field that comes back to the field still looks back (`pathKeepsLookBack`, HOCON.md:669-678). -/
theorem path_keeps_look_back (boundary start : Std.Usize) (children : List Std.Usize) (layers : List Layer)
    (outer : ∀ l ∈ layers, l.place < start) :
    ∃ w, pathWalk start children = ok w ∧ lookupInWalk boundary w layers = lookupLayers boundary layers := by
  obtain ⟨w, _, hw, _⟩ := path_walk_spec start children start
  refine ⟨w, hw, ?_⟩
  induction layers with
  | nil => rfl
  | cons l ls ih =>
    obtain ⟨w', left, hw', hl, hiff⟩ := path_walk_spec start children l.place
    obtain rfl : w = w' := by simpa [hw] using hw'
    have hlt := outer l List.mem_cons_self
    have hkept : left = false := by
      rw [Bool.eq_false_iff]
      intro h
      have := (hiff.mp h).1
      scalar_tac
    obtain ⟨state, hs, _⟩ := lookup_layers_spec boundary ls
    simp [lookupInWalk, lookupLayers, ih fun l' h => outer l' (List.mem_cons_of_mem _ h), hs, hl, hkept]

/-- A walk owns exactly the layers from its start on, however many children it went on into. -/
theorem walk_owns_from_its_start (start : Std.Usize) (children : List Std.Usize) (place : Std.Usize) :
    ∃ w owned, pathWalk start children = ok w ∧ w.owns place = ok owned ∧ (owned = true ↔ start ≤ place) := by
  suffices h : ∃ w, pathWalk start children = ok w ∧ w.start = start by
    obtain ⟨w, hw, hs⟩ := h
    exact ⟨w, decide (start ≤ place), hw, by simp [PathWalk.owns, hs], by simp⟩
  induction children with
  | nil => exact ⟨⟨start, start⟩, rfl, rfl⟩
  | cons depth children ih =>
    obtain ⟨w, hw, hs⟩ := ih
    exact ⟨{ w with left := depth }, by simp [pathWalk, hw, PathWalk.enter_child], hs⟩

/-- A merge stack from before a lookup completes what the lookup took from it for another field, however many children
    the lookup went on into (`stackReadToItsEndAddsNothing`, HOCON.md:738-746). -/
theorem completes_iff_taken_from_a_stack_before (start : Std.Usize) (children : List Std.Usize) (owner : Std.Usize)
    (isOwnShare : Bool) :
    ∃ mark w completes, StackExhaustion.below owner = ok mark ∧ mark.place = ok owner ∧
      pathWalk start children = ok w ∧ mark.completes w isOwnShare = ok completes ∧
      (completes = true ↔ owner < start ∧ isOwnShare = false) := by
  obtain ⟨w, owned, hw, howned, hiff⟩ := walk_owns_from_its_start start children owner
  refine ⟨⟨owner⟩, w, !owned && !isOwnShare, rfl, rfl, hw, ?_, ?_⟩
  · cases owned <;> cases isOwnShare <;> simp [StackExhaustion.completes, howned]
  · have hbefore : owned = false ↔ owner < start := by
      rw [← not_le, ← hiff, Bool.not_eq_true]
    simp [hbefore]

/-- No merge stack that the lookup goes through ends at such a mark. So what it found tells itself that it is whole. -/
theorem completing_mark_ends_no_stack_of_the_lookup (start : Std.Usize) (children : List Std.Usize)
    (owner place : Std.Usize) (inLookup : start ≤ place) :
    ∃ mark w completes, StackExhaustion.below owner = ok mark ∧ pathWalk start children = ok w ∧
      mark.completes w false = ok completes ∧ (completes = true → mark.ends (some place) = ok false) := by
  obtain ⟨mark, w, completes, hmark, hplace, hw, hc, hiff⟩ :=
    completes_iff_taken_from_a_stack_before start children owner false
  refine ⟨mark, w, completes, hmark, hw, hc, fun h => ?_⟩
  obtain rfl : (⟨owner⟩ : StackExhaustion) = mark := by simpa [StackExhaustion.below] using hmark
  have hlt := (hiff.mp h).1
  have hne : place ≠ owner := fun h => by subst h; exact absurd hlt (not_lt.mpr inLookup)
  simp [StackExhaustion.ends, hne]

/-- Apply the extracted transitions from the outermost reference inward. -/
def visitsAfter : List Std.Usize → Result ReferenceVisits
  | [] => ReferenceVisits.new
  | visits :: _ => ReferenceVisits.follow visits

/-- A field that is reached once more closes a cycle exactly when a reference was followed since its visit began
    (`cycleHasAReference`, HOCON.md:669-694). On one way inward visits only begin, so their number never falls. -/
theorem cycle_closes_iff_reference_since (references : List Std.Usize) (begins : references.Pairwise (· ≥ ·))
    (place : Std.Usize) :
    ∃ state closes, visitsAfter references = ok state ∧ state.closes_cycle place = ok closes ∧
      (closes = true ↔ ReferenceSince references place) := by
  cases references with
  | nil => exact ⟨⟨0#usize⟩, decide (place < 0#usize), rfl, rfl, by simp [ReferenceSince]⟩
  | cons visits outer =>
    refine ⟨⟨visits⟩, decide (place < visits), rfl, rfl, ?_⟩
    have hle := (List.pairwise_cons.mp begins).1
    constructor
    · intro h
      exact ⟨visits, List.mem_cons_self, of_decide_eq_true h⟩
    · rintro ⟨other, hmem, hlt⟩
      rcases List.mem_cons.mp hmem with rfl | hmem
      · simpa using hlt
      · exact decide_eq_true (lt_of_lt_of_le hlt (hle other hmem))

/-- The end of a cycle that looking back did not break. HOCON.md:714-717,849-853: an optional reference is missing and a
    required one fails. HOCON.md:738-746: a stack that has given its whole value adds nothing, so the reference that
    leads back to it closes no cycle. A partial resolve never fails, and leaves a required reference written. -/
theorem cycle_end_spec (isOptional keepsUnresolved isApart : Bool) :
    ∃ last, CycleEnd.decide isOptional keepsUnresolved isApart = ok last ∧
      (last = CycleEnd.Omitted ↔ isOptional = true ∨ isApart = true) ∧
      (last = CycleEnd.Fails ↔ isOptional = false ∧ isApart = false ∧ keepsUnresolved = false) := by
  cases isOptional <;> cases keepsUnresolved <;> cases isApart <;> simp [CycleEnd.decide]

/-- A lookup for `entry`, which goes on from the target of its reference through the keys of `rest`, hands on a
    reference together with `entry` exactly when the lookup reads the final value of an entry that is being evaluated
    (`selfReferenceIsMissing` in `config_copied_object_contract.qnt`, HOCON.md:714-717,738-746). Every other value
    already has its field, or needs none. -/
theorem copied_entry_keeps_its_field_iff (isReference : Bool) (rest : List String) (readsBelow : Option Std.Usize)
    (entry : List String) (visited : List (List String)) :
    ∃ keeps, CopiedEntry.keeps_its_field isReference (decide (rest ≠ [])) readsBelow.isSome
        (decide (entry ∈ visited)) = ok keeps ∧
      (keeps = true ↔ isReference = true ∧ rest ≠ [] ∧ readsBelow = none ∧ entry ∈ visited) := by
  by_cases hr : rest = [] <;> by_cases hv : entry ∈ visited <;> cases isReference <;> cases readsBelow <;>
    simp [CopiedEntry.keeps_its_field, hr, hv]

/-- An entry without a value refers to itself exactly when a reference was followed since its visit began, the current
    layer is the one of another field, and nothing is left below that layer (`selfReferenceIsMissing` and
    `lookBackComesFirst` in `config_copied_object_contract.qnt`, HOCON.md:669-678,714-717,849-853). So an entry that is
    only written inside itself, and one that has something to look back to, never close a cycle here. -/
theorem copied_entry_closes_cycle_iff {α : Type} (references : List Std.Usize)
    (begins : references.Pairwise (· ≥ ·)) (place : Std.Usize) (entry layerField : List String) (below : List α) :
    ∃ state closes last, visitsAfter references = ok state ∧ state.closes_cycle place = ok closes ∧
      CopiedEntry.decide closes (decide (layerField = entry)) (!below.isEmpty) = ok last ∧
      (last = CopiedEntry.ClosesCycle ↔ ReferenceSince references place ∧ layerField ≠ entry ∧ below = []) := by
  obtain ⟨state, closes, hstate, hcloses, hiff⟩ := cycle_closes_iff_reference_since references begins place
  have hend : ∃ last, CopiedEntry.decide closes (decide (layerField = entry)) (!below.isEmpty) = ok last ∧
      (last = CopiedEntry.ClosesCycle ↔ closes = true ∧ layerField ≠ entry ∧ below = []) := by
    by_cases hf : layerField = entry <;> cases closes <;> cases below <;> simp [CopiedEntry.decide, hf]
  obtain ⟨last, hdecide, hlast⟩ := hend
  exact ⟨state, closes, last, hstate, hcloses, hdecide, by rw [← hiff]; exact hlast⟩

/-- The reading of a copy after `reads`, the last of them first. `none` copies the object that has the value, and
    `some optional` is a reference to the value itself. -/
def readingAfter : List (Option Bool) → Result CopiedReading
  | [] => ok .Entry
  | none :: earlier => do let reading ← readingAfter earlier; reading.read_again .Entry
  | some optional :: earlier => do
    let reading ← readingAfter earlier
    let by_reference ← CopiedReading.of_reference optional
    reading.read_again by_reference

/-- The reference that was followed last on the way to the value, `true` for `${?path}`. -/
def lastReference (reads : List (Option Bool)) : Option Bool := (reads.filterMap id).head?

/-- A copy answers as the last reference that has read its value, however often it was copied. It is left out of a cycle
    exactly for `${?path}`, and a missing value is an error exactly for `${path}` (`optionalLoopEnds` in
    `config_copied_reading_contract.qnt`, HOCON.md:714-717,849-853). Its text is that reference, so a second pass and
    the text have the values of one pass (`modesAgree`). A value that no reference has read is optional in the text
    exactly when it may be missing. -/
theorem copied_reading_answers_as_last_reference (reads : List (Option Bool)) (entered inCycle mayBeOmitted : Bool) :
    ∃ reading ends needs optional, readingAfter reads = ok reading ∧ reading.ends_cycle entered inCycle = ok ends ∧
      reading.needs_value entered = ok needs ∧ reading.is_optional_in_text mayBeOmitted = ok optional ∧
      (ends = true ↔ lastReference reads = some true ∧ entered = true ∧ inCycle = true) ∧
      (needs = true ↔ lastReference reads = some false ∧ entered = true) ∧
      (optional = true ↔ lastReference reads = some true ∨ (lastReference reads = none ∧ mayBeOmitted = true)) := by
  have hread : ∃ reading, readingAfter reads = ok reading ∧
      (reading = .Entry ↔ lastReference reads = none) ∧ (reading = .Required ↔ lastReference reads = some false) ∧
      (reading = .Optional ↔ lastReference reads = some true) := by
    induction reads with
    | nil => exact ⟨.Entry, rfl, by simp [lastReference], by simp [lastReference], by simp [lastReference]⟩
    | cons read earlier ih =>
      obtain ⟨before, hbefore, hentry, hrequired, hoptional⟩ := ih
      rcases read with _ | optional
      · exact ⟨before, by simp [readingAfter, hbefore, CopiedReading.read_again],
          by simpa [lastReference] using hentry, by simpa [lastReference] using hrequired,
          by simpa [lastReference] using hoptional⟩
      · cases optional
        · exact ⟨.Required, by simp [readingAfter, hbefore, CopiedReading.read_again, CopiedReading.of_reference],
            by simp [lastReference], by simp [lastReference], by simp [lastReference]⟩
        · exact ⟨.Optional, by simp [readingAfter, hbefore, CopiedReading.read_again, CopiedReading.of_reference],
            by simp [lastReference], by simp [lastReference], by simp [lastReference]⟩
  obtain ⟨reading, hreading, hentry, hrequired, hoptional⟩ := hread
  rw [← hrequired, ← hoptional, ← hentry]
  cases reading <;> cases entered <;> cases inCycle <;> cases mayBeOmitted <;>
    simp [hreading, CopiedReading.ends_cycle, CopiedReading.needs_value, CopiedReading.is_optional_in_text]

/-- A reference to `target` closes a cycle exactly when a field at `target` or inside it is being resolved and nothing is
    left below the reference. It is missing then when it is optional, and fails when it is required
    (`optionalCycleIsMissing` and `requiredCycleIsAnError` in `config_whole_concat_contract.qnt`,
    HOCON.md:669-678,714-717,849-853). In every other case it reads its target. -/
theorem reference_to_whole_value_spec {α : Type} (isOptional : Bool) (target : List String)
    (visited : List (List String)) (below : List α) :
    ∃ last, BackReference.to_whole_value isOptional (decide (∃ field ∈ visited, target <+: field)) (!below.isEmpty) =
        ok last ∧
      (last = BackReference.Missing ↔ isOptional = true ∧ (∃ field ∈ visited, target <+: field) ∧ below = []) ∧
      (last = BackReference.Fails ↔ isOptional = false ∧ (∃ field ∈ visited, target <+: field) ∧ below = []) ∧
      (last = BackReference.Reads ↔ (∀ field ∈ visited, ¬ target <+: field) ∨ below ≠ []) := by
  by_cases around : ∃ field ∈ visited, target <+: field
  · have some_field : ¬ ∀ field ∈ visited, ¬ target <+: field := fun none =>
      around.elim fun field h => none field h.1 h.2
    rw [decide_eq_true around]
    cases isOptional <;> cases below <;>
      simp only [BackReference.to_whole_value, BackReference.behind, List.isEmpty] <;> simp [around, some_field]
  · have no_field : ∀ field ∈ visited, ¬ target <+: field := fun field h inside => around ⟨field, h, inside⟩
    rw [decide_eq_false around]
    refine ⟨BackReference.Reads, by simp [BackReference.to_whole_value], ?_, ?_, ?_⟩
    · exact ⟨nofun, fun h => absurd h.2.1 around⟩
    · exact ⟨nofun, fun h => absurd h.2.1 around⟩
    · exact ⟨fun _ => Or.inl no_field, fun _ => rfl⟩

/-- Behind a reference on the way of a path, a value that is being resolved makes an optional reference missing. A
    required one fails, unless it is the value of the field `owner` that is being resolved itself: whoever reads that
    field closes the cycle then (`requiredCycleIsAnError` in `config_whole_concat_contract.qnt`,
    HOCON.md:714-717,849-853). -/
theorem reference_behind_spec (isOptional : Bool) (owner : List String) (visited : List (List String)) :
    ∃ last, BackReference.behind isOptional (decide (owner ∈ visited)) = ok last ∧
      (last = BackReference.Missing ↔ isOptional = true) ∧
      (last = BackReference.HandsOn ↔ isOptional = false ∧ owner ∈ visited) ∧
      (last = BackReference.Fails ↔ isOptional = false ∧ owner ∉ visited) := by
  by_cases h : owner ∈ visited <;> cases isOptional <;> simp [BackReference.behind, h]

/-- An optional reference further out takes the failure of a required one back in one case alone: a partial resolve, in
    which the target itself is being resolved (`requiredCycleIsAnError` in `config_whole_concat_contract.qnt`,
    HOCON.md:714-717). -/
theorem failure_is_taken_back_iff (keepsUnresolved : Bool) (target : List String) (visited : List (List String)) :
    ∃ stays, BackReference.stays_failed keepsUnresolved (decide (target ∈ visited)) = ok stays ∧
      (stays = false ↔ keepsUnresolved = true ∧ target ∈ visited) := by
  by_cases h : target ∈ visited <;> cases keepsUnresolved <;> simp [BackReference.stays_failed, h]

/-- What a path finds in one layer: the layer is being resolved already, it has nothing for the path, or it has a value.
    `isComplete` tells whether nothing below merges with that value. -/
inductive WayOutcome where
  | active
  | nothing
  | value (isComplete : Bool)

/-- A layer on the way of a path. `isWhole` tells whether it is a concatenation. -/
structure WayLayer where
  isWhole : Bool
  outcome : WayOutcome

/-- The layer is being resolved already. -/
def WayLayer.isActive (layer : WayLayer) : Bool :=
  match layer.outcome with
  | .active => true
  | _ => false

/-- The layer has a value for the path. -/
def WayLayer.isFound (layer : WayLayer) : Bool :=
  match layer.outcome with
  | .value _ => true
  | _ => false

/-- The path has met its own start: a concatenation that is being resolved already. -/
def WayLayer.isStart (layer : WayLayer) : Bool :=
  layer.isWhole && layer.isActive

/-- The layers that count, which are the ones below the last start, or all of them without a start. -/
def belowStart : List WayLayer → List WayLayer
  | [] => []
  | layer :: below =>
    if below.any WayLayer.isStart then belowStart below else if layer.isStart then below else layer :: below

/-- Read the layers from the highest one down with the extracted transitions. -/
def readWay (reading : WholeReading) : List WayLayer → Result WholeReading
  | [] => ok reading
  | layer :: below => do
    let reads ← reading.reads layer.isWhole
    if reads then
      match layer.outcome with
      | .active => do
        let next ← reading.meet_start layer.isWhole
        readWay next below
      | .nothing => readWay reading below
      | .value isComplete => do
        let next ← reading.find isComplete
        readWay next below
    else readWay reading below

theorem start_is_active (layers : List WayLayer) (h : layers.any WayLayer.isStart = true) :
    layers.any WayLayer.isActive = true := by
  rw [List.any_eq_true] at h ⊢
  obtain ⟨layer, hmem, hstart⟩ := h
  exact ⟨layer, hmem, (Bool.and_eq_true _ _ ▸ hstart).2⟩

theorem below_start_without_start (layers : List WayLayer) (h : layers.any WayLayer.isStart = false) :
    belowStart layers = layers := by
  cases layers with
  | nil => rfl
  | cons layer below =>
    rw [List.any_cons, Bool.or_eq_false_iff] at h
    simp [belowStart, h.1, h.2]

/-- The state after any layers, from any state in which a complete value is a value. -/
theorem read_way_from (layers : List WayLayer) (reading : WholeReading)
    (complete : reading.is_complete = true → reading.has_value = true) :
    ∃ last, readWay reading layers = ok last ∧
      last.has_value = ((belowStart layers).any WayLayer.isFound ||
        (reading.has_value && !layers.any WayLayer.isStart)) ∧
      (last.met_start && !last.has_value) = ((reading.met_start || layers.any WayLayer.isActive) &&
        !((belowStart layers).any WayLayer.isFound || (reading.has_value && !layers.any WayLayer.isStart))) := by
  induction layers generalizing reading with
  | nil => exact ⟨reading, rfl, by simp [belowStart], by simp [belowStart]⟩
  | cons layer below ih =>
    obtain ⟨met, has, comp⟩ := reading
    obtain ⟨whole, outcome⟩ := layer
    have next : ∃ next : WholeReading, readWay ⟨met, has, comp⟩ (⟨whole, outcome⟩ :: below) = readWay next below ∧
        (next.is_complete = true → next.has_value = true) ∧
        next.has_value = (match outcome with
          | .active => has && !whole
          | .nothing => has
          | .value _ => true) ∧
        ((next.met_start && !next.has_value) = ((met || (WayLayer.mk whole outcome).isActive) && !next.has_value)) := by
      refine ⟨if comp && !whole then ⟨met, has, comp⟩ else match outcome with
        | .active => ⟨true, has && !whole, comp && !whole⟩
        | .nothing => ⟨met, has, comp⟩
        | .value isComplete => ⟨met, true, comp || isComplete⟩, ?_⟩
      cases comp <;> cases has <;> first
        | exact absurd (complete rfl) Bool.false_ne_true
        | cases whole <;> cases outcome <;> cases met <;>
            simp [readWay, WholeReading.reads, WholeReading.meet_start, WholeReading.find, WayLayer.isActive]
    obtain ⟨next, hread, hcomplete, hhas, hmet⟩ := next
    obtain ⟨last, hlast, hvalue, hcloses⟩ := ih next hcomplete
    refine ⟨last, hread.trans hlast, ?_⟩
    rw [hcloses, hvalue]
    obtain ⟨nextMet, nextHas, nextComplete⟩ := next
    simp only at hhas hmet ⊢
    subst hhas
    cases hs : below.any WayLayer.isStart with
    | true =>
      have ha := start_is_active below hs
      cases outcome <;> simp [belowStart, hs, ha]
    | false =>
      have hcount : (belowStart (⟨whole, outcome⟩ :: below)).any WayLayer.isFound =
          ((WayLayer.mk whole outcome).isFound || below.any WayLayer.isFound) := by
        rw [belowStart, hs, ite_eq_right Bool.false_ne_true]
        cases whole <;> cases outcome <;> rfl
      rw [hcount, below_start_without_start below hs, List.any_cons, List.any_cons, hs]
      generalize below.any WayLayer.isFound = found
      generalize below.any WayLayer.isActive = active
      clear ih hread hlast hcomplete hcloses hvalue complete hs hcount
      revert hmet
      rcases outcome with _ | _ | (_ | _) <;> cases whole <;> cases met <;> cases has <;> cases nextMet <;>
        cases found <;> cases active <;> decide

/-- For every list of layers, a path closes a cycle exactly when some layer is being resolved already, and no layer
    below the last start has a value for it (`optionalCycleIsMissing`, `requiredCycleIsAnError` and
    `layersCloseNoCycle` in `config_whole_concat_contract.qnt`, HOCON.md:669-678,684-694,849-853). A value above a
    start counts no more, even when nothing merges with it. -/
theorem path_through_whole_values_closes_cycle_iff (layers : List WayLayer) :
    ∃ start last closes, WholeReading.new = ok start ∧ readWay start layers = ok last ∧
      last.closes_cycle = ok closes ∧
      (closes = true ↔ (∃ layer ∈ layers, layer.isActive = true) ∧
        ∀ layer ∈ belowStart layers, layer.isFound = false) := by
  obtain ⟨last, hread, -, hcloses⟩ :=
    read_way_from layers { met_start := false, has_value := false, is_complete := false } nofun
  refine ⟨_, last, last.met_start && !last.has_value, rfl, hread, ?_, ?_⟩
  · cases h : last.met_start <;> simp [WholeReading.closes_cycle, h]
  · rw [hcloses, Bool.false_or, Bool.false_and, Bool.or_false, Bool.and_eq_true, Bool.not_eq_true', List.any_eq_true,
      List.any_eq_false]
    simp only [Bool.not_eq_true]

/-- For every list of layers, a value counts exactly when it stands below the last start (`objectAroundIsNeverRead` and
    `optionalCycleIsMissing` in `config_whole_concat_contract.qnt`, HOCON.md:669-678,684-694). -/
theorem path_through_whole_values_has_value_iff (layers : List WayLayer) :
    ∃ start last, WholeReading.new = ok start ∧ readWay start layers = ok last ∧
      (last.has_value = true ↔ ∃ layer ∈ belowStart layers, layer.isFound = true) := by
  obtain ⟨last, hread, hvalue, -⟩ :=
    read_way_from layers { met_start := false, has_value := false, is_complete := false } nofun
  refine ⟨_, last, rfl, hread, ?_⟩
  rw [hvalue, Bool.false_and, Bool.or_false, List.any_eq_true]

/-- Apply the extracted transitions from the root of a document inward. -/
def carriersAt : List Std.Usize → Result ObjectCarriers
  | [] => ObjectCarriers.new
  | depth :: outer => do let c ← carriersAt outer; c.enter depth

/-- After any sequence of lists and objects, also one whose depths go up and down, an entry is carried by exactly the
    layers between the last two of them that look back, are the current one of their field, and are not read from
    below already. The root of a document is carried by none. -/
theorem object_carriers_spec (containers : List Std.Usize) (place : Std.Usize)
    (looksBack isInnermost hasBelow : Bool) :
    ∃ c carried, carriersAt containers = ok c ∧
      c.carries_entry place looksBack isInnermost hasBelow = ok carried ∧
      (carried = true ↔ (∃ depth outer, containers = depth :: outer ∧ place < depth ∧
        ∀ around, outer.head? = some around → around ≤ place) ∧
        looksBack = true ∧ isInnermost = true ∧ hasBelow = false) := by
  have hend : ∀ containers : List Std.Usize, ∃ c, carriersAt containers = ok c ∧
      c.«end» = containers.head?.getD 0#usize := by
    intro containers
    induction containers with
    | nil => exact ⟨⟨0#usize, 0#usize⟩, rfl, rfl⟩
    | cons depth outer ih =>
      obtain ⟨c, hc, _⟩ := ih
      exact ⟨⟨c.«end», depth⟩, by simp [carriersAt, hc, ObjectCarriers.enter], rfl⟩
  cases containers with
  | nil =>
    refine ⟨⟨0#usize, 0#usize⟩, false, rfl, ?_, by simp⟩
    have hnone : ¬ place < 0#usize := by scalar_tac
    simp [ObjectCarriers.carries_entry, hnone]
  | cons depth outer =>
    obtain ⟨c, hc, he⟩ := hend outer
    refine ⟨⟨c.«end», depth⟩, decide (c.«end» ≤ place) && decide (place < depth) && looksBack && isInnermost &&
      !hasBelow, by simp [carriersAt, hc, ObjectCarriers.enter], ?_, ?_⟩
    · by_cases h1 : c.«end» ≤ place <;> by_cases h2 : place < depth <;> cases looksBack <;> cases isInnermost <;>
        cases hasBelow <;> simp [ObjectCarriers.carries_entry, h1, h2]
    · have hstart : c.«end» ≤ place ↔ ∀ around, outer.head? = some around → around ≤ place := by
        rw [he]
        cases outer with
        | nil => simp
        | cons around outer => simp
      simp only [Bool.and_eq_true, decide_eq_true_eq, Bool.not_eq_true', hstart]
      constructor
      · rintro ⟨⟨⟨⟨h1, h2⟩, h3⟩, h4⟩, h5⟩
        exact ⟨⟨depth, outer, rfl, h2, h1⟩, h3, h4, h5⟩
      · rintro ⟨⟨d, o, heq, h2, h1⟩, h3, h4, h5⟩
        obtain ⟨rfl, rfl⟩ := List.cons.inj heq
        exact ⟨⟨⟨⟨h1, h2⟩, h3⟩, h4⟩, h5⟩

/-- One way through a document only adds layers. On such a way a current layer that looks back carries the entries of
    the innermost list or object exactly when that is the value of its field (`entryKeepsBelow`).
    HOCON.md:669-678: the entry refers to the field being defined. -/
theorem entry_is_carried_iff_value_of_field (containers : List Std.Usize) (adds : containers.Pairwise (· ≥ ·))
    (place : Std.Usize) :
    ∃ c carried, carriersAt containers = ok c ∧ c.carries_entry place true true false = ok carried ∧
      (carried = true ↔ ValueOf containers place) := by
  obtain ⟨c, carried, hc, hcarried, hiff⟩ := object_carriers_spec containers place true true false
  refine ⟨c, carried, hc, hcarried, hiff.trans ?_⟩
  simp only [and_true]
  constructor
  · rintro ⟨depth, outer, rfl, hlt, hhead⟩
    refine ⟨depth, outer, rfl, hlt, fun around hmem => ?_⟩
    cases outer with
    | nil => simp at hmem
    | cons next outer =>
      have hnext := hhead next rfl
      rcases List.mem_cons.mp hmem with rfl | hmem
      · exact hnext
      · have hle := (List.pairwise_cons.mp (List.pairwise_cons.mp adds).2).1 around hmem
        scalar_tac
  · rintro ⟨depth, outer, rfl, hlt, hall⟩
    exact ⟨depth, outer, rfl, hlt, fun around h => hall around (List.mem_of_mem_head? h)⟩

/-- A layer that carries the entries of a list or an object carries nothing that is deeper inside, for every way on
    from there. So what stands below it is read once (`entryAddsItsElementOnce`). -/
theorem layer_carries_entries_once (inner containers : List Std.Usize) (depth : Std.Usize)
    (adds : (inner ++ depth :: containers).Pairwise (· ≥ ·)) (deeper : inner ≠ []) (place : Std.Usize)
    (looksBack isInnermost hasBelow : Bool) (carries : ValueOf (depth :: containers) place) :
    ∃ c, carriersAt (inner ++ depth :: containers) = ok c ∧
      c.carries_entry place looksBack isInnermost hasBelow = ok false := by
  obtain ⟨c, carried, hc, hcarried, hiff⟩ :=
    object_carriers_spec (inner ++ depth :: containers) place looksBack isInnermost hasBelow
  refine ⟨c, hc, ?_⟩
  suffices h : carried = false by rw [hcarried, h]
  rw [Bool.eq_false_iff]
  intro h
  obtain ⟨d, o, heq, hlt, _⟩ := carries
  obtain ⟨rfl, rfl⟩ := List.cons.inj heq
  obtain ⟨⟨d', o', heq', _, hhead⟩, _⟩ := hiff.mp h
  cases inner with
  | nil => exact deeper rfl
  | cons first inner =>
    obtain ⟨rfl, rfl⟩ := List.cons.inj heq'
    cases inner with
    | nil =>
      have := hhead depth rfl
      scalar_tac
    | cons next inner =>
      have hnext := hhead next rfl
      have hle := (List.pairwise_cons.mp (List.pairwise_cons.mp adds).2).1 depth (by simp)
      scalar_tac

/-- A mark ends the merge stack whose self-reference left it, and no other merge. This holds for every place and for a
    concatenation, which is no merge stack. -/
theorem exhaustion_ends_iff_own_stack (owner : Std.Usize) (stack : Option Std.Usize) :
    ∃ mark ended, StackExhaustion.below owner = ok mark ∧ mark.ends stack = ok ended ∧
      (ended = true ↔ stack = some owner) := by
  cases stack with
  | none => exact ⟨⟨owner⟩, false, rfl, rfl, by simp⟩
  | some place => exact ⟨⟨owner⟩, decide (place = owner), rfl, rfl, by simp⟩

/-- Tell the marks of one value apart: whether one ends the merge, and the marks for the merges around it. -/
def splitMarks (stack : Option Std.Usize) : List Std.Usize → Result (Bool × List StackExhaustion)
  | [] => ok (false, [])
  | owner :: owners => do
    let mark ← StackExhaustion.below owner
    let ended ← mark.ends stack
    let (anyEnded, outer) ← splitMarks stack owners
    if ended then ok (true, outer) else ok (anyEnded, mark :: outer)

/-- Merge values from the one that wins on, with the extracted judgment. The result has the number of values that were
    read, and the marks for the merges around this one. -/
def mergeLayers (stack : Option Std.Usize) : List (List Std.Usize) → Result (Nat × List StackExhaustion)
  | [] => ok (0, [])
  | owners :: below => do
    let (ended, outer) ← splitMarks stack owners
    if ended then ok (1, outer) else do
      let (read, more) ← mergeLayers stack below
      ok (read + 1, outer ++ more)

private theorem split_marks_spec (stack : Option Std.Usize) (owners : List Std.Usize) :
    ∃ ended outer, splitMarks stack owners = ok (ended, outer) ∧
      (ended = true ↔ ∃ owner ∈ owners, stack = some owner) ∧
      ∀ place : Std.Usize, (⟨place⟩ : StackExhaustion) ∈ outer ↔ place ∈ owners ∧ stack ≠ some place := by
  induction owners with
  | nil => exact ⟨false, [], rfl, by simp, by simp⟩
  | cons owner owners ih =>
    obtain ⟨ended, outer, hs, hended, houter⟩ := ih
    obtain ⟨mark, own, hbelow, hends, hown⟩ := exhaustion_ends_iff_own_stack owner stack
    obtain rfl : (⟨owner⟩ : StackExhaustion) = mark := by simpa [StackExhaustion.below] using hbelow
    cases own with
    | true =>
      have heq := hown.mp rfl
      refine ⟨true, outer, by simp [splitMarks, hbelow, hends, hs], by simp [heq], fun place => ?_⟩
      rw [houter]
      constructor
      · rintro ⟨hmem, hne⟩
        exact ⟨List.mem_cons_of_mem _ hmem, hne⟩
      · rintro ⟨hmem, hne⟩
        rcases List.mem_cons.mp hmem with rfl | hmem
        · exact absurd heq hne
        · exact ⟨hmem, hne⟩
    | false =>
      have hne : stack ≠ some owner := fun h => by simpa using hown.mpr h
      refine ⟨ended, ⟨owner⟩ :: outer, by simp [splitMarks, hbelow, hends, hs], by simp [hended, hne], fun place => ?_⟩
      rw [List.mem_cons, houter, List.mem_cons]
      constructor
      · rintro (h | ⟨hmem, hp⟩)
        · obtain rfl : place = owner := congrArg StackExhaustion.owner h
          exact ⟨Or.inl rfl, hne⟩
        · exact ⟨Or.inr hmem, hp⟩
      · rintro ⟨rfl | hmem, hp⟩
        · exact Or.inl rfl
        · exact Or.inr ⟨hmem, hp⟩

/-- For every list of values and marks, a merge reads exactly the values that no self-reference of its own field stands
    above. It hands on the marks of the other fields in what it has read, and none of its own. -/
theorem merge_reads_up_to_its_own_self_reference (stack : Option Std.Usize) (layers : List (List Std.Usize)) :
    ∃ read outer, mergeLayers stack layers = ok (read, outer) ∧
      (∀ index, index < read ↔ IsRead stack layers index) ∧
      ∀ place : Std.Usize, (⟨place⟩ : StackExhaustion) ∈ outer ↔
        (∃ owners ∈ layers.take read, place ∈ owners) ∧ stack ≠ some place := by
  induction layers with
  | nil => exact ⟨0, [], rfl, by simp [IsRead], by simp⟩
  | cons owners below ih =>
    obtain ⟨ended, outer, hs, hended, houter⟩ := split_marks_spec stack owners
    cases ended with
    | true =>
      obtain ⟨owner, hmem, heq⟩ := hended.mp rfl
      refine ⟨1, outer, by simp [mergeLayers, hs], fun index => ?_, fun place => by simp [houter]⟩
      cases index with
      | zero => simp [IsRead]
      | succ index =>
        constructor
        · intro h
          exact absurd (Nat.lt_of_succ_lt_succ h) (Nat.not_lt_zero _)
        · rintro ⟨_, hall⟩
          exact absurd heq (hall owners (by simp) owner hmem)
    | false =>
      have hnone : ∀ owner ∈ owners, stack ≠ some owner := fun owner hmem heq => by
        simpa using hended.mpr ⟨owner, hmem, heq⟩
      obtain ⟨read, more, hm, hread, hmore⟩ := ih
      refine ⟨read + 1, outer ++ more, by simp [mergeLayers, hs, hm], fun index => ?_, fun place => ?_⟩
      · cases index with
        | zero => simp [IsRead]
        | succ index =>
          rw [Nat.succ_lt_succ_iff, hread]
          simp only [IsRead, List.length_cons, Nat.succ_lt_succ_iff, List.take_succ_cons, List.forall_mem_cons]
          exact and_congr_right fun _ => ⟨fun h => ⟨hnone, h⟩, fun h => h.2⟩
      · rw [List.mem_append, houter, hmore, List.take_succ_cons]
        simp only [List.exists_mem_cons_iff]
        constructor
        · rintro (⟨h, hp⟩ | ⟨h, hp⟩)
          · exact ⟨Or.inl h, hp⟩
          · exact ⟨Or.inr h, hp⟩
        · rintro ⟨h | h, hp⟩
          · exact Or.inl ⟨h, hp⟩
          · exact Or.inr ⟨h, hp⟩

/-- A merge without a self-reference of its own field reads every value, whatever other fields a lookup has read to
    their end, and hands on every mark (`otherStacksKeepTheirLayers`). `none` is a concatenation, which always does. -/
theorem other_stacks_keep_their_layers (stack : Option Std.Usize) (layers : List (List Std.Usize))
    (others : ∀ owners ∈ layers, ∀ owner ∈ owners, stack ≠ some owner) :
    ∃ outer, mergeLayers stack layers = ok (layers.length, outer) ∧
      ∀ owners ∈ layers, ∀ owner ∈ owners, (⟨owner⟩ : StackExhaustion) ∈ outer := by
  obtain ⟨read, outer, hm, hread, houter⟩ := merge_reads_up_to_its_own_self_reference stack layers
  have hall : ∀ index, index < read ↔ index < layers.length := fun index =>
    (hread index).trans ⟨fun h => h.1, fun h => ⟨h, fun owners hmem => others owners (List.mem_of_mem_take hmem)⟩⟩
  obtain rfl : read = layers.length :=
    Nat.le_antisymm (Nat.le_of_not_lt fun h => absurd ((hall _).mp h) (Nat.lt_irrefl _))
      (Nat.le_of_not_lt fun h => absurd ((hall _).mpr h) (Nat.lt_irrefl _))
  refine ⟨outer, hm, fun owners hmem owner howner => (houter owner).mpr ⟨⟨owners, ?_, howner⟩, ?_⟩⟩
  · rwa [List.take_length]
  · exact others owners hmem owner howner

/-- The self-reference of a field ends its merge stack, whatever stands below (`ownStackIsReadOnce`). -/
theorem own_stack_is_read_once (owner : Std.Usize) (above : List (List Std.Usize)) (owners : List Std.Usize)
    (below : List (List Std.Usize)) (own : owner ∈ owners) :
    ∃ read outer, mergeLayers (some owner) (above ++ owners :: below) = ok (read, outer) ∧
      read ≤ above.length + 1 ∧ (⟨owner⟩ : StackExhaustion) ∉ outer := by
  obtain ⟨read, outer, hm, hread, houter⟩ :=
    merge_reads_up_to_its_own_self_reference (some owner) (above ++ owners :: below)
  refine ⟨read, outer, hm, Nat.le_of_not_lt fun h => ?_, fun h => ((houter owner).mp h).2 rfl⟩
  have := ((hread _).mp h).2 owners (by simp [List.take_append, List.take_of_length_le]) owner own
  exact this rfl

/-- For every scope and every layer: only a layer around the field adds something, never one from before a copy, and one
    from before a walk only when nothing stands below the reference yet. -/
theorem around_layer_spec (scope : StackScope) (place : Std.Usize) (isAround looksBack hasBelow : Bool) :
    ∃ layer, scope.around place isAround looksBack hasBelow = ok layer ∧
      (layer ≠ AroundLayer.Skipped ↔
        isAround = true ∧ scope.copy_start ≤ place ∧ (scope.walk_start ≤ place ∨ hasBelow = false)) ∧
      (layer = AroundLayer.Ends → looksBack = true) ∧ (layer = AroundLayer.Adds → looksBack = false) := by
  have hcopy : ¬ place < scope.copy_start ↔ scope.copy_start ≤ place := not_lt
  have hwalk : ¬ place < scope.walk_start ↔ scope.walk_start ≤ place := not_lt
  by_cases hc : place < scope.copy_start <;> by_cases hw : place < scope.walk_start <;>
    cases isAround <;> cases looksBack <;> cases hasBelow <;>
    simp [StackScope.around, hc, hw, ← hcopy, ← hwalk]

/-- Add the layers around a merge stack to what stands below its reference, with the extracted judgment. -/
def addOuter {α : Type} (scope : StackScope) (below : List α) : List (OuterLayer α) → Result (List α)
  | [] => ok below
  | layer :: outer => do
    let adds ← scope.around layer.place layer.isAround layer.looksBack (!below.isEmpty)
    match adds with
    | AroundLayer.Skipped => addOuter scope below outer
    | AroundLayer.Ends => ok below
    | AroundLayer.Adds => addOuter scope (below ++ layer.share) outer

/-- A scope in which exactly the layers of `isRead` take part reads the whole stack of those layers. -/
private theorem add_outer_from {α : Type} (scope : StackScope) (isRead : Std.Usize → Prop) [DecidablePred isRead]
    (outer : List (OuterLayer α)) :
    ∀ below : List α,
      (∀ place isAround looksBack, ∀ more : List α, scope.around place isAround looksBack (!(below ++ more).isEmpty) =
        ok (if isRead place ∧ isAround = true then (if looksBack then AroundLayer.Ends else AroundLayer.Adds)
          else AroundLayer.Skipped)) →
      addOuter scope below outer = ok (wholeStack below (outer.filter fun layer => isRead layer.place)) := by
  induction outer with
  | nil => intro below _; rfl
  | cons layer outer ih =>
    intro below h
    have hlayer := h layer.place layer.isAround layer.looksBack []
    rw [List.append_nil] at hlayer
    have hmore := ih (below ++ layer.share) fun place isAround looksBack more => by
      rw [List.append_assoc]
      exact h place isAround looksBack (layer.share ++ more)
    by_cases hp : isRead layer.place <;> cases ha : layer.isAround <;> cases hl : layer.looksBack <;>
      rw [ha, hl] at hlayer <;> simp [addOuter, hlayer, hp, ha, hl, wholeStack, ih below h, hmore]

/-- A copied value is evaluated in its own field: for every list of active layers, it reads exactly the stack that it
    has without the layers from before the copy (`copiedAppendAddsItsElementOnce`). -/
theorem copied_value_reads_its_own_stack {α : Type} (depth : Std.Usize) (below : List α)
    (outer : List (OuterLayer α)) :
    ∃ scope, StackScope.copied depth = ok scope ∧
      addOuter scope below outer = ok (wholeStack below (outer.filter fun layer => depth ≤ layer.place)) := by
  refine ⟨⟨depth, depth⟩, rfl, add_outer_from _ (depth ≤ ·) outer below fun place isAround looksBack more => ?_⟩
  by_cases hp : place < depth
  · rw [ite_eq_right fun h => not_le.mpr hp h.1]
    simp [StackScope.around, hp]
  · cases isAround <;> cases looksBack <;> simp [StackScope.around, hp, not_lt.mp hp]

/-- The scope of a walk that starts at `start`, in a value that was copied at `copy`. -/
def walkScope (copy start : Std.Usize) : Result StackScope := do
  let scope ← StackScope.copied copy
  scope.walk start

/-- A whole value that a lookup has met is evaluated with the layers of the walk alone, whatever was active before and
    whether something stands below the reference or not. So nothing that the walk has read already comes a second time
    (`copiedAppendClosesNoCycle`; HOCON.md:331-346,738-746). -/
theorem whole_value_reads_no_layer_from_before {α : Type} (copy start : Std.Usize) (below : List α)
    (outer : List (OuterLayer α)) :
    ∃ scope whole, walkScope copy start = ok scope ∧ scope.whole = ok whole ∧
      addOuter whole below outer = ok (wholeStack below (outer.filter fun layer => start ≤ layer.place)) := by
  obtain ⟨own, hown, hread⟩ := copied_value_reads_its_own_stack start below outer
  exact ⟨⟨copy, start⟩, own, by simp [walkScope, StackScope.copied, StackScope.walk], hown, hread⟩

/-- A lookup that has found something below the reference reads it with the layers of the walk alone. So it reads no
    layer twice, whatever was active before (`copiedAppendClosesNoCycle`). -/
theorem walk_with_layers_below_reads_no_other {α : Type} (copy start : Std.Usize) (below : List α)
    (outer : List (OuterLayer α)) (found : below ≠ []) :
    ∃ scope, walkScope copy start = ok scope ∧ addOuter scope below outer =
      ok (wholeStack below (outer.filter fun layer => copy ≤ layer.place ∧ start ≤ layer.place)) := by
  refine ⟨⟨copy, start⟩, by simp [walkScope, StackScope.copied, StackScope.walk],
    add_outer_from _ (fun place => copy ≤ place ∧ start ≤ place) outer below
    fun place isAround looksBack more => ?_⟩
  have hsome : (!(below ++ more).isEmpty) = true := by simp [found]
  rw [hsome]
  by_cases hc : place < copy
  · rw [ite_eq_right fun h => not_le.mpr hc h.1.1]
    simp [StackScope.around, hc]
  · by_cases hs : place < start
    · rw [ite_eq_right fun h => not_le.mpr hs h.1.2]
      cases isAround <;> simp [StackScope.around, hc, hs]
    · cases isAround <;> cases looksBack <;> simp [StackScope.around, hc, hs, not_lt.mp hc, not_lt.mp hs]

/-- A lookup that has found nothing below the reference takes the share of one layer from before the walk at most. -/
theorem walk_takes_one_share_from_before {α : Type} (copy start : Std.Usize) (outer : List (OuterLayer α))
    (before : ∀ layer ∈ outer, layer.place < start) :
    ∃ scope read, walkScope copy start = ok scope ∧ addOuter scope [] outer = ok read ∧
      (read = [] ∨ ∃ layer ∈ outer, copy ≤ layer.place ∧ layer.isAround = true ∧ read = layer.share) := by
  refine ⟨⟨copy, start⟩, ?_⟩
  suffices h : ∃ read, addOuter ⟨copy, start⟩ [] outer = ok read ∧
      (read = [] ∨ ∃ layer ∈ outer, copy ≤ layer.place ∧ layer.isAround = true ∧ read = layer.share) by
    obtain ⟨read, h⟩ := h
    exact ⟨read, by simp [walkScope, StackScope.copied, StackScope.walk], h⟩
  induction outer with
  | nil => exact ⟨[], rfl, Or.inl rfl⟩
  | cons layer outer ih =>
    obtain ⟨read, hread, hshare⟩ := ih fun other hmem => before other (List.mem_cons_of_mem _ hmem)
    have hrest : read = [] ∨ ∃ other ∈ layer :: outer,
        copy ≤ other.place ∧ other.isAround = true ∧ read = other.share :=
      hshare.imp_right fun ⟨other, hmem, h⟩ => ⟨other, List.mem_cons_of_mem _ hmem, h⟩
    by_cases hc : layer.place < copy
    · exact ⟨read, by simp [addOuter, StackScope.around, hc, hread], hrest⟩
    cases ha : layer.isAround with
    | false => exact ⟨read, by simp [addOuter, StackScope.around, hc, ha, hread], hrest⟩
    | true =>
      cases hl : layer.looksBack with
      | true => exact ⟨[], by simp [addOuter, StackScope.around, hc, ha, hl], Or.inl rfl⟩
      | false =>
        by_cases hs : layer.share = []
        · exact ⟨read, by simp [addOuter, StackScope.around, hc, ha, hl, hs, hread], hrest⟩
        · refine ⟨layer.share, ?_, Or.inr ⟨layer, List.mem_cons_self, not_lt.mp hc, ha, rfl⟩⟩
          obtain ⟨scope, hscope, hadd⟩ := walk_with_layers_below_reads_no_other copy start layer.share outer hs
          obtain rfl : (⟨copy, start⟩ : StackScope) = scope := by
            simpa [walkScope, StackScope.copied, StackScope.walk] using hscope
          have hnone : (outer.filter fun other => copy ≤ other.place ∧ start ≤ other.place) = [] := by
            rw [List.filter_eq_nil_iff]
            intro other hmem h
            exact not_le.mpr (before other (List.mem_cons_of_mem _ hmem)) (of_decide_eq_true h).2
          rw [hnone] at hadd
          simp [addOuter, StackScope.around, hc, ha, hl, hadd, wholeStack]

/-- Every lookup, whatever stands below the reference: it reads its stack with the layers of the walk (`inner`), and
    only when these hold nothing, the share of one layer from before it. The layers of a walk are pushed after the ones
    from before, so `inner ++ before` is every list of active layers, the innermost first. -/
theorem walk_reads_its_layers_then_one_share_from_before {α : Type} (copy start : Std.Usize)
    (inner before : List (OuterLayer α)) (hinner : ∀ layer ∈ inner, start ≤ layer.place)
    (hbefore : ∀ layer ∈ before, layer.place < start) (below : List α) :
    ∃ scope read, walkScope copy start = ok scope ∧ addOuter scope below (inner ++ before) = ok read ∧
      (read = wholeStack below (inner.filter fun layer => copy ≤ layer.place) ∨
        wholeStack below (inner.filter fun layer => copy ≤ layer.place) = [] ∧
          ∃ layer ∈ before, copy ≤ layer.place ∧ layer.isAround = true ∧ read = layer.share) := by
  refine ⟨⟨copy, start⟩, ?_⟩
  suffices h : ∃ read, addOuter ⟨copy, start⟩ below (inner ++ before) = ok read ∧
      (read = wholeStack below (inner.filter fun layer => copy ≤ layer.place) ∨
        wholeStack below (inner.filter fun layer => copy ≤ layer.place) = [] ∧
          ∃ layer ∈ before, copy ≤ layer.place ∧ layer.isAround = true ∧ read = layer.share) by
    obtain ⟨read, h⟩ := h
    exact ⟨read, by simp [walkScope, StackScope.copied, StackScope.walk], h⟩
  have hscope : ∀ scope, walkScope copy start = ok scope → (⟨copy, start⟩ : StackScope) = scope := by
    intro scope h
    simpa [walkScope, StackScope.copied, StackScope.walk] using h
  induction inner generalizing below with
  | nil =>
    by_cases hb : below = []
    · subst hb
      obtain ⟨scope, read, hs, hread, hshare⟩ := walk_takes_one_share_from_before copy start before hbefore
      obtain rfl := hscope scope hs
      exact ⟨read, hread, hshare.imp_right fun h => ⟨rfl, h⟩⟩
    · obtain ⟨scope, hs, hread⟩ := walk_with_layers_below_reads_no_other copy start below before hb
      obtain rfl := hscope scope hs
      have hnone : (before.filter fun layer => copy ≤ layer.place ∧ start ≤ layer.place) = [] := by
        rw [List.filter_eq_nil_iff]
        intro layer hmem h
        exact not_le.mpr (hbefore layer hmem) (of_decide_eq_true h).2
      rw [hnone] at hread
      exact ⟨below, hread, Or.inl rfl⟩
  | cons layer inner ih =>
    have ih := ih fun other hmem => hinner other (List.mem_cons_of_mem _ hmem)
    have hs : ¬ layer.place < start := not_lt.mpr (hinner layer List.mem_cons_self)
    by_cases hc : layer.place < copy
    · rw [List.filter_cons_of_neg (by simpa using hc)]
      simpa [addOuter, StackScope.around, hc] using ih below
    · rw [List.filter_cons_of_pos (by simpa using hc)]
      cases ha : layer.isAround <;> cases hl : layer.looksBack
      · simpa [addOuter, StackScope.around, hc, hs, ha, wholeStack] using ih below
      · simpa [addOuter, StackScope.around, hc, hs, ha, wholeStack] using ih below
      · simpa [addOuter, StackScope.around, hc, hs, ha, hl, wholeStack] using ih (below ++ layer.share)
      · exact ⟨below, by simp [addOuter, StackScope.around, hc, hs, ha, hl], Or.inl (by simp [wholeStack, ha, hl])⟩

/-- A reference in a field means the same everywhere exactly when no field is inside both of them
    (HOCON.md:669-678: only a reference to the field itself or into it looks back). -/
theorem free_reference_iff_no_field_in_common {α : Type} [DecidableEq α] (path target : List α) :
    ∃ free, CopyForm.is_free_reference (decide (target <+: path)) (decide (path <+: target)) = ok free ∧
      (free = true ↔ ¬ ∃ field, path <+: field ∧ target <+: field) := by
  have hcommon : (∃ field, path <+: field ∧ target <+: field) ↔ target <+: path ∨ path <+: target := by
    constructor
    · rintro ⟨field, hpath, htarget⟩
      exact List.prefix_or_prefix_of_prefix htarget hpath
    · rintro (h | h)
      · exact ⟨path, List.prefix_rfl, h⟩
      · exact ⟨target, h, List.prefix_rfl⟩
  rw [hcommon]
  by_cases ht : target <+: path <;> by_cases hp : path <+: target <;> simp [CopyForm.is_free_reference, ht, hp]

open resolve.omission.value_shape

/-- Traverse the definition in the same order as the kernel, passing each node to the extracted decision. -/
def classifyOmission {Key : Type} : Definition Key → Result Bool
  | .concrete => ValueShape.Concrete.may_be_omitted
  | .reference _ opt => (ValueShape.Substitution opt).may_be_omitted
  | .empty => ValueShape.Empty.may_be_omitted
  | .append prior gap operand => do
    let before ← classifyOmission prior
    let value ← classifyOmission operand
    (ValueShape.Part before gap value).may_be_omitted
  | .fallback higher lower => do
    let above ← classifyOmission higher
    let value ← classifyOmission lower
    (ValueShape.Layer above value).may_be_omitted
  | .copy source => do
    let value ← classifyOmission source
    (ValueShape.Copy value).may_be_omitted

private theorem concatenate_left_out (left right : Read Unit) (gap : Std.Usize) :
    concatenate left gap right = .leftOut ↔ left = .leftOut ∧ gap = 0#usize ∧ right = .leftOut := by
  cases left <;> cases right <;> simp [concatenate]
  scalar_tac

private theorem override_left_out (higher lower : Read Unit) :
    overrideField higher lower = .leftOut ↔ higher = .leftOut ∧ lower = .leftOut := by
  cases higher <;> simp [overrideField]

/-- If any lookup leaves the definition out, making every target missing does too. In particular
    no required substitution can have caused the omission. This gives one witness even for shared keys. -/
private theorem all_missing_witness {Key : Type} (d : Definition Key) (lookup : Key → Option Unit) :
    d.read lookup = .leftOut → d.read (fun _ => none) = .leftOut := by
  induction d with
  | concrete | empty => simp [Definition.read]
  | reference key opt => cases h : lookup key <;> simp [Definition.read, h, readReference]
  | append prior gap operand ih₁ ih₂ =>
    simp only [Definition.read, concatenate_left_out]
    exact fun ⟨hl, hg, hr⟩ => ⟨ih₁ hl, hg, ih₂ hr⟩
  | fallback higher lower ih₁ ih₂ =>
    simp only [Definition.read, override_left_out]
    exact fun ⟨hh, hl⟩ => ⟨ih₁ hh, ih₂ hl⟩
  | copy source ih => exact ih

/-- Induct over both prefixes and nested values. In the all-missing read a required link fails,
    while a concrete value or a gap supplies a value. Neither outcome is an omission. -/
private theorem classify_all_missing {Key : Type} (d : Definition Key) :
    ∃ b, classifyOmission d = ok b ∧ (b = true ↔ d.read (fun _ => none) = .leftOut) := by
  induction d with
  | concrete | empty => simp [classifyOmission, ValueShape.may_be_omitted, Definition.read]
  | reference key opt =>
    cases opt <;> simp [classifyOmission, ValueShape.may_be_omitted, Definition.read, readReference]
  | append prior gap operand ih₁ ih₂ =>
    obtain ⟨l, hl, hleft⟩ := ih₁
    obtain ⟨r, hr, hright⟩ := ih₂
    refine ⟨l && decide (gap = 0#usize) && r, ?_, ?_⟩
    · cases l <;> by_cases hg : gap = 0#usize <;> simp [classifyOmission, hl, hr, ValueShape.may_be_omitted, hg]
    · simp [Definition.read, concatenate_left_out, hleft, hright, and_assoc]
  | fallback higher lower ih₁ ih₂ =>
    obtain ⟨h, hh, hhigh⟩ := ih₁
    obtain ⟨l, hl, hlow⟩ := ih₂
    refine ⟨h && l, ?_, ?_⟩
    · cases h <;> simp [classifyOmission, hh, hl, ValueShape.may_be_omitted]
    · simp [Definition.read, override_left_out, hhigh, hlow]
  | copy source ih =>
    obtain ⟨b, hb, hread⟩ := ih
    exact ⟨b, by simp [classifyOmission, hb, ValueShape.may_be_omitted], hread⟩

/-- The classifier accepts exactly the definitions that some assignment of reference answers leaves
    out. A failure is not an absence (`optionalMissingRemoves`, `mergeStackOrder`, HOCON.md:625-642,714-717). -/
theorem omission_iff_can_be_left_out {Key : Type} (d : Definition Key) :
    ∃ b, classifyOmission d = ok b ∧ (b = true ↔ ∃ lookup, d.read lookup = .leftOut) := by
  obtain ⟨b, hb, hread⟩ := classify_all_missing d
  refine ⟨b, hb, hread.trans ⟨fun h => ⟨_, h⟩, ?_⟩⟩
  rintro ⟨lookup, h⟩
  exact all_missing_witness d lookup h

/-- Read a copy directly, through a reference, or in its original field. Failure of the field
    itself propagates even through an optional reference. -/
def readCopy {Field Value : Type} (written final : Field → Read Value) (owner reader : Field) (isOptional : Bool) :
    CopyForm → Read Value
  | .AsFound => written reader
  | .Reference =>
    match final reader with
    | .fails => .fails
    | .leftOut => readReference isOptional none
    | .value v => readReference isOptional (some v)
  | .InItsField => written owner

/-- Every reader gets the value, absence or failure of the definition in its own field
    (`copiedAppendAddsItsElementOnce`). The flags describe where the value is the same. If the field
    disappears, its actual lookup witnesses that the synthesized reference is optional. -/
theorem copy_has_the_value_of_its_field {Field Key Value : Type} (d : Definition Key)
    (lookup : Field → Key → Option Unit) (value : Field → Value) (final : Field → Read Value) (owner : Field)
    (isFree holdsEverywhere linkIsOptional : Bool) (named : NamedField) :
    let written := fun field => (d.read (lookup field)).withValue (value field)
    (isFree = true → ∀ reader, written reader = written owner) →
    (named = NamedField.Another → ∀ reader, written reader = final reader) →
    (holdsEverywhere = true → ∀ reader, final reader = written owner) →
    ∃ form omitted isOptional, CopyForm.decide isFree named holdsEverywhere = ok form ∧
      classifyOmission d = ok omitted ∧ CopyForm.needs_optional_reference linkIsOptional omitted = ok isOptional ∧
      ∀ reader, readCopy written final owner reader isOptional form = written owner := by
  intro written free names everywhere
  obtain ⟨omitted, hc, hcan⟩ := omission_iff_can_be_left_out d
  have hneeds : CopyForm.needs_optional_reference linkIsOptional omitted = ok (linkIsOptional || omitted) := by
    cases linkIsOptional <;> simp [CopyForm.needs_optional_reference]
  cases isFree with
  | true =>
    refine ⟨.AsFound, _, _, by simp [CopyForm.decide], hc, hneeds, ?_⟩
    exact free rfl
  | false =>
    cases holdsEverywhere with
    | false => exact ⟨.InItsField, _, _, by cases named <;> simp [CopyForm.decide], hc, hneeds, fun _ => rfl⟩
    | true =>
      have href : ∀ reader, readCopy written final owner reader (linkIsOptional || omitted) .Reference =
          written owner := by
        intro reader
        rw [readCopy, everywhere rfl reader]
        unfold written
        cases hv : d.read (lookup owner) with
        | value | fails => rfl
        | leftOut =>
          have homitted := hcan.mpr ⟨lookup owner, hv⟩
          simp [Read.withValue, readReference, homitted]
      cases named with
      | Nothing => exact ⟨.Reference, _, _, by simp [CopyForm.decide], hc, hneeds, href⟩
      | Itself => exact ⟨.Reference, _, _, by simp [CopyForm.decide], hc, hneeds, href⟩
      | Another =>
        refine ⟨.AsFound, _, _, by simp [CopyForm.decide], hc, hneeds, ?_⟩
        intro r
        simp [readCopy, names rfl r, everywhere rfl r]

/-- With `b = {x = ${?a.x} [2]}` and `b = ${b}`, a lookup of `b.x` finds a definition of `b.x` itself. No reader gets that
    definition to evaluate it beside the field, which would add its element twice (`identityLayerChangesNothing`,
    HOCON.md:738-756). -/
theorem definition_of_the_field_itself_is_not_handed_on (holdsEverywhere : Bool) :
    ∃ form, CopyForm.decide false NamedField.Itself holdsEverywhere = ok form ∧ form ≠ CopyForm.AsFound := by
  cases holdsEverywhere <;> simp [CopyForm.decide]

end fraktor_config_domain
