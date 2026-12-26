-- SPDX-License-Identifier: Apache-2.0
import ConfigResolve.Funs

/-! Formal proofs for `fraktor-config-domain::resolve` (`VisitStack`, `ResolveVerdict`,
`ExpansionBudget`, #1012; `StackWindow`, `LookupRestriction`, `MemoScope`, `CycleVerdict`, #1015).

Covers the cycle-detection, lookup-verdict, expansion-budget, and self-reference theorems of
`ConfigResolve` per `docs/design/config-forward-specs.md`. The self-reference theorems state the
rules of `HOCON.md` v1.4.9 "Self-Referential Substitutions" (lines 653-917), which the invariants of
`crates/config/kernel/specs/boundary/config_self_reference_boundary.qnt` model. -/

open Aeneas Aeneas.Std Result

namespace fraktor_config_domain
open resolve.cycle_verdict resolve.expansion_budget resolve.expansion_error
  resolve.lookup_restriction resolve.memo_scope resolve.resolve_verdict resolve.stack_window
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

/-- A layer is visible through the window exactly when it is defined before the current one, for
    every current index, also one outside the stack (`HOCON.md`: "remove that field and all fields
    which override it from the lookup document"; invariant `selfRefReadsBelow`). -/
theorem window_strictly_below (current stack_len : Std.Usize) :
    StackWindow.below current stack_len ⦃ w =>
      ∀ layer : Nat, (w.start.val ≤ layer ∧ layer < w.«end».val) ↔
        (current.val < layer ∧ layer < stack_len.val) ⦄ := by
  unfold StackWindow.below
  by_cases hlt : current < stack_len
  · simp only [hlt, ↓reduceIte]
    step as ⟨next, hnext⟩
    intro layer
    constructor <;> rintro ⟨h1, h2⟩ <;> exact ⟨by scalar_tac, by scalar_tac⟩
  · simp only [hlt, ↓reduceIte, WP.spec_ok]
    intro layer
    constructor <;> rintro ⟨h1, h2⟩ <;> exfalso <;> scalar_tac

/-- A definition never sees itself through its own window. -/
theorem window_excludes_current (current stack_len : Std.Usize) :
    StackWindow.below current stack_len ⦃ w =>
      ¬ (w.start.val ≤ current.val ∧ current.val < w.«end».val) ⦄ := by
  refine WP.spec_mono (window_strictly_below current stack_len) ?_
  intro w hw hself
  exact Nat.lt_irrefl _ ((hw current.val).mp hself).1

/-- The window is empty exactly when no earlier definition exists (`HOCON.md`: the self-reference
    is then "undefined"). -/
theorem window_empty_iff_nothing_below (current stack_len : Std.Usize) :
    (do let w ← StackWindow.below current stack_len
        StackWindow.is_empty w) ⦃ empty =>
      empty = true ↔ ¬ ∃ layer : Nat, current.val < layer ∧ layer < stack_len.val ⦄ := by
  refine WP.spec_bind (window_strictly_below current stack_len) ?_
  intro w hw
  unfold StackWindow.is_empty
  simp only [WP.spec_ok, decide_eq_true_eq]
  constructor
  · rintro hge ⟨layer, hlayer⟩
    have hin := (hw layer).mpr hlayer
    scalar_tac
  · intro hnone
    by_cases hge : w.start >= w.«end»
    · exact hge
    · exact absurd ⟨w.start.val, (hw w.start.val).mp ⟨Nat.le_refl _, by scalar_tac⟩⟩ hnone

/-- How much a restriction shows: each earlier definition counts twice, and one more when the paths
    inside the field are not restricted. -/
def shown (r : LookupRestriction) : Nat :=
  2 * r.visible_layers.val + (if r.whole_field_only then 1 else 0)

/-- A restriction replaces another one exactly when it shows strictly less. -/
theorem narrows_iff_shows_less (r current : LookupRestriction) :
    LookupRestriction.narrows r current ⦃ b => b = true ↔ shown r < shown current ⦄ := by
  unfold LookupRestriction.narrows shown
  by_cases heq : r.visible_layers = current.visible_layers
  · cases hr : r.whole_field_only <;> cases hc : current.whole_field_only <;> simp [heq]
  · have hne : r.visible_layers.val ≠ current.visible_layers.val := by scalar_tac
    simp only [heq, ↓reduceIte, WP.spec_ok, decide_eq_true_eq]
    cases r.whole_field_only <;> cases current.whole_field_only <;>
      simp only [Bool.false_eq_true, ↓reduceIte] <;> constructor <;> intro h <;> scalar_tac

/-- Narrowing one restriction again and again ends (`scopesNarrow`, `noRepeatedEvaluation`). -/
theorem narrowing_well_founded :
    WellFounded (fun r current : LookupRestriction =>
      LookupRestriction.narrows r current = ok true) := by
  refine Subrelation.wf (r := InvImage (· < ·) shown) ?_ (InvImage.wf shown Nat.lt_wfRel.wf)
  intro r current h
  have hspec := narrows_iff_shows_less r current
  rw [h] at hspec
  have hless : shown r < shown current := by simpa only [WP.spec_ok, true_iff] using hspec
  exact hless

/-- A substitution restricts its field and every path inside it. An object in a concatenation
    restricts the whole field only (`HOCON.md`: `bar : { foo : 42, baz : ${bar.foo} }` looks
    forward). -/
theorem restriction_covers (layers inner : Std.Usize) :
    (do let r ← LookupRestriction.subtree layers
        LookupRestriction.covers r inner) = ok true ∧
    (do let r ← LookupRestriction.whole_field layers
        LookupRestriction.covers r inner) ⦃ b => b = true ↔ inner.val = 0 ⦄ := by
  constructor
  · simp [LookupRestriction.subtree, LookupRestriction.covers]
  · simp only [LookupRestriction.whole_field, LookupRestriction.covers, bind_ok, ↓reduceIte,
      WP.spec_ok, decide_eq_true_eq]
    constructor <;> intro h <;> scalar_tac

/-- Only a result without any restriction and without an unfinished cycle reaches the table of the
    whole document (contract `restrictedInDocument`, `unfinishedRetained`). -/
theorem document_iff_unrestricted_and_finished (restricted : Bool) (head : Option Std.Usize)
    (own : Std.Usize) (has_value : Bool) :
    MemoScope.decide restricted head own has_value ⦃ place =>
      place = .Document ↔
        restricted = false ∧ ∀ active : Std.Usize, head = some active → own.val ≤ active.val ⦄ := by
  unfold MemoScope.decide
  cases head with
  | none => cases restricted <;> simp
  | some active =>
    by_cases hlt : active < own
    · have hnot : ¬ own.val ≤ active.val := by scalar_tac
      cases restricted <;> cases has_value <;> simp [hlt, hnot]
    · have hle : own.val ≤ active.val := by scalar_tac
      cases restricted <;> cases has_value <;> simp [hlt, hle]

/-- A result that depends on an evaluation around it is in no table yet: it waits, or it is dropped
    when it has no value. -/
theorem unfinished_is_not_retained (restricted : Bool) (active own : Std.Usize) (has_value : Bool)
    (hinside : active.val < own.val) :
    MemoScope.decide restricted (some active) own has_value ⦃ place =>
      (place = .Pending ↔ has_value = true) ∧ (place = .Discard ↔ has_value = false) ⦄ := by
  have hlt : active < own := by scalar_tac
  unfold MemoScope.decide
  cases has_value <;> simp [hlt]

/-- Cycles count as a missing value exactly for an optional substitution that is a link of the
    cycle (`HOCON.md`: "Cycles should be treated the same as a missing value when resolving an
    optional substitution"). -/
theorem cycle_omitted_iff_optional_link (optional : Bool) (head own : Std.Usize) :
    CycleVerdict.decide optional head own ⦃ verdict =>
      verdict = .Omit ↔ optional = true ∧ head.val ≤ own.val ⦄ := by
  unfold CycleVerdict.decide
  cases optional with
  | false => simp
  | true =>
    by_cases hle : head <= own
    · have h : head.val ≤ own.val := by scalar_tac
      simp [hle, h]
    · have h : ¬ head.val ≤ own.val := by scalar_tac
      simp [hle, h]

end fraktor_config_domain
