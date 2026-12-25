-- SPDX-License-Identifier: Apache-2.0
import ConfigResolve.Funs

/-! Formal proofs for `fraktor-config-domain::resolve` (`VisitStack`, `ResolveVerdict`,
`StackWindow`, `LayerWindow`, `ExpansionBudget`, #1012, #1015).

Covers all 17 cycle-detection, lookup-verdict, self-reference window, and expansion-budget
theorems of `ConfigResolve` per `docs/design/config-forward-specs.md`. -/

open Aeneas Aeneas.Std Result

namespace fraktor_config_domain
open resolve.expansion_budget resolve.expansion_error resolve.layer_window resolve.resolve_verdict
  resolve.stack_window resolve.visit_error resolve.visit_stack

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

/-- `StackWindow::below` never contains `current_index`, so a self-referential substitution
    evaluating against the window cannot re-enter its own definition layer. -/
theorem window_excludes_current (stack_len current_index : Std.Usize) :
    (do let w ← StackWindow.below stack_len current_index
        StackWindow.contains w current_index) ⦃ b => b = false ⦄ := by
  unfold StackWindow.below StackWindow.contains
  by_cases hlt : current_index < stack_len
  · simp only [hlt, ↓reduceIte]
    step as ⟨next, hnext⟩
    by_cases hnext_lt : next < stack_len
    · simp only [hnext_lt, ↓reduceIte, bind_ok]
      have hnge : ¬ (current_index >= next) := by scalar_tac
      simp [hnge]
    · simp only [hnext_lt, ↓reduceIte, bind_ok]
      have hnge : ¬ (current_index >= stack_len) := by scalar_tac
      simp [hnge]
  · simp only [hlt, ↓reduceIte, bind_ok]
    have hge : current_index >= stack_len := by scalar_tac
    simp [hge]

/-- `StackWindow::below` contains `idx` if and only if `idx` lies strictly below `current_index`
    and within `stack_len`, and its exclusive end equals `stack_len`. -/
theorem window_strictly_below (stack_len current_index idx : Std.Usize) :
    (do let w ← StackWindow.below stack_len current_index
        let c ← StackWindow.contains w idx
        ok (w, c)) ⦃ res =>
      (res.2 = true ↔ current_index.val < idx.val ∧ idx.val < stack_len.val) ∧
      res.1.«end».val = stack_len.val ⦄ := by
  unfold StackWindow.below StackWindow.contains
  by_cases hlt : current_index < stack_len
  · simp only [hlt, ↓reduceIte]
    step as ⟨next, hnext⟩
    by_cases hnext_lt : next < stack_len
    · simp only [hnext_lt, ↓reduceIte, bind_ok]
      by_cases hge : idx >= next
      · simp only [hge, ↓reduceIte, bind_ok, WP.spec_ok, and_true]
        constructor
        · intro hlt_end
          have h1 : idx.val < stack_len.val := by scalar_tac
          exact ⟨by scalar_tac, h1⟩
        · rintro ⟨_, h2⟩
          simp only [decide_eq_true_eq]
          scalar_tac
      · simp only [hge, ↓reduceIte, bind_ok, WP.spec_ok, and_true]
        constructor
        · intro hf; cases hf
        · rintro ⟨h1, _⟩; exfalso; scalar_tac
    · simp only [hnext_lt, ↓reduceIte, bind_ok]
      by_cases hge : idx >= stack_len
      · simp only [hge, ↓reduceIte, bind_ok, WP.spec_ok, and_true]
        constructor
        · intro hlt_end; exfalso; scalar_tac
        · rintro ⟨_, h2⟩; exfalso; scalar_tac
      · simp only [hge, ↓reduceIte, bind_ok, WP.spec_ok, and_true]
        constructor
        · intro hf; cases hf
        · rintro ⟨h1, h2⟩; exfalso; scalar_tac
  · simp only [hlt, ↓reduceIte, bind_ok]
    by_cases hge : idx >= stack_len
    · simp only [hge, ↓reduceIte, bind_ok, WP.spec_ok, and_true]
      constructor
      · intro hlt_end; exfalso; scalar_tac
      · rintro ⟨_, h2⟩; exfalso; scalar_tac
    · simp only [hge, ↓reduceIte, bind_ok, WP.spec_ok, and_true]
      constructor
      · intro hf; cases hf
      · rintro ⟨h1, h2⟩; exfalso; scalar_tac

/-- The definition at `idx` of a merge stack is visible to a self-reference through `w`. -/
def visible (w : LayerWindow) (idx : Nat) : Prop :=
  match w with
  | .Below s => s.start.val ≤ idx ∧ idx < s.«end».val
  | _ => False

private theorem below_spec (stack_len current_index : Std.Usize) :
    StackWindow.below stack_len current_index ⦃ w =>
      w.«end» = stack_len ∧ w.start.val = min (current_index.val + 1) stack_len.val ⦄ := by
  unfold StackWindow.below
  by_cases hlt : current_index < stack_len
  · simp only [hlt, ↓reduceIte]
    step as ⟨next, hnext⟩
    by_cases hnext_lt : next < stack_len
    · simp only [hnext_lt, ↓reduceIte, WP.spec_ok, true_and]; scalar_tac
    · simp only [hnext_lt, ↓reduceIte, WP.spec_ok, true_and]; scalar_tac
  · simp only [hlt, ↓reduceIte, WP.spec_ok, true_and]; scalar_tac

/-- A self-reference sees a definition if and only if the field value is a substitution or a value
    concatenation and the definition is an earlier one. An array or an object sees none.
    Source: Lightbend config v1.4.9 `HOCON.md:669-694` (self-referential field) and
    `HOCON.md:745-748` (the earlier value). -/
theorem layer_sees_only_earlier_definitions (is_container path_windowed : Bool)
    (stack_len current_index : Std.Usize) (idx : Nat) :
    (do let below ← StackWindow.below stack_len current_index
        LayerWindow.select is_container path_windowed below) ⦃ w =>
      visible w idx ↔
        is_container = false ∧ current_index.val < idx ∧ idx < stack_len.val ⦄ := by
  refine WP.spec_bind (below_spec stack_len current_index) ?_
  rintro s ⟨hend, hstart⟩
  cases is_container <;> cases path_windowed <;>
    simp only [LayerWindow.select, visible, Bool.false_eq_true, ↓reduceIte, WP.spec_ok, hend,
      hstart, true_and, false_and, reduceCtorEq] <;>
    constructor <;> rintro ⟨h1, h2⟩ <;> constructor <;> scalar_tac

/-- A layer never leaves the window of an outer definition of the same path in force. An array or an
    object inside a self-referential field therefore stays an unbreakable cycle.
    Source: Lightbend config v1.4.9 `HOCON.md:684-694`. -/
theorem layer_replaces_open_window (is_container : Bool) (below : StackWindow) :
    LayerWindow.select is_container true below ⦃ w => w ≠ .Unwindowed ⦄ := by
  cases is_container <;> simp [LayerWindow.select]

/-- Cycle detection starts anew if and only if an earlier definition exists for the self-reference to
    read. Without one the cycle stands.
    Source: Lightbend config v1.4.9 `HOCON.md:849-853`. -/
theorem layer_restarts_iff_earlier_definition (is_container path_windowed : Bool)
    (stack_len current_index : Std.Usize) :
    (do let below ← StackWindow.below stack_len current_index
        let w ← LayerWindow.select is_container path_windowed below
        LayerWindow.reads_layers w) ⦃ b =>
      b = true ↔
        is_container = false ∧ ∃ idx : Nat, current_index.val < idx ∧ idx < stack_len.val ⦄ := by
  refine WP.spec_bind (below_spec stack_len current_index) ?_
  rintro s ⟨hend, hstart⟩
  cases is_container with
  | true =>
    cases path_windowed <;> simp [LayerWindow.select, LayerWindow.reads_layers]
  | false =>
    simp only [LayerWindow.select, LayerWindow.reads_layers, StackWindow.is_empty,
      Bool.false_eq_true, ↓reduceIte, bind_ok, WP.spec_ok, true_and]
    constructor
    · intro hb
      refine ⟨current_index.val + 1, Nat.lt_succ_self _, ?_⟩
      have hlt : ¬ (s.start >= s.«end») := by simpa using hb
      scalar_tac
    · rintro ⟨idx, h1, h2⟩
      have hlt : ¬ (s.start >= s.«end») := by scalar_tac
      simpa using hlt

private theorem usize_saturating_sub_val (x y : Std.Usize) :
    (core.num.Usize.saturating_sub x y).val = x.val - y.val := by
  simp only [core.num.Usize.saturating_sub, UScalar.saturating_sub, UScalar.val, BitVec.toNat_ofNat]
  rw [Nat.max_eq_right (Nat.zero_le _)]
  exact Nat.mod_eq_of_lt (Nat.lt_of_le_of_lt (Nat.sub_le _ _) x.bv.isLt)

private theorem restarted_spec (s : VisitStack) :
    VisitStack.restarted s ⦃ t =>
      t.len.val = 0 ∧
      t.capacity.val = min (s.capacity.val - s.len.val) VisitStack.MAX_CAPACITY.val ⦄ := by
  have hsub := usize_saturating_sub_val s.capacity s.len
  unfold VisitStack.restarted VisitStack.new
  simp only [lift, bind_ok]
  by_cases hgt : core.num.Usize.saturating_sub s.capacity s.len > VisitStack.MAX_CAPACITY
  · simp only [hgt, ↓reduceIte, bind_ok, WP.spec_ok]
    constructor <;> scalar_tac
  · simp only [hgt, ↓reduceIte, bind_ok, WP.spec_ok]
    constructor <;> scalar_tac

/-- However deep the restarted stack grows, the suspended nodes and the new ones together stay within
    the capacity of the suspended stack. -/
theorem restarted_depth_le_capacity (s : VisitStack) (depth : Nat) :
    VisitStack.restarted s ⦃ t =>
      t.len.val = 0 ∧
      (0 < depth → depth ≤ t.capacity.val → s.len.val + depth ≤ s.capacity.val) ⦄ := by
  refine WP.spec_mono (restarted_spec s) ?_
  rintro t ⟨hlen, hcap⟩
  exact ⟨hlen, fun h1 h2 => by scalar_tac⟩

/-- A restarted stack accepts every node, also a suspended one, exactly when the suspended stack has
    room for one more. It never reports a cycle for the first node. -/
theorem restarted_push_iff_room (s : VisitStack) (node : Std.U32) :
    (do let t ← VisitStack.restarted s
        VisitStack.push t node) ⦃ res =>
      (res.1 = .Ok () ↔ s.len.val < s.capacity.val) ∧ res.1 ≠ .Err .Cycle ⦄ := by
  refine WP.spec_bind (restarted_spec s) ?_
  rintro t ⟨hlen, hcap⟩
  have hmax : VisitStack.MAX_CAPACITY.val = 64 := by unfold VisitStack.MAX_CAPACITY; rfl
  have hfresh : ¬ isMember t node := by
    rintro ⟨j, hj, _⟩
    scalar_tac
  unfold VisitStack.push
  refine WP.spec_bind (contains_spec t node) ?_
  intro b hb
  cases b with
  | true => exact absurd (hb.mp rfl) hfresh
  | false =>
    simp only [Bool.false_eq_true, ↓reduceIte]
    by_cases hfull : t.len >= t.capacity
    · simp only [hfull, ↓reduceIte, WP.spec_ok]
      have hno : ¬ s.len.val < s.capacity.val := by scalar_tac
      simp [hno]
    · simp only [hfull, ↓reduceIte]
      have hroom : s.len.val < s.capacity.val := by scalar_tac
      have hnmax : ¬ (t.len >= VisitStack.MAX_CAPACITY) := by scalar_tac
      have hlt_a : t.len.val < t.entries.val.length := by
        have ha : t.entries.val.length = 64 := t.entries.property
        scalar_tac
      simp only [hnmax, ↓reduceIte, array_update_ok t.entries t.len node hlt_a, bind_ok]
      step as ⟨i, hi⟩
      simp [hroom]

/-- A substitution on a cycle gets the verdict of a substitution whose target is missing.
    Source: Lightbend config v1.4.9 `HOCON.md:714-717` and `HOCON.md:851-853`. -/
theorem cycle_is_a_missing_value (optional : Bool) :
    ResolveVerdict.decide_cycle optional true =
      ResolveVerdict.decide optional false false false := by
  cases optional <;> simp [ResolveVerdict.decide_cycle, ResolveVerdict.decide]

/-- A substitution that only leads to a cycle between other fields fails, also when it is optional.
    Source: Lightbend config v1.4.9
    `ConfigSubstitutionTest.scala::throwOnOptionalReferenceToNonOptionalCycle`. -/
theorem cycle_elsewhere_is_an_error (optional : Bool) :
    (do let v ← ResolveVerdict.decide_cycle optional false
        ResolveVerdict.is_error v) = ok true := by
  cases optional <;> simp [ResolveVerdict.decide_cycle, ResolveVerdict.is_error]

end fraktor_config_domain
