-- SPDX-License-Identifier: Apache-2.0
import ConfigResolve.Funs

/-! Formal proofs for `fraktor-config-domain::resolve` (`VisitStack`, `ResolveVerdict`,
`StackWindow`, `LayerWindow`, `OpenWindow`, `WindowAlias`, `ReadScope`, `WindowReads`, `TargetRetention`,
`LayerRetention`, `WindowRelevance`, `ExpansionBudget`, #1012, #1015).

Covers all 33 cycle-detection, lookup-verdict, self-reference window, retention, and
expansion-budget theorems of `ConfigResolve` per `docs/design/config-forward-specs.md`. -/

open Aeneas Aeneas.Std Result

namespace fraktor_config_domain
open resolve.expansion_budget resolve.expansion_error resolve.layer_retention
  resolve.layer_window resolve.open_window resolve.read_scope
  resolve.resolve_verdict resolve.stack_window resolve.target_retention resolve.visit_error
  resolve.visit_stack resolve.window_alias resolve.window_reads resolve.window_relevance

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

/-- The definition that the field `path` shows to a self-reference while the windows `ws` are open.
    `ws` is in the order of opening, and the newest window of a field hides the older ones. -/
def shownIn (ws : List OpenWindow) (path : Std.U32) : Option Std.U32 :=
  (ws.reverse.find? (fun w => decide (w.path = path))).map (·.definition)

/-- Opening `opened` inside `ws` brings back the situation right after the window `i` was opened: it
    is the same definition, and every field of the document shows what it showed then. -/
def Repeats (ws : List OpenWindow) (opened : OpenWindow) (i : Nat) : Prop :=
  ws[i]? = some opened ∧ ∀ path, shownIn (ws ++ [opened]) path = shownIn (ws.take (i + 1)) path

private theorem shownIn_append (ws : List OpenWindow) (w : OpenWindow) (path : Std.U32) :
    shownIn (ws ++ [w]) path = if w.path = path then some w.definition else shownIn ws path := by
  by_cases h : w.path = path <;> simp [shownIn, h]

private theorem shownIn_take_succ (ws : List OpenWindow) (n : Nat) (h : n < ws.length)
    (path : Std.U32) :
    shownIn (ws.take (n + 1)) path =
      if ws[n].path = path then some ws[n].definition else shownIn (ws.take n) path := by
  rw [← List.take_concat_get' ws n h, shownIn_append]

/-- A field without a window among those from `n` to `n + k` shows the same before and after. -/
private theorem shownIn_take_stable (ws : List OpenWindow) (n : Nat) (path : Std.U32) :
    ∀ k : Nat, n + k ≤ ws.length →
      (∀ j, n ≤ j → j < n + k → ∀ h : j < ws.length, ws[j].path ≠ path) →
      shownIn (ws.take (n + k)) path = shownIn (ws.take n) path := by
  intro k
  induction k with
  | zero => intro _ _; rfl
  | succ k ih =>
    intro hle hno
    have hlt : n + k < ws.length := by scalar_tac
    rw [← Nat.add_assoc, shownIn_take_succ ws (n + k) hlt,
      ite_eq_right (hno (n + k) (Nat.le_add_right _ _) (Nat.lt_succ_self _) hlt)]
    exact ih (Nat.le_of_lt hlt) (fun j h1 h2 h => hno j h1 (Nat.lt_succ_of_lt h2) h)

private theorem shownIn_isSome (ws : List OpenWindow) (j : Nat) (h : j < ws.length) :
    ∃ d, shownIn ws ws[j].path = some d := by
  have hsome : (ws.reverse.find? (fun w => decide (w.path = ws[j].path))).isSome := by
    rw [List.find?_isSome]
    exact ⟨ws[j], by simp, by simp⟩
  obtain ⟨w, hw⟩ := Option.isSome_iff_exists.mp hsome
  exact ⟨w.definition, by simp [shownIn, hw]⟩

private theorem slice_index_ok {α : Type} (a : Slice α) (i : Std.Usize)
    (hlt : i.val < a.val.length) :
    Slice.index_usize a i = ok (a.val[i.val]'hlt) := by
  simp [Slice.index_usize, List.getElem?_eq_getElem hlt]

private theorem shown_spec (windows : Slice OpenWindow) (path : Std.U32) :
    ∀ (n : Nat) (index : Std.Usize), index.val = n → n ≤ windows.val.length →
      OpenWindow.shown_loop windows path index ⦃ r =>
        r = shownIn (windows.val.take n) path ⦄ := by
  intro n
  induction n with
  | zero =>
    intro index hi _
    rw [OpenWindow.shown_loop]
    have h0 : ¬ (index > 0#usize) := by scalar_tac
    simp [h0, shownIn]
  | succ n ih =>
    intro index hi hle
    rw [OpenWindow.shown_loop]
    have h0 : index > 0#usize := by scalar_tac
    simp only [h0, ↓reduceIte]
    step as ⟨index1, hindex1⟩
    have hn : index1.val = n := by scalar_tac
    have hlt : index1.val < windows.val.length := by rw [hn]; exact hle
    simp only [slice_index_ok windows index1 hlt, bind_ok]
    subst hn
    rw [shownIn_take_succ windows.val index1.val hlt]
    by_cases hp : (windows.val[index1.val]'hlt).path = path
    · simp [hp]
    · simp only [hp, ↓reduceIte]
      exact ih index1 rfl (Nat.le_of_lt hlt)

private theorem shows_same_spec (windows : Slice OpenWindow) (count : Std.Usize) (path : Std.U32)
    (hcount : count.val ≤ windows.val.length) (hsome : ∃ d, shownIn windows.val path = some d) :
    OpenWindow.shows_same windows count path ⦃ b =>
      b = true ↔ shownIn windows.val path = shownIn (windows.val.take count.val) path ⦄ := by
  unfold OpenWindow.shows_same OpenWindow.shown
  refine WP.spec_bind (shown_spec windows path count.val count rfl hcount) ?_
  intro before hbefore
  refine WP.spec_bind
    (shown_spec windows path windows.val.length (Slice.len windows) (by simp) (Nat.le_refl _)) ?_
  intro now hnow
  rw [List.take_length] at hnow
  obtain ⟨d, hd⟩ := hsome
  rw [hd] at hnow
  rw [← hbefore, hd, hnow]
  cases before with
  | none => simp
  | some b => simp [eq_comm]

private theorem others_unchanged_loop_spec (windows : Slice OpenWindow) (outer : Std.Usize)
    (path : Std.U32) (houter : outer.val < windows.val.length) :
    ∀ (k : Nat) (index : Std.Usize), index.val = k → k ≤ windows.val.length →
      OpenWindow.others_unchanged_loop windows outer path index ⦃ b =>
        b = true ↔ ∀ j, outer.val < j → j < k → ∀ h : j < windows.val.length,
          windows.val[j].path ≠ path →
            shownIn windows.val windows.val[j].path =
              shownIn (windows.val.take (outer.val + 1)) windows.val[j].path ⦄ := by
  intro k
  induction k with
  | zero =>
    intro index hi _
    rw [OpenWindow.others_unchanged_loop]
    step as ⟨next, hnext⟩
    have hngt : ¬ (index > next) := by scalar_tac
    simp only [hngt, ↓reduceIte, WP.spec_ok, true_iff]
    intro j _ h2
    exact absurd h2 (Nat.not_lt_zero _)
  | succ k ih =>
    intro index hi hle
    rw [OpenWindow.others_unchanged_loop]
    step as ⟨next, hnext⟩
    have hnext' : next.val = outer.val + 1 := by scalar_tac
    by_cases hgt : index > next
    · simp only [hgt, ↓reduceIte]
      step as ⟨index1, hindex1⟩
      have hafter : outer.val < index1.val := by scalar_tac
      have hk : index1.val = k := by scalar_tac
      have hlt : index1.val < windows.val.length := by rw [hk]; exact hle
      simp only [slice_index_ok windows index1 hlt, bind_ok]
      have hrest := ih index1 hk (Nat.le_of_succ_le hle)
      subst hk
      by_cases hp : (windows.val[index1.val]'hlt).path = path
      · simp only [hp, bne_self_eq_false, Bool.false_eq_true, ↓reduceIte]
        refine WP.spec_mono hrest ?_
        intro b hb
        rw [hb]
        constructor
        · intro hall j h1 h2 h hne
          rcases Nat.lt_succ_iff_lt_or_eq.mp h2 with h3 | h3
          · exact hall j h1 h3 h hne
          · subst h3; exact absurd hp hne
        · exact fun hall j h1 h2 h hne => hall j h1 (Nat.lt_succ_of_lt h2) h hne
      · have hbne : ((windows.val[index1.val]'hlt).path != path) = true := by simpa using hp
        simp only [hbne, ↓reduceIte]
        refine WP.spec_bind (shows_same_spec windows next _ (by rw [hnext']; exact houter)
          (shownIn_isSome windows.val index1.val hlt)) ?_
        intro b hb
        rw [hnext'] at hb
        cases b with
        | true =>
          simp only [↓reduceIte]
          refine WP.spec_mono hrest ?_
          intro b hb'
          rw [hb']
          constructor
          · intro hall j h1 h2 h hne
            rcases Nat.lt_succ_iff_lt_or_eq.mp h2 with h3 | h3
            · exact hall j h1 h3 h hne
            · subst h3; exact hb.mp rfl
          · exact fun hall j h1 h2 h hne => hall j h1 (Nat.lt_succ_of_lt h2) h hne
        | false =>
          simp only [Bool.false_eq_true, ↓reduceIte, WP.spec_ok, false_iff]
          intro hall
          have := hb.mpr (hall index1.val hafter (Nat.lt_succ_self _) hlt hp)
          cases this
    · simp only [hgt, ↓reduceIte, WP.spec_ok, true_iff]
      intro j h1 h2
      exfalso
      scalar_tac

private theorem others_unchanged_spec (windows : Slice OpenWindow) (outer : Std.Usize)
    (path : Std.U32) (houter : outer.val < windows.val.length) :
    OpenWindow.others_unchanged windows outer path ⦃ b =>
      b = true ↔ ∀ other, other ≠ path →
        shownIn windows.val other = shownIn (windows.val.take (outer.val + 1)) other ⦄ := by
  unfold OpenWindow.others_unchanged
  refine WP.spec_mono (others_unchanged_loop_spec windows outer path houter
    windows.val.length (Slice.len windows) (by simp) (Nat.le_refl _)) ?_
  intro b hb
  rw [hb]
  constructor
  · intro hall other hne
    by_cases hlater : ∃ j, outer.val < j ∧ ∃ h : j < windows.val.length, windows.val[j].path = other
    · obtain ⟨j, h1, h, hj⟩ := hlater
      have := hall j h1 h h (by rw [hj]; exact hne)
      rwa [hj] at this
    · have hstable := shownIn_take_stable windows.val (outer.val + 1) other
        (windows.val.length - (outer.val + 1)) (by scalar_tac)
        (fun j h1 _ h hj => hlater ⟨j, h1, h, hj⟩)
      rwa [Nat.add_sub_cancel' houter, List.take_length] at hstable
  · exact fun hall j _ _ _ hne => hall _ hne

private theorem repeats_iff (ws : List OpenWindow) (opened : OpenWindow) (i : Nat)
    (h : i < ws.length) :
    Repeats ws opened i ↔ ws[i] = opened ∧ ∀ other, other ≠ opened.path →
      shownIn ws other = shownIn (ws.take (i + 1)) other := by
  unfold Repeats
  rw [List.getElem?_eq_getElem h, Option.some.injEq]
  refine and_congr_right (fun heq => ?_)
  constructor
  · intro hall other hne
    have := hall other
    rwa [shownIn_append, ite_eq_right (Ne.symm hne)] at this
  · intro hall other
    rw [shownIn_append]
    by_cases hp : opened.path = other
    · rw [ite_eq_left hp, shownIn_take_succ ws i h, heq, ite_eq_left hp]
    · rw [ite_eq_right hp]
      exact hall other (Ne.symm hp)

private theorem window_ext {a b : OpenWindow} (hp : a.path = b.path)
    (hd : a.definition = b.definition) : a = b := by
  cases a; cases b; cases hp; cases hd; rfl

private theorem reentered_loop_spec (windows : Slice OpenWindow) (opened : OpenWindow) :
    ∀ (n : Nat) (outer : Std.Usize), outer.val = n → n ≤ windows.val.length →
      (∀ j, n ≤ j → ¬ Repeats windows.val opened j) →
      OpenWindow.reentered_loop windows opened outer ⦃ r =>
        match r with
        | some i => Repeats windows.val opened i.val ∧
            ∀ j, i.val < j → ¬ Repeats windows.val opened j
        | none => ∀ j, ¬ Repeats windows.val opened j ⦄ := by
  intro n
  induction n with
  | zero =>
    intro outer ho _ hnone
    rw [OpenWindow.reentered_loop]
    have h0 : ¬ (outer > 0#usize) := by scalar_tac
    simp only [h0, ↓reduceIte, WP.spec_ok]
    exact fun j => hnone j (Nat.zero_le _)
  | succ n ih =>
    intro outer ho hle hnone
    rw [OpenWindow.reentered_loop]
    have h0 : outer > 0#usize := by scalar_tac
    simp only [h0, ↓reduceIte]
    step as ⟨outer1, houter1⟩
    have hn : outer1.val = n := by scalar_tac
    have hlt : outer1.val < windows.val.length := by rw [hn]; exact hle
    simp only [slice_index_ok windows outer1 hlt, bind_ok]
    subst hn
    have hiff := repeats_iff windows.val opened outer1.val hlt
    have hcontinue (hnot : ¬ Repeats windows.val opened outer1.val) :=
      ih outer1 rfl (Nat.le_of_lt hlt) (fun j hj => by
        rcases Nat.lt_or_eq_of_le hj with h | h
        · exact hnone j h
        · rwa [← h])
    by_cases hp : (windows.val[outer1.val]'hlt).path = opened.path
    · by_cases hd : (windows.val[outer1.val]'hlt).definition = opened.definition
      · have heq : windows.val[outer1.val]'hlt = opened := window_ext hp hd
        simp only [hp, hd, ↓reduceIte]
        refine WP.spec_bind (others_unchanged_spec windows outer1 opened.path hlt) ?_
        intro b hb
        cases b with
        | true =>
          simp only [↓reduceIte, WP.spec_ok]
          exact ⟨hiff.mpr ⟨heq, hb.mp rfl⟩, fun j hj => hnone j hj⟩
        | false =>
          simp only [Bool.false_eq_true, ↓reduceIte]
          refine hcontinue (fun hrep => ?_)
          have := hb.mpr (hiff.mp hrep).2
          cases this
      · simp only [hp, hd, ↓reduceIte]
        exact hcontinue (fun hrep => hd (by rw [(hiff.mp hrep).1]))
    · simp only [hp, ↓reduceIte]
      exact hcontinue (fun hrep => hp (by rw [(hiff.mp hrep).1]))

/-- A definition is entered again if and only if opening it brings back an earlier situation of the
    whole document, and the innermost such window is reported. A field that has moved on to an
    earlier definition is progress, so the self-reference still looks back instead of being a cycle.
    Source: Lightbend config v1.4.9 `HOCON.md:745-748` (the earlier value) and `HOCON.md:849-853`
    (looking back first, then the cycle). -/
theorem reentered_iff_document_repeats (windows : Slice OpenWindow) (opened : OpenWindow) :
    OpenWindow.reentered windows opened ⦃ r =>
      match r with
      | some i => Repeats windows.val opened i.val ∧
          ∀ j, i.val < j → ¬ Repeats windows.val opened j
      | none => ∀ j, ¬ Repeats windows.val opened j ⦄ := by
  unfold OpenWindow.reentered
  refine reentered_loop_spec windows opened windows.val.length (Slice.len windows) (by simp)
    (Nat.le_refl _) ?_
  rintro j hj ⟨hget, _⟩
  rw [List.getElem?_eq_none hj] at hget
  cases hget

/-- A definition that is not being evaluated is never a cycle, whatever else is open.
    Source: Lightbend config v1.4.9 `HOCON.md:745-748`. -/
theorem fresh_definition_is_not_reentered (windows : Slice OpenWindow) (opened : OpenWindow)
    (hfresh : opened ∉ windows.val) :
    OpenWindow.reentered windows opened ⦃ r => r = none ⦄ := by
  refine WP.spec_mono (reentered_iff_document_repeats windows opened) ?_
  intro r hr
  cases r with
  | none => rfl
  | some i => exact absurd (List.mem_of_getElem? hr.1.1) hfresh

private theorem spec_result {α : Type} {x : Result α} {p : α → Prop} (h : x ⦃ p ⦄) :
    ∃ v, x = ok v ∧ p v := by
  cases x with
  | ret v => exact ⟨v, rfl, (WP.spec_ok v).1 h⟩
  | vis e k => exact ((WP.spec_vis e k).1 h).elim
  | div => exact (WP.spec_div.1 h).elim

/-- The smaller of two window indices, where an absent one does not count. -/
private theorem lowest_spec (left right : Option Std.Usize) :
    WindowReads.lowest left right ⦃ r =>
      ∀ n : Nat, (∃ i ∈ r, i.val < n) ↔ (∃ i ∈ left, i.val < n) ∨ ∃ i ∈ right, i.val < n ⦄ := by
  cases left with
  | none => cases right <;> simp [WindowReads.lowest]
  | some a =>
    cases right with
    | none => simp [WindowReads.lowest]
    | some b =>
      by_cases hle : a ≤ b
      · simp only [WindowReads.lowest, hle, ↓reduceIte, WP.spec_ok, Option.mem_def,
          Option.some.injEq, exists_eq_left']
        intro n
        scalar_tac
      · simp only [WindowReads.lowest, hle, ↓reduceIte, WP.spec_ok, Option.mem_def,
          Option.some.injEq, exists_eq_left']
        intro n
        scalar_tac

/-- Whether one of the first `n` windows gave a value to a target with these reads. -/
def GaveValue (reads : WindowReads) (n : Nat) : Prop := ∃ i ∈ reads.value, i.val < n

/-- Whether one of the first `n` windows had no value for a target with these reads. -/
def GaveNothing (reads : WindowReads) (n : Nat) : Prop := ∃ i ∈ reads.missing, i.val < n

/-- A target that looked into no window got neither a value nor a missing reference from one.
    Source: Lightbend config v1.4.9 `HOCON.md:847-850` (looking back happens only for a cycle). -/
theorem unread_has_no_look :
    WindowReads.unread ⦃ r => ∀ n : Nat, ¬ GaveValue r n ∧ ¬ GaveNothing r n ⦄ := by
  simp [WindowReads.unread, GaveValue, GaveNothing]

/-- A look into a window counts for every window count that includes it, as the kind of look it was,
    and no earlier look is forgotten.
    Source: Lightbend config v1.4.9 `HOCON.md:849-853` (looking back resolves the cycle, or the
    substitution is missing). -/
theorem read_counts_as_value_or_missing (reads : WindowReads) (index : Std.Usize) (found : Bool) :
    WindowReads.with_read reads index found ⦃ r =>
      ∀ n : Nat,
        (GaveValue r n ↔ GaveValue reads n ∨ (found = true ∧ index.val < n)) ∧
          (GaveNothing r n ↔ GaveNothing reads n ∨ (found = false ∧ index.val < n)) ⦄ := by
  cases found with
  | true =>
    obtain ⟨low, hlow, hspec⟩ := spec_result (lowest_spec reads.value (some index))
    simp [WindowReads.with_read, hlow, GaveValue, GaveNothing] at hspec ⊢
    exact hspec
  | false =>
    obtain ⟨low, hlow, hspec⟩ := spec_result (lowest_spec reads.missing (some index))
    simp [WindowReads.with_read, hlow, GaveValue, GaveNothing] at hspec ⊢
    exact hspec

/-- A definition of a field that is being evaluated. -/
structure FieldDefinition where
  /-- The definition is a mere substitution, which has the value of its target. -/
  isSubstitution : Bool
  /-- A later definition in the same merge stack has a value, so this one does not decide the field. -/
  isHidden : Bool

/-- Whether a field shows the value of the target of its innermost open definition. `definitions` are
    the open definitions of the field, the outermost first, each of which led to the next one. The
    value passes through all of them only if each is a mere substitution that nothing hides. -/
def ShowsTarget (definitions : List FieldDefinition) : Prop :=
  ∀ d ∈ definitions, d.isSubstitution = true ∧ d.isHidden = false

/-- The verdict on the innermost of `definitions`, each decided from the verdict on the one before. -/
def openVerdict : Option WindowAlias → List FieldDefinition → Result (Option WindowAlias)
  | outer, [] => ok outer
  | outer, d :: rest => do
    let verdict ← WindowAlias.decide d.isSubstitution d.isHidden outer
    openVerdict (some verdict) rest

/-- The verdict on `definition`, which was entered while the definitions `outer` of its field were
    open. -/
def verdictInside (outer : List FieldDefinition) (definition : FieldDefinition) :
    Result WindowAlias := do
  let verdict ← openVerdict none outer
  WindowAlias.decide definition.isSubstitution definition.isHidden verdict

private theorem alias_decide_spec (is_substitution is_hidden : Bool) (outer : Option WindowAlias) :
    WindowAlias.decide is_substitution is_hidden outer ⦃ r =>
      r = .Alias ↔ (is_substitution = true ∧ is_hidden = false) ∧ outer ≠ some .Separate ⦄ := by
  rcases outer with _ | _ | _ <;> cases is_substitution <;> cases is_hidden <;>
    simp [WindowAlias.decide, WindowAlias.is_alias]

private theorem open_verdict_spec (definitions : List FieldDefinition) :
    ∀ outer : Option WindowAlias,
      openVerdict outer definitions ⦃ r =>
        r ≠ some .Separate ↔ outer ≠ some .Separate ∧ ShowsTarget definitions ⦄ := by
  induction definitions with
  | nil => intro outer; simp [openVerdict, ShowsTarget]
  | cons d rest ih =>
    intro outer
    unfold openVerdict
    refine WP.spec_bind (alias_decide_spec d.isSubstitution d.isHidden outer) ?_
    intro verdict hverdict
    refine WP.spec_mono (ih (some verdict)) ?_
    intro r hr
    have hsome : some verdict ≠ some WindowAlias.Separate ↔ verdict = .Alias := by
      cases verdict <;> simp
    rw [hr, hsome, hverdict]
    simp only [ShowsTarget, List.forall_mem_cons]
    constructor
    · rintro ⟨⟨hd, houter⟩, hrest⟩
      exact ⟨houter, hd, hrest⟩
    · rintro ⟨houter, hd, hrest⟩
      exact ⟨⟨hd, houter⟩, hrest⟩

/-- However many definitions of a field are open, a definition is an alias exactly when the field
    shows the value of its target.
    Source: Lightbend config v1.4.9 `HOCON.md:784-806` (a later definition hides an earlier one) and
    `HOCON.md:883-890` (a substitution is resolved once, with the result retained). -/
theorem alias_iff_field_shows_target (outer : List FieldDefinition) (definition : FieldDefinition) :
    verdictInside outer definition ⦃ r =>
      r = .Alias ↔ ShowsTarget (outer ++ [definition]) ⦄ := by
  unfold verdictInside
  refine WP.spec_bind (open_verdict_spec outer none) ?_
  intro verdict hverdict
  refine WP.spec_mono
    (alias_decide_spec definition.isSubstitution definition.isHidden verdict) ?_
  intro r hr
  rw [hr, hverdict]
  simp only [ShowsTarget, List.forall_mem_append, List.forall_mem_singleton]
  constructor
  · rintro ⟨hdefinition, _, houter⟩
    exact ⟨houter, hdefinition⟩
  · rintro ⟨houter, hdefinition⟩
    exact ⟨hdefinition, by simp, houter⟩

/-- What the evaluation enters on its way through the document. -/
inductive Step where
  /-- An array or an object. -/
  | container
  /-- A part of a concatenation. -/
  | concatenation
  /-- The window at `index`, with the verdict on its definition. -/
  | window (index : Std.Usize) (definition : WindowAlias)
  /-- The target of a substitution. -/
  | target

/-- The scope after one more step. -/
def enter (scope : ReadScope) : Step → Result ReadScope
  | .container => ReadScope.in_container scope
  | .concatenation => ReadScope.in_concatenation scope
  | .window index definition => ReadScope.in_window scope index definition
  | .target => ReadScope.in_target scope

/-- The scope after all of `steps`, the outermost first. -/
def scopeAfter (scope : ReadScope) : List Step → Result ReadScope
  | [] => ok scope
  | step :: rest => do
    let next ← enter scope step
    scopeAfter next rest

/-- Whether a value passes through `step` unchanged: the step leads to a target, or to the definition
    of a field that has the value of its target. -/
def KeepsValue (step : Step) : Prop := step = .target ∨ ∃ index, step = .window index .Alias

/-- `steps` contain the window at `index` of an alias, reached by steps with `Before`, and every later
    step keeps the value. -/
private def ChainFrom (Before : List Step → Prop) (steps : List Step) (index : Std.Usize) : Prop :=
  ∃ before after, steps = before ++ .window index .Alias :: after ∧
    (∀ step ∈ after, KeepsValue step) ∧ Before before

/-- Whether the field of the window at `index` has the value that is evaluated after `steps`. -/
def HasValueOfField (steps : List Step) (index : Std.Usize) : Prop :=
  ∃ before after, steps = before ++ .window index .Alias :: after ∧
    ∀ step ∈ after, KeepsValue step

/-- Whether the window at `index` is the outermost one whose field has the value that is evaluated
    after `steps`. -/
def OutermostWithValue (steps : List Step) (index : Std.Usize) : Prop :=
  ∃ before after, steps = before ++ .window index .Alias :: after ∧
    (∀ step ∈ after, KeepsValue step) ∧ ∀ outer, ¬ HasValueOfField before outer

private theorem chain_snoc (Before : List Step → Prop) (steps : List Step) (step : Step)
    (index : Std.Usize) :
    ChainFrom Before (steps ++ [step]) index ↔
      (KeepsValue step ∧ ChainFrom Before steps index) ∨
        (step = .window index .Alias ∧ Before steps) := by
  constructor
  · rintro ⟨before, after, heq, hkeeps, hbefore⟩
    rcases List.eq_nil_or_concat after with rfl | ⟨init, last, rfl⟩
    · obtain ⟨rfl, hstep⟩ := List.append_inj' heq rfl
      exact Or.inr ⟨by simpa using hstep, hbefore⟩
    · have heq' : steps ++ [step] = (before ++ .window index .Alias :: init) ++ [last] := by
        simpa using heq
      obtain ⟨rfl, hstep⟩ := List.append_inj' heq' rfl
      have hlast : step = last := by simpa using hstep
      subst hlast
      exact Or.inl ⟨hkeeps step (by simp), before, init, rfl,
        fun s hs => hkeeps s (by simp [hs]), hbefore⟩
  · rintro (⟨hstep, before, after, rfl, hkeeps, hbefore⟩ | ⟨rfl, hbefore⟩)
    · refine ⟨before, after ++ [step], by simp, ?_, hbefore⟩
      intro s hs
      rcases List.mem_append.1 hs with hs | hs
      · exact hkeeps s hs
      · rw [List.mem_singleton.1 hs]
        exact hstep
    · exact ⟨steps, [], rfl, by simp, hbefore⟩

private theorem has_value_iff_chain (steps : List Step) (index : Std.Usize) :
    HasValueOfField steps index ↔ ChainFrom (fun _ => True) steps index := by
  simp [HasValueOfField, ChainFrom]

private theorem outermost_iff_chain (steps : List Step) (index : Std.Usize) :
    OutermostWithValue steps index ↔
      ChainFrom (fun before => ∀ outer, ¬ HasValueOfField before outer) steps index := Iff.rfl

private theorem has_value_snoc (steps : List Step) (step : Step) (index : Std.Usize) :
    HasValueOfField (steps ++ [step]) index ↔
      (KeepsValue step ∧ HasValueOfField steps index) ∨ step = .window index .Alias := by
  simp only [has_value_iff_chain, chain_snoc, and_true]

private theorem outermost_snoc (steps : List Step) (step : Step) (index : Std.Usize) :
    OutermostWithValue (steps ++ [step]) index ↔
      (KeepsValue step ∧ OutermostWithValue steps index) ∨
        (step = .window index .Alias ∧ ∀ outer, ¬ HasValueOfField steps outer) := by
  simp only [outermost_iff_chain, chain_snoc]

private theorem scope_after_snoc (steps : List Step) (step : Step) :
    ∀ scope, scopeAfter scope (steps ++ [step]) =
      (do let last ← scopeAfter scope steps; enter last step) := by
  induction steps with
  | nil =>
    intro scope
    simp [scopeAfter]
  | cons first rest ih =>
    intro scope
    simp only [List.cons_append, scopeAfter, ih, Aeneas.Std.bind_assoc]

private theorem alias_from_spec (steps : List Step) :
    (do let start ← ReadScope.outside; scopeAfter start steps) ⦃ r =>
      (∀ index, r.alias_from = some index ↔ OutermostWithValue steps index) ∧
        (r.alias_from = none ↔ ∀ index, ¬ HasValueOfField steps index) ⦄ := by
  simp only [ReadScope.outside, bind_ok]
  induction steps using List.reverseRecOn with
  | nil => simp [scopeAfter, OutermostWithValue, HasValueOfField]
  | append_singleton steps step ih =>
    rw [scope_after_snoc]
    refine WP.spec_bind ih ?_
    rintro scope ⟨hsome, hnone⟩
    simp only [outermost_snoc, has_value_snoc]
    cases step with
    | container => simp [enter, ReadScope.in_container, KeepsValue]
    | concatenation => simp [enter, ReadScope.in_concatenation, KeepsValue]
    | target => simpa [enter, ReadScope.in_target, KeepsValue] using ⟨hsome, hnone⟩
    | window index definition =>
      cases definition with
      | Separate =>
        cases href : scope.is_reference <;>
          simp [enter, ReadScope.in_window, WindowAlias.is_alias, KeepsValue, href]
      | Alias =>
        cases halias : scope.alias_from with
        | none =>
          have hno := hnone.1 halias
          have hout : ∀ i, ¬ OutermostWithValue steps i := by
            intro i hi
            simp [(hsome i).2 hi] at halias
          cases href : scope.is_reference <;>
            simp [enter, ReadScope.in_window, WindowAlias.is_alias, KeepsValue, halias, href, hno,
              hout]
        | some first =>
          have hyes : ¬ ∀ i, ¬ HasValueOfField steps i := by
            intro h
            simp [hnone.2 h] at halias
          rw [halias] at hsome
          cases href : scope.is_reference
          all_goals
            simp only [enter, ReadScope.in_window, WindowAlias.is_alias, halias, href, bind_ok,
              Bool.false_eq_true, ↓reduceIte, WP.spec_ok, KeepsValue]
            refine ⟨fun i => ?_, ?_⟩
            · rw [hsome i]
              simp [hyes]
            · simp only [reduceCtorEq, false_iff]
              exact fun h => h index (Or.inr rfl)

/-- A value that a target reads in a window settles its reference exactly when the target has the
    value of the outermost field that leads to it by mere substitutions, and the window is not outside
    that field's. A concatenation, a container, or a hidden definition on the way ends that.
    Source: Lightbend config v1.4.9 `HOCON.md:847-850` (a substitution has the final value of its
    path, and looks back only for a cycle) and `HOCON.md:883-890` (a substitution is resolved once,
    with the result retained). -/
theorem target_is_settled_iff_a_field_has_its_value (steps : List Step) (index : Std.Usize) :
    (do let start ← ReadScope.outside
        let scope ← scopeAfter start (steps ++ [.target])
        ReadScope.settles scope index) ⦃ r =>
      r = true ↔ ∃ outer, OutermostWithValue steps outer ∧ outer.val ≤ index.val ⦄ := by
  obtain ⟨scope, hscope, hsome, hnone⟩ := spec_result (alias_from_spec steps)
  simp only [ReadScope.outside, bind_ok] at hscope
  simp only [ReadScope.outside, bind_ok, scope_after_snoc, hscope, enter, ReadScope.in_target,
    ReadScope.settles]
  cases halias : scope.alias_from with
  | none =>
    simp only [halias, reduceCtorEq, false_iff] at hsome
    simp [hsome]
  | some first =>
    rw [halias] at hsome
    simp only [WP.spec_ok, decide_eq_true_eq]
    constructor
    · intro hle
      exact ⟨first, (hsome first).1 rfl, by scalar_tac⟩
    · rintro ⟨outer, houter, hle⟩
      have heq : first = outer := by simpa using (hsome outer).2 houter
      subst heq
      scalar_tac

/-- Inside a target, a reference is settled exactly when the target is, or when the reference is
    inside an array or an object of the target.
    Source: Lightbend config v1.4.9 `HOCON.md:800-804` (an array or an object is not
    self-referential) and `HOCON.md:883-890`. -/
theorem part_is_settled_iff_target_or_container (steps : List Step) (index : Std.Usize)
    (hsteps : Step.target ∉ steps) :
    ∀ scope : ReadScope,
      (do let part ← scopeAfter scope steps; ReadScope.settles part index) ⦃ r =>
        r = true ↔ Step.container ∈ steps ∨ ReadScope.settles scope index = ok true ⦄ := by
  induction steps with
  | nil =>
    intro scope
    cases h : scope.settled_from <;> simp [scopeAfter, ReadScope.settles, h]
  | cons step rest ih =>
    intro scope
    have hrest : Step.target ∉ rest := fun h => hsteps (List.mem_cons_of_mem _ h)
    cases step with
    | target => simp at hsteps
    | container =>
      simp only [scopeAfter, enter, ReadScope.in_container, bind_ok]
      refine WP.spec_mono (ih hrest _) ?_
      intro r hr
      rw [hr]
      simp [ReadScope.settles]
    | concatenation =>
      simp only [scopeAfter, enter, ReadScope.in_concatenation, bind_ok]
      refine WP.spec_mono (ih hrest _) ?_
      intro r hr
      rw [hr]
      simp [ReadScope.settles]
    | window opened definition =>
      cases definition <;> cases halias : scope.alias_from <;> cases href : scope.is_reference <;>
        simp only [scopeAfter, enter, ReadScope.in_window, WindowAlias.is_alias, halias, href,
          bind_ok, Bool.false_eq_true, ↓reduceIte] <;>
        refine WP.spec_mono (ih hrest _) ?_ <;>
        intro r hr <;>
        rw [hr] <;>
        simp [ReadScope.settles]

/-- Whether a value from the window at `index` settles the reference at hand. -/
def Settled (scope : ReadScope) (index : Std.Usize) : Prop := ReadScope.settles scope index = ok true

private theorem reference_spec (steps : List Step) (hsteps : Step.target ∉ steps) :
    ∀ scope : ReadScope,
      scopeAfter scope steps ⦃ r =>
        r.is_reference = true ↔
          scope.is_reference = true ∧ ∀ step ∈ steps, KeepsValue step ⦄ := by
  induction steps with
  | nil => intro scope; simp [scopeAfter]
  | cons step rest ih =>
    intro scope
    have hrest : Step.target ∉ rest := fun h => hsteps (List.mem_cons_of_mem _ h)
    cases step with
    | target => simp at hsteps
    | container =>
      simp only [scopeAfter, enter, ReadScope.in_container, bind_ok]
      refine WP.spec_mono (ih hrest _) ?_
      intro r hr
      rw [hr]
      simp [KeepsValue]
    | concatenation =>
      simp only [scopeAfter, enter, ReadScope.in_concatenation, bind_ok]
      refine WP.spec_mono (ih hrest _) ?_
      intro r hr
      rw [hr]
      simp [KeepsValue]
    | window opened definition =>
      cases definition <;> cases halias : scope.alias_from <;> cases href : scope.is_reference <;>
        simp only [scopeAfter, enter, ReadScope.in_window, WindowAlias.is_alias, halias, href,
          bind_ok, Bool.false_eq_true, ↓reduceIte] <;>
        refine WP.spec_mono (ih hrest _) ?_ <;>
        intro r hr <;>
        rw [hr] <;>
        simp [KeepsValue]

/-- `outer` lead from the root to a target, and `inner` from there to a reference. A value from a
    window settles that reference as the two theorems above say, except when the value was found by
    breaking a cycle and nothing but mere substitutions lie between the target and the reference. The
    target then has the final value of the field, to which the references that were left out can still
    add.
    Source: Lightbend config v1.4.9 `HOCON.md:847-853` (a substitution has the final value of its
    path, and an optional reference that closes a cycle is missing) and `HOCON.md:883-890`. -/
theorem value_after_broken_cycle_settles_iff_no_mere_reference (outer inner : List Step)
    (index : Std.Usize) (cycle_broken : Bool) (hinner : Step.target ∉ inner) :
    (do let start ← ReadScope.outside
        let target ← scopeAfter start (outer ++ [.target])
        let reference ← scopeAfter target inner
        let value ← ReadScope.at_value reference cycle_broken
        ReadScope.settles value index) ⦃ r =>
      r = true ↔
        (Step.container ∈ inner ∨
          ∃ first, OutermostWithValue outer first ∧ first.val ≤ index.val) ∧
          ¬ (cycle_broken = true ∧ ∀ step ∈ inner, KeepsValue step) ⦄ := by
  obtain ⟨before, hbefore, -⟩ := spec_result (alias_from_spec outer)
  obtain ⟨settled, hsettled, hsettledspec⟩ :=
    spec_result (target_is_settled_iff_a_field_has_its_value outer index)
  simp only [ReadScope.outside, bind_ok] at hbefore
  simp only [ReadScope.outside, bind_ok, scope_after_snoc, hbefore, enter, ReadScope.in_target]
    at hsettled ⊢
  obtain ⟨reference, hreference, href⟩ := spec_result (reference_spec inner hinner
    { settled_from := before.alias_from, alias_from := before.alias_from, is_reference := true })
  obtain ⟨part, hpart, hpartspec⟩ := spec_result (part_is_settled_iff_target_or_container inner index
    hinner
    { settled_from := before.alias_from, alias_from := before.alias_from, is_reference := true })
  simp only [hreference, bind_ok] at hpart ⊢
  rw [hsettled, ok.injEq, hsettledspec] at hpartspec
  simp only [true_and] at href
  cases cycle_broken with
  | false => simpa [ReadScope.at_value, hpart] using hpartspec
  | true =>
    cases h : reference.is_reference with
    | false =>
      rw [h] at href
      simp only [Bool.false_eq_true, false_iff] at href
      simpa [ReadScope.at_value, h, hpart, href] using hpartspec
    | true =>
      have hkeeps := href.1 h
      simp only [ReadScope.at_value, h, ↓reduceIte, bind_ok, ReadScope.settles, WP.spec_ok,
        Bool.false_eq_true, true_and, false_iff]
      exact fun hall => hall.2 hkeeps

/-- A later window is inside an earlier one, so when a value from the earlier one settles a reference,
    one from the later one does so as well. The outermost look of a target therefore decides for all.
    Source: Lightbend config v1.4.9 `HOCON.md:883-890`. -/
theorem settled_in_every_later_window (scope : ReadScope) (earlier later : Std.Usize)
    (hle : earlier.val ≤ later.val) (hsettled : Settled scope earlier) : Settled scope later := by
  unfold Settled ReadScope.settles at *
  cases h : scope.settled_from with
  | none => simp [h] at hsettled
  | some first =>
    simp only [h, ok.injEq, decide_eq_true_eq] at hsettled ⊢
    scalar_tac

/-- A value from a window ties a target to that window exactly when it does not settle the
    reference. No earlier look is forgotten, and no missing reference is added.
    Source: Lightbend config v1.4.9 `HOCON.md:883-890` (a substitution is resolved once, with the
    result retained) and `HOCON.md:800-804` (an array or an object is not self-referential). -/
theorem value_read_counts_iff_not_settled (reads : WindowReads) (index : Std.Usize)
    (scope : ReadScope) :
    WindowReads.with_value_read reads index scope ⦃ r =>
      ∀ n : Nat,
        (GaveValue r n ↔ GaveValue reads n ∨ (¬ Settled scope index ∧ index.val < n)) ∧
          (GaveNothing r n ↔ GaveNothing reads n) ⦄ := by
  obtain ⟨r, hr, hspec⟩ := spec_result (read_counts_as_value_or_missing reads index true)
  have hsettles : ∃ b, ReadScope.settles scope index = ok b := by
    unfold ReadScope.settles
    cases scope.settled_from <;> simp
  obtain ⟨b, hb⟩ := hsettles
  cases b with
  | true => simp [WindowReads.with_value_read, Settled, hb]
  | false =>
    simp [WindowReads.with_value_read, Settled, hb, hr] at hspec ⊢
    exact hspec

/-- A target looked into exactly the windows that it or a target inside it looked into, except for
    the values that settle its reference to the inner target.
    Source: Lightbend config v1.4.9 `HOCON.md:843-853` and `HOCON.md:883-890`. -/
theorem merged_reads_are_the_unsettled_reads_of_both (reads inner : WindowReads)
    (scope : ReadScope) :
    WindowReads.merged reads inner scope ⦃ r =>
      ∀ n : Nat,
        (GaveValue r n ↔ GaveValue reads n ∨
          ∃ i ∈ inner.value, ¬ Settled scope i ∧ i.val < n) ∧
          (GaveNothing r n ↔ GaveNothing reads n ∨ GaveNothing inner n) ⦄ := by
  obtain ⟨m, hm, hmspec⟩ := spec_result (lowest_spec reads.missing inner.missing)
  cases hvalue : inner.value with
  | none =>
    simp [WindowReads.merged, hm, hvalue, GaveValue, GaveNothing] at hmspec ⊢
    exact hmspec
  | some index =>
    obtain ⟨v, hv, hvspec⟩ := spec_result (value_read_counts_iff_not_settled reads index scope)
    simp [WindowReads.merged, hm, hv, hvalue, GaveValue, GaveNothing] at hvspec hmspec ⊢
    exact fun n => ⟨(hvspec n).1, hmspec n⟩

private theorem found_value_in_spec (reads : WindowReads) (open_windows : Std.Usize) :
    WindowReads.found_value_in reads open_windows ⦃ r =>
      r = true ↔ GaveValue reads open_windows.val ⦄ := by
  cases h : reads.value <;>
    simp [WindowReads.found_value_in, WindowReads.is_within, GaveValue, h]

private theorem found_nothing_in_spec (reads : WindowReads) (open_windows : Std.Usize) :
    WindowReads.found_nothing_in reads open_windows ⦃ r =>
      r = true ↔ GaveNothing reads open_windows.val ⦄ := by
  cases h : reads.missing <;>
    simp [WindowReads.found_nothing_in, WindowReads.is_within, GaveNothing, h]

/-- The result of a target holds everywhere if and only if it is whole, no window around the target
    gave it a value, and the target is not the missing link of a cycle. It is the missing link when it has no
    value because a cycle was broken or because a window around it had none.
    Source: Lightbend config v1.4.9 `HOCON.md:847-848` (a substitution has the final value of its
    path) and `HOCON.md:849-853` (looking back, and the missing link). -/
theorem retained_iff_own_windows_and_no_missing_link (is_whole is_missing cycle_broken : Bool)
    (reads : WindowReads) (open_windows : Std.Usize) :
    TargetRetention.decide is_whole is_missing cycle_broken reads open_windows ⦃ r =>
      r = .Retained ↔
        is_whole = true ∧ ¬ GaveValue reads open_windows.val ∧
          ¬ (is_missing = true ∧
            (cycle_broken = true ∨ GaveNothing reads open_windows.val)) ⦄ := by
  obtain ⟨v, hv, hvspec⟩ := spec_result (found_value_in_spec reads open_windows)
  obtain ⟨m, hm, hmspec⟩ := spec_result (found_nothing_in_spec reads open_windows)
  cases is_whole <;> cases v <;> cases m <;> cases is_missing <;> cases cycle_broken <;>
    simp_all [TargetRetention.decide]

/-- A target that has a value is treated the same whether or not a cycle was broken on the way.
    Source: Lightbend config v1.4.9 `HOCON.md:847-848`. -/
theorem broken_cycle_does_not_discard_a_value (is_whole cycle_broken : Bool)
    (reads : WindowReads) (open_windows : Std.Usize) :
    TargetRetention.decide is_whole false cycle_broken reads open_windows =
      TargetRetention.decide is_whole false false reads open_windows := by
  cases is_whole <;> cases cycle_broken <;> simp [TargetRetention.decide]

/-- The fields of a target are retained one by one exactly when nothing can show another value of
    them: no window is open, and no value above hides a part of the target.
    Source: Lightbend config v1.4.9 `HOCON.md:847-848` (a substitution has the final value of its
    path) and `HOCON.md:784-806` (a later definition hides an earlier one). -/
theorem fields_retained_iff_no_window_and_no_mask (is_masked : Bool) (open_windows : Std.Usize) :
    TargetRetention.decide_fields is_masked open_windows ⦃ r =>
      r = .Retained ↔ is_masked = false ∧ ∀ window : Nat, ¬ window < open_windows.val ⦄ := by
  cases is_masked with
  | true => simp [TargetRetention.decide_fields]
  | false =>
    by_cases hopen : open_windows > 0#usize
    · have hpos : 0 < open_windows.val := by scalar_tac
      simp only [TargetRetention.decide_fields, hopen, Bool.false_eq_true, ↓reduceIte, WP.spec_ok]
      exact ⟨fun h => TargetRetention.noConfusion h, fun h => absurd hpos (h.2 0)⟩
    · have hzero : open_windows.val = 0 := by scalar_tac
      simp only [TargetRetention.decide_fields, hopen, Bool.false_eq_true, ↓reduceIte, WP.spec_ok]
      simp [hzero]

/-- The result of a layer is retained exactly when, apart from looks into windows, it would hold
    everywhere as the result of a target, whether or not it has a value. The windows are left out,
    because the result is dropped with the window that it was found in.
    Source: Lightbend config v1.4.9 `HOCON.md:794-800` (each occurrence is resolved once, with the
    result retained). -/
theorem layer_retained_iff_target_retained_without_looks (is_whole cycle_broken : Bool)
    (open_windows : Std.Usize) :
    LayerRetention.decide is_whole cycle_broken ⦃ r =>
      r = .Retained ↔ ∀ is_missing : Bool,
        (do let reads ← WindowReads.unread
            TargetRetention.decide is_whole is_missing cycle_broken reads open_windows) =
          ok .Retained ⦄ := by
  cases is_whole <;> cases cycle_broken <;>
    simp [LayerRetention.decide, TargetRetention.decide, WindowReads.unread,
      WindowReads.found_value_in, WindowReads.found_nothing_in, WindowReads.is_within]

/-- A retained result may depend on exactly the window that keeps it and the windows around that one.
    `holder` is the index of the window that keeps it, with `enclosing` open windows inside it. There is
    none for a result that was found while no window was open.
    Source: Lightbend config v1.4.9 `HOCON.md:843-853` (only a self-reference looks back). -/
theorem retained_layer_reads_the_windows_around_it (open_windows enclosing : Std.Usize) :
    LayerRetention.windows_read open_windows enclosing ⦃ r =>
      ∀ window : Nat, window < r.val ↔
        ∃ holder : Nat, holder + enclosing.val + 1 = open_windows.val ∧ window ≤ holder ⦄ := by
  have hsub := usize_saturating_sub_val open_windows enclosing
  simp only [LayerRetention.windows_read, WP.spec_ok]
  intro window
  rw [hsub]
  constructor
  · intro h
    exact ⟨open_windows.val - enclosing.val - 1, by scalar_tac, by scalar_tac⟩
  · rintro ⟨holder, hholder, hle⟩
    scalar_tac

/-- Whether a reference to `path` may look back in the window of the field `window`. It may when it
    names the field itself, or, as a direct part of the definition there, a path inside the field.
    Source: Lightbend config v1.4.9 `HOCON.md:745-748` and `HOCON.md:849-853`. -/
def LooksBack {α : Type} (window : List α) (is_direct : Bool) (path : List α) : Prop :=
  path = window ∨ (window <+: path ∧ is_direct = true)

/-- A window matters to the reading of a path if and only if a reference to that path, or to one
    below it, may look back in the window. Everywhere else a substitution has the final value of its
    path, so a completed value holds inside the window as well.
    Source: Lightbend config v1.4.9 `HOCON.md:847-848`. -/
theorem relevant_iff_a_read_path_looks_back {α : Type} [DecidableEq α] (window read : List α)
    (is_direct : Bool) :
    WindowRelevance.decide (decide (read <+: window)) (decide (window <+: read)) is_direct ⦃ r =>
      r = .Relevant ↔ ∃ path, read <+: path ∧ LooksBack window is_direct path ⦄ := by
  have hiff : (∃ path, read <+: path ∧ LooksBack window is_direct path) ↔
      read <+: window ∨ (window <+: read ∧ is_direct = true) := by
    constructor
    · rintro ⟨path, hread, rfl | ⟨hwindow, hdirect⟩⟩
      · exact Or.inl hread
      · exact (List.prefix_or_prefix_of_prefix hread hwindow).imp_right (fun h => ⟨h, hdirect⟩)
    · rintro (h | ⟨h, hdirect⟩)
      · exact ⟨window, h, Or.inl rfl⟩
      · exact ⟨read, List.prefix_rfl, Or.inr ⟨h, hdirect⟩⟩
  rw [hiff]
  by_cases hbelow : read <+: window <;> by_cases habove : window <+: read <;>
    cases is_direct <;> simp [WindowRelevance.decide, hbelow, habove]

end fraktor_config_domain
