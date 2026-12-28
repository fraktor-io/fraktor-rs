-- SPDX-License-Identifier: Apache-2.0
import ConfigPath.Funs

/-! Formal proofs for `fraktor-config-kernel-domain` (`CharClass`, `PathExpr`, `NestingBudget`, #1004). -/

open Aeneas Aeneas.Std Result

namespace fraktor_config_kernel_domain
open text.budget_error text.char_class text.nesting_budget text.path_error text.path_expr
  text.segment_span

/-- Every Unicode scalar code point is classified into a `CharClass` without error. -/
theorem char_class_total (cp : Std.U32) : ∃ c : CharClass, CharClass.classify cp = ok c := by
  unfold CharClass.classify; split <;> exact ⟨_, rfl⟩
/-- HOCON whitespace and forbidden-in-unquoted classes are strictly disjoint. -/
theorem char_class_disjoint (c : CharClass) :
    ¬ (CharClass.is_hocon_whitespace c = ok true ∧ CharClass.is_forbidden_in_unquoted c = ok true) := by
  cases c <;> simp [CharClass.is_hocon_whitespace, CharClass.is_forbidden_in_unquoted]
/-- A code point classified as `ForbiddenInUnquoted` is never allowed in unquoted text. -/
theorem forbidden_never_unquoted (cp : Std.U32) (hf : CharClass.classify cp = ok .ForbiddenInUnquoted) :
    (do let c ← CharClass.classify cp; CharClass.can_appear_in_unquoted c) = ok false := by
  rw [hf, bind_ok]; rfl
/-- Counts ASCII `.` (`0x2E` = 46) bytes in a byte list. -/
def dotCount : List Std.U8 → Nat
  | [] => 0
  | b :: rest => (if b = 46#u8 then 1 else 0) + dotCount rest
private theorem dotCount_drop_step (xs : List Std.U8) (i : Nat) (h : i < xs.length) :
    dotCount (xs.drop i) = (if xs[i]'h = 46#u8 then 1 else 0) + dotCount (xs.drop (i + 1)) := by
  rw [List.drop_eq_getElem_cons h]; rfl
private theorem dotCount_drop_mono (xs : List Std.U8) :
    ∀ {i j : Nat}, i ≤ j → dotCount (xs.drop j) ≤ dotCount (xs.drop i) := by
  intro i j hij; induction hij with
  | refl => exact Nat.le_refl _
  | @step m _ ih =>
    by_cases hm : m < xs.length
    · rw [dotCount_drop_step xs m hm] at ih; exact Nat.le_trans (Nat.le_add_left _ _) ih
    · rw [List.drop_eq_nil_of_le (by scalar_tac)]; exact Nat.zero_le _

private def NextLoopPost (input : Slice Std.U8) (i : Std.Usize) (res : Std.Usize × Std.U8) : Prop :=
  i.val ≤ res.1.val ∧ res.1.val ≤ input.val.length ∧
  (res.1.val < input.val.length →
    ∃ hlt : res.1.val < input.val.length, input.val[res.1.val]'hlt = 46#u8)

private theorem is_closed_mode_total (mode : Std.U8) :
    ∃ b : Bool, PathExpr.is_closed_mode mode = ok b := by
  unfold PathExpr.is_closed_mode
  split
  · exact ⟨true, rfl⟩
  · split <;> exact ⟨_, rfl⟩

private theorem step_mode_total (mode b : Std.U8) :
    ∃ m : Std.U8, PathExpr.step_mode mode b = ok m := by
  unfold PathExpr.step_mode
  split
  · unfold PathExpr.step_quote; split <;> exact ⟨_, rfl⟩
  · unfold PathExpr.step_non_quote
    split <;> first | (split <;> exact ⟨_, rfl⟩) | exact ⟨_, rfl⟩

private theorem next_segment_loop_spec (input : Slice Std.U8) :
    ∀ (k : Nat) (i : Std.Usize) (mode : Std.U8),
      i.val + k = input.val.length →
      PathExpr.next_segment_loop input i mode ⦃ res => NextLoopPost input i res ⦄ := by
  intro k; induction k with
  | zero =>
    intro i mode hi; rw [PathExpr.next_segment_loop]
    have hnot : ¬ (i < Slice.len input) := by scalar_tac
    simp only [hnot, ↓reduceIte, WP.spec_ok, NextLoopPost]
    exact ⟨by scalar_tac, by scalar_tac, fun _ => by exfalso; scalar_tac⟩
  | succ k ih =>
    intro i mode hi; rw [PathExpr.next_segment_loop]
    have hlt : i < Slice.len input := by scalar_tac
    have hlt_nat : i.val < input.val.length := by scalar_tac
    have hidx : Slice.index_usize input i = ok (input.val[i.val]'hlt_nat) := by
      simp [Slice.index_usize, hlt_nat]
    simp only [hlt, ↓reduceIte, hidx, bind_ok]
    have hadv (b : Std.U8) :
        (do let mode1 ← PathExpr.step_mode mode b
            let i2 ← i + 1#usize
            PathExpr.next_segment_loop input i2 mode1) ⦃ res =>
          NextLoopPost input i res ⦄ := by
      obtain ⟨ m1, hm1 ⟩ := step_mode_total mode b
      rw [hm1, bind_ok]
      step as ⟨ i2, hi2 ⟩
      refine WP.spec_mono (ih i2 m1 (by scalar_tac)) ?_
      intro res hres; have hres1 := hres.1; exact ⟨by scalar_tac, hres.2.1, hres.2.2⟩
    by_cases hd : input.val[i.val]'hlt_nat = 46#u8
    · simp only [hd, ↓reduceIte]
      obtain ⟨ b1, hb1 ⟩ := is_closed_mode_total mode
      rw [hb1, bind_ok]
      cases b1 with
      | false =>
        simp only [Bool.false_eq_true, ↓reduceIte]
        exact hadv 46#u8
      | true =>
        simp only [↓reduceIte, WP.spec_ok, NextLoopPost]
        exact ⟨by scalar_tac, by scalar_tac, fun _ => ⟨hlt_nat, hd⟩⟩
    · simp only [hd, ↓reduceIte]
      exact hadv (input.val[i.val]'hlt_nat)

private theorem next_segment_spec (input : Slice Std.U8) (start : Std.Usize) :
    PathExpr.next_segment input start ⦃ r => match r with
      | .Ok span => span.start = start ∧ start.val < span.«end».val ∧
          span.«end».val ≤ input.val.length ∧
          (span.«end».val < input.val.length →
            ∃ hlt : span.«end».val < input.val.length, input.val[span.«end».val]'hlt = 46#u8)
      | .Err _ => True ⦄ := by
  unfold PathExpr.next_segment
  by_cases hge : start >= Slice.len input
  · simp only [hge, ↓reduceIte, WP.spec_ok]
  · simp only [hge, ↓reduceIte]
    have hlt : start.val < input.val.length := by scalar_tac
    refine WP.spec_bind
      (next_segment_loop_spec input (input.val.length - start.val) start PathExpr.MODE_UNQUOTED (by scalar_tac)) ?_
    intro ⟨ i1, mode ⟩ hres
    refine WP.spec_bind (show PathExpr.is_closed_mode mode ⦃ _ => True ⦄ from by
      obtain ⟨ b, hb ⟩ := is_closed_mode_total mode
      simp only [hb, WP.spec_ok]) ?_
    intro b _
    cases b with
    | false => simp only [Bool.false_eq_true, ↓reduceIte, WP.spec_ok]
    | true =>
      simp only [↓reduceIte]
      by_cases heq : i1 = start
      · simp only [heq, ↓reduceIte, WP.spec_ok]
      · simp only [heq, ↓reduceIte]; unfold SegmentSpan.new; simp only [bind_ok, WP.spec_ok]
        have hres1 := hres.1
        exact ⟨trivial, by scalar_tac, hres.2.1, hres.2.2⟩

private def SpansOrdered (s : Slice SegmentSpan) (n : Nat) : Prop :=
  ∀ j1 j2 (_ : j1 < j2) (_ : j2 < n) (hb1 : j1 < s.val.length) (hb2 : j2 < s.val.length),
    (s.val[j1]'hb1).«end».val < (s.val[j2]'hb2).start.val

private def SpansWithin (s : Slice SegmentSpan) (n bound : Nat) : Prop :=
  ∀ j (_ : j < n) (hb : j < s.val.length),
    (s.val[j]'hb).start.val < (s.val[j]'hb).«end».val ∧ (s.val[j]'hb).«end».val ≤ bound

private def ScanInv (input : Slice Std.U8) (out : Slice SegmentSpan)
    (limit pos count : Std.Usize) : Prop :=
  pos.val < input.val.length ∧ count.val ≤ limit.val ∧
  limit.val ≤ out.val.length ∧ limit.val ≤ PathExpr.MAX_DEPTH.val ∧
  count.val + dotCount (input.val.drop pos.val) ≤ dotCount input.val ∧
  (∀ j (_ : j < count.val) (hb : j < out.val.length),
    (out.val[j]'hb).start.val < (out.val[j]'hb).«end».val ∧ (out.val[j]'hb).«end».val < pos.val) ∧
  SpansOrdered out count.val

private def ScanPost (input : Slice Std.U8) (origLen : Nat)
    (res : (core.result.Result Std.Usize PathError) × Slice SegmentSpan) : Prop :=
  match res.1 with
  | .Ok n => n.val ≤ PathExpr.MAX_DEPTH.val ∧ n.val ≤ res.2.val.length ∧
      res.2.val.length = origLen ∧ n.val ≤ dotCount input.val + 1 ∧
      SpansWithin res.2 n.val input.val.length ∧ SpansOrdered res.2 n.val
  | .Err _ => True

private theorem scan_loop_spec (input : Slice Std.U8) :
    ∀ (k : Nat) (pos : Std.Usize) (out : Slice SegmentSpan) (limit count : Std.Usize),
      input.val.length - pos.val ≤ k → ScanInv input out limit pos count →
      PathExpr.scan_loop pos input out limit count ⦃ res => ScanPost input out.val.length res ⦄ := by
  intro k; induction k with
  | zero => intro pos _ _ _ _ hinv; exfalso; have := hinv.1; scalar_tac
  | succ k ih =>
    intro pos out limit count hk hinv; rw [PathExpr.scan_loop]
    refine WP.spec_bind (next_segment_spec input pos) ?_
    intro r hr; cases r with
    | Err _ => simp only [WP.spec_ok, ScanPost]
    | Ok span =>
      rcases hr with ⟨ hstart, hlt_span, hend_le, hdot_at_end ⟩
      by_cases hfull : count >= limit
      · simp only [hfull, ↓reduceIte, WP.spec_ok, ScanPost]
      · simp only [hfull, ↓reduceIte]
        have hcount_lt_out : count.val < out.length := by have := hinv.2.2.1; scalar_tac
        refine WP.spec_bind (Slice.index_mut_usize_spec out count hcount_lt_out) ?_
        intro ⟨ _, back ⟩ hpair; have hback : back = Slice.set out count := hpair.2
        step as ⟨ count1, hcount1 ⟩; unfold SegmentSpan.impl.end; simp only [bind_ok]
        have hlen_set : (out.set count span).val.length = out.val.length := by simp [Slice.set_val_eq]
        have hwithin_new : SpansWithin (out.set count span) count1.val span.«end».val := by
          intro j hj hb; have hb_old : j < out.val.length := by simpa [hlen_set] using hb
          simp only [Slice.set_val_eq]
          by_cases hjeq : j = count.val
          · subst hjeq; rw [List.getElem_set_self]; exact ⟨by rw [hstart]; exact hlt_span, Nat.le_refl _⟩
          · rw [List.getElem_set_ne (Ne.symm hjeq)]
            have hprev := hinv.2.2.2.2.2.1 j (by scalar_tac) hb_old; exact ⟨hprev.1, by scalar_tac⟩
        have hordered_new : SpansOrdered (out.set count span) count1.val := by
          intro j1 j2 h12 h2 hb1 hb2
          have hb1_old : j1 < out.val.length := by simpa [hlen_set] using hb1
          have hb2_old : j2 < out.val.length := by simpa [hlen_set] using hb2
          simp only [Slice.set_val_eq]
          by_cases hj2 : j2 = count.val
          · subst hj2; rw [List.getElem_set_ne (by scalar_tac), List.getElem_set_self, hstart]
            exact (hinv.2.2.2.2.2.1 j1 h12 hb1_old).2
          · rw [List.getElem_set_ne (by scalar_tac), List.getElem_set_ne (Ne.symm hj2)]
            exact hinv.2.2.2.2.2.2 j1 j2 h12 (by scalar_tac) hb1_old hb2_old
        by_cases hend_ge : span.«end» >= Slice.len input
        · simp only [hend_ge, ↓reduceIte, hback, WP.spec_ok, ScanPost]
          exact ⟨by have := hinv.2.2.2.1; scalar_tac, by rw [hlen_set]; have := hinv.2.2.1; scalar_tac,
            hlen_set, by have := hinv.2.2.2.2.1; scalar_tac,
            fun j hj hb => let hw := hwithin_new j hj hb; ⟨hw.1, Nat.le_trans hw.2 hend_le⟩, hordered_new⟩
        · simp only [hend_ge, ↓reduceIte]; step as ⟨ pos1, hpos1 ⟩
          by_cases hpos1_ge : pos1 >= Slice.len input
          · simp only [hpos1_ge, ↓reduceIte, WP.spec_ok, ScanPost]
          · simp only [hpos1_ge, ↓reduceIte, hback]
            have hend_lt : span.«end».val < input.val.length := by scalar_tac
            obtain ⟨ _, hdot ⟩ := hdot_at_end hend_lt
            have hdot_step := dotCount_drop_step input.val span.«end».val hend_lt
            simp only [hdot, ↓reduceIte] at hdot_step
            have hdot_mono := dotCount_drop_mono input.val (Nat.le_of_lt hlt_span)
            have hdot_inv : count1.val + dotCount (input.val.drop pos1.val) ≤ dotCount input.val := by
              have hpos1_eq : pos1.val = span.«end».val + 1 := by scalar_tac
              rw [hpos1_eq]; have := hinv.2.2.2.2.1; scalar_tac
            have hinv' : ScanInv input (out.set count span) limit pos1 count1 :=
              ⟨by scalar_tac, by scalar_tac, by rw [hlen_set]; exact hinv.2.2.1, hinv.2.2.2.1,
               hdot_inv, fun j hj hb => let hw := hwithin_new j hj hb; ⟨hw.1, by scalar_tac⟩, hordered_new⟩
            refine WP.spec_mono (ih pos1 (out.set count span) limit count1 (by scalar_tac) hinv') ?_
            intro res hres; cases h1 : res.1 with
            | Err _ => simp [ScanPost, h1]
            | Ok _ => simp only [ScanPost, h1] at hres ⊢
                      exact ⟨hres.1, hres.2.1, hres.2.2.1.trans hlen_set, hres.2.2.2.1,
                             hres.2.2.2.2.1, hres.2.2.2.2.2⟩

private theorem scan_spec (input : Slice Std.U8) (out : Slice SegmentSpan) :
    PathExpr.scan input out ⦃ res => ScanPost input out.val.length res ⦄ := by
  unfold PathExpr.scan
  by_cases hempty : Slice.len input = 0#usize
  · simp only [hempty, ↓reduceIte, WP.spec_ok, ScanPost]
  · simp only [hempty, ↓reduceIte]
    have hinv_of (limit : Std.Usize) (hl1 : limit.val ≤ out.val.length)
        (hl2 : limit.val ≤ PathExpr.MAX_DEPTH.val) : ScanInv input out limit 0#usize 0#usize :=
      ⟨by scalar_tac, by scalar_tac, hl1, hl2, by simp,
       fun _ hj => by exfalso; scalar_tac, fun _ _ _ hj2 => by exfalso; scalar_tac⟩
    by_cases hlt : Slice.len out < PathExpr.MAX_DEPTH
    · simp only [hlt, ↓reduceIte, bind_ok]
      exact scan_loop_spec input input.val.length 0#usize out (Slice.len out) 0#usize
        (by scalar_tac) (hinv_of (Slice.len out) (by scalar_tac) (by scalar_tac))
    · simp only [hlt, ↓reduceIte, bind_ok]
      exact scan_loop_spec input input.val.length 0#usize out PathExpr.MAX_DEPTH 0#usize
        (by scalar_tac) (hinv_of PathExpr.MAX_DEPTH (by scalar_tac) (Nat.le_refl _))

/-- Returned segment spans are strictly ordered and disjoint (`out[j1].end < out[j2].start`). -/
theorem scan_spans_ordered (input : Slice Std.U8) (out : Slice SegmentSpan) :
    PathExpr.scan input out ⦃ res => match res.1 with | .Ok n => SpansOrdered res.2 n.val | .Err _ => True ⦄ := by
  refine WP.spec_mono (scan_spec input out) ?_; intro res hres; cases h1 : res.1 with
  | Err _ => trivial | Ok _ => simp only [ScanPost, h1] at hres; exact hres.2.2.2.2.2
/-- Every returned segment span is non-empty and lies within `[0, input.len]`. -/
theorem scan_spans_within_input (input : Slice Std.U8) (out : Slice SegmentSpan) :
    PathExpr.scan input out ⦃ res => match res.1 with | .Ok n => SpansWithin res.2 n.val input.val.length | .Err _ => True ⦄ := by
  refine WP.spec_mono (scan_spec input out) ?_; intro res hres; cases h1 : res.1 with
  | Err _ => trivial | Ok _ => simp only [ScanPost, h1] at hres; exact hres.2.2.2.2.1
/-- The number of emitted segments never exceeds the number of `.` bytes plus one. -/
theorem scan_segments_le_dots_succ (input : Slice Std.U8) (out : Slice SegmentSpan) :
    PathExpr.scan input out ⦃ res => match res.1 with | .Ok n => n.val ≤ dotCount input.val + 1 | .Err _ => True ⦄ := by
  refine WP.spec_mono (scan_spec input out) ?_; intro res hres; cases h1 : res.1 with
  | Err _ => trivial | Ok _ => simp only [ScanPost, h1] at hres; exact hres.2.2.2.1
/-- The number of emitted segments never exceeds `PathExpr::MAX_DEPTH` or `out.len()`. -/
theorem scan_segments_le_max_depth (input : Slice Std.U8) (out : Slice SegmentSpan) :
    PathExpr.scan input out ⦃ res => match res.1 with | .Ok n => n.val ≤ PathExpr.MAX_DEPTH.val ∧ n.val ≤ out.val.length | .Err _ => True ⦄ := by
  refine WP.spec_mono (scan_spec input out) ?_; intro res hres; cases h1 : res.1 with
  | Err _ => trivial | Ok _ => simp only [ScanPost, h1] at hres; exact ⟨hres.1, by rw [← hres.2.2.1]; exact hres.2.1⟩
/-- Empty input is rejected with `PathError::EmptySegment`. -/
theorem scan_rejects_empty_segment (input : Slice Std.U8) (out : Slice SegmentSpan)
    (hempty : input.val.length = 0) : PathExpr.scan input out = ok (.Err .EmptySegment, out) := by
  unfold PathExpr.scan
  have hlen : Slice.len input = 0#usize := by scalar_tac
  simp [hlen]
/-- A `.` byte inside double quotes (`mode = 1`) is never a separator. -/
theorem scan_quoted_dot_not_separator (input : Slice Std.U8) (i : Std.Usize)
    (hlt : i.val < input.val.length) (hdot : input.val[i.val]'hlt = 46#u8) :
    PathExpr.next_segment_loop input i 1#u8 =
      (do let i2 ← i + 1#usize; PathExpr.next_segment_loop input i2 1#u8) := by
  rw [PathExpr.next_segment_loop]; have hlt_u : i < Slice.len input := by scalar_tac
  have hidx : Slice.index_usize input i = ok 46#u8 := by simp [Slice.index_usize, hlt, hdot]
  have hclosed : PathExpr.is_closed_mode 1#u8 = ok false := by
    unfold PathExpr.is_closed_mode PathExpr.MODE_UNQUOTED PathExpr.MODE_OPEN_TWO
      PathExpr.MODE_TRIPLE_CLOSING
    rfl
  have hstep : PathExpr.step_mode 1#u8 46#u8 = ok 1#u8 := by
    unfold PathExpr.step_mode PathExpr.step_non_quote PathExpr.MODE_DOUBLE
    rfl
  simp [hlt_u, hidx, hclosed, hstep]
/-- A `.` byte inside a triple-quoted string (`mode ∈ {5, 6, 7}`) is never a separator. -/
theorem scan_triple_quoted_dot_not_separator (input : Slice Std.U8) (i : Std.Usize) (mode : Std.U8)
    (hmode : mode = 5#u8 ∨ mode = 6#u8 ∨ mode = 7#u8)
    (hlt : i.val < input.val.length) (hdot : input.val[i.val]'hlt = 46#u8) :
    PathExpr.next_segment_loop input i mode =
      (do let i2 ← i + 1#usize; PathExpr.next_segment_loop input i2 5#u8) := by
  rw [PathExpr.next_segment_loop]; have hlt_u : i < Slice.len input := by scalar_tac
  have hidx : Slice.index_usize input i = ok 46#u8 := by simp [Slice.index_usize, hlt, hdot]
  rcases hmode with rfl | rfl | rfl
  · have hclosed : PathExpr.is_closed_mode 5#u8 = ok false := by
      unfold PathExpr.is_closed_mode PathExpr.MODE_UNQUOTED PathExpr.MODE_OPEN_TWO
        PathExpr.MODE_TRIPLE_CLOSING
      rfl
    have hstep : PathExpr.step_mode 5#u8 46#u8 = ok 5#u8 := by
      unfold PathExpr.step_mode PathExpr.step_non_quote PathExpr.MODE_TRIPLE_ZERO
      rfl
    simp [hlt_u, hidx, hclosed, hstep]
  · have hclosed : PathExpr.is_closed_mode 6#u8 = ok false := by
      unfold PathExpr.is_closed_mode PathExpr.MODE_UNQUOTED PathExpr.MODE_OPEN_TWO
        PathExpr.MODE_TRIPLE_CLOSING
      rfl
    have hstep : PathExpr.step_mode 6#u8 46#u8 = ok 5#u8 := by
      unfold PathExpr.step_mode PathExpr.step_non_quote PathExpr.MODE_TRIPLE_ZERO
      rfl
    simp [hlt_u, hidx, hclosed, hstep]
  · have hclosed : PathExpr.is_closed_mode 7#u8 = ok false := by
      unfold PathExpr.is_closed_mode PathExpr.MODE_UNQUOTED PathExpr.MODE_OPEN_TWO
        PathExpr.MODE_TRIPLE_CLOSING
      rfl
    have hstep : PathExpr.step_mode 7#u8 46#u8 = ok 5#u8 := by
      unfold PathExpr.step_mode PathExpr.step_non_quote PathExpr.MODE_TRIPLE_ZERO
      rfl
    simp [hlt_u, hidx, hclosed, hstep]
/-- A backslash (`\`) inside a triple-quoted string (`mode ∈ {5, 6, 7}`) is literal and never escapes quotes. -/
theorem scan_triple_quoted_backslash_literal (mode : Std.U8)
    (hmode : mode = 5#u8 ∨ mode = 6#u8 ∨ mode = 7#u8) :
    PathExpr.step_mode mode 92#u8 = ok 5#u8 := by
  rcases hmode with rfl | rfl | rfl <;>
    (unfold PathExpr.step_mode PathExpr.step_non_quote PathExpr.MODE_TRIPLE_ZERO; rfl)
/-- Extra quotes beyond three in a triple-quoted closing run (`mode = 8`) stay closed and allow a following `.` to split. -/
theorem scan_triple_quoted_closing_run (input : Slice Std.U8) (i : Std.Usize)
    (hlt : i.val < input.val.length) (hdot : input.val[i.val]'hlt = 46#u8) :
    PathExpr.step_mode 8#u8 34#u8 = ok 8#u8 ∧
    PathExpr.next_segment_loop input i 8#u8 = ok (i, 8#u8) := by
  refine ⟨by unfold PathExpr.step_mode PathExpr.step_quote PathExpr.MODE_TRIPLE_CLOSING; rfl, ?_⟩
  rw [PathExpr.next_segment_loop]; have hlt_u : i < Slice.len input := by scalar_tac
  have hidx : Slice.index_usize input i = ok 46#u8 := by simp [Slice.index_usize, hlt, hdot]
  have hclosed : PathExpr.is_closed_mode 8#u8 = ok true := by
    unfold PathExpr.is_closed_mode PathExpr.MODE_UNQUOTED PathExpr.MODE_OPEN_TWO
      PathExpr.MODE_TRIPLE_CLOSING
    rfl
  simp [hlt_u, hidx, hclosed]
/-- Entering a nesting level never lets depth exceed `max_depth`. -/
theorem nesting_depth_le_max (b : NestingBudget) :
    NestingBudget.enter b ⦃ r => match r with | .Ok b' => b'.depth.val ≤ b'.max_depth.val | .Err _ => True ⦄ := by
  unfold NestingBudget.enter; by_cases hge : b.depth >= b.max_depth
  · simp only [hge, ↓reduceIte, WP.spec_ok]
  · simp only [hge, ↓reduceIte]; step as ⟨ i, hi ⟩; scalar_tac
/-- Entering and immediately leaving restores the exact `NestingBudget` state. -/
theorem nesting_enter_leave_id (b : NestingBudget) (hlt : b.depth.val < b.max_depth.val) :
    (do let r ← NestingBudget.enter b
        match r with | .Ok b' => NestingBudget.leave b' | .Err e => ok (.Err e)) ⦃ r => r = .Ok b ⦄ := by
  unfold NestingBudget.enter; have hge : ¬ (b.depth >= b.max_depth) := by scalar_tac
  simp only [hge, ↓reduceIte]; step as ⟨ i, hi ⟩
  unfold NestingBudget.leave; have hne : ¬ (i = 0#u32) := by scalar_tac
  simp only [hne, ↓reduceIte]; step as ⟨ j, hj ⟩
  have hjb : j = b.depth := by scalar_tac
  cases b
  simp_all
/-- Consuming bytes and tokens is monotone and never exceeds `max_bytes` or `max_tokens`. -/
theorem nesting_consume_monotone (b : NestingBudget) (added_bytes added_tokens : Std.U64) :
    NestingBudget.consume b added_bytes added_tokens ⦃ r => match r with
      | .Ok b' => b.bytes.val ≤ b'.bytes.val ∧ b'.bytes.val ≤ b'.max_bytes.val ∧
          b.tokens.val ≤ b'.tokens.val ∧ b'.tokens.val ≤ b'.max_tokens.val
      | .Err _ => True ⦄ := by
  unfold NestingBudget.consume; by_cases hb : b.bytes > b.max_bytes
  · simp only [hb, ↓reduceIte, WP.spec_ok]
  · simp only [hb, ↓reduceIte]; step as ⟨ i, hi ⟩; by_cases hab : added_bytes > i
    · simp only [hab, ↓reduceIte, WP.spec_ok]
    · simp only [hab, ↓reduceIte]; by_cases ht : b.tokens > b.max_tokens
      · simp only [ht, ↓reduceIte, WP.spec_ok]
      · simp only [ht, ↓reduceIte]; step as ⟨ i1, hi1 ⟩; by_cases hat : added_tokens > i1
        · simp only [hat, ↓reduceIte, WP.spec_ok]
        · simp only [hat, ↓reduceIte]; step as ⟨ i2, hi2 ⟩; step as ⟨ i3, hi3 ⟩
          exact ⟨by scalar_tac, by scalar_tac, by scalar_tac, by scalar_tac⟩
/-- Exhausted depth returns `Err DepthExceeded` rather than incrementing past `max_depth`. -/
theorem nesting_exhaust_err (b : NestingBudget) (h : b.depth >= b.max_depth) :
    NestingBudget.enter b = ok (.Err .DepthExceeded) := by unfold NestingBudget.enter; simp [h]

end fraktor_config_kernel_domain
