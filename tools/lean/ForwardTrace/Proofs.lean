-- SPDX-License-Identifier: Apache-2.0
import ForwardTrace.Funs

/-!
The trace rules of `specs/forward/` (#1001, #1002, #1774). Target `ForwardTrace` extracts the
decisions over facts (`observe_status`, `check_status`, `check_ref`, `check_links`), the byte
classes of the reference parts (`anchor_byte`, `suite_start`, `ident_start`, `ident_continue`,
`resource_byte`), and the reference scans (`scan_anchor`, `name`, `scan_resource_path`,
`scan_ref_form`). The remaining text-to-fact functions (`parse_status` and the `@`-split in
`upstream_ref`) are covered by `tools/xtask/tests/forward_trace_domain.rs` with negative controls.
-/

open Aeneas Aeneas.Std Result
namespace forward_trace_domain
open status status_word status_tags status_verdict ref_form ref_verdict presence link_verdict

/-- Observing the first status tag records its word. -/
theorem observe_status_first (w : StatusWord) :
    observe_status .Missing w = ok (.One w) := rfl

/-- Observing a second status tag moves the scenario to `Several`. -/
theorem observe_status_second (w1 w2 : StatusWord) :
    observe_status (.One w1) w2 = ok .Several := rfl

/-- `Several` stays `Several` on any further status tag. -/
theorem observe_status_sticky (w : StatusWord) :
    observe_status .Several w = ok .Several := rfl

/-- A scenario is accepted exactly when it carries one status tag naming `forward-draft` or
`reviewed`, and it keeps the status it names. -/
theorem status_closed_set (t : StatusTags) (s : Status) :
    check_status t = ok (.Accepted s) ↔
      (t = .One .ForwardDraft ∧ s = .ForwardDraft) ∨ (t = .One .Reviewed ∧ s = .Reviewed) := by
  cases t with
  | Missing => cases s <;> simp [check_status]
  | One w => cases w <;> cases s <;> simp [check_status]
  | Several => cases s <;> simp [check_status]

/-- `reverse-draft`, the opening status of `specs/requirements/`, is named, not accepted. -/
theorem reverse_draft_rejected : check_status (.One .ReverseDraft) = ok .ReverseDraft := rfl

/-- A reference is well formed exactly when it is pinned to the upstream tag and takes one of the
documented forms with every part well formed. -/
theorem upstream_ref_well_formed (f : RefForm) (pinned : Bool) :
    check_ref f pinned = ok .WellFormed ↔
      pinned = true ∧ (f = .Hocon true ∨ f = .Readme true ∨ f = .Suite true true ∨ f = .Resource true) := by
  cases f with
  | Hocon anchor => cases anchor <;> cases pinned <;> simp [check_ref]
  | Readme anchor => cases anchor <;> cases pinned <;> simp [check_ref]
  | Suite suite c => cases suite <;> cases c <;> cases pinned <;> simp [check_ref]
  | Resource path => cases path <;> cases pinned <;> simp [check_ref]
  | Unknown => cases pinned <;> simp [check_ref]

/-- Text in neither form, a line-numbered path among it, is rejected whatever its tag. -/
theorem unknown_form_rejected (pinned : Bool) : check_ref .Unknown pinned = ok .UnknownForm := by
  cases pinned <;> rfl

/-- `#` (35), `.` (46), `/` (47), `:` (58), and `@` (64) never occur in an anchor, so an anchor
carries no directory, line number, or second tag. -/
theorem anchor_excludes_delimiters :
    anchor_byte 35#u8 = ok false ∧ anchor_byte 46#u8 = ok false ∧ anchor_byte 47#u8 = ok false ∧
      anchor_byte 58#u8 = ok false ∧ anchor_byte 64#u8 = ok false := by
  exact ⟨rfl, rfl, rfl, rfl, rfl⟩

/-- The same delimiters are not `ident_continue` bytes, so none of them can follow the first byte of
a suite or case name. `ident_continue` calls `ident_start`,
which calls `suite_start`, and `rfl` cannot evaluate through the bind of the irreducible `Result`, so
each bind is stepped with `bind_tc_ok`. -/
theorem name_excludes_delimiters :
    ident_continue 35#u8 = ok false ∧ ident_continue 46#u8 = ok false ∧ ident_continue 47#u8 = ok false ∧
      ident_continue 58#u8 = ok false ∧ ident_continue 64#u8 = ok false := by
  have known (x : Result Bool) (v : Bool) (f : Bool → Result Bool) (r : Result Bool)
      (hx : x = ok v) (hf : f v = r) : (do let y ← x; f y) = r := by
    rw [hx]
    exact (bind_tc_ok v f).trans hf
  refine ⟨?_, ?_, ?_, ?_, ?_⟩
  all_goals
    unfold ident_continue ident_start
    apply known _ false
    · apply known _ false
      · rfl
      · rfl
    · rfl

/-- `#` (35), `/` (47), `:` (58), and `@` (64) are not `resource_byte` bytes, so a resource path
segment carries no anchor, path separator, line number, or second tag. -/
theorem resource_excludes_delimiters :
    resource_byte 35#u8 = ok false ∧ resource_byte 47#u8 = ok false ∧
      resource_byte 58#u8 = ok false ∧ resource_byte 64#u8 = ok false := by
  obtain ⟨h35, _, h47, h58, h64⟩ := name_excludes_delimiters
  have known (x : Result Bool) (v : Bool) (f : Bool → Result Bool) (r : Result Bool)
      (hx : x = ok v) (hf : f v = r) : (do let y ← x; f y) = r := by
    rw [hx]
    exact (bind_tc_ok v f).trans hf
  refine ⟨?_, ?_, ?_, ?_⟩
  · unfold resource_byte; exact known _ false _ _ h35 rfl
  · unfold resource_byte; exact known _ false _ _ h47 rfl
  · unfold resource_byte; exact known _ false _ _ h58 rfl
  · unfold resource_byte; exact known _ false _ _ h64 rfl

/-- The scenario links are total: a scenario is linked exactly when `scenarios.feature` and
`links.yaml` both name it and its entry has Quint runs or an excluded reason. -/
theorem scenario_links_total (p : Presence) (quint : Bool) :
    check_links p quint = ok .Linked ↔ p = .Both ∧ quint = true := by
  cases p <;> cases quint <;> simp [check_links]

/-- A scenario without a links entry is rejected whatever else holds. -/
theorem unlinked_scenario_rejected (quint : Bool) : check_links .Feature quint = ok .Unlinked := by
  cases quint <;> rfl

/-- A links entry without a scenario is rejected whatever else holds. -/
theorem orphan_link_rejected (quint : Bool) : check_links .Links quint = ok .Orphan := by
  cases quint <;> rfl

/-- A byte is none of the four structural delimiters `#` (35), `/` (47), `:` (58), or `@` (64). -/
def notDelimiter (b : Std.U8) : Prop :=
  b ≠ 35#u8 ∧ b ≠ 47#u8 ∧ b ≠ 58#u8 ∧ b ≠ 64#u8

private theorem anchor_byte_total (b : Std.U8) : ∃ v, anchor_byte b = ok v := by
  unfold anchor_byte
  split_ifs <;> exact ⟨_, rfl⟩

private theorem suite_start_total (b : Std.U8) : ∃ v, suite_start b = ok v := by
  unfold suite_start
  split_ifs <;> exact ⟨_, rfl⟩

private theorem ident_start_total (b : Std.U8) : ∃ v, ident_start b = ok v := by
  unfold ident_start
  obtain ⟨v, hv⟩ := suite_start_total b
  simp only [hv, bind_ok]
  cases v
  · simp only [Bool.false_eq_true, ↓reduceIte]
    split_ifs <;> exact ⟨_, rfl⟩
  · simp only [↓reduceIte]
    exact ⟨true, rfl⟩

private theorem ident_continue_total (b : Std.U8) : ∃ v, ident_continue b = ok v := by
  unfold ident_continue
  obtain ⟨v, hv⟩ := ident_start_total b
  simp only [hv, bind_ok]
  cases v
  · simp only [Bool.false_eq_true, ↓reduceIte]
    split_ifs <;> exact ⟨_, rfl⟩
  · simp only [↓reduceIte]
    exact ⟨true, rfl⟩

private theorem resource_byte_total (b : Std.U8) : ∃ v, resource_byte b = ok v := by
  unfold resource_byte
  obtain ⟨v, hv⟩ := ident_continue_total b
  simp only [hv, bind_ok]
  cases v
  · simp only [Bool.false_eq_true, ↓reduceIte]
    split_ifs <;> exact ⟨_, rfl⟩
  · simp only [↓reduceIte]
    exact ⟨true, rfl⟩

private theorem suite_start_implies_ident_start (b : Std.U8) (h : suite_start b = ok true) :
    ident_start b = ok true := by
  unfold ident_start
  simp only [h, bind_ok, ↓reduceIte]

private theorem ident_start_implies_ident_continue (b : Std.U8) (h : ident_start b = ok true) :
    ident_continue b = ok true := by
  unfold ident_continue
  simp only [h, bind_ok, ↓reduceIte]

private theorem anchor_byte_not_delimiter (b : Std.U8) (h : anchor_byte b = ok true) :
    notDelimiter b := by
  have ⟨h35, _, h47, h58, h64⟩ := anchor_excludes_delimiters
  refine ⟨?_, ?_, ?_, ?_⟩
  · intro heq; subst heq; rw [h35] at h; simp at h
  · intro heq; subst heq; rw [h47] at h; simp at h
  · intro heq; subst heq; rw [h58] at h; simp at h
  · intro heq; subst heq; rw [h64] at h; simp at h

private theorem ident_continue_not_delimiter (b : Std.U8) (h : ident_continue b = ok true) :
    notDelimiter b := by
  have ⟨h35, _, h47, h58, h64⟩ := name_excludes_delimiters
  refine ⟨?_, ?_, ?_, ?_⟩
  · intro heq; subst heq; rw [h35] at h; simp at h
  · intro heq; subst heq; rw [h47] at h; simp at h
  · intro heq; subst heq; rw [h58] at h; simp at h
  · intro heq; subst heq; rw [h64] at h; simp at h

private theorem resource_byte_not_delimiter (b : Std.U8) (h : resource_byte b = ok true) :
    notDelimiter b := by
  have ⟨h35, h47, h58, h64⟩ := resource_excludes_delimiters
  refine ⟨?_, ?_, ?_, ?_⟩
  · intro heq; subst heq; rw [h35] at h; simp at h
  · intro heq; subst heq; rw [h47] at h; simp at h
  · intro heq; subst heq; rw [h58] at h; simp at h
  · intro heq; subst heq; rw [h64] at h; simp at h

private theorem scan_anchor_loop_spec (bytes : Slice Std.U8) (hi : Std.Usize)
    (hle : hi.val ≤ bytes.length) :
    ∀ (n : Nat) (i : Std.Usize), hi.val - i.val = n →
      scan_anchor_loop bytes hi i ⦃ r =>
        r = true ↔ ∀ j, i.val ≤ j → j < hi.val → (h : j < bytes.length) →
          anchor_byte bytes.val[j] = ok true ⦄ := by
  intro n
  induction n with
  | zero =>
    intro i hn
    rw [scan_anchor_loop]
    have hnot : ¬ (i < hi) := by scalar_tac
    simp only [hnot, ↓reduceIte, WP.spec_ok]
    exact ⟨fun _ j hj hlt _ => by scalar_tac, fun _ => trivial⟩
  | succ k ih =>
    intro i hn
    rw [scan_anchor_loop]
    have hlt : i < hi := by scalar_tac
    simp only [hlt, ↓reduceIte]
    step as ⟨ x, hx ⟩
    obtain ⟨ b, hb ⟩ := anchor_byte_total x
    simp only [hb, bind_ok]
    cases b with
    | true =>
      simp only [↓reduceIte]
      step as ⟨ i1, hi1 ⟩
      refine WP.spec_mono (ih i1 (by scalar_tac)) ?_
      intro r hr
      rw [hr]
      constructor
      · intro rest j hji hjl hjb
        rcases Nat.lt_or_ge i.val j with hgt | hge
        · exact rest j (by scalar_tac) hjl hjb
        · have hji' : j = i.val := Nat.le_antisymm hge hji
          subst hji'
          rw [← hx]
          exact hb
      · intro hall j hji hjl hjb
        exact hall j (by scalar_tac) hjl hjb
    | false =>
      simp only [Bool.false_eq_true, ↓reduceIte, WP.spec_ok, false_iff]
      intro hall
      have hi_ok := hall i.val (le_refl _) (by scalar_tac) (by scalar_tac)
      rw [← hx, hb] at hi_ok
      simp at hi_ok

/-- `scan_anchor` accepts `[start, hi)` of `bytes` exactly when the range is non-empty, within
bounds, and every byte in the range is in `anchor_byte`. -/
theorem scan_anchor_spec (bytes : Slice Std.U8) (start hi : Std.Usize) :
    scan_anchor bytes start hi ⦃ r =>
      r = true ↔
        hi.val ≤ bytes.length ∧ start.val < hi.val ∧
        ∀ j, start.val ≤ j → j < hi.val → (h : j < bytes.length) →
          anchor_byte bytes.val[j] = ok true ⦄ := by
  unfold scan_anchor
  dsimp only
  split
  · rename_i hgt
    simp only [WP.spec_ok, Bool.false_eq_true, false_iff]
    rintro ⟨hle, _, _⟩
    scalar_tac
  · rename_i hle
    have hle' : hi.val ≤ bytes.length := by scalar_tac
    split
    · rename_i hge
      simp only [WP.spec_ok, Bool.false_eq_true, false_iff]
      rintro ⟨_, hlt, _⟩
      scalar_tac
    · rename_i hlt
      have hlt' : start.val < hi.val := by scalar_tac
      refine WP.spec_mono (scan_anchor_loop_spec bytes hi hle' _ start rfl) ?_
      intro r hr
      rw [hr]
      exact ⟨fun hall => ⟨hle', hlt', hall⟩, fun ⟨_, _, hall⟩ => hall⟩

/-- When `scan_anchor` accepts a whole byte slice, the slice is non-empty, every byte is in
`anchor_byte`, and no delimiter `#`, `/`, `:`, or `@` occurs in it. -/
theorem scan_anchor_slice_accepted (bytes : Slice Std.U8)
    (h : scan_anchor bytes 0#usize (Slice.len bytes) = ok true) :
    0 < bytes.length ∧
    ∀ j, (hj : j < bytes.length) →
      anchor_byte bytes.val[j] = ok true ∧ notDelimiter bytes.val[j] := by
  have hspec := scan_anchor_spec bytes 0#usize (Slice.len bytes)
  rw [h, WP.spec_ok] at hspec
  obtain ⟨_, hpos, hall⟩ := hspec.mp rfl
  refine ⟨by scalar_tac, fun j hj => ?_⟩
  have hab := hall j (by scalar_tac) (by scalar_tac) hj
  exact ⟨hab, anchor_byte_not_delimiter _ hab⟩

private theorem name_loop_spec (bytes : Slice Std.U8) (hi : Std.Usize)
    (hle : hi.val ≤ bytes.length) :
    ∀ (n : Nat) (i : Std.Usize), hi.val - i.val = n →
      name_loop bytes hi i ⦃ r =>
        r = true ↔ ∀ j, i.val ≤ j → j < hi.val → (h : j < bytes.length) →
          ident_continue bytes.val[j] = ok true ⦄ := by
  intro n
  induction n with
  | zero =>
    intro i hn
    rw [name_loop]
    have hnot : ¬ (i < hi) := by scalar_tac
    simp only [hnot, ↓reduceIte, WP.spec_ok]
    exact ⟨fun _ j hj hlt _ => by scalar_tac, fun _ => trivial⟩
  | succ k ih =>
    intro i hn
    rw [name_loop]
    have hlt : i < hi := by scalar_tac
    simp only [hlt, ↓reduceIte]
    step as ⟨ x, hx ⟩
    obtain ⟨ b, hb ⟩ := ident_continue_total x
    simp only [hb, bind_ok]
    cases b with
    | true =>
      simp only [↓reduceIte]
      step as ⟨ i1, hi1 ⟩
      refine WP.spec_mono (ih i1 (by scalar_tac)) ?_
      intro r hr
      rw [hr]
      constructor
      · intro rest j hji hjl hjb
        rcases Nat.lt_or_ge i.val j with hgt | hge
        · exact rest j (by scalar_tac) hjl hjb
        · have hji' : j = i.val := Nat.le_antisymm hge hji
          subst hji'
          rw [← hx]
          exact hb
      · intro hall j hji hjl hjb
        exact hall j (by scalar_tac) hjl hjb
    | false =>
      simp only [Bool.false_eq_true, ↓reduceIte, WP.spec_ok, false_iff]
      intro hall
      have hi_ok := hall i.val (le_refl _) (by scalar_tac) (by scalar_tac)
      rw [← hx, hb] at hi_ok
      simp at hi_ok

/-- `name` accepts `[start, hi)` of `bytes` exactly when the range is non-empty, within bounds,
the first byte is in the start class (`suite_start` when `suite = true`, `ident_start` when
`suite = false`), and every byte in the range is in `ident_continue`. -/
theorem name_spec (bytes : Slice Std.U8) (start hi : Std.Usize) (suite : Bool) :
    «name» bytes start hi suite ⦃ r =>
      r = true ↔
        hi.val ≤ bytes.length ∧ start.val < hi.val ∧
        (∀ (h0 : start.val < bytes.length),
          if suite then suite_start bytes.val[start.val] = ok true
          else ident_start bytes.val[start.val] = ok true) ∧
        ∀ j, start.val ≤ j → j < hi.val → (h : j < bytes.length) →
          ident_continue bytes.val[j] = ok true ⦄ := by
  unfold «name»
  dsimp only
  split
  · rename_i hgt
    simp only [WP.spec_ok, Bool.false_eq_true, false_iff]
    rintro ⟨hle, _, _, _⟩
    scalar_tac
  · rename_i hle
    have hle' : hi.val ≤ bytes.length := by scalar_tac
    split
    · rename_i hge
      simp only [WP.spec_ok, Bool.false_eq_true, false_iff]
      rintro ⟨_, hlt, _, _⟩
      scalar_tac
    · rename_i hlt
      have hlt' : start.val < hi.val := by scalar_tac
      step as ⟨ x, hx ⟩
      cases suite with
      | true =>
        simp only [↓reduceIte]
        obtain ⟨ f, hf ⟩ := suite_start_total x
        simp only [hf, bind_ok]
        cases f with
        | true =>
          simp only [↓reduceIte]
          step as ⟨ i1, hi1 ⟩
          refine WP.spec_mono (name_loop_spec bytes hi hle' _ i1 rfl) ?_
          intro r hr
          rw [hr]
          have hfirst : ∀ (h0 : start.val < bytes.length), suite_start bytes.val[start.val] = ok true := by
            intro _; rw [← hx]; exact hf
          have hfirst_cont : ∀ (h0 : start.val < bytes.length), ident_continue bytes.val[start.val] = ok true := by
            intro h0
            exact ident_start_implies_ident_continue _ (suite_start_implies_ident_start _ (hfirst h0))
          constructor
          · intro rest
            refine ⟨hle', hlt', hfirst, fun j hjs hjl hjb => ?_⟩
            rcases Nat.lt_or_ge start.val j with hgt | hge
            · exact rest j (by scalar_tac) hjl hjb
            · have hjs' : j = start.val := Nat.le_antisymm hge hjs
              subst hjs'
              exact hfirst_cont hjb
          · rintro ⟨_, _, _, hall⟩ j hji hjl hjb
            exact hall j (by scalar_tac) hjl hjb
        | false =>
          simp only [Bool.false_eq_true, ↓reduceIte, WP.spec_ok, false_iff]
          rintro ⟨_, _, hfirst, _⟩
          have hf0 := hfirst (by scalar_tac)
          rw [← hx, hf] at hf0
          simp at hf0
      | false =>
        simp only [Bool.false_eq_true, ↓reduceIte]
        obtain ⟨ f, hf ⟩ := ident_start_total x
        simp only [hf, bind_ok]
        cases f with
        | true =>
          simp only [↓reduceIte]
          step as ⟨ i1, hi1 ⟩
          refine WP.spec_mono (name_loop_spec bytes hi hle' _ i1 rfl) ?_
          intro r hr
          rw [hr]
          have hfirst : ∀ (h0 : start.val < bytes.length), ident_start bytes.val[start.val] = ok true := by
            intro _; rw [← hx]; exact hf
          have hfirst_cont : ∀ (h0 : start.val < bytes.length), ident_continue bytes.val[start.val] = ok true := by
            intro h0
            exact ident_start_implies_ident_continue _ (hfirst h0)
          constructor
          · intro rest
            refine ⟨hle', hlt', hfirst, fun j hjs hjl hjb => ?_⟩
            rcases Nat.lt_or_ge start.val j with hgt | hge
            · exact rest j (by scalar_tac) hjl hjb
            · have hjs' : j = start.val := Nat.le_antisymm hge hjs
              subst hjs'
              exact hfirst_cont hjb
          · rintro ⟨_, _, _, hall⟩ j hji hjl hjb
            exact hall j (by scalar_tac) hjl hjb
        | false =>
          simp only [Bool.false_eq_true, ↓reduceIte, WP.spec_ok, false_iff]
          rintro ⟨_, _, hfirst, _⟩
          have hf0 := hfirst (by scalar_tac)
          rw [← hx, hf] at hf0
          simp at hf0

/-- When `name` accepts a whole byte slice, the slice is non-empty, the first byte is in the start
class (`suite_start` when `suite = true`, `ident_start` when `suite = false`), every byte is in
`ident_continue`, and no delimiter `#`, `/`, `:`, or `@` occurs in it. -/
theorem name_slice_accepted (bytes : Slice Std.U8) (suite : Bool)
    (h : «name» bytes 0#usize (Slice.len bytes) suite = ok true) :
    0 < bytes.length ∧
    (∀ (h0 : 0 < bytes.length),
      if suite then suite_start bytes.val[0] = ok true
      else ident_start bytes.val[0] = ok true) ∧
    ∀ j, (hj : j < bytes.length) →
      ident_continue bytes.val[j] = ok true ∧ notDelimiter bytes.val[j] := by
  have hspec := name_spec bytes 0#usize (Slice.len bytes) suite
  rw [h, WP.spec_ok] at hspec
  obtain ⟨_, hpos, hfirst, hall⟩ := hspec.mp rfl
  have h0_eq : (0#usize).val = 0 := by scalar_tac
  refine ⟨by scalar_tac, fun h0 => ?_, fun j hj => ?_⟩
  · have hf := hfirst (by scalar_tac)
    simp only [h0_eq] at hf
    exact hf
  · have hc := hall j (by scalar_tac) (by scalar_tac) hj
    exact ⟨hc, ident_continue_not_delimiter _ hc⟩

private theorem slice_eq_at_loop_ok (bytes : Slice Std.U8) (offset : Std.Usize)
    (pattern : Slice Std.U8) (hbound : offset.val + pattern.length ≤ bytes.length) :
    ∀ (n : Nat) (i : Std.Usize), pattern.length - i.val = n →
      slice_eq_at_loop bytes offset pattern i ⦃ _ => True ⦄ := by
  intro n
  induction n with
  | zero =>
    intro i hn
    rw [slice_eq_at_loop]
    have hnot : ¬ (i < Slice.len pattern) := by scalar_tac
    simp only [hnot, ↓reduceIte, WP.spec_ok]
  | succ k ih =>
    intro i hn
    rw [slice_eq_at_loop]
    have hlt : i < Slice.len pattern := by scalar_tac
    simp only [hlt, ↓reduceIte]
    step as ⟨ i2, hi2 ⟩
    step as ⟨ x, hx ⟩
    step as ⟨ y, hy ⟩
    split
    · simp only [WP.spec_ok]
    · step as ⟨ i5, hi5 ⟩
      exact ih i5 (by scalar_tac)

private theorem slice_eq_at_ok (bytes : Slice Std.U8) (offset : Std.Usize)
    (pattern : Slice Std.U8) :
    slice_eq_at bytes offset pattern ⦃ _ => True ⦄ := by
  unfold slice_eq_at
  dsimp only
  split
  · simp only [WP.spec_ok]
  · step as ⟨ rem, hrem ⟩
    split
    · simp only [WP.spec_ok]
    · exact slice_eq_at_loop_ok bytes offset pattern (by scalar_tac) _ 0#usize rfl

private theorem find_slice_loop_spec (bytes : Slice Std.U8) (pattern : Slice Std.U8)
    (limit : Std.Usize) (hlim : limit.val + pattern.length = bytes.length)
    (hpos : 0 < pattern.length) :
    ∀ (n : Nat) (i : Std.Usize), limit.val + 1 - i.val = n →
      find_slice_loop bytes pattern limit i ⦃ o =>
        ∀ at_, o = some at_ → at_.val + pattern.length ≤ bytes.length ⦄ := by
  intro n
  induction n with
  | zero =>
    intro i hn
    rw [find_slice_loop]
    have hnot : ¬ (i ≤ limit) := by scalar_tac
    simp only [hnot, ↓reduceIte, WP.spec_ok]
    intro at_ h; cases h
  | succ k ih =>
    intro i hn
    rw [find_slice_loop]
    have hle : i ≤ limit := by scalar_tac
    simp only [hle, ↓reduceIte]
    step with slice_eq_at_ok bytes i pattern as ⟨ b ⟩
    cases b with
    | true =>
      simp only [↓reduceIte, WP.spec_ok]
      intro at_ h
      cases h
      scalar_tac
    | false =>
      simp only [Bool.false_eq_true, ↓reduceIte]
      step as ⟨ i1, hi1 ⟩
      exact ih i1 (by scalar_tac)

private theorem find_slice_spec (bytes : Slice Std.U8) (pattern : Slice Std.U8) :
    find_slice bytes pattern ⦃ o =>
      ∀ at_, o = some at_ → at_.val + pattern.length ≤ bytes.length ⦄ := by
  unfold find_slice
  dsimp only
  split
  · simp only [WP.spec_ok]
    intro at_ h; cases h
  · rename_i hne
    have hpos : 0 < pattern.length := by
      by_contra hzero
      apply hne
      apply UScalar.eq_of_val_eq
      scalar_tac
    split
    · simp only [WP.spec_ok]
      intro at_ h; cases h
    · rename_i hge
      step as ⟨ limit, hlim ⟩
      exact find_slice_loop_spec bytes pattern limit (by scalar_tac) hpos _ 0#usize rfl

private theorem is_dot_segment_ok (bytes : Slice Std.U8) (start hi : Std.Usize)
    (hle : hi.val ≤ bytes.length) (hlt : start.val < hi.val) :
    is_dot_segment bytes start hi ⦃ _ => True ⦄ := by
  unfold is_dot_segment
  step as ⟨ len, hlen ⟩
  split
  · step as ⟨ _, _ ⟩
    simp [WP.spec_ok]
  · split
    · rename_i hlen2
      have hlen2' : len.val = 2 := by scalar_tac
      step as ⟨ _, _ ⟩
      split
      · step as ⟨ i1, hi1 ⟩
        step as ⟨ _, _ ⟩
        simp [WP.spec_ok]
      · simp [WP.spec_ok]
    · simp [WP.spec_ok]

private theorem scan_resource_bytes_loop_spec (bytes : Slice Std.U8) (hi : Std.Usize)
    (hle : hi.val ≤ bytes.length) :
    ∀ (n : Nat) (i : Std.Usize), hi.val - i.val = n →
      scan_resource_bytes_loop bytes hi i ⦃ r =>
        r = true ↔ ∀ j, i.val ≤ j → j < hi.val → (h : j < bytes.length) →
          resource_byte bytes.val[j] = ok true ⦄ := by
  intro n
  induction n with
  | zero =>
    intro i hn
    rw [scan_resource_bytes_loop]
    have hnot : ¬ (i < hi) := by scalar_tac
    simp only [hnot, ↓reduceIte, WP.spec_ok]
    exact ⟨fun _ j hj hlt _ => by scalar_tac, fun _ => trivial⟩
  | succ k ih =>
    intro i hn
    rw [scan_resource_bytes_loop]
    have hlt : i < hi := by scalar_tac
    simp only [hlt, ↓reduceIte]
    step as ⟨ x, hx ⟩
    obtain ⟨ b, hb ⟩ := resource_byte_total x
    simp only [hb, bind_ok]
    cases b with
    | true =>
      simp only [↓reduceIte]
      step as ⟨ i1, hi1 ⟩
      refine WP.spec_mono (ih i1 (by scalar_tac)) ?_
      intro r hr
      rw [hr]
      constructor
      · intro rest j hji hjl hjb
        rcases Nat.lt_or_ge i.val j with hgt | hge
        · exact rest j (by scalar_tac) hjl hjb
        · have hji' : j = i.val := Nat.le_antisymm hge hji
          subst hji'
          rw [← hx]
          exact hb
      · intro hall j hji hjl hjb
        exact hall j (by scalar_tac) hjl hjb
    | false =>
      simp only [Bool.false_eq_true, ↓reduceIte, WP.spec_ok, false_iff]
      intro hall
      have hi_ok := hall i.val (le_refl _) (by scalar_tac) (by scalar_tac)
      rw [← hx, hb] at hi_ok
      simp at hi_ok

private theorem scan_resource_segment_spec (bytes : Slice Std.U8) (start hi : Std.Usize) :
    scan_resource_segment bytes start hi ⦃ r =>
      r = true →
        hi.val ≤ bytes.length ∧ start.val < hi.val ∧
        ∀ j, start.val ≤ j → j < hi.val → (h : j < bytes.length) →
          resource_byte bytes.val[j] = ok true ⦄ := by
  unfold scan_resource_segment
  dsimp only
  split
  · simp only [WP.spec_ok, Bool.false_eq_true, false_implies]
  · rename_i hle
    have hle' : hi.val ≤ bytes.length := by scalar_tac
    split
    · simp only [WP.spec_ok, Bool.false_eq_true, false_implies]
    · rename_i hlt
      have hlt' : start.val < hi.val := by scalar_tac
      step with is_dot_segment_ok bytes start hi hle' hlt' as ⟨ b ⟩
      cases b with
      | true =>
        simp only [↓reduceIte, WP.spec_ok, Bool.false_eq_true, false_implies]
      | false =>
        simp only [Bool.false_eq_true, ↓reduceIte]
        unfold scan_resource_bytes
        refine WP.spec_mono (scan_resource_bytes_loop_spec bytes hi hle' _ start rfl) ?_
        intro r hr htrue
        exact ⟨hle', hlt', hr.mp htrue⟩

private theorem scan_resource_path_loop_spec (bytes : Slice Std.U8) (hi : Std.Usize)
    (hle : hi.val ≤ bytes.length) :
    ∀ (n : Nat) (seg_start i : Std.Usize),
      seg_start.val ≤ i.val → i.val ≤ hi.val → hi.val - i.val = n →
      scan_resource_path_loop bytes hi seg_start i ⦃ r =>
        r = true → ∀ j, seg_start.val ≤ j → j < hi.val → (h : j < bytes.length) →
          bytes.val[j] = 47#u8 ∨ resource_byte bytes.val[j] = ok true ⦄ := by
  intro n
  induction n with
  | zero =>
    intro seg_start i hseg hi_le hn
    rw [scan_resource_path_loop]
    have hnot : ¬ (i < hi) := by scalar_tac
    simp only [hnot, ↓reduceIte]
    refine WP.spec_mono (scan_resource_segment_spec bytes seg_start hi) ?_
    intro r hr htrue j hjs hjl hjb
    exact Or.inr ((hr htrue).2.2 j hjs hjl hjb)
  | succ k ih =>
    intro seg_start i hseg hi_le hn
    rw [scan_resource_path_loop]
    have hlt : i < hi := by scalar_tac
    simp only [hlt, ↓reduceIte]
    step as ⟨ x, hx ⟩
    split
    · rename_i hslash
      step with scan_resource_segment_spec bytes seg_start i as ⟨ b, hb ⟩
      cases b with
      | true =>
        simp only [↓reduceIte]
        step as ⟨ seg_start1, hseg1 ⟩
        refine WP.spec_mono (ih seg_start1 seg_start1 (le_refl _) (by scalar_tac) (by scalar_tac)) ?_
        intro r hr htrue j hjs hjl hjb
        rcases Nat.lt_trichotomy j i.val with hlt_i | heq_i | hgt_i
        · exact Or.inr ((hb rfl).2.2 j hjs hlt_i hjb)
        · subst heq_i
          left
          rw [← hx]
          exact hslash
        · exact hr htrue j (by scalar_tac) hjl hjb
      | false =>
        simp only [Bool.false_eq_true, ↓reduceIte, WP.spec_ok, false_implies]
    · step as ⟨ i2, hi2 ⟩
      exact ih seg_start i2 (by scalar_tac) (by scalar_tac) (by scalar_tac)

private theorem scan_resource_path_spec (bytes : Slice Std.U8) (start hi : Std.Usize) :
    scan_resource_path bytes start hi ⦃ r =>
      r = true →
        hi.val ≤ bytes.length ∧ start.val < hi.val ∧
        ∀ j, start.val ≤ j → j < hi.val → (h : j < bytes.length) →
          bytes.val[j] = 47#u8 ∨ resource_byte bytes.val[j] = ok true ⦄ := by
  unfold scan_resource_path
  dsimp only
  split
  · simp only [WP.spec_ok, Bool.false_eq_true, false_implies]
  · rename_i hle
    have hle' : hi.val ≤ bytes.length := by scalar_tac
    split
    · simp only [WP.spec_ok, Bool.false_eq_true, false_implies]
    · rename_i hlt
      have hlt' : start.val < hi.val := by scalar_tac
      refine WP.spec_mono
        (scan_resource_path_loop_spec bytes hi hle' _ start start (le_refl _) (by scalar_tac) rfl) ?_
      intro r hr htrue
      exact ⟨hle', hlt', hr htrue⟩

/-- Byte-class and delimiter-exclusion guarantees for the anchor, readme anchor, resource path,
suite, and case parts accepted by `scan_ref_form`. -/
def AcceptedRefParts (body : Slice Std.U8) : RefForm → Prop
  | .Hocon true =>
    HOCON_PREFIX.length < body.length ∧
    ∀ j, HOCON_PREFIX.length ≤ j → (h : j < body.length) →
      anchor_byte body.val[j] = ok true ∧ notDelimiter body.val[j]
  | .Readme true =>
    README_PREFIX.length < body.length ∧
    ∀ j, README_PREFIX.length ≤ j → (h : j < body.length) →
      anchor_byte body.val[j] = ok true ∧ notDelimiter body.val[j]
  | .Resource true =>
    RESOURCE_PREFIX.length < body.length ∧
    ∀ j, RESOURCE_PREFIX.length ≤ j → (h : j < body.length) →
      body.val[j] = 47#u8 ∨ (resource_byte body.val[j] = ok true ∧ notDelimiter body.val[j])
  | .Suite true true =>
    ∃ at_ : Std.Usize,
      0 < at_.val ∧
      at_.val + SUITE_SEPARATOR.length < body.length ∧
      (∀ (h0 : 0 < body.length), suite_start body.val[0] = ok true) ∧
      (∀ j, j < at_.val → (h : j < body.length) →
        ident_continue body.val[j] = ok true ∧ notDelimiter body.val[j]) ∧
      (∀ (hc : at_.val + SUITE_SEPARATOR.length < body.length),
        ident_start body.val[at_.val + SUITE_SEPARATOR.length] = ok true) ∧
      (∀ j, at_.val + SUITE_SEPARATOR.length ≤ j → (h : j < body.length) →
        ident_continue body.val[j] = ok true ∧ notDelimiter body.val[j])
  | _ => True

/-- Every accepted anchor, readme anchor, resource path, suite, or case produced by `scan_ref_form`
is non-empty, has its first byte in the start class where applicable, has every byte in the part's
class, and contains no delimiter `#`, `/`, `:`, or `@` (with `/` only separating resource path
segments). -/
theorem scan_ref_form_spec (body : Slice Std.U8) :
    scan_ref_form body ⦃ f => AcceptedRefParts body f ⦄ := by
  unfold scan_ref_form
  step with slice_eq_at_ok body 0#usize HOCON_PREFIX as ⟨ b ⟩
  cases b with
  | true =>
    simp only [↓reduceIte]
    step with scan_anchor_spec body (Slice.len HOCON_PREFIX) (Slice.len body) as ⟨ b1, hb1 ⟩
    cases b1 with
    | false => trivial
    | true =>
      have ⟨_, hlt, hall⟩ := hb1.mp rfl
      refine ⟨by scalar_tac, fun j hjs hjl => ?_⟩
      have hab := hall j (by scalar_tac) (by scalar_tac) hjl
      exact ⟨hab, anchor_byte_not_delimiter _ hab⟩
  | false =>
    simp only [Bool.false_eq_true, ↓reduceIte]
    step with slice_eq_at_ok body 0#usize README_PREFIX as ⟨ b1 ⟩
    cases b1 with
    | true =>
      simp only [↓reduceIte]
      step with scan_anchor_spec body (Slice.len README_PREFIX) (Slice.len body) as ⟨ b2, hb2 ⟩
      cases b2 with
      | false => trivial
      | true =>
        have ⟨_, hlt, hall⟩ := hb2.mp rfl
        refine ⟨by scalar_tac, fun j hjs hjl => ?_⟩
        have hab := hall j (by scalar_tac) (by scalar_tac) hjl
        exact ⟨hab, anchor_byte_not_delimiter _ hab⟩
    | false =>
      simp only [Bool.false_eq_true, ↓reduceIte]
      step with slice_eq_at_ok body 0#usize RESOURCE_PREFIX as ⟨ b2 ⟩
      cases b2 with
      | true =>
        simp only [↓reduceIte]
        step with scan_resource_path_spec body (Slice.len RESOURCE_PREFIX) (Slice.len body) as ⟨ b3, hb3 ⟩
        cases b3 with
        | false => trivial
        | true =>
          have ⟨_, hlt, hall⟩ := hb3 rfl
          refine ⟨by scalar_tac, fun j hjs hjl => ?_⟩
          rcases hall j (by scalar_tac) (by scalar_tac) hjl with hslash | hres
          · exact Or.inl hslash
          · exact Or.inr ⟨hres, resource_byte_not_delimiter _ hres⟩
      | false =>
        simp only [Bool.false_eq_true, ↓reduceIte]
        step with find_slice_spec body SUITE_SEPARATOR as ⟨ o, ho ⟩
        cases o with
        | none => simp only [WP.spec_ok, AcceptedRefParts]
        | some at_ =>
          have hbound : at_.val + SUITE_SEPARATOR.length ≤ body.length := ho at_ rfl
          step with name_spec body 0#usize at_ true as ⟨ b3, hb3 ⟩
          step as ⟨ i1, hi1 ⟩
          step with name_spec body i1 (Slice.len body) false as ⟨ b4, hb4 ⟩
          cases b3 with
          | false => trivial
          | true =>
            cases b4 with
            | false => trivial
            | true =>
              have ⟨_, hpos, hs0, hsall⟩ := hb3.mp rfl
              have ⟨_, hclt, hc0, hcall⟩ := hb4.mp rfl
              have h0_eq : (0#usize).val = 0 := by scalar_tac
              have hi1_eq : i1.val = at_.val + SUITE_SEPARATOR.length := by scalar_tac
              refine ⟨at_, by scalar_tac, by scalar_tac, ?_, ?_, ?_, ?_⟩
              · intro h0
                have hstart := hs0 (by scalar_tac)
                simp only [↓reduceIte, h0_eq] at hstart
                exact hstart
              · intro j hja hjl
                have hc := hsall j (by scalar_tac) hja hjl
                exact ⟨hc, ident_continue_not_delimiter _ hc⟩
              · intro hc
                have hstart := hc0 (by scalar_tac)
                simp only [Bool.false_eq_true, ↓reduceIte, hi1_eq] at hstart
                exact hstart
              · intro j hjs hjl
                have hc := hcall j (by scalar_tac) (by scalar_tac) hjl
                exact ⟨hc, ident_continue_not_delimiter _ hc⟩

/-- An accepted reference (one whose `scan_ref_form` and `check_ref` return `WellFormed`) is
pinned and takes one of the four documented forms (`HOCON.md#`, `README.md#`, `.scala::`, or
`config/src/test/resources/`), with no delimiter `#`, `/`, `:`, or `@` inside its anchor, suite,
case, or resource path segments (only `/` separates resource path segments). -/
theorem accepted_ref_excludes_delimiters (body : Slice Std.U8) (f : RefForm) (pinned : Bool)
    (hf : scan_ref_form body = ok f) (hcheck : check_ref f pinned = ok .WellFormed) :
    pinned = true ∧
      ((f = .Hocon true ∧
        HOCON_PREFIX.length < body.length ∧
        ∀ j, HOCON_PREFIX.length ≤ j → (h : j < body.length) → notDelimiter body.val[j]) ∨
       (f = .Readme true ∧
        README_PREFIX.length < body.length ∧
        ∀ j, README_PREFIX.length ≤ j → (h : j < body.length) → notDelimiter body.val[j]) ∨
       (f = .Suite true true ∧
        ∃ at_ : Std.Usize,
          0 < at_.val ∧
          at_.val + SUITE_SEPARATOR.length < body.length ∧
          (∀ j, j < at_.val → (h : j < body.length) → notDelimiter body.val[j]) ∧
          (∀ j, at_.val + SUITE_SEPARATOR.length ≤ j → (h : j < body.length) →
            notDelimiter body.val[j])) ∨
       (f = .Resource true ∧
        RESOURCE_PREFIX.length < body.length ∧
        ∀ j, RESOURCE_PREFIX.length ≤ j → (h : j < body.length) →
          body.val[j] = 47#u8 ∨ notDelimiter body.val[j])) := by
  have ⟨hpin, hform⟩ := (upstream_ref_well_formed f pinned).mp hcheck
  have hparts := scan_ref_form_spec body
  rw [hf, WP.spec_ok] at hparts
  refine ⟨hpin, ?_⟩
  rcases hform with rfl | rfl | rfl | rfl
  · left
    obtain ⟨hlt, hall⟩ := hparts
    exact ⟨rfl, hlt, fun j hjs hjl => (hall j hjs hjl).2⟩
  · right; left
    obtain ⟨hlt, hall⟩ := hparts
    exact ⟨rfl, hlt, fun j hjs hjl => (hall j hjs hjl).2⟩
  · right; right; left
    obtain ⟨at_, hpos, hlt, _, hsuite, _, hcase⟩ := hparts
    exact ⟨rfl, at_, hpos, hlt,
      fun j hja hjl => (hsuite j hja hjl).2,
      fun j hjs hjl => (hcase j hjs hjl).2⟩
  · right; right; right
    obtain ⟨hlt, hall⟩ := hparts
    refine ⟨rfl, hlt, fun j hjs hjl => ?_⟩
    rcases hall j hjs hjl with hslash | ⟨_, hnd⟩
    · exact Or.inl hslash
    · exact Or.inr hnd

end forward_trace_domain
