-- SPDX-License-Identifier: Apache-2.0
import ConfigInclude.PathSpec
import ConfigInclude.WordPort

/-! Formal proofs for `IncludePathPolicy` of `fraktor-config-domain::include` (#1019): for every path, `judge` ends
without a panic and gives the verdict of `PathSpec.judge`. The four theorems of the design follow from that. -/

open Aeneas Aeneas.Std Result

namespace fraktor_config_domain
open include.byte_scan include.include_path_policy include.path_verdict

/-- The values of the bytes of a path. -/
def bytesOf (path : Slice Std.U8) : List Nat := path.val.map (·.val)

/-- Whether the caller opted in to paths outside the root. -/
def optIn : IncludePathPolicy → Bool
  | .InsideRoot => false
  | .AllowOutsideRoot => true

/-- What a verdict of the Rust code says. -/
def pathMeaning : PathVerdict → PathSpec.Verdict
  | .Accepted => .accepted
  | .Invalid => .invalid
  | .Absolute => .absolute
  | .AboveRoot => .aboveRoot

/-- `PathSpec.Above` for a walk that is `depth` directories below the root already. -/
private def Leaves (depth : Nat) (segments : List (List Nat)) : Prop :=
  ∃ way, way <+: segments ∧ depth + way.countP PathSpec.down < way.countP PathSpec.up

private theorem leaves_nil (depth : Nat) : ¬ Leaves depth [] := by
  rintro ⟨way, hw, hlt⟩
  rw [List.prefix_nil.mp hw] at hlt
  simp at hlt

/-- What the first segment does to the walk. -/
private theorem leaves_step (depth : Nat) (segment : List Nat) (rest : List (List Nat)) :
    Leaves depth (segment :: rest) ↔ if PathSpec.up segment then depth = 0 ∨ Leaves (depth - 1) rest
      else Leaves (depth + if PathSpec.down segment then 1 else 0) rest := by
  have hcons : Leaves depth (segment :: rest) ↔ ∃ way, way <+: rest ∧
      depth + (segment :: way).countP PathSpec.down < (segment :: way).countP PathSpec.up := by
    constructor
    · rintro ⟨way, hw, hlt⟩
      rcases List.prefix_cons_iff.mp hw with rfl | ⟨tail, rfl, ht⟩
      · simp at hlt
      · exact ⟨tail, ht, hlt⟩
    · exact fun ⟨way, hw, hlt⟩ => ⟨segment :: way, by simpa using hw, hlt⟩
  rw [hcons]
  cases hu : PathSpec.up segment
  · simp only [List.countP_cons, hu, Bool.false_eq_true, ↓reduceIte, Leaves]
    constructor <;> exact fun ⟨way, hw, hlt⟩ => ⟨way, hw, by scalar_tac⟩
  · have hd : PathSpec.down segment = false := by
      simp only [PathSpec.up, decide_eq_true_eq] at hu
      simp [PathSpec.down, hu]
    simp only [List.countP_cons, hu, hd, Bool.false_eq_true, ↓reduceIte, Leaves]
    constructor
    · rintro ⟨way, hw, hlt⟩
      exact (Nat.eq_zero_or_pos depth).imp_right fun _ => ⟨way, hw, by scalar_tac⟩
    · rintro (rfl | ⟨way, hw, hlt⟩)
      · exact ⟨[], List.nil_prefix, by simp⟩
      · exact ⟨way, hw, by scalar_tac⟩

@[step]
private theorem segment_end_loop_spec (path : Slice Std.U8) (separator : Std.U8) (idx : Std.Usize)
    (h : idx.val ≤ path.val.length) :
    IncludePathPolicy.segment_end_loop path separator idx ⦃ r => idx.val ≤ r.val ∧ r.val ≤ path.val.length ∧
      PathSpec.segments separator.val (part path idx.val path.val.length) =
        part path idx.val r.val ::
          (if r.val < path.val.length then
            PathSpec.segments separator.val (part path (r.val + 1) path.val.length) else []) ⦄ := by
  unfold IncludePathPolicy.segment_end_loop
  simp only
  split
  · have hlt : idx.val < path.val.length := by scalar_tac
    have hc := part_cons path idx.val path.val.length hlt (Nat.le_refl _)
    step with byte_spec as ⟨i, hi⟩
    rw [← hi] at hc
    have stop : (i.val = 47 ∨ i.val = separator.val) → idx.val ≤ idx.val ∧ idx.val ≤ path.val.length ∧
        PathSpec.segments separator.val (part path idx.val path.val.length) = part path idx.val idx.val ::
          (if idx.val < path.val.length then
            PathSpec.segments separator.val (part path (idx.val + 1) path.val.length) else []) := by
      intro hs
      refine ⟨Nat.le_refl _, h, ?_⟩
      rw [hc, part_self, ite_eq_left hlt]
      simp [PathSpec.segments, List.splitOnP_cons_eq_ite_modifyHead, hs]
    split
    · simpa only [WP.spec_ok] using stop (.inl (by scalar_tac))
    split
    · simpa only [WP.spec_ok] using stop (.inr (by scalar_tac))
    · have h47 : i.val ≠ 47 := by scalar_tac
      have hsep : i.val ≠ separator.val := by scalar_tac
      step as ⟨idx1, h1⟩
      step as ⟨r, h2, h3, h4⟩
      have hr := part_cons path idx.val r.val (by scalar_tac) h3
      rw [← hi] at hr
      rw [h1] at h4
      refine ⟨by scalar_tac, h3, ?_⟩
      rw [hc, hr]
      simp only [PathSpec.segments, List.splitOnP_cons_eq_ite_modifyHead, h47, hsep, or_self, decide_false,
        Bool.false_eq_true, ↓reduceIte]
      simp only [PathSpec.segments] at h4
      rw [h4, List.modifyHead_cons]
  · have heq : idx.val = path.val.length := by scalar_tac
    simp only [WP.spec_ok]
    refine ⟨Nat.le_refl _, h, ?_⟩
    simp [heq, part_self, PathSpec.segments]
termination_by path.val.length - idx.val
decreasing_by scalar_decr_tac

@[step]
private theorem is_parent_spec (path : Slice Std.U8) (first last : Std.Usize) (h : first.val ≤ last.val)
    (hl : last.val ≤ path.val.length) :
    IncludePathPolicy.is_parent path first last ⦃ r => r = PathSpec.up (part path first.val last.val) ⦄ := by
  unfold IncludePathPolicy.is_parent
  have hlen := part_length path first.val last.val hl
  step as ⟨size, hs⟩
  split
  · have h1 := part_cons path first.val last.val (by scalar_tac) hl
    have h2 := part_cons path (first.val + 1) last.val (by scalar_tac) hl
    have h3 := (part_eq_nil path (first.val + 1 + 1) last.val (by scalar_tac) hl).mpr (by scalar_tac)
    step with byte_spec as ⟨b1, hb1⟩
    rw [h1, h2, h3, ← hb1]
    split
    · rename_i hdot
      step as ⟨next, hn⟩
      step with byte_spec as ⟨b2, hb2⟩
      rw [hn] at hb2
      rw [← hb2, hdot]
      simp [PathSpec.up, UScalar.eq_equiv]
    · rename_i hdot
      have : b1.val ≠ 46 := by scalar_tac
      simp [PathSpec.up, this]
  · simp only [WP.spec_ok, PathSpec.up]
    refine (decide_eq_false fun heq => ?_).symm
    simp only [heq, List.length_cons, List.length_nil] at hlen
    scalar_tac

@[step]
private theorem is_current_spec (path : Slice Std.U8) (first last : Std.Usize) (h : first.val ≤ last.val)
    (hl : last.val ≤ path.val.length) :
    IncludePathPolicy.is_current path first last ⦃ r => r = decide (part path first.val last.val = [46]) ⦄ := by
  unfold IncludePathPolicy.is_current
  have hlen := part_length path first.val last.val hl
  step as ⟨size, hs⟩
  split
  · have h1 := part_cons path first.val last.val (by scalar_tac) hl
    have h2 := (part_eq_nil path (first.val + 1) last.val (by scalar_tac) hl).mpr (by scalar_tac)
    step with byte_spec as ⟨b1, hb1⟩
    rw [h1, h2, ← hb1]
    simp [UScalar.eq_equiv]
  · simp only [WP.spec_ok]
    refine (decide_eq_false fun heq => ?_).symm
    simp only [heq, List.length_cons, List.length_nil] at hlen
    scalar_tac

/-- One segment later, the walk is where the loop says it is. -/
private theorem leaves_rest (path : Slice Std.U8) (separator depth start last : Nat)
    (hl : last ≤ path.val.length) (hs : start = if last < path.val.length then last + 1 else last) :
    Leaves depth (if last < path.val.length then
        PathSpec.segments separator (part path (last + 1) path.val.length) else []) ↔
      Leaves depth (PathSpec.segments separator (part path start path.val.length)) := by
  split
  · rename_i hlt
    rw [hs, ite_eq_left hlt]
  · rename_i hge
    have : start = path.val.length := by rw [hs, ite_eq_right hge]; scalar_tac
    rw [this, part_self]
    simp only [PathSpec.segments, List.splitOnP_nil]
    simp [leaves_step, leaves_nil, PathSpec.up, PathSpec.down]

@[step]
private theorem climbs_loop_spec (path : Slice Std.U8) (separator : Std.U8) (depth start : Std.Usize) (above : Bool)
    (hd : depth.val ≤ start.val) (hs : start.val ≤ path.val.length) :
    IncludePathPolicy.climbs_loop path separator depth start above ⦃ r => r = true ↔
      above = true ∨ Leaves depth.val (PathSpec.segments separator.val (part path start.val path.val.length)) ⦄ := by
  unfold IncludePathPolicy.climbs_loop IncludePathPolicy.segment_end
  split
  · rename_i ha
    simp [ha]
  rename_i ha
  simp only
  split
  · have hlt : start.val < path.val.length := by scalar_tac
    step as ⟨last, h1, h2, h3⟩
    step as ⟨isUp, hup⟩
    rw [h3]
    have hempty := part_eq_nil path start.val last.val h1 h2
    have hrest := fun depth1 start1 => leaves_rest path separator.val depth1 start1 last.val h2
    generalize (if last.val < path.val.length then PathSpec.segments separator.val
      (part path (last.val + 1) path.val.length) else []) = rest at hrest ⊢
    have next : ∀ (depth1 : Std.Usize) (above1 : Bool),
        (depth1.val ≤ start.val ∨ (depth1.val ≤ start.val + 1 ∧ start.val < last.val)) →
        ((above1 = true ∨ Leaves depth1.val rest) ↔ Leaves depth.val (part path start.val last.val :: rest)) →
        (if last < Slice.len path then do
            let start1 ← last + 1#usize
            IncludePathPolicy.climbs_loop path separator depth1 start1 above1
          else IncludePathPolicy.climbs_loop path separator depth1 last above1) ⦃ r => r = true ↔
          above = true ∨ Leaves depth.val (part path start.val last.val :: rest) ⦄ := by
      intro depth1 above1 hbound hiff
      simp only [← hiff, ha, Bool.false_eq_true, false_or]
      split
      · step as ⟨start1, hn⟩
        step as ⟨r, hr⟩
        rw [hr, hrest depth1.val start1.val (by rw [ite_eq_left (by scalar_tac)]; scalar_tac)]
      · step as ⟨r, hr⟩
        rw [hr, hrest depth1.val last.val (by rw [ite_eq_right (by scalar_tac)])]
    split
    · have hyes : PathSpec.up (part path start.val last.val) = true := by simp_all
      split
      · simp only [bind_ok]
        apply next depth true (.inl hd)
        simp_all [leaves_step]
      · step as ⟨depth1, hdepth⟩
        apply next depth1 above (.inl (by scalar_tac))
        have h4 : depth1.val = depth.val - 1 := by scalar_tac
        have h5 : depth.val ≠ 0 := by scalar_tac
        simp [leaves_step, hyes, h4, h5, ha]
    · have hnot : PathSpec.up (part path start.val last.val) = false := by simp_all
      split
      · have hlen : start.val < last.val := by scalar_tac
        have h6 : part path start.val last.val ≠ [] := fun heq => Nat.ne_of_lt hlen (hempty.mp heq)
        have h7 : part path start.val last.val ≠ [46, 46] := by simpa [PathSpec.up] using hnot
        step as ⟨isCurrent, hcur⟩
        split
        · simp only [bind_ok]
          have h5 : part path start.val last.val = [46] := by simp_all
          apply next depth above (.inl hd)
          rw [leaves_step, hnot]
          simp [PathSpec.down, h5, ha]
        · have h5 : part path start.val last.val ≠ [46] := by simp_all
          step as ⟨depth1, hdepth⟩
          apply next depth1 above (.inr ⟨by scalar_tac, by scalar_tac⟩)
          rw [leaves_step, hnot]
          simp [PathSpec.down, h5, h6, h7, hdepth, ha]
      · simp only [bind_ok]
        have h6 : part path start.val last.val = [] := hempty.mpr (by scalar_tac)
        apply next depth above (.inl hd)
        rw [leaves_step, hnot]
        simp [PathSpec.down, h6, ha]
  · have heq : start.val = path.val.length := by scalar_tac
    simp only [WP.spec_ok, heq, part_self, PathSpec.segments, List.splitOnP_nil]
    simp [leaves_step, leaves_nil, PathSpec.up, PathSpec.down]
termination_by path.val.length - start.val
decreasing_by all_goals scalar_decr_tac

@[step]
private theorem climbs_spec (path : Slice Std.U8) (separator : Std.U8) :
    IncludePathPolicy.climbs path separator ⦃ r => r = true ↔ PathSpec.Above separator.val (bytesOf path) ⦄ := by
  unfold IncludePathPolicy.climbs
  step as ⟨r, hr⟩
  rw [hr]
  simp [Leaves, PathSpec.Above, bytesOf, part_all]

@[step]
private theorem is_absolute_spec (path : Slice Std.U8) (h : 0 < path.val.length) :
    IncludePathPolicy.is_absolute path ⦃ r => r = true ↔ PathSpec.Absolute (bytesOf path) ⦄ := by
  unfold IncludePathPolicy.is_absolute
  have hall : bytesOf path = part path 0 path.val.length := (part_all path).symm
  have h1 := part_cons path 0 path.val.length h (Nat.le_refl _)
  step with byte_spec as ⟨first, hfirst⟩
  rw [hall, h1, ← hfirst]
  split
  · simp_all [PathSpec.Absolute]
  split
  · simp_all [PathSpec.Absolute]
  have v47 : first.val ≠ 47 := by scalar_tac
  have v92 : first.val ≠ 92 := by scalar_tac
  split
  · have h2 := part_cons path 1 path.val.length (by scalar_tac) (Nat.le_refl _)
    step with byte_spec as ⟨second, hsecond⟩
    rw [Nat.zero_add, h2, ← hsecond]
    split
    · rename_i h58
      step as ⟨low, hlow⟩
      have hletter : PathSpec.Letter first.val ↔ 97 ≤ low.val ∧ low.val ≤ 122 := by
        rw [hlow]
        unfold UrlSpec.lower PathSpec.Letter
        split <;> scalar_tac
      simp only [PathSpec.Absolute, List.head?_cons, Option.some.injEq, v47, v92, h58, false_or]
      split
      · split <;> simp [hletter] <;> scalar_tac
      · simp [hletter]
        scalar_tac
    · have v58 : second.val ≠ 58 := by scalar_tac
      simp [PathSpec.Absolute, v47, v92, v58]
  · rw [(part_eq_nil path (0 + 1) path.val.length (by scalar_tac) (Nat.le_refl _)).mpr (by scalar_tac)]
    simp [PathSpec.Absolute, v47, v92]

/-- For every policy and every path, `judge` ends without a panic and says what `PathSpec.judge` says. -/
theorem path_judge_meets_spec (policy : IncludePathPolicy) (path : Slice Std.U8) :
    IncludePathPolicy.judge policy path ⦃ v =>
      pathMeaning v = PathSpec.judge (optIn policy) (bytesOf path) ⦄ := by
  unfold IncludePathPolicy.judge PathSpec.judge ByteScan.find
  have hall : bytesOf path = part path 0 path.val.length := (part_all path).symm
  step as ⟨isEmpty, hempty⟩
  split
  · rename_i h
    have : bytesOf path = [] := by
      rw [hempty] at h
      simpa [bytesOf] using h
    simp [PathSpec.Valid, this, pathMeaning]
  rename_i hne
  have hpos : 0 < path.val.length := by
    by_contra h0
    have : path.length = 0 := by scalar_tac
    exact hne (by rw [hempty]; simp [this])
  have hnil : bytesOf path ≠ [] := by
    intro h
    have := congrArg List.length h
    simp only [bytesOf, List.length_map, List.length_nil] at this
    scalar_tac
  step as ⟨nul, h1, h2, _, h4⟩
  have hnul := found_iff path 0 path.val.length nul.val 0 (Nat.zero_le _) (by scalar_tac) (Nat.le_refl _)
    (by simpa using h4)
  rw [← hall] at hnul
  split
  · rename_i hlt
    simp only [WP.spec_ok]
    rw [ite_eq_left (fun hv => hv.2 (hnul.mp (by scalar_tac))), pathMeaning]
  rename_i hge
  have hvalid : PathSpec.Valid (bytesOf path) := ⟨hnil, fun h => hge (by have := hnul.mpr h; scalar_tac)⟩
  rw [ite_eq_right (not_not_intro hvalid)]
  cases policy with
  | AllowOutsideRoot => simp [optIn, pathMeaning]
  | InsideRoot =>
    simp only [optIn, Bool.false_eq_true, ↓reduceIte]
    unfold IncludePathPolicy.judge_inside
    step as ⟨isAbsolute, habs⟩
    split
    · rw [WP.spec_ok, ite_eq_left (habs.mp ‹_›), pathMeaning]
    rename_i h
    rw [ite_eq_right (mt habs.mpr h)]
    step as ⟨slash, hslash⟩
    split
    · rw [WP.spec_ok, ite_eq_left (.inl (hslash.mp ‹_›)), pathMeaning]
    rename_i h1
    step as ⟨backslash, hback⟩
    split
    · rw [WP.spec_ok, ite_eq_left (.inr (hback.mp ‹_›)), pathMeaning]
    · rename_i h2
      rw [WP.spec_ok, ite_eq_right (show ¬ PathSpec.Escapes _ from
        not_or.mpr ⟨mt hslash.mpr h1, mt hback.mpr h2⟩), pathMeaning]

/-- By default no path that climbs above the root is accepted. A valid relative one is rejected for that reason. -/
theorem parent_escape_rejected_default (path : Slice Std.U8) (h : PathSpec.Escapes (bytesOf path)) :
    IncludePathPolicy.judge .InsideRoot path ⦃ v => v ≠ .Accepted ∧
      (PathSpec.Valid (bytesOf path) → ¬ PathSpec.Absolute (bytesOf path) → v = .AboveRoot) ⦄ := by
  apply WP.spec_mono (path_judge_meets_spec _ path)
  intro v hv
  simp only [PathSpec.judge, optIn, Bool.false_eq_true, ↓reduceIte, h] at hv
  constructor
  · rintro rfl
    split at hv
    · cases hv
    · split at hv <;> cases hv
  · intro hvalid hrel
    rw [ite_eq_right (not_not_intro hvalid), ite_eq_right hrel] at hv
    cases v <;> first | rfl | cases hv

/-- An accepted path never leaves the root: after no part of its way has it gone up more often than down, whether a
backslash separates names or not. -/
theorem accepted_never_above_root (path : Slice Std.U8) :
    IncludePathPolicy.judge .InsideRoot path ⦃ v => v = .Accepted →
      ∀ extra ∈ [47, 92], ∀ way, way <+: PathSpec.segments extra (bytesOf path) →
        way.countP PathSpec.up ≤ way.countP PathSpec.down ⦄ := by
  by_cases h : PathSpec.Escapes (bytesOf path)
  · exact WP.spec_mono (parent_escape_rejected_default path h) fun _ hv heq => absurd heq hv.1
  · refine WP.spec_mono (path_judge_meets_spec _ path) fun _ _ _ extra hextra way hway =>
      Nat.le_of_not_lt fun hlt => h ?_
    have habove : PathSpec.Above extra (bytesOf path) := ⟨way, hway, hlt⟩
    simp only [List.mem_cons, List.not_mem_nil, or_false] at hextra
    rcases hextra with rfl | rfl
    exacts [.inl habove, .inr habove]

/-- By default no absolute path is accepted. A valid one is rejected for that reason. -/
theorem absolute_rejected_default (path : Slice Std.U8) (h : PathSpec.Absolute (bytesOf path)) :
    IncludePathPolicy.judge .InsideRoot path ⦃ v => v ≠ .Accepted ∧
      (PathSpec.Valid (bytesOf path) → v = .Absolute) ⦄ := by
  apply WP.spec_mono (path_judge_meets_spec _ path)
  intro v hv
  simp only [PathSpec.judge, optIn, Bool.false_eq_true, ↓reduceIte, h] at hv
  constructor
  · rintro rfl
    split at hv <;> cases hv
  · intro hvalid
    rw [ite_eq_right (not_not_intro hvalid)] at hv
    cases v <;> first | rfl | cases hv

/-- With the opt-in, exactly the valid paths are accepted, and every other one is invalid. -/
theorem opt_in_accepts_valid (path : Slice Std.U8) :
    IncludePathPolicy.judge .AllowOutsideRoot path ⦃ v =>
      (v = .Accepted ↔ PathSpec.Valid (bytesOf path)) ∧ (v = .Invalid ↔ ¬ PathSpec.Valid (bytesOf path)) ⦄ := by
  apply WP.spec_mono (path_judge_meets_spec _ path)
  intro v hv
  simp only [PathSpec.judge, optIn, ↓reduceIte] at hv
  split at hv
  · rename_i h
    cases v <;> first | (simp [h]; done) | cases hv
  · rename_i h
    cases v <;> first | (simp [not_not.mp h]; done) | cases hv

end fraktor_config_domain
