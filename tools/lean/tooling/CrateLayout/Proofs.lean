-- SPDX-License-Identifier: Apache-2.0
import CrateLayout.Funs
import CrateLayout.Spec

/-! Proofs about the verdicts of `xtask crate-layout`, over every path, every name and every content of
the two tables.

The statements translate `tools/xtask/specs/boundary/crate_layout_boundary.qnt`: the invariant
`contractHolds` with its parts `verdictHolds` and `tablesHold`.

| Of the `.qnt` | Theorem |
|---|---|
| `verdictHolds` | `accepted_iff`, `wrong_depth_iff`, `wrong_domain_role_iff`, `wrong_name_iff` |
| `tablesHold` | `lists_iff`, `notice_iff` |
| `mutantOneLevelPasses` | `one_level_is_wrong_depth` |
| `mutantFreezeCoversTheGroup` | `freeze_covers_listed_paths_only`, `bare_domain_needs_a_row` |
| `mutantPinnedPathKeepsBothNames` | `one_name_for_one_path` |

Outline: each helper gets a lemma in terms of lists of bytes. `judge_cases` runs through the branches of
`judge_crate` once, and since a path has at most one group and one role (`placed_unique`), the four
verdicts exclude each other. -/

namespace CrateLayout.Proofs
open Aeneas Aeneas.Std Result crate_boundary_domain CrateLayout.Spec
open crate_layout.layout_verdict crate_layout.freeze_notice

/-! ### Texts -/

private theorem ok_of {α : Type} {m : Result α} {p : α → Prop} (h : m ⦃ r => p r ⦄) :
    ∃ r, m = ok r ∧ p r := by
  cases hm : m with
  | ret r => exact ⟨r, rfl, by simpa [hm] using h⟩
  | _ => simp_all

private theorem equal_loop_eq (left right : Slice U8) (index : Usize)
    (same : left.val.length = right.val.length) :
    crate_layout.equal_loop left right index =
      ok (decide (left.val.drop index.val = right.val.drop index.val)) := by
  unfold crate_layout.equal_loop
  by_cases hi : index.val < left.val.length
  · have hr : index.val < right.val.length := same ▸ hi
    have ci : index < Slice.len left := by scalar_tac
    obtain ⟨a, ea, ha⟩ := ok_of (Slice.index_usize_spec left index hi)
    obtain ⟨b, eb, hb⟩ := ok_of (Slice.index_usize_spec right index hr)
    obtain ⟨next, en, hn⟩ := ok_of (Usize.add_spec (x := index) (y := 1#usize) (by scalar_tac))
    have hn : next.val = index.val + 1 := by scalar_tac
    simp only [ci, ite_true, ea, eb, bind_ok, en]
    rw [List.drop_eq_getElem_cons hi, List.drop_eq_getElem_cons hr, ← ha, ← hb]
    by_cases e : a = b
    · simp only [e, bne_self_eq_false, Bool.false_eq_true, ite_false]
      rw [equal_loop_eq left right next same, hn]
      simp
    · have : a.val ≠ b.val := fun h => e (UScalar.eq_of_val_eq h)
      simp [this]
  · have ci : ¬ index < Slice.len left := by scalar_tac
    have hr : ¬ index.val < right.val.length := same ▸ hi
    simp [ci, List.drop_eq_nil_of_le (not_lt.mp hi), List.drop_eq_nil_of_le (not_lt.mp hr)]
termination_by left.val.length - index.val
decreasing_by scalar_tac

private theorem equal_eq (left right : Slice U8) :
    crate_layout.equal left right = ok (decide (left.val = right.val)) := by
  unfold crate_layout.equal
  by_cases h : left.val.length = right.val.length
  · have c : (Slice.len left != Slice.len right) = false := by
      simp only [bne_eq_false_iff_eq]
      scalar_tac
    simp only [c, Bool.false_eq_true, ite_false]
    simpa using equal_loop_eq left right 0#usize h
  · have c : (Slice.len left != Slice.len right) = true := by
      simp only [bne_iff_ne]
      scalar_tac
    have : left.val ≠ right.val := fun e => h (congrArg List.length e)
    simp [c, this]

private theorem strip_prefix_cases (text start : Slice U8) :
    (∃ rest, crate_layout.strip_prefix text start = ok (some rest) ∧ text.val = start.val ++ rest.val) ∨
      (crate_layout.strip_prefix text start = ok none ∧ ∀ rest, text.val ≠ start.val ++ rest) := by
  unfold crate_layout.strip_prefix
  by_cases h : start.val.length ≤ text.val.length
  · have c : ¬ Slice.len start > Slice.len text := by scalar_tac
    obtain ⟨⟨a, b⟩, e, h1, h2, ha, hb⟩ :=
      ok_of (core.slice.Slice.split_at.spec text (Slice.len start) (by scalar_tac))
    have hlen : (Slice.len start).val = start.val.length := by scalar_tac
    rw [hlen] at ha hb
    simp only [c, ite_false, e, bind_ok, equal_eq]
    by_cases same : a.val = start.val
    · left
      refine ⟨b, by simp [same], ?_⟩
      rw [← same, ha, hb, List.take_append_drop]
    · right
      refine ⟨by simp [same], fun rest whole => same ?_⟩
      rw [ha, whole, List.take_left]
  · right
    have c : Slice.len start > Slice.len text := by scalar_tac
    refine ⟨by simp [c], fun rest whole => h ?_⟩
    rw [whole, List.length_append]
    exact Nat.le_add_right _ _

private theorem ends_with_eq (text last : Slice U8) :
    crate_layout.ends_with text last = ok (decide (last.val <:+ text.val)) := by
  unfold crate_layout.ends_with
  by_cases h : last.val.length ≤ text.val.length
  · have c : ¬ Slice.len last > Slice.len text := by scalar_tac
    obtain ⟨at', e, hat⟩ :=
      ok_of (Usize.sub_spec (x := Slice.len text) (y := Slice.len last) (by scalar_tac))
    obtain ⟨⟨a, b⟩, es, _, _, _, hb⟩ :=
      ok_of (core.slice.Slice.split_at.spec text at' (by scalar_tac))
    have hlen : at'.val = text.val.length - last.val.length := by scalar_tac
    simp only [c, ite_false, e, es, bind_ok, uncurry_apply_pair, equal_eq]
    rw [hb, hlen]
    exact congrArg ok (decide_eq_decide.mpr (eq_comm.trans List.suffix_iff_eq_drop.symm))
  · have c : Slice.len last > Slice.len text := by scalar_tac
    have : ¬ last.val <:+ text.val := fun s => h s.length_le
    simp [c, this]

/-! ### Paths -/

private theorem split_at_first (u : U8) (l : List U8) (h : u ∈ l) :
    ∃ after, l = l.takeWhile (· != u) ++ u :: after := by
  induction l with
  | nil => simp at h
  | cons v l ih =>
    by_cases e : v = u
    · exact ⟨l, by simp [e]⟩
    · obtain ⟨after, whole⟩ := ih ((List.mem_cons.mp h).resolve_left (Ne.symm e))
      refine ⟨after, ?_⟩
      rw [List.takeWhile_cons_of_pos (by simpa using e), List.cons_append, ← whole]

private theorem not_in_scan (u : U8) (l : List U8) : u ∉ l.takeWhile (· != u) := by
  induction l with
  | nil => simp
  | cons v l ih =>
    by_cases e : v = u
    · simp [e]
    · rw [List.takeWhile_cons_of_pos (by simpa using e), List.mem_cons]
      exact not_or.mpr ⟨Ne.symm e, ih⟩

private theorem scan_all (u : U8) (l : List U8) (h : u ∉ l) : l.takeWhile (· != u) = l := by
  induction l with
  | nil => rfl
  | cons v l ih =>
    have h := not_or.mp (List.mem_cons.not.mp h)
    rw [List.takeWhile_cons_of_pos (by simpa using Ne.symm h.1), ih h.2]

private theorem first_slash_loop_spec (text : Slice U8) (index : Usize) :
    crate_layout.first_slash_loop text index
      ⦃ r => r.val = index.val + ((text.val.drop index.val).takeWhile (· != 47#u8)).length ⦄ := by
  unfold crate_layout.first_slash_loop
  by_cases hi : index.val < text.val.length
  · have ci : index < Slice.len text := by scalar_tac
    simp only [ci, ite_true]
    rw [List.drop_eq_getElem_cons hi]
    apply WP.spec_bind (Slice.index_usize_spec text index hi)
    intro u hu
    rw [← hu]
    by_cases e : u = 47#u8
    · simp [e, crate_layout.SLASH]
    · simp only [crate_layout.SLASH, e, ite_false]
      apply WP.spec_bind (Usize.add_spec (by scalar_tac))
      intro next hnext
      have hn : next.val = index.val + 1 := by scalar_tac
      refine WP.spec_mono (first_slash_loop_spec text next) ?_
      intro r hr
      rw [hr, hn]
      simp [e, Nat.add_assoc, Nat.add_comm 1]
  · have ci : ¬ index < Slice.len text := by scalar_tac
    simp [ci, List.drop_eq_nil_of_le (not_lt.mp hi)]
termination_by text.val.length - index.val
decreasing_by scalar_tac

private theorem split_at_slash_cases (text : Slice U8) :
    (∃ before after, crate_layout.split_at_slash text = ok (some (before, after)) ∧
        text.val = before.val ++ 47#u8 :: after.val ∧ 47#u8 ∉ before.val) ∨
      (crate_layout.split_at_slash text = ok none ∧ 47#u8 ∉ text.val) := by
  obtain ⟨r, er, hr⟩ := ok_of (first_slash_loop_spec text 0#usize)
  have hr : r.val = (text.val.takeWhile (· != 47#u8)).length := by simpa using hr
  unfold crate_layout.split_at_slash crate_layout.first_slash
  simp only [er, bind_ok]
  by_cases h : 47#u8 ∈ text.val
  · left
    obtain ⟨before, after, whole, scan⟩ : ∃ before after,
        text.val = before ++ 47#u8 :: after ∧ text.val.takeWhile (· != 47#u8) = before := by
      obtain ⟨after, whole⟩ := split_at_first _ _ h
      exact ⟨_, after, whole, rfl⟩
    rw [scan] at hr
    have hlt : r.val < text.val.length := by
      rw [hr, whole, List.length_append, List.length_cons]
      exact Nat.lt_add_of_pos_right (Nat.succ_pos _)
    obtain ⟨⟨a, others⟩, e1, _, l1, ha, ho⟩ :=
      ok_of (core.slice.Slice.split_at.spec text r (by scalar_tac))
    obtain ⟨⟨s, b⟩, e2, _, _, _, hb⟩ :=
      ok_of (core.slice.Slice.split_at.spec others 1#usize (by scalar_tac))
    have ha : a.val = before := by
      rw [ha, hr, whole]
      exact List.take_left
    have ho : others.val = 47#u8 :: after := by
      rw [ho, hr, whole]
      exact List.drop_left
    have hb : b.val = after := by simp [hb, ho]
    refine ⟨a, b, by simp [hlt, e1, e2], ?_, ?_⟩
    · rw [ha, hb]
      exact whole
    · rw [ha, ← scan]
      exact not_in_scan _ _
  · right
    have c : ¬ r.val < text.val.length := by
      rw [hr, scan_all _ _ h]
      exact Nat.lt_irrefl _
    exact ⟨by simp [c], h⟩

private theorem first_split_unique {u : U8} {a b a' b' : List U8} (h : a ++ u :: b = a' ++ u :: b')
    (ha : u ∉ a) (ha' : u ∉ a') : a = a' ∧ b = b' := by
  induction a generalizing a' with
  | nil =>
    cases a' with
    | nil => exact ⟨rfl, by simpa using h⟩
    | cons x a' =>
      simp only [List.nil_append, List.cons_append, List.cons.injEq] at h
      exact absurd (by simp [h.1]) ha'
  | cons x a ih =>
    cases a' with
    | nil =>
      simp only [List.nil_append, List.cons_append, List.cons.injEq] at h
      exact absurd (by simp [h.1]) ha
    | cons y a' =>
      simp only [List.cons_append, List.cons.injEq] at h
      obtain ⟨e, e'⟩ := ih h.2 (fun m => ha (by simp [m])) (fun m => ha' (by simp [m]))
      exact ⟨by rw [h.1, e], e'⟩

private theorem slash_eq : ascii "/" = [47#u8] := by decide

private theorem no_slash (l : List U8) : (∀ byte ∈ l, [byte] ≠ ascii "/") ↔ 47#u8 ∉ l := by
  rw [slash_eq]
  constructor
  · exact fun h m => h _ m rfl
  · intro h byte m e
    simp only [List.cons.injEq, and_true] at e
    exact h (e ▸ m)

private theorem placed_iff (path group role : List U8) :
    Placed path group role ↔ path = ascii "crates/" ++ (group ++ 47#u8 :: role) ∧
      group ≠ [] ∧ role ≠ [] ∧ 47#u8 ∉ group ∧ 47#u8 ∉ role := by
  constructor
  · rintro ⟨h, hg, hr, sg, sr⟩
    exact ⟨by simpa [slash_eq] using h, hg, hr, (no_slash _).mp sg, (no_slash _).mp sr⟩
  · rintro ⟨h, hg, hr, sg, sr⟩
    exact ⟨by simpa [slash_eq] using h, hg, hr, (no_slash _).mpr sg, (no_slash _).mpr sr⟩

/-- A path has at most one group and one role. -/
theorem placed_unique {path group role group' role' : List U8} (h : Placed path group role)
    (h' : Placed path group' role') : group = group' ∧ role = role' := by
  obtain ⟨e, _, _, sg, _⟩ := (placed_iff _ _ _).mp h
  obtain ⟨e', _, _, sg', _⟩ := (placed_iff _ _ _).mp h'
  exact first_split_unique (List.append_cancel_left (e.symm.trans e')) sg sg'

private theorem crates_eq : (Array.to_slice crate_layout.CRATES).val = ascii "crates/" := by
  rw [Array.val_to_slice]
  simp only [crate_layout.CRATES]
  decide

private theorem bundle_eq : (Array.to_slice crate_layout.BUNDLE).val = ascii "bundle" := by
  rw [Array.val_to_slice]
  simp only [crate_layout.BUNDLE]
  decide

private theorem domain_eq : (Array.to_slice crate_layout.DOMAIN_SUFFIX).val = ascii "-domain" := by
  rw [Array.val_to_slice]
  simp only [crate_layout.DOMAIN_SUFFIX]
  decide

private theorem bare_domain_eq : (Array.to_slice crate_layout.DOMAIN).val = ascii "domain" := by
  rw [Array.val_to_slice]
  simp only [crate_layout.DOMAIN]
  decide

private theorem kernel_domain_eq :
    (Array.to_slice crate_layout.KERNEL_DOMAIN).val = ascii "kernel-domain" := by
  rw [Array.val_to_slice]
  simp only [crate_layout.KERNEL_DOMAIN]
  decide

private theorem typed_domain_eq :
    (Array.to_slice crate_layout.TYPED_DOMAIN).val = ascii "typed-domain" := by
  rw [Array.val_to_slice]
  simp only [crate_layout.TYPED_DOMAIN]
  decide

private theorem fraktor_eq : (Array.to_slice crate_layout.NAME_PREFIX).val = ascii "fraktor-" := by
  rw [Array.val_to_slice]
  simp only [crate_layout.NAME_PREFIX]
  decide

private theorem hyphen_eq : (Array.to_slice crate_layout.HYPHEN).val = ascii "-" := by
  rw [Array.val_to_slice]
  simp only [crate_layout.HYPHEN]
  decide

private theorem placement_cases (path : Slice U8) :
    (∃ group role, crate_layout.placement path = ok (some (group, role)) ∧
        Placed path.val group.val role.val) ∨
      (crate_layout.placement path = ok none ∧ ¬ ∃ group role, Placed path.val group role) := by
  unfold crate_layout.placement
  simp only [lift, bind_ok]
  rcases strip_prefix_cases path (Array.to_slice crate_layout.CRATES) with ⟨below, e, h⟩ | ⟨e, h⟩
  · rw [crates_eq] at h
    simp only [e, bind_ok]
    rcases split_at_slash_cases below with ⟨group, role, e, hb, sg⟩ | ⟨e, hb⟩
    · have unique : ∀ g r, Placed path.val g r → g = group.val ∧ r = role.val := by
        intro g r p
        obtain ⟨e, _, _, s, _⟩ := (placed_iff _ _ _).mp p
        rw [h, hb] at e
        exact first_split_unique (List.append_cancel_left e).symm s sg
      simp only [e, bind_ok,
        core.slice.Slice.is_empty, Slice.length, List.length_eq_zero_iff]
      by_cases hg : group.val = []
      · right
        refine ⟨by simp [hg], ?_⟩
        rintro ⟨g, r, p⟩
        exact p.group_nonempty ((unique g r p).1.trans hg)
      · by_cases hr : role.val = []
        · right
          refine ⟨by simp [hg, hr], ?_⟩
          rintro ⟨g, r, p⟩
          exact p.role_nonempty ((unique g r p).2.trans hr)
        · rcases split_at_slash_cases role with ⟨a, b, e2, hs, _⟩ | ⟨e2, hs⟩
          · right
            refine ⟨by simp [hg, hr, e2], ?_⟩
            rintro ⟨g, r, p⟩
            have s := ((placed_iff _ _ _).mp p).2.2.2.2
            rw [(unique g r p).2, hs] at s
            exact s (by simp)
          · left
            exact ⟨group, role, by simp [hg, hr, e2],
              (placed_iff _ _ _).mpr ⟨by rw [h, hb], hg, hr, sg, hs⟩⟩
    · right
      refine ⟨by simp [e], ?_⟩
      rintro ⟨g, r, p⟩
      have e := ((placed_iff _ _ _).mp p).1
      rw [h] at e
      exact hb (by rw [List.append_cancel_left e]; simp)
  · right
    refine ⟨by simp [e], ?_⟩
    rintro ⟨g, r, p⟩
    exact h _ (by rw [crates_eq]; exact ((placed_iff _ _ _).mp p).1)

/-! ### Tables -/

private theorem lists_loop_eq (rows : Slice (alloc.vec.Vec U8)) (path : Slice U8) (index : Usize) :
    crate_layout.lists_loop rows path index = ok (decide (path.val ∈ (rowsOf rows).drop index.val)) := by
  unfold crate_layout.lists_loop
  by_cases hi : index.val < rows.val.length
  · have ci : index < Slice.len rows := by scalar_tac
    obtain ⟨row, er, hr⟩ := ok_of (Slice.index_usize_spec rows index hi)
    obtain ⟨next, en, hn⟩ := ok_of (Usize.add_spec (x := index) (y := 1#usize) (by scalar_tac))
    have hn : next.val = index.val + 1 := by scalar_tac
    have here : (rowsOf rows).drop index.val = row.val :: (rowsOf rows).drop (index.val + 1) := by
      rw [List.drop_eq_getElem_cons (by simpa [rowsOf] using hi)]
      simp [rowsOf, hr]
    simp only [ci, ite_true, er, bind_ok, equal_eq, en, here, alloc.vec.Vec.deref]
    by_cases e : row.val = path.val
    · simp [e]
    · rw [lists_loop_eq rows path next, hn]
      simp [e, Ne.symm e]
  · have ci : ¬ index < Slice.len rows := by scalar_tac
    have rest : (rowsOf rows).drop index.val = [] :=
      List.drop_eq_nil_of_le (by simpa [rowsOf] using not_lt.mp hi)
    simp [ci, rest]
termination_by rows.val.length - index.val
decreasing_by scalar_tac

private theorem lists_eq (rows : Slice (alloc.vec.Vec U8)) (path : Slice U8) :
    crate_layout.lists rows path = ok (decide (path.val ∈ rowsOf rows)) := by
  simpa [crate_layout.lists] using lists_loop_eq rows path 0#usize

/-- A table lists a path exactly when one of its rows is the path. The command calls a row stale when the
directories of the manifests do not list it. -/
theorem lists_iff (rows : Slice (alloc.vec.Vec U8)) (path : Slice U8) :
    ∃ answer, crate_layout.lists rows path = ok answer ∧ (answer = true ↔ path.val ∈ rowsOf rows) :=
  ⟨_, lists_eq rows path, by simp⟩

/-- Every run says something about the frozen crates, and asks for the end of the table exactly when it
has no row. -/
theorem notice_iff (frozen : Slice (alloc.vec.Vec U8)) :
    ∃ notice, crate_layout.notice_for frozen = ok notice ∧
      (notice = .EmptyTable ↔ rowsOf frozen = []) ∧ (notice = .EachCrate ↔ rowsOf frozen ≠ []) := by
  unfold crate_layout.notice_for
  by_cases h : frozen.val = []
  · exact ⟨.EmptyTable, by simp [core.slice.Slice.is_empty, Slice.length, h], by simp [rowsOf, h]⟩
  · exact ⟨.EachCrate, by simp [core.slice.Slice.is_empty, Slice.length, h], by simp [rowsOf, h]⟩

private theorem first_row_loop_spec (pinned : Slice crate_layout.pinned_name.PinnedName)
    (path : Slice U8) (index : Usize) (inside : index.val ≤ pinned.val.length) :
    ∃ row, crate_layout.first_row_loop pinned path index = ok row ∧
      ((row.val = pinned.val.length ∧
          ((pinsOf pinned).drop index.val).find? (·.1 = path.val) = none) ∨
        ∃ h : row.val < pinned.val.length,
          ((pinsOf pinned).drop index.val).find? (·.1 = path.val) =
            some (pinned.val[row.val].path.val, pinned.val[row.val].«name».val)) := by
  unfold crate_layout.first_row_loop
  by_cases hi : index.val < pinned.val.length
  · have ci : index < Slice.len pinned := by scalar_tac
    obtain ⟨pin, ep, hp⟩ := ok_of (Slice.index_usize_spec pinned index hi)
    obtain ⟨next, en, hn⟩ := ok_of (Usize.add_spec (x := index) (y := 1#usize) (by scalar_tac))
    have hn : next.val = index.val + 1 := by scalar_tac
    have here : (pinsOf pinned).drop index.val =
        (pin.path.val, pin.«name».val) :: (pinsOf pinned).drop (index.val + 1) := by
      rw [List.drop_eq_getElem_cons (by simpa [pinsOf] using hi)]
      simp [pinsOf, hp]
    simp only [ci, ite_true, ep, bind_ok, equal_eq, en, here, alloc.vec.Vec.deref]
    by_cases e : pin.path.val = path.val
    · refine ⟨index, by simp [e], Or.inr ⟨hi, ?_⟩⟩
      simp [e, ← hp]
    · obtain ⟨row, er, h⟩ := first_row_loop_spec pinned path next (by scalar_tac)
      rw [hn] at h
      refine ⟨row, by simp [e, er], ?_⟩
      simpa [List.find?_cons, e] using h
  · have ci : ¬ index < Slice.len pinned := by scalar_tac
    refine ⟨index, by simp [ci], Or.inl ⟨by scalar_tac, ?_⟩⟩
    rw [List.drop_eq_nil_of_le (by simpa [pinsOf] using not_lt.mp hi)]
    rfl
termination_by pinned.val.length - index.val
decreasing_by scalar_tac

private theorem pinned_name_cases (pinned : Slice crate_layout.pinned_name.PinnedName)
    (path : Slice U8) :
    ∃ found, crate_layout.pinned_name pinned path = ok found ∧
      found.map (·.val) = ((pinsOf pinned).find? (·.1 = path.val)).map (·.2) := by
  obtain ⟨row, er, h⟩ := first_row_loop_spec pinned path 0#usize (by simp)
  unfold crate_layout.pinned_name crate_layout.first_row
  simp only [er, bind_ok]
  have start : (pinsOf pinned).drop (0#usize : Usize).val = pinsOf pinned := by simp
  rw [start] at h
  rcases h with ⟨hr, h⟩ | ⟨hr, h⟩
  · have c : ¬ row.val < pinned.val.length := by
      rw [hr]
      exact Nat.lt_irrefl _
    refine ⟨none, by simp [c], ?_⟩
    simp [h]
  · obtain ⟨pin, ep, hp⟩ := ok_of (Slice.index_usize_spec pinned row hr)
    refine ⟨some (alloc.vec.Vec.deref pin.«name»), by simp [hr, ep], ?_⟩
    simp [h, alloc.vec.Vec.deref, ← hp]

/-! ### Names -/

private theorem expected_name_cases (pinned : Slice crate_layout.pinned_name.PinnedName)
    (path group role : Slice U8) :
    ∃ found expected, crate_layout.pinned_name pinned path = ok found ∧
      crate_layout.expected_name group role found = ok expected ∧
      shown expected = requiredName (pinsOf pinned) path.val group.val role.val := by
  obtain ⟨found, e, h⟩ := pinned_name_cases pinned path
  unfold crate_layout.expected_name requiredName
  cases found with
  | some crate_name =>
    refine ⟨some crate_name, .Pinned crate_name, e, rfl, ?_⟩
    cases f : (pinsOf pinned).find? (·.1 = path.val) with
    | none => simp [f] at h
    | some row => simpa [f, shown] using h
  | none =>
    have f : (pinsOf pinned).find? (·.1 = path.val) = none := by
      cases f : (pinsOf pinned).find? (·.1 = path.val) with
      | none => rfl
      | some row => simp [f] at h
    simp only [lift, bind_ok, equal_eq, bundle_eq, f]
    by_cases b : role.val = ascii "bundle"
    · exact ⟨none, .Bundle group, e, by simp [b], by simp [shown, nameOfPath, b]⟩
    · exact ⟨none, .Role group role, e, by simp [b], by simp [shown, nameOfPath, b]⟩

private theorem is_joined_eq (text group role : Slice U8) :
    crate_layout.is_joined text group role =
      ok (decide (text.val = group.val ++ (ascii "-" ++ role.val))) := by
  unfold crate_layout.is_joined
  rcases strip_prefix_cases text group with ⟨rest, e, h⟩ | ⟨e, h⟩
  · simp only [e, bind_ok, lift]
    rcases strip_prefix_cases rest (Array.to_slice crate_layout.HYPHEN) with ⟨last, e, h'⟩ | ⟨e, h'⟩
    · rw [hyphen_eq] at h'
      simp [e, equal_eq, h, h']
    · rw [hyphen_eq] at h'
      simp [e, h, h' role.val]
  · simp [e, h (ascii "-" ++ role.val)]

private theorem is_named_eq (crate_name : Slice U8) (expected : crate_layout.expected_name.ExpectedName) :
    crate_layout.is_named crate_name expected = ok (decide (crate_name.val = shown expected)) := by
  unfold crate_layout.is_named
  cases expected with
  | Pinned pinned => exact equal_eq _ _
  | Bundle group =>
    simp only [lift, bind_ok, shown]
    rcases strip_prefix_cases crate_name (Array.to_slice crate_layout.NAME_PREFIX) with ⟨rest, e, h⟩ | ⟨e, h⟩
    · rw [fraktor_eq] at h
      simp [e, equal_eq, h]
    · rw [fraktor_eq] at h
      simp [e, h group.val]
  | Role group role =>
    simp only [lift, bind_ok, shown]
    rcases strip_prefix_cases crate_name (Array.to_slice crate_layout.NAME_PREFIX) with ⟨rest, e, h⟩ | ⟨e, h⟩
    · rw [fraktor_eq] at h
      simp [e, is_joined_eq, h]
    · rw [fraktor_eq] at h
      simp [e, h (group.val ++ (ascii "-" ++ role.val))]

private theorem ends_in_domain_iff (directory : List U8) :
    EndsInDomain directory ↔ ascii "-domain" <:+ directory :=
  ⟨fun ⟨stem, h⟩ => ⟨stem, h.symm⟩, fun ⟨stem, h⟩ => ⟨stem, h.symm⟩⟩

private theorem is_domain_role_cases (role : Slice U8) :
    ∃ answer, crate_layout.is_domain_role role = ok answer ∧ (answer = true ↔ IsDomainRole role.val) := by
  unfold crate_layout.is_domain_role IsDomainRole
  simp only [lift, bind_ok, equal_eq, ends_with_eq, bare_domain_eq, domain_eq, ends_in_domain_iff]
  by_cases h : role.val = ascii "domain"
  · exact ⟨true, by simp [h], by simp [h]⟩
  · exact ⟨decide (ascii "-domain" <:+ role.val), by simp [h], by simp [h]⟩

private theorem is_allowed_domain_role_cases (role : Slice U8) :
    ∃ answer, crate_layout.is_allowed_domain_role role = ok answer ∧
      (answer = true ↔ role.val ∈ domainRoles) := by
  unfold crate_layout.is_allowed_domain_role domainRoles
  simp only [lift, bind_ok, equal_eq, kernel_domain_eq, typed_domain_eq]
  by_cases h : role.val = ascii "kernel-domain"
  · exact ⟨true, by simp [h], by simp [h]⟩
  · exact ⟨decide (role.val = ascii "typed-domain"), by simp [h], by simp [h]⟩

private theorem is_misplaced_domain_cases (group role : Slice U8) :
    ∃ answer, crate_layout.is_misplaced_domain group role = ok answer ∧
      (answer = true ↔ EndsInDomain group.val ∨ (IsDomainRole role.val ∧ role.val ∉ domainRoles)) := by
  obtain ⟨domain, ed, hd⟩ := is_domain_role_cases role
  obtain ⟨allowed, ea, ha⟩ := is_allowed_domain_role_cases role
  unfold crate_layout.is_misplaced_domain
  simp only [lift, bind_ok, ends_with_eq, domain_eq, ed, ea, ← hd, ← ha, ends_in_domain_iff]
  by_cases h : ascii "-domain" <:+ group.val
  · exact ⟨true, by simp [h], by simp [h]⟩
  · exact ⟨domain && !allowed, by cases domain <;> simp [h], by simp [h]⟩

/-! ### Verdicts -/

/-- What `verdict` says about a crate with this path and name. -/
private def Justified (path : List U8) (crate_name : Option (List U8)) (pinned : List (List U8 × List U8))
    (frozen : List (List U8)) (verdict : LayoutVerdict) : Prop :=
  match verdict with
  | .WrongDepth => ¬ ∃ group role, Placed path group role
  | .WrongDomainRole => ∃ group role, Placed path group role ∧ ¬ MayKeepRole frozen path group role
  | .Accepted => ∃ group role, Placed path group role ∧ MayKeepRole frozen path group role ∧
      crate_name = some (requiredName pinned path group role)
  | .WrongName expected => ∃ group role, Placed path group role ∧ MayKeepRole frozen path group role ∧
      crate_name ≠ some (requiredName pinned path group role) ∧
      shown expected = requiredName pinned path group role

/-- The command gives a verdict for every input, and the verdict is justified. -/
private theorem judge_cases (path : Slice U8) (crate_name : Option (Slice U8))
    (pinned : Slice crate_layout.pinned_name.PinnedName) (frozen : Slice (alloc.vec.Vec U8)) :
    ∃ verdict, crate_layout.judge_crate path crate_name pinned frozen = ok verdict ∧
      Justified path.val (crate_name.map (·.val)) (pinsOf pinned) (rowsOf frozen) verdict := by
  unfold crate_layout.judge_crate
  rcases placement_cases path with ⟨group, role, e, placed⟩ | ⟨e, nowhere⟩
  · obtain ⟨misplaced, es, hs⟩ := is_misplaced_domain_cases group role
    obtain ⟨found, expected, ef, ee, hn⟩ := expected_name_cases pinned path group role
    have named : MayKeepRole (rowsOf frozen) path.val group.val role.val →
        ∃ verdict, (match crate_name with
          | none => ok (LayoutVerdict.WrongName expected)
          | some name1 => do
            let b ← crate_layout.is_named name1 expected
            if b then ok LayoutVerdict.Accepted else ok (LayoutVerdict.WrongName expected)) =
              ok verdict ∧
          Justified path.val (crate_name.map (·.val)) (pinsOf pinned) (rowsOf frozen) verdict := by
      intro may
      cases crate_name with
      | none => exact ⟨_, rfl, group.val, role.val, placed, may, by simp, hn⟩
      | some crate_name =>
        by_cases h : crate_name.val = shown expected
        · exact ⟨.Accepted, by simp [is_named_eq, h], group.val, role.val, placed, may, by simp [h, hn]⟩
        · exact ⟨.WrongName expected, by simp [is_named_eq, h], group.val, role.val, placed, may,
            by simpa [← hn] using h, hn⟩
    simp only [e, es, bind_ok, uncurry_apply_pair, lists_eq, ef, ee]
    cases misplaced with
    | false =>
      have free : ¬ EndsInDomain group.val ∧ (IsDomainRole role.val → role.val ∈ domainRoles) := by
        simpa using hs
      cases crate_name <;> simpa using named (Or.inr free)
    | true =>
      have wrong := hs.mp rfl
      by_cases listed : path.val ∈ rowsOf frozen
      · cases crate_name <;> simpa [listed] using named (Or.inl listed)
      · refine ⟨.WrongDomainRole, by simp [listed], group.val, role.val, placed, ?_⟩
        rintro (h | ⟨group_free, allowed⟩)
        · exact listed h
        · exact wrong.elim group_free fun ⟨domain, other⟩ => other (allowed domain)
  · exact ⟨.WrongDepth, by simp [e], nowhere⟩

/-- A crate passes exactly when it is two directories below `crates/`, its role is not one that only the
frozen crates keep, and it has the one name that its path or its pinned row asks for. -/
theorem accepted_iff (path : Slice U8) (crate_name : Option (Slice U8))
    (pinned : Slice crate_layout.pinned_name.PinnedName) (frozen : Slice (alloc.vec.Vec U8)) :
    crate_layout.judge_crate path crate_name pinned frozen = ok .Accepted ↔
      ∃ group role, Placed path.val group role ∧
        MayKeepRole (rowsOf frozen) path.val group role ∧
        crate_name.map (·.val) = some (requiredName (pinsOf pinned) path.val group role) := by
  obtain ⟨verdict, e, h⟩ := judge_cases path crate_name pinned frozen
  rw [e, ok.injEq]
  constructor
  · rintro rfl
    exact h
  · rintro ⟨g, r, p, may, named⟩
    cases verdict with
    | Accepted => rfl
    | WrongDepth => exact absurd ⟨g, r, p⟩ h
    | WrongDomainRole =>
      obtain ⟨g', r', p', no⟩ := h
      obtain ⟨rfl, rfl⟩ := placed_unique p p'
      exact absurd may no
    | WrongName expected =>
      obtain ⟨g', r', p', _, no, _⟩ := h
      obtain ⟨rfl, rfl⟩ := placed_unique p p'
      exact absurd named no

/-- The depth is wrong exactly when the path has no group and role, whatever the name and the tables. -/
theorem wrong_depth_iff (path : Slice U8) (crate_name : Option (Slice U8))
    (pinned : Slice crate_layout.pinned_name.PinnedName) (frozen : Slice (alloc.vec.Vec U8)) :
    crate_layout.judge_crate path crate_name pinned frozen = ok .WrongDepth ↔
      ¬ ∃ group role, Placed path.val group role := by
  obtain ⟨verdict, e, h⟩ := judge_cases path crate_name pinned frozen
  rw [e, ok.injEq]
  constructor
  · rintro rfl
    exact h
  · intro no
    cases verdict with
    | WrongDepth => rfl
    | Accepted | WrongDomainRole | WrongName =>
      obtain ⟨g, r, p, _⟩ := h
      exact absurd ⟨g, r, p⟩ no

/-- The role is wrong exactly when the path has no frozen row, and the group ends in `-domain` or the role
is a domain role other than `kernel-domain` and `typed-domain`. The name and the pinned rows have no say. -/
theorem wrong_domain_role_iff (path : Slice U8) (crate_name : Option (Slice U8))
    (pinned : Slice crate_layout.pinned_name.PinnedName) (frozen : Slice (alloc.vec.Vec U8)) :
    crate_layout.judge_crate path crate_name pinned frozen = ok .WrongDomainRole ↔
      path.val ∉ rowsOf frozen ∧
        ∃ group role, Placed path.val group role ∧
          (EndsInDomain group ∨ (IsDomainRole role ∧ role ∉ domainRoles)) := by
  have split : ∀ group role, ¬ MayKeepRole (rowsOf frozen) path.val group role ↔
      path.val ∉ rowsOf frozen ∧ (EndsInDomain group ∨ (IsDomainRole role ∧ role ∉ domainRoles)) := by
    intro group role
    unfold MayKeepRole
    rw [not_or, not_and_or, not_not, Classical.not_imp]
  obtain ⟨verdict, e, h⟩ := judge_cases path crate_name pinned frozen
  rw [e, ok.injEq]
  constructor
  · rintro rfl
    obtain ⟨g, r, p, no⟩ := h
    exact ⟨((split g r).mp no).1, g, r, p, ((split g r).mp no).2⟩
  · rintro ⟨unlisted, g, r, p, ends⟩
    have no := (split g r).mpr ⟨unlisted, ends⟩
    cases verdict with
    | WrongDomainRole => rfl
    | WrongDepth => exact absurd ⟨g, r, p⟩ h
    | Accepted | WrongName =>
      obtain ⟨g', r', p', may, _⟩ := h
      obtain ⟨rfl, rfl⟩ := placed_unique p p'
      exact absurd may no

/-- The name is wrong exactly when everything else is right and the crate has no name or another one. The
report then shows the one name that would pass. -/
theorem wrong_name_iff (path : Slice U8) (crate_name : Option (Slice U8))
    (pinned : Slice crate_layout.pinned_name.PinnedName) (frozen : Slice (alloc.vec.Vec U8))
    (report : List U8) :
    (∃ expected, crate_layout.judge_crate path crate_name pinned frozen = ok (.WrongName expected) ∧
        shown expected = report) ↔
      ∃ group role, Placed path.val group role ∧
        MayKeepRole (rowsOf frozen) path.val group role ∧
        report = requiredName (pinsOf pinned) path.val group role ∧
        crate_name.map (·.val) ≠ some report := by
  obtain ⟨verdict, e, h⟩ := judge_cases path crate_name pinned frozen
  rw [e]
  constructor
  · rintro ⟨expected, same, rfl⟩
    rw [ok.injEq] at same
    subst same
    obtain ⟨g, r, p, may, no, hn⟩ := h
    exact ⟨g, r, p, may, hn, hn ▸ no⟩
  · rintro ⟨g, r, p, may, rfl, no⟩
    cases verdict with
    | WrongDepth => exact absurd ⟨g, r, p⟩ h
    | WrongDomainRole =>
      obtain ⟨g', r', p', no'⟩ := h
      obtain ⟨rfl, rfl⟩ := placed_unique p p'
      exact absurd may no'
    | Accepted =>
      obtain ⟨g', r', p', _, named⟩ := h
      obtain ⟨rfl, rfl⟩ := placed_unique p p'
      exact absurd named no
    | WrongName expected =>
      obtain ⟨g', r', p', _, _, hn⟩ := h
      obtain ⟨rfl, rfl⟩ := placed_unique p p'
      exact ⟨expected, rfl, hn⟩

/-! ### Consequences -/

/-- No name and no row of a table saves a crate that is one directory below `crates/`. -/
theorem one_level_is_wrong_depth (path directory : Slice U8) (crate_name : Option (Slice U8))
    (pinned : Slice crate_layout.pinned_name.PinnedName) (frozen : Slice (alloc.vec.Vec U8))
    (below : path.val = ascii "crates/" ++ directory.val) (one : ∀ byte ∈ directory.val, [byte] ≠ ascii "/") :
    crate_layout.judge_crate path crate_name pinned frozen = ok .WrongDepth := by
  rw [wrong_depth_iff]
  rintro ⟨g, r, p⟩
  have e := ((placed_iff _ _ _).mp p).1
  rw [below] at e
  exact (no_slash _).mp one (by rw [List.append_cancel_left e]; simp)

/-- Two names never pass at one path, so a pinned path does not also keep the name of its path. -/
theorem one_name_for_one_path (path crate_name crate_name' : Slice U8)
    (pinned : Slice crate_layout.pinned_name.PinnedName) (frozen : Slice (alloc.vec.Vec U8))
    (h : crate_layout.judge_crate path (some crate_name) pinned frozen = ok .Accepted)
    (h' : crate_layout.judge_crate path (some crate_name') pinned frozen = ok .Accepted) :
    crate_name.val = crate_name'.val := by
  obtain ⟨g, r, p, _, e⟩ := (accepted_iff _ _ _ _).mp h
  obtain ⟨g', r', p', _, e'⟩ := (accepted_iff _ _ _ _).mp h'
  obtain ⟨rfl, rfl⟩ := placed_unique p p'
  simpa using e.trans e'.symm

/-- The freeze covers the paths that it lists and no other crate: elsewhere the group of an accepted crate
does not end in `-domain`, and a domain role is `kernel-domain` or `typed-domain`. -/
theorem freeze_covers_listed_paths_only (path : Slice U8) (crate_name : Option (Slice U8))
    (pinned : Slice crate_layout.pinned_name.PinnedName) (frozen : Slice (alloc.vec.Vec U8))
    (unlisted : path.val ∉ rowsOf frozen)
    (h : crate_layout.judge_crate path crate_name pinned frozen = ok .Accepted) :
    ∃ group role, Placed path.val group role ∧ ¬ EndsInDomain group ∧
      (IsDomainRole role → role = ascii "kernel-domain" ∨ role = ascii "typed-domain") := by
  obtain ⟨g, r, p, may, _⟩ := (accepted_iff _ _ _ _).mp h
  obtain ⟨group_free, allowed⟩ := may.resolve_left unlisted
  exact ⟨g, r, p, group_free, fun domain => by simpa [domainRoles] using allowed domain⟩

/-- A crate with the bare role `domain` passes at a path that the table lists, and nowhere else. -/
theorem bare_domain_needs_a_row (path group : Slice U8) (crate_name : Option (Slice U8))
    (pinned : Slice crate_layout.pinned_name.PinnedName) (frozen : Slice (alloc.vec.Vec U8))
    (placed : Placed path.val group.val (ascii "domain")) (unlisted : path.val ∉ rowsOf frozen) :
    crate_layout.judge_crate path crate_name pinned frozen = ok .WrongDomainRole :=
  (wrong_domain_role_iff _ _ _ _).mpr
    ⟨unlisted, group.val, _, placed, Or.inr ⟨Or.inl rfl, by unfold domainRoles; decide⟩⟩

/-- The definitions of `Spec` on names of this repository. The roles `domain` and `kernel-domain` are domain
roles, `subdomain` is none, and one hyphen is part of a group name. -/
theorem spec_examples :
    Placed (ascii "crates/coordination/bundle") (ascii "coordination") (ascii "bundle") ∧
      nameOfPath (ascii "coordination") (ascii "bundle") = ascii "fraktor-coordination" ∧
      nameOfPath (ascii "distributed-data") (ascii "domain") = ascii "fraktor-distributed-data-domain" ∧
      IsDomainRole (ascii "domain") ∧ ¬ IsDomainRole (ascii "subdomain") ∧
      IsDomainRole (ascii "kernel-domain") ∧ EndsInDomain (ascii "foo-domain") := by
  refine ⟨⟨by decide, by decide, by decide, by decide, by decide⟩, by decide, by decide, ?_, ?_, ?_, ?_⟩ <;>
    simp only [IsDomainRole, ends_in_domain_iff] <;> decide

end CrateLayout.Proofs
