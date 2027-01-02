-- SPDX-License-Identifier: Apache-2.0
import PekkoDifferences.Funs
import PekkoDifferences.Spec

/-! The decisions of `tools/xtask/check-domain/src/pekko_differences.rs` meet `PekkoDifferences.Spec`
(#1827, #2164), for names, issues and lists of every length. -/

namespace PekkoDifferences.Proofs
open Aeneas Aeneas.Std Result check_domain.pekko_differences PekkoDifferences.Spec

private theorem ok_of {α : Type} {m : Result α} {p : α → Prop} (h : m ⦃ p ⦄) :
    ∃ value, m = ok value ∧ p value := by
  cases m <;> simp_all

/-! ### The list and its files -/

/-- The list can be read exactly when it is a directory and the single file is gone. -/
theorem place_passes_iff (place : Place) : place_fault place = ok none ↔ IsUsable place := by
  obtain ⟨file, legacy, directory⟩ := place
  cases file <;> cases legacy <;> cases directory <;> simp [place_fault, IsUsable]

/-- No retired file is accepted, not even next to the directory. -/
theorem legacy_is_rejected (place : Place) (left : place.has_legacy = true) :
    place_fault place ≠ ok none := by
  simp [place_passes_iff, IsUsable, left]

open Classical in
private theorem is_name_start_eq (byte : U8) :
    is_name_start byte = ok (decide (IsStart byte.val)) := by
  have at_most (low high : U8) : low ≤ high ↔ low.val ≤ high.val := Iff.rfl
  simp only [is_name_start, at_most]
  by_cases start : IsStart byte.val <;> simp only [start, decide_true, decide_false] <;>
    unfold IsStart at start <;> split_ifs <;> first | rfl | (exfalso; scalar_tac)

open Classical in
private theorem is_name_part_eq (byte : U8) :
    is_name_part byte = ok (decide (IsPart byte.val)) := by
  have hyphen : (byte = 45#u8) ↔ byte.val = 45 := by
    constructor
    · rintro rfl; rfl
    · intro same; exact UScalar.eq_of_val_eq same
  simp only [is_name_part, is_name_start_eq, bind_ok, IsPart]
  by_cases start : IsStart byte.val <;> simp [start, hyphen]

private def bytes (file : Slice U8) : List Nat := file.val.map (·.val)

private theorem reads (file : Slice U8) (at' : Usize) (inside : at'.val < file.val.length) :
    ∃ byte, Slice.index_usize file at' = ok byte ∧ (bytes file)[at'.val]? = some byte.val := by
  obtain ⟨byte, read, same⟩ := ok_of (Slice.index_usize_spec file at' inside)
  exact ⟨byte, read, by simp [bytes, same, List.getElem?_eq_getElem inside]⟩

open Classical in
private theorem name_loop_eq (file : Slice U8) (stem at' : Usize) (inside : stem.val ≤ file.val.length) :
    is_entry_name_loop file stem at' =
      ok (decide (∀ place byte, at'.val ≤ place → place < stem.val →
        (bytes file)[place]? = some byte → IsPart byte)) := by
  unfold is_entry_name_loop
  by_cases more : at'.val < stem.val
  · obtain ⟨byte, read, same⟩ := reads file at' (by scalar_tac)
    have further : at' < stem := by scalar_tac
    obtain ⟨next, adds, after⟩ := ok_of (Usize.add_spec (x := at') (y := 1#usize) (by scalar_tac))
    have after : next.val = at'.val + 1 := by scalar_tac
    simp only [further, ite_true, read, bind_ok, is_name_part_eq]
    by_cases part : IsPart byte.val
    · simp only [part, decide_true, ite_true, adds, bind_ok, name_loop_eq file stem next inside,
        ok.injEq, decide_eq_decide]
      constructor
      · intro rest place other low high is_at
        rcases Nat.eq_or_lt_of_le low with here | beyond
        · rw [← here, same] at is_at
          exact Option.some.inj is_at ▸ part
        · exact rest place other (by rw [after]; exact beyond) high is_at
      · exact fun all place other low high => all place other (by rw [after] at low; exact Nat.le_of_succ_le low) high
    · have fails : ¬ ∀ place byte, at'.val ≤ place → place < stem.val →
          (bytes file)[place]? = some byte → IsPart byte :=
        fun all => part (all at'.val byte.val le_rfl more same)
      simp [part, fails]
  · have outside : ¬ at' < stem := by scalar_tac
    have nothing : ∀ place byte, at'.val ≤ place → place < stem.val →
        (bytes file)[place]? = some byte → IsPart byte :=
      fun place _ low high => absurd (lt_of_le_of_lt low high) more
    simp only [outside, ite_false, decide_eq_true nothing]
termination_by stem.val - at'.val
decreasing_by scalar_tac

private theorem ends_with_suffix_iff (file : List Nat) (stem : Nat) (long : file.length = stem + 5) :
    file.drop stem = suffix ↔ file[stem]? = some 46 ∧ file[stem + 1]? = some 121 ∧
      file[stem + 2]? = some 97 ∧ file[stem + 3]? = some 109 ∧ file[stem + 4]? = some 108 := by
  have five : (file.drop stem).length = 5 := by simp [long]
  have get (offset : Nat) : file[stem + offset]? = (file.drop stem)[offset]? := by simp
  have first := get 0
  rw [Nat.add_zero] at first
  rw [first, get 1, get 2, get 3, get 4]
  match file.drop stem, five with
  | [_, _, _, _, _], _ => simp [suffix]

open Classical in
private theorem has_yaml_suffix_eq (file : Slice U8) (stem : Usize)
    (long : file.val.length = stem.val + 5) :
    has_yaml_suffix file stem = ok (decide ((bytes file).drop stem.val = suffix)) := by
  have same (byte code : U8) : byte = code ↔ byte.val = code.val :=
    ⟨fun eq => eq ▸ rfl, UScalar.eq_of_val_eq⟩
  have room : stem.val + 4 < file.val.length := by scalar_tac
  have bound : file.val.length ≤ Usize.max := file.property
  obtain ⟨b0, r0, g0⟩ := reads file stem (by scalar_tac)
  obtain ⟨i1, a1, v1⟩ := ok_of (Usize.add_spec (x := stem) (y := 1#usize) (by scalar_tac))
  obtain ⟨i2, a2, v2⟩ := ok_of (Usize.add_spec (x := stem) (y := 2#usize) (by scalar_tac))
  obtain ⟨i3, a3, v3⟩ := ok_of (Usize.add_spec (x := stem) (y := 3#usize) (by scalar_tac))
  obtain ⟨i4, a4, v4⟩ := ok_of (Usize.add_spec (x := stem) (y := 4#usize) (by scalar_tac))
  have v1 : i1.val = stem.val + 1 := by scalar_tac
  have v2 : i2.val = stem.val + 2 := by scalar_tac
  have v3 : i3.val = stem.val + 3 := by scalar_tac
  have v4 : i4.val = stem.val + 4 := by scalar_tac
  obtain ⟨b1, r1, g1⟩ := reads file i1 (by scalar_tac)
  obtain ⟨b2, r2, g2⟩ := reads file i2 (by scalar_tac)
  obtain ⟨b3, r3, g3⟩ := reads file i3 (by scalar_tac)
  obtain ⟨b4, r4, g4⟩ := reads file i4 (by scalar_tac)
  rw [v1] at g1
  rw [v2] at g2
  rw [v3] at g3
  rw [v4] at g4
  have spelled := ends_with_suffix_iff (bytes file) stem.val (by simp [bytes, long])
  simp only [g0, g1, g2, g3, g4, Option.some.injEq] at spelled
  simp only [has_yaml_suffix, r0, a1, r1, a2, r2, a3, r3, a4, r4, bind_ok, same, spelled]
  split_ifs <;> simp_all

private theorem entry_name_by_place (file : List Nat) (stem : Nat) (long : file.length = stem + 5)
    (more : 0 < stem) :
    IsEntryName file ↔ file.drop stem = suffix ∧ (∃ first, file[0]? = some first ∧ IsStart first) ∧
      ∀ place byte, 1 ≤ place → place < stem → file[place]? = some byte → IsPart byte := by
  constructor
  · rintro ⟨first, rest, rfl, start, parts⟩
    have size : rest.length + 1 = stem := by simp [suffix] at long; scalar_tac
    subst size
    refine ⟨by simp, ⟨first, by simp, start⟩, fun place byte low high is_at => ?_⟩
    obtain ⟨before, rfl⟩ := Nat.exists_eq_add_of_le' low
    have inside : before < rest.length := by scalar_tac
    rw [List.cons_append, List.getElem?_cons_succ, List.getElem?_append_left inside] at is_at
    exact parts byte (List.mem_of_getElem? is_at)
  · rintro ⟨ends, ⟨first, starts, start⟩, parts⟩
    cases file with
    | nil => simp at starts
    | cons head tail =>
      obtain ⟨before, rfl⟩ := Nat.exists_eq_add_of_le' (Nat.succ_le_of_lt more)
      have same : head = first := by simpa using starts
      refine ⟨head, tail.take before, ?_, same ▸ start, fun byte is_in => ?_⟩
      · rw [← ends]; simp
      · obtain ⟨place, is_at⟩ := List.mem_iff_getElem?.mp is_in
        rw [List.getElem?_take] at is_at
        split at is_at
        · exact parts (place + 1) byte (by scalar_tac) (by scalar_tac) (by simpa using is_at)
        · simp at is_at

open Classical in
/-- A name is judged for every length, and it passes exactly when it matches
`[a-z0-9][a-z0-9-]*\.yaml`. -/
theorem entry_name_eq (file : Slice U8) :
    is_entry_name file = ok (decide (IsEntryName (file.val.map (·.val)))) := by
  change _ = ok (decide (IsEntryName (bytes file)))
  have size : (bytes file).length = file.val.length := by simp [bytes]
  by_cases short : file.val.length < 6
  · have rejected : ¬ IsEntryName (bytes file) := by
      rintro ⟨first, rest, same, -⟩
      have := congrArg List.length same
      simp [suffix] at this
      scalar_tac
    have small : Slice.len file < 6#usize := by scalar_tac
    simp [is_entry_name, small, rejected]
  · have large : ¬ Slice.len file < 6#usize := by scalar_tac
    obtain ⟨stem, subtracts, rest⟩ :=
      ok_of (Usize.sub_spec (x := Slice.len file) (y := 5#usize) (by scalar_tac))
    have long : file.val.length = stem.val + 5 := by scalar_tac
    have some_stem : 0 < stem.val := by
      refine Nat.pos_of_ne_zero fun zero => short ?_
      rw [long, zero]
      decide
    obtain ⟨first, read, starts⟩ :=
      reads file 0#usize (Nat.lt_of_lt_of_le (by decide) (Nat.le_of_not_lt short))
    have starts : (bytes file)[0]? = some first.val := by simpa using starts
    have by_place := entry_name_by_place (bytes file) stem.val (size.trans long) some_stem
    simp only [starts, Option.some.injEq, exists_eq_left'] at by_place
    simp only [is_entry_name, large, ite_false, subtracts, bind_ok, has_yaml_suffix_eq file stem long,
      read, is_name_start_eq, name_loop_eq file stem 1#usize (long ▸ Nat.le_add_right _ _), by_place]
    by_cases ends : (bytes file).drop stem.val = suffix <;> by_cases start : IsStart first.val <;>
      simp [ends, start]

/-- A file is read as an entry exactly when it has the name of one. -/
theorem entry_iff (is_file is_readme has_entry_name : Bool) :
    child_verdict is_file is_readme has_entry_name = ok .Entry ↔
      is_file = true ∧ is_readme = false ∧ has_entry_name = true := by
  cases is_file <;> cases is_readme <;> cases has_entry_name <;> simp [child_verdict]

/-- Whatever is no file, and every file with another name, is stray. Nothing is passed over in
silence but the two readmes. -/
theorem stray_iff (is_file is_readme has_entry_name : Bool) :
    child_verdict is_file is_readme has_entry_name = ok .Stray ↔
      is_file = false ∨ (is_readme = false ∧ has_entry_name = false) := by
  cases is_file <;> cases is_readme <;> cases has_entry_name <;> simp [child_verdict]

/-! ### The fields of an entry -/

open Classical in
private theorem is_not_text_eq (state : FieldState) :
    is_not_text state = ok (decide (state = .NotText)) := by
  cases state <;> simp [is_not_text]

open Classical in
private theorem is_blank_eq (state : FieldState) :
    is_blank state = ok (decide (state = .Blank)) := by
  cases state <;> simp [is_blank]

private theorem filled_iff (state : FieldState) :
    state = .Filled ↔ state ≠ .NotText ∧ state ≠ .Blank := by
  cases state <;> simp

private theorem no_fault_iff {α : Type} {broken : Prop} [Decidable broken] {fault : α}
    {rest : Result (Option α)} :
    (if broken then ok (some fault) else rest) = ok none ↔ ¬ broken ∧ rest = ok none := by
  split_ifs with is_broken <;> simp [is_broken]

private theorem fault_iff {α : Type} {broken : Prop} [Decidable broken] {fault named : α}
    {rest : Result (Option α)} :
    (if broken then ok (some fault) else rest) = ok (some named) ↔
      (broken ∧ fault = named) ∨ (¬ broken ∧ rest = ok (some named)) := by
  split_ifs with is_broken <;> simp [is_broken]

private theorem fault_total {α : Type} {broken : Prop} [Decidable broken] {fault : α}
    {rest : Result (Option α)} (total : ∃ verdict, rest = ok verdict) :
    ∃ verdict, (if broken then ok (some fault) else rest) = ok verdict := by
  split_ifs
  · exact ⟨_, rfl⟩
  · exact total

/-- The seven fields pass exactly when each of them is a text and only the source in Pekko and the
plan are empty. -/
theorem fields_pass_iff (fields : Fields) : field_fault fields = ok none ↔ IsFilledIn fields := by
  simp only [field_fault, is_not_text_eq, is_blank_eq, bind_ok, decide_eq_true_eq, no_fault_iff,
    and_true]
  constructor
  · rintro ⟨_, _, _, _, _, _, _, _, _, _, _, _⟩ field
    cases field <;> simp only [state, MayBeEmpty, filled_iff]
    case PekkoSource =>
      exact (Classical.em (fields.pekko_source = .Blank)).elim (fun blank => .inr ⟨blank, .inl trivial⟩)
        fun blank => .inl ⟨by assumption, blank⟩
    case ResolutionPlan =>
      exact (Classical.em (fields.resolution_plan = .Blank)).elim
        (fun blank => .inr ⟨blank, .inr trivial⟩) fun blank => .inl ⟨by assumption, blank⟩
    all_goals exact .inl ⟨by assumption, by assumption⟩
  · intro filled
    have text (field : Field) : state fields field ≠ .NotText := by
      rcases filled field with full | ⟨blank, -⟩
      · simp [full]
      · simp [blank]
    have full (field : Field) (required : ¬ MayBeEmpty field) : state fields field ≠ .Blank := by
      rcases filled field with full | ⟨-, allowed⟩
      · simp [full]
      · exact absurd allowed required
    exact ⟨text .Category, text .Topic, text .PekkoSource, text .CurrentBehavior, text .Issue,
      text .ResolutionPlan, text .Status, full .Category (by simp [MayBeEmpty]),
      full .Topic (by simp [MayBeEmpty]), full .CurrentBehavior (by simp [MayBeEmpty]),
      full .Issue (by simp [MayBeEmpty]), full .Status (by simp [MayBeEmpty])⟩

/-- A field that is named for its type has no text. -/
theorem not_text_is_broken (fields : Fields) (field : Field)
    (judged : field_fault fields = ok (some (.NotText field))) : state fields field = .NotText := by
  simp only [field_fault, is_not_text_eq, is_blank_eq, bind_ok, decide_eq_true_eq, fault_iff,
    FieldFault.NotText.injEq, reduceCtorEq, and_false, or_false, ok.injEq] at judged
  rcases judged with
    ⟨broken, rfl⟩ | ⟨-, ⟨broken, rfl⟩ | ⟨-, ⟨broken, rfl⟩ | ⟨-, ⟨broken, rfl⟩ |
      ⟨-, ⟨broken, rfl⟩ | ⟨-, ⟨broken, rfl⟩ | ⟨-, broken, rfl⟩⟩⟩⟩⟩⟩ <;>
    exact broken

/-- A field that is named as empty is empty and may not be, and every field is a text. -/
theorem blank_is_broken (fields : Fields) (field : Field)
    (judged : field_fault fields = ok (some (.Blank field))) :
    state fields field = .Blank ∧ ¬ MayBeEmpty field ∧ ∀ other, state fields other ≠ .NotText := by
  simp only [field_fault, is_not_text_eq, is_blank_eq, bind_ok, decide_eq_true_eq, fault_iff,
    FieldFault.Blank.injEq, reduceCtorEq, and_false, false_or, or_false, ok.injEq] at judged
  obtain ⟨category, topic, source, behavior, issue, plan, status, judged⟩ := judged
  have texts (other : Field) : state fields other ≠ .NotText := by cases other <;> assumption
  refine ⟨?_, ?_, texts⟩ <;>
    rcases judged with
      ⟨broken, rfl⟩ | ⟨-, ⟨broken, rfl⟩ | ⟨-, ⟨broken, rfl⟩ | ⟨-, ⟨broken, rfl⟩ | ⟨-, broken, rfl⟩⟩⟩⟩ <;>
    first
    | exact broken
    | simp [MayBeEmpty]

/-- Every entry gets a verdict on its fields. -/
theorem fields_total (fields : Fields) : ∃ fault, field_fault fields = ok fault := by
  simp only [field_fault, is_not_text_eq, is_blank_eq, bind_ok]
  repeat refine fault_total ?_
  exact ⟨_, rfl⟩

/-- An entry stands exactly when its difference is not resolved and `api_visible` is absent, or
`false` on a difference that stays. -/
theorem standing_passes_iff (is_closed is_temporary : Bool) (api_visible : ApiVisible) :
    standing_fault is_closed is_temporary api_visible = ok none ↔
      is_closed = false ∧ (api_visible = .Absent ∨ (api_visible = .False ∧ is_temporary = false)) := by
  cases is_closed <;> cases is_temporary <;> cases api_visible <;> simp [standing_fault]

/-- A resolved difference is always named as such, whatever its other keys say. -/
theorem closed_iff (is_closed is_temporary : Bool) (api_visible : ApiVisible) :
    standing_fault is_closed is_temporary api_visible = ok (some .Closed) ↔ is_closed = true := by
  cases is_closed <;> cases is_temporary <;> cases api_visible <;> simp [standing_fault]

/-! ### The words of a category and a status -/

private def texts (text : Slice U32) : List Nat := text.val.map (·.val)

private theorem texts_length (text : Slice U32) : (texts text).length = text.val.length := by
  simp [texts]

private theorem point_at (text : Slice U32) (at' : Usize) (inside : at'.val < text.val.length) :
    ∃ point, Slice.index_usize text at' = ok point ∧
      (texts text).drop at'.val = point.val :: (texts text).drop (at'.val + 1) := by
  obtain ⟨point, read, same⟩ := ok_of (Slice.index_usize_spec text at' inside)
  refine ⟨point, read, ?_⟩
  rw [List.drop_eq_getElem_cons (by simpa [texts] using inside)]
  simp [texts, same]

private theorem at_most (low high : U32) : low ≤ high ↔ low.val ≤ high.val := Iff.rfl

private theorem literal (bits : BitVec 32) : (⟨bits⟩ : U32).val = bits.toNat := rfl

open Classical in
private theorem is_space_eq (point : U32) : is_space point = ok (decide (IsSpace point.val)) := by
  simp only [is_space, IsSpace, at_most, List.mem_cons, List.not_mem_nil, or_false]
  split_ifs <;> (try split) <;>
    simp only [ok.injEq, Bool.true_eq, Bool.false_eq, decide_eq_true_eq, decide_eq_false_iff_not] <;>
    first
    | decide
    | scalar_tac
    | (simp only [UScalar.eq_equiv, imp_false, literal, BitVec.toNat_ofNat, Nat.reducePow, Nat.reduceMod] at *; scalar_tac)

open Classical in
private theorem ends_category_eq (point : U32) :
    ends_category point = ok (decide (IsSpace point.val ∨ point.val ∈ points ":(（")) := by
  have marks : points ":(（" = [58, 40, 65288] := by decide
  simp only [ends_category, is_space_eq, bind_ok, marks, List.mem_cons, List.not_mem_nil, or_false]
  by_cases space : IsSpace point.val
  · simp [space]
  · simp only [space, decide_false, Bool.false_eq_true, ite_false, false_or]
    split <;> simp only [ok.injEq, Bool.true_eq, Bool.false_eq, decide_eq_true_eq, decide_eq_false_iff_not] <;>
      first
    | decide
    | scalar_tac
    | (simp only [UScalar.eq_equiv, imp_false, literal, BitVec.toNat_ofNat, Nat.reducePow, Nat.reduceMod] at *; scalar_tac)

/-- How the check reads a letter when the case does not matter. -/
private def lowered (point : Nat) : Nat := if 65 ≤ point ∧ point ≤ 90 then point + 32 else point

private theorem lower_case_eq (point : U32) :
    ∃ lower, lower_case point = ok lower ∧ lower.val = lowered point.val := by
  simp only [lower_case, at_most, lowered]
  by_cases upper : 65 ≤ point.val ∧ point.val ≤ 90
  · obtain ⟨lower, adds, same⟩ := ok_of (U32.add_spec (x := point) (y := 32#u32) (by scalar_tac))
    have same : lower.val = point.val + 32 := by scalar_tac
    exact ⟨lower, by simp [upper.1, upper.2, adds], by simp [upper, same]⟩
  · refine ⟨point, ?_, by simp [upper]⟩
    by_cases low : 65 ≤ point.val
    · have high : ¬ point.val ≤ 90 := fun high => upper ⟨low, high⟩
      simp [low, high]
    · simp [low]

/-- Whether a code point counts as this one of a word. -/
private def Same (any_case : Bool) (point letter : Nat) : Prop :=
  (if any_case then lowered point else point) = letter

private def Starts (any_case : Bool) (text word : List Nat) : Prop :=
  ∃ start rest, text = start ++ rest ∧ List.Forall₂ (Same any_case) start word

private theorem starts_nil (any_case : Bool) (text : List Nat) : Starts any_case text [] :=
  ⟨[], text, rfl, .nil⟩

private theorem starts_cons (any_case : Bool) (point letter : Nat) (text word : List Nat) :
    Starts any_case (point :: text) (letter :: word) ↔
      Same any_case point letter ∧ Starts any_case text word := by
  constructor
  · rintro ⟨start, rest, same, all⟩
    cases all with
    | cons first others =>
      simp only [List.cons_append, List.cons.injEq] at same
      exact ⟨same.1 ▸ first, _, rest, same.2, others⟩
  · rintro ⟨first, start, rest, rfl, all⟩
    exact ⟨point :: start, rest, rfl, .cons first all⟩

private theorem starts_long {any_case : Bool} {text word : List Nat} (starts : Starts any_case text word) :
    word.length ≤ text.length := by
  obtain ⟨start, rest, rfl, all⟩ := starts
  simp [← all.length_eq]

open Classical in
private theorem word_loop_eq (text word : Slice U32) (at' offset : Usize) (any_case : Bool)
    (room : at'.val + word.val.length ≤ text.val.length) :
    has_word_loop text at' word any_case offset =
      ok (decide (Starts any_case ((texts text).drop (at'.val + offset.val)) ((texts word).drop offset.val))) := by
  unfold has_word_loop
  by_cases more : offset.val < word.val.length
  · have further : offset < Slice.len word := by scalar_tac
    have bound : text.val.length ≤ Usize.max := text.property
    obtain ⟨place, adds, is_at⟩ := ok_of (Usize.add_spec (x := at') (y := offset) (by scalar_tac))
    have is_at : place.val = at'.val + offset.val := by scalar_tac
    obtain ⟨point, reads_text, splits_text⟩ := point_at text place (by scalar_tac)
    obtain ⟨letter, reads_word, splits_word⟩ := point_at word offset more
    obtain ⟨next, steps, after⟩ := ok_of (Usize.add_spec (x := offset) (y := 1#usize) (by scalar_tac))
    have after : next.val = offset.val + 1 := by scalar_tac
    obtain ⟨lower, lowers, is_lower⟩ := lower_case_eq point
    have same : ∃ seen : U32, (if any_case then lower_case point else ok point) = ok seen ∧
        (seen = letter ↔ Same any_case point.val letter.val) := by
      cases any_case
      · exact ⟨point, rfl, by simp [Same, UScalar.eq_equiv]⟩
      · exact ⟨lower, by simpa using lowers, by simp [Same, UScalar.eq_equiv, is_lower]⟩
    obtain ⟨seen, sees, is_same⟩ := same
    rw [is_at] at splits_text
    have continues := word_loop_eq text word at' next any_case room
    rw [after, ← Nat.add_assoc] at continues
    simp only [further, ite_true, adds, bind_ok, reads_text, sees, reads_word, steps, continues,
      splits_text, splits_word, starts_cons, bne_iff_ne, ne_eq, is_same]
    by_cases equal : Same any_case point.val letter.val <;> simp [equal]
  · have outside : ¬ offset < Slice.len word := by scalar_tac
    have none : (texts word).drop offset.val = [] :=
      List.drop_eq_nil_of_le (by rw [texts_length]; exact Nat.le_of_not_lt more)
    simp [outside, none, starts_nil]
termination_by word.val.length - offset.val
decreasing_by scalar_tac

open Classical in
private theorem has_word_eq (text word : Slice U32) (at' : Usize) (any_case : Bool)
    (inside : at'.val ≤ text.val.length) :
    has_word text at' word any_case =
      ok (decide (Starts any_case ((texts text).drop at'.val) (texts word))) := by
  have within : ¬ at' > Slice.len text := by scalar_tac
  obtain ⟨left, subtracts, is_left⟩ :=
    ok_of (Usize.sub_spec (x := Slice.len text) (y := at') (by scalar_tac))
  have is_left : left.val = text.val.length - at'.val := by scalar_tac
  simp only [has_word, within, ite_false, subtracts, bind_ok]
  by_cases short : left < Slice.len word
  · have rejected : ¬ Starts any_case ((texts text).drop at'.val) (texts word) := by
      intro starts
      have := starts_long starts
      simp only [List.length_drop, texts_length] at this
      scalar_tac
    simp [short, rejected]
  · simpa [short] using word_loop_eq text word at' 0#usize any_case (by scalar_tac)

private theorem starts_exactly (text word : List Nat) : Starts false text word ↔ word <+: text := by
  have same : Same false = Eq := by funext point letter; simp [Same]
  simp only [Starts, same, List.forall₂_eq_eq_eq]
  exact ⟨fun ⟨_, rest, splits, rfl⟩ => ⟨rest, splits.symm⟩, fun ⟨rest, splits⟩ => ⟨_, rest, splits.symm, rfl⟩⟩

private theorem starts_any_case (text : List Nat) (word : String)
    (small : ∀ letter ∈ word.toList, 97 ≤ letter.toNat ∧ letter.toNat ≤ 122 ∧
      letter.toUpper.toNat + 32 = letter.toNat) :
    Starts true text (points word) ↔ ∃ start rest, text = start ++ rest ∧ AnyCase word start := by
  have same (start : List Nat) : List.Forall₂ (Same true) start (points word) ↔ AnyCase word start := by
    rw [points, List.forall₂_map_right_iff, AnyCase]
    generalize word.toList = letters at small
    induction letters generalizing start with
    | nil => simp
    | cons letter others step =>
      cases start with
      | nil => simp
      | cons point rest =>
        obtain ⟨low, high, upper⟩ := small letter (by simp)
        have one : Same true point letter.toNat ↔ point = letter.toNat ∨ point = letter.toUpper.toNat := by
          simp only [Same, lowered, ite_true]
          split_ifs <;> constructor <;> intro <;> grind
        simp [one, step rest (fun other is_in => small other (List.mem_cons_of_mem _ is_in))]
  simp only [Starts, same]

private theorem word_points {size : Usize} (word : Array U32 size) (text : String)
    (spelled : word.val.map (·.val) = points text) : texts (Array.to_slice word) = points text := by
  simpa [texts, Array.to_slice] using spelled

/-- The status is judged for every text, and `closed` counts in any case. -/
theorem closed_status_eq [∀ status, Decidable (IsClosed status)] (status : Slice U32) :
    is_closed_status status = ok (decide (IsClosed (status.val.map (·.val)))) := by
  have spelled : texts (Array.to_slice CLOSED) = points "closed" :=
    word_points _ _ (by unfold CLOSED; decide)
  simp only [is_closed_status, lift, bind_ok, has_word_eq status _ 0#usize true (Nat.zero_le _), spelled,
    ok.injEq, decide_eq_decide]
  exact starts_any_case _ _ (by simp)

/-- The status is judged for every text, and only `open` in lower case is open. -/
theorem open_status_eq [∀ status, Decidable (IsOpen status)] (status : Slice U32) :
    is_open_status status = ok (decide (IsOpen (status.val.map (·.val)))) := by
  have spelled : texts (Array.to_slice OPEN) = points "open" :=
    word_points _ _ (by unfold OPEN; decide)
  simp only [is_open_status, lift, bind_ok, has_word_eq status _ 0#usize false (Nat.zero_le _), spelled,
    ok.injEq, decide_eq_decide]
  exact starts_exactly _ _

open Classical in
/-- The category is judged for every text. -/
theorem temporary_category_eq (category : Slice U32) :
    is_temporary_category category = ok (decide (IsTemporary (category.val.map (·.val)))) := by
  change _ = ok (decide (IsTemporary (texts category)))
  have japanese : texts (Array.to_slice JAPANESE) = points "一時的" :=
    word_points _ _ (by unfold JAPANESE; decide)
  have english : texts (Array.to_slice ENGLISH) = points "temporary" :=
    word_points _ _ (by unfold ENGLISH; decide)
  have size : (Slice.len (Array.to_slice ENGLISH)).val = 9 := by
    have := congrArg List.length english
    rw [texts_length] at this
    exact this
  have splits := starts_any_case (texts category) "temporary" (by simp)
  simp only [is_temporary_category, lift, bind_ok, has_word_eq category _ 0#usize _ (Nat.zero_le _),
    japanese, english]
  have whole : (texts category).drop (0#usize).val = texts category := rfl
  rw [whole]
  by_cases older : points "一時的" <+: texts category
  · simp [(starts_exactly _ _).mpr older, IsTemporary, older]
  · have not_older : ¬ Starts false (texts category) (points "一時的") := fun starts =>
      older ((starts_exactly _ _).mp starts)
    by_cases starts : Starts true (texts category) (points "temporary")
    · obtain ⟨word, rest, is_text, spelled⟩ := splits.mp starts
      have nine : word.length = 9 := by simpa using spelled.length_eq
      have shape : IsTemporary (texts category) ↔
          ∀ point, rest.head? = some point → IsSpace point ∨ point ∈ points ":(（" := by
        constructor
        · rintro (japanese | ⟨other, left, is_other, other_spelled, ends⟩)
          · exact absurd japanese older
          · have same := List.append_inj (is_text.symm.trans is_other)
              (nine.trans (by simpa using other_spelled.length_eq.symm))
            exact same.2 ▸ ends
        · exact fun ends => .inr ⟨word, rest, is_text, spelled, ends⟩
      have long : category.val.length = 9 + rest.length := by
        rw [← texts_length, is_text, List.length_append, nine]
      simp only [not_older, decide_false, Bool.false_eq_true, ite_false, starts, decide_true, ite_true, shape]
      cases rest with
      | nil =>
        have ends : Slice.len category = Slice.len (Array.to_slice ENGLISH) := by
          apply UScalar.eq_of_val_eq; rw [size]; simpa using long
        simp [ends]
      | cons next others =>
        have goes_on : ¬ Slice.len category = Slice.len (Array.to_slice ENGLISH) := by
          intro same
          have := congrArg (·.val) same
          simp [size, long] at this
        obtain ⟨point, read, is_next⟩ := point_at category (Slice.len (Array.to_slice ENGLISH))
          (by rw [size, long]; simp)
        rw [size, is_text, ← nine, List.drop_left] at is_next
        simp only [List.cons.injEq] at is_next
        simp [goes_on, read, ends_category_eq, is_next.1]
    · have rejected : ¬ IsTemporary (texts category) := by
        rintro (japanese | ⟨word, rest, is_text, spelled, -⟩)
        · exact older japanese
        · exact starts (splits.mpr ⟨word, rest, is_text, spelled⟩)
      simp [not_older, starts, rejected]

/-! ### The numbers of issues -/

private theorem zero_point : '0'.toNat = 48 := rfl

private theorem wide_zero_point : '０'.toNat = 65296 := rfl

private theorem digit_eq (point : U32) :
    (∃ worth : U32, digit point = ok (some worth) ∧ IsDigit point.val worth.val) ∨
      (digit point = ok none ∧ ∀ worth, ¬ IsDigit point.val worth) := by
  simp only [digit, at_most, IsDigit, zero_point, wide_zero_point]
  by_cases ascii : 48 ≤ point.val ∧ point.val ≤ 57
  · obtain ⟨worth, subtracts, is_worth⟩ :=
      ok_of (U32.sub_spec (x := point) (y := 48#u32) (by scalar_tac))
    exact .inl ⟨worth, by simp [ascii.1, ascii.2, subtracts], by scalar_tac⟩
  · by_cases wide : 65296 ≤ point.val ∧ point.val ≤ 65305
    · obtain ⟨worth, subtracts, is_worth⟩ :=
        ok_of (U32.sub_spec (x := point) (y := 65296#u32) (by scalar_tac))
      have beyond : ¬ point.val ≤ 57 := by scalar_tac
      exact .inl ⟨worth, by simp [beyond, wide.1, wide.2, subtracts], by scalar_tac⟩
    · refine .inr ⟨?_, fun worth => by scalar_tac⟩
      split_ifs <;> first | rfl | (exfalso; scalar_tac)

private theorem numeral_unique {digits others after rest : List Nat} {worths values : List Nat}
    (same : digits ++ after = others ++ rest) (read : List.Forall₂ IsDigit digits worths)
    (spelled : List.Forall₂ IsDigit others values) (ends : EndsNumeral after) (stops : EndsNumeral rest) :
    digits = others ∧ worths = values := by
  induction read generalizing others values with
  | nil =>
    cases spelled with
    | nil => exact ⟨rfl, rfl⟩
    | cons first _ => exact absurd first (ends _ _ (by simp [show after = _ from same]))
  | cons first _ step =>
    cases spelled with
    | nil => exact absurd first (stops _ _ (by rw [show rest = _ from same.symm]; rfl))
    | cons second more =>
      simp only [List.cons_append, List.cons.injEq] at same
      obtain ⟨rfl, same⟩ := same
      obtain ⟨rfl, rfl⟩ := step same more
      refine ⟨rfl, ?_⟩
      have : ∀ point a b, IsDigit point a → IsDigit point b → a = b := by
        intro point a b
        simp only [IsDigit, zero_point, wide_zero_point]
        scalar_tac
      rw [this _ _ _ first second]

/-- The digits that are kept when these follow those before them: zeros at the start go. -/
private def kept (before worths : List Nat) : List Nat :=
  if before = [] then worths.dropWhile (· = 0) else before ++ worths

private def worthsOf (digits : alloc.vec.Vec U32) : List Nat := digits.val.map (·.val)

private theorem digits_loop_eq (text : Slice U32) (digits : alloc.vec.Vec U32) (at' : Usize)
    (room : digits.val.length ≤ at'.val) :
    ∃ out stop read after worths, read_digits_loop text digits at' = ok (out, stop) ∧
      (texts text).drop at'.val = read ++ after ∧ List.Forall₂ IsDigit read worths ∧
      EndsNumeral after ∧ stop.val = at'.val + read.length ∧
      worthsOf out = kept (worthsOf digits) worths ∧ ∀ worth ∈ worths, worth < 10 := by
  have unchanged : kept (worthsOf digits) [] = worthsOf digits := by
    unfold kept
    split_ifs with none <;> simp [none]
  unfold read_digits_loop
  by_cases more : at'.val < text.val.length
  · have further : at' < Slice.len text := by scalar_tac
    obtain ⟨point, reads, splits⟩ := point_at text at' more
    rcases digit_eq point with ⟨worth, is_digit, digit⟩ | ⟨is_none, no_digit⟩
    · have bound : text.val.length ≤ Usize.max := text.property
      obtain ⟨next, steps, after⟩ := ok_of (Usize.add_spec (x := at') (y := 1#usize) (by scalar_tac))
      have after : next.val = at'.val + 1 := by scalar_tac
      obtain ⟨pushed, pushes, is_pushed⟩ :=
        ok_of (alloc.vec.Vec.push_spec digits worth (by scalar_tac))
      have keeps : ∃ digits1, (if worth != 0#u32 then alloc.vec.Vec.push digits worth else do
          let b ← alloc.vec.Vec.is_empty digits
          if b then ok digits else alloc.vec.Vec.push digits worth) = ok digits1 ∧
          digits1.val.length ≤ next.val ∧
          ∀ worths, kept (worthsOf digits1) worths = kept (worthsOf digits) (worth.val :: worths) := by
        have is_zero : worth = 0#u32 ↔ worth.val = 0 := by simp [UScalar.eq_equiv]
        by_cases zero : worth.val = 0
        · by_cases empty : digits.val = []
          · exact ⟨digits, by simp [is_zero.mpr zero, alloc.vec.Vec.is_empty, empty], by scalar_tac,
              by simp [kept, worthsOf, empty, zero]⟩
          · refine ⟨pushed, ?_, by simp [is_pushed]; scalar_tac,
              by simp [kept, worthsOf, empty, is_pushed]⟩
            rw [is_zero.mpr zero] at pushes ⊢
            simp [alloc.vec.Vec.is_empty, empty, pushes]
        · refine ⟨pushed, by simp [is_zero, zero, pushes], by simp [is_pushed]; scalar_tac, ?_⟩
          intro worths
          by_cases empty : digits.val = [] <;> simp [kept, worthsOf, empty, is_pushed, zero]
      obtain ⟨digits1, grows, room, is_kept⟩ := keeps
      obtain ⟨out, stop, read, rest, worths, loops, is_read, all, ends, is_stop, is_out, small⟩ :=
        digits_loop_eq text digits1 next room
      refine ⟨out, stop, point.val :: read, rest, worth.val :: worths, ?_, ?_, .cons digit all, ends, ?_, ?_, ?_⟩
      · simp only [further, ite_true, reads, bind_ok, is_digit, grows, steps, loops]
      · rw [splits, ← after, is_read, List.cons_append]
      · rw [is_stop, after, List.length_cons, Nat.add_assoc, Nat.add_comm 1]
      · rw [is_out, is_kept]
      · intro other is_in
        rcases List.mem_cons.mp is_in with rfl | is_in
        · exact Nat.lt_succ_of_le digit.1
        · exact small other is_in
    · refine ⟨digits, at', [], (texts text).drop at'.val, [], ?_, rfl, .nil, ?_, rfl, unchanged.symm, by simp⟩
      · simp [further, reads, is_none]
      · intro head worth is_head
        rw [splits, List.head?_cons, Option.some.injEq] at is_head
        exact is_head ▸ no_digit worth
  · have outside : ¬ at' < Slice.len text := by scalar_tac
    have none : (texts text).drop at'.val = [] :=
      List.drop_eq_nil_of_le (by rw [texts_length]; exact Nat.le_of_not_lt more)
    exact ⟨digits, at', [], [], [], by simp [outside], by simp [none], .nil, by simp [EndsNumeral], rfl,
      unchanged.symm, by simp⟩
termination_by text.val.length - at'.val
decreasing_by scalar_tac

private theorem leading_zeros (worths : List Nat) :
    Nat.ofDigits 10 (worths.dropWhile (· = 0)).reverse = Nat.ofDigits 10 worths.reverse := by
  induction worths with
  | nil => rfl
  | cons worth others step =>
    by_cases zero : worth = 0
    · simp [zero, step, Nat.ofDigits_append]
    · simp [zero]

/-- A number is kept in one way only: at least one digit, and no zero at the start of several. -/
private def IsCanonical (issue : IssueNumber) : Prop :=
  issue.length.val = issue.digits.val.length ∧ worthsOf issue.digits ≠ [] ∧
    (∀ worth ∈ worthsOf issue.digits, worth < 10) ∧
    (worthsOf issue.digits = [0] ∨ (worthsOf issue.digits).head? ≠ some 0)

private theorem number_at_eq (text : Slice U32) (start : Usize) :
    (number_at text start = ok none ∧
      ∀ digits after number, (texts text).drop start.val = digits ++ after → ¬ Spells digits number) ∨
    ∃ issue stop digits after, number_at text start = ok (some (issue, stop)) ∧
      (texts text).drop start.val = digits ++ after ∧ Spells digits (value issue) ∧ EndsNumeral after ∧
      stop.val = start.val + digits.length ∧ IsCanonical issue := by
  obtain ⟨out, stop, read, after, worths, loops, is_read, all, ends, is_stop, is_out, small⟩ :=
    digits_loop_eq text (alloc.vec.Vec.new U32) start (by simp)
  have is_out : worthsOf out = worths.dropWhile (· = 0) := by simpa [kept, worthsOf] using is_out
  cases all with
  | nil =>
    refine .inl ⟨?_, ?_⟩
    · have same : stop = start := UScalar.eq_of_val_eq (by simpa using is_stop)
      simp [number_at, read_digits, loops, same]
    · rintro digits rest number splits ⟨values, spelled, some_values, -⟩
      cases spelled with
      | nil => exact some_values rfl
      | cons first _ =>
        refine ends _ _ ?_ first
        rw [← List.nil_append after, ← is_read, splits]
        rfl
  | @cons point worth read worths first others =>
    right
    have moved : ¬ stop = start := by
      intro same
      rw [same, List.length_cons] at is_stop
      exact absurd is_stop (by simp)
    have spells : Spells (point :: read) (Nat.ofDigits 10 (worthsOf out).reverse) :=
      ⟨worth :: worths, .cons first others, by simp, by rw [is_out, leading_zeros]⟩
    by_cases empty : out.val = []
    · obtain ⟨pushed, pushes, is_pushed⟩ :=
        ok_of (alloc.vec.Vec.push_spec out 0#u32 (by simp [empty]; scalar_tac))
      have is_pushed : pushed.val = [0#u32] := by simpa [empty] using is_pushed
      refine ⟨{ length := alloc.vec.Vec.len pushed, digits := pushed }, stop, _, after, ?_, is_read, ?_,
        ends, is_stop, ?_⟩
      · simp [number_at, read_digits, loops, moved, alloc.vec.Vec.is_empty, empty, pushes]
      · simpa [value, is_pushed, worthsOf, empty] using spells
      · simp [IsCanonical, worthsOf, is_pushed]
    · refine ⟨{ length := alloc.vec.Vec.len out, digits := out }, stop, _, after, ?_, is_read, spells, ends,
        is_stop, by simp, by simpa [worthsOf] using empty, ?_, .inr ?_⟩
      · simp [number_at, read_digits, loops, moved, alloc.vec.Vec.is_empty, empty]
      · intro other is_in
        simp only [is_out] at is_in
        exact small other (List.dropWhile_subset _ is_in)
      · simp only [is_out]
        intro zero
        have := List.head?_dropWhile_not (fun worth : Nat => decide (worth = 0)) (worth :: worths)
        simp [zero] at this

/-- Two numbers that the check keeps are the same exactly when they have the same value, so `#0311` and
`#３１１` are the issue #311. -/
private theorem canonical_eq_iff (issue other : IssueNumber) (is_issue : IsCanonical issue)
    (is_other : IsCanonical other) : issue = other ↔ value issue = value other := by
  refine ⟨fun same => same ▸ rfl, fun same => ?_⟩
  have digits_of (issue : IssueNumber) (canonical : IsCanonical issue) :
      worthsOf issue.digits = [0] ∧ value issue = 0 ∨
        value issue ≠ 0 ∧ worthsOf issue.digits = (Nat.digits 10 (value issue)).reverse := by
    obtain ⟨-, some_digits, small, zero | no_zero⟩ := canonical
    · exact .inl ⟨zero, by simp [value, show issue.digits.val.map (·.val) = [0] from zero]⟩
    · have back := Nat.digits_ofDigits 10 (by decide) (worthsOf issue.digits).reverse
        (by simpa using small) (by
          intro some_digit
          rw [List.getLast_reverse]
          intro zero
          exact no_zero (by rw [List.head?_eq_some_head some_digits, zero]))
      have back : Nat.digits 10 (value issue) = (worthsOf issue.digits).reverse := back
      refine .inr ⟨fun zero => ?_, by rw [back, List.reverse_reverse]⟩
      rw [zero, Nat.digits_zero] at back
      exact some_digits (List.reverse_eq_nil_iff.mp back.symm)
  have worths : worthsOf issue.digits = worthsOf other.digits := by
    rcases digits_of issue is_issue with ⟨a, a0⟩ | ⟨a0, a⟩ <;>
      rcases digits_of other is_other with ⟨b, b0⟩ | ⟨b0, b⟩
    · rw [a, b]
    · exact absurd (same ▸ a0) b0
    · exact absurd (same ▸ b0) a0
    · rw [a, b, same]
  have digits : issue.digits.val = other.digits.val :=
    List.map_injective_iff.mpr (fun _ _ => UScalar.eq_of_val_eq) worths
  have length : issue.length = other.length :=
    UScalar.eq_of_val_eq (by rw [is_issue.1, is_other.1, digits])
  cases issue
  cases other
  simp only [IssueNumber.mk.injEq]
  exact ⟨length, alloc.vec.Vec.ext _ _ digits⟩

private theorem hash_points : texts (Array.to_slice HASH) = points "#" :=
  word_points _ _ (by unfold HASH; decide)

private theorem issues_points : texts (Array.to_slice ISSUES) = points "issues/" :=
  word_points _ _ (by unfold ISSUES; decide)

private theorem hash_size : Slice.len (Array.to_slice HASH) = 1#usize :=
  UScalar.eq_of_val_eq (by have := congrArg List.length hash_points; rw [texts_length] at this; exact this)

private theorem issues_size : Slice.len (Array.to_slice ISSUES) = 7#usize :=
  UScalar.eq_of_val_eq (by have := congrArg List.length issues_points; rw [texts_length] at this; exact this)

private theorem exact_is_canonical (text : Slice U32) (issue : IssueNumber)
    (named : IssueNumber.exactly text = ok (some issue)) : IsCanonical issue := by
  simp only [IssueNumber.exactly, lift, bind_ok, hash_size,
    has_word_eq text _ 0#usize false (Nat.zero_le _)] at named
  split at named
  · rcases number_at_eq text 1#usize with ⟨none, -⟩ | ⟨other, stop, _, _, reads, _, _, _, _, canonical⟩
    · simp [none] at named
    · simp only [reads, bind_ok] at named
      change (if stop = Slice.len text then ok (some other) else ok none) = ok (some issue) at named
      split at named
      · simp only [ok.injEq, Option.some.injEq] at named
        exact named ▸ canonical
      · simp at named
  · simp at named

/-- The field names an issue for every text that is `#` and a numeral and for no other, and it is the
issue with that number. -/
theorem exact_issue_iff (text : Slice U32) :
    ∃ issue, IssueNumber.exactly text = ok issue ∧
      ∀ number, issue.map value = some number ↔ IsIssue (text.val.map (·.val)) number := by
  change ∃ issue, _ ∧ ∀ number, _ ↔ IsIssue (texts text) number
  simp only [IssueNumber.exactly, lift, bind_ok, hash_points, hash_size,
    has_word_eq text _ 0#usize false (Nat.zero_le _), starts_exactly]
  have whole : (texts text).drop (0#usize).val = texts text := rfl
  rw [whole]
  by_cases hash : points "#" <+: texts text
  · obtain ⟨rest, is_text⟩ := hash
    have long : 1 ≤ text.val.length := by rw [← texts_length, ← is_text]; simp [points]
    have is_rest : (texts text).drop (1#usize).val = rest := by rw [← is_text]; rfl
    have shape (number : Nat) : IsIssue (texts text) number ↔ Spells rest number := by
      constructor
      · rintro ⟨digits, same, spelled⟩
        rw [← is_text] at same
        exact List.append_cancel_left same ▸ spelled
      · exact fun spelled => ⟨rest, is_text.symm, spelled⟩
    simp only [show points "#" <+: texts text from ⟨rest, is_text⟩, decide_true, ite_true, shape]
    rcases number_at_eq text 1#usize with
      ⟨none, no_number⟩ | ⟨issue, stop, digits, after, reads, splits, spelled, ends, is_stop, -⟩
    · refine ⟨.none, by simp [none], fun number => ?_⟩
      simpa using no_number rest [] number (by rw [is_rest, List.append_nil])
    · rw [is_rest] at splits
      have size : text.val.length = 1 + digits.length + after.length := by
        rw [← texts_length, ← is_text, splits]; simp [points, Nat.add_comm, Nat.add_left_comm, Nat.add_assoc]
      have is_end : stop = Slice.len text ↔ after = [] := by
        rw [UScalar.eq_equiv, is_stop, ← List.length_eq_zero_iff]
        have : (Slice.len text).val = text.val.length := by simp
        rw [this, size]
        scalar_tac
      obtain ⟨worths, read, some_worths, is_value⟩ := id spelled
      have single (number : Nat) (other : Spells rest number) : after = [] ∧ value issue = number := by
        obtain ⟨values, all, -, is_number⟩ := other
        obtain ⟨same, rfl⟩ := numeral_unique (rest := []) (by rw [List.append_nil]; exact splits.symm) read
          all ends (by simp [EndsNumeral])
        exact ⟨by rw [← same] at splits; simpa using splits, is_value.trans is_number.symm⟩
      by_cases ended : after = []
      · refine ⟨some issue, by simp [reads, is_end, ended], fun number => ?_⟩
        rw [Option.map_some, Option.some.injEq]
        constructor
        · rintro rfl
          rw [splits, ended, List.append_nil]
          exact spelled
        · exact fun other => (single number other).2
      · refine ⟨none, by simp [reads, is_end, ended], fun number => ?_⟩
        simpa using fun other => ended (single number other).1
  · refine ⟨none, by simp [hash], fun number => ?_⟩
    simpa using fun ⟨digits, is_text, _⟩ => hash ⟨digits, is_text.symm⟩

open Classical in
private theorem continues_word_eq (point : U32) :
    continues_word point = ok (decide (IsWordPart point.val)) := by
  have letters : 'A'.toNat = 65 ∧ 'Z'.toNat = 90 ∧ 'a'.toNat = 97 ∧ 'z'.toNat = 122 ∧ '9'.toNat = 57 ∧
      '_'.toNat = 95 := ⟨rfl, rfl, rfl, rfl, rfl, rfl⟩
  obtain ⟨A, Z, a, z, nine, line⟩ := letters
  simp only [continues_word, IsWordPart, at_most, A, Z, a, z, zero_point, nine, line]
  split_ifs <;> (try split) <;>
    simp only [ok.injEq, Bool.true_eq, Bool.false_eq, decide_eq_true_eq, decide_eq_false_iff_not] <;>
    first
    | decide
    | scalar_tac
    | (simp only [UScalar.eq_equiv, imp_false, literal, BitVec.toNat_ofNat, Nat.reducePow, Nat.reduceMod] at *; scalar_tac)

/-- No word runs into this place. -/
private def IsFree (text : List Nat) (at' : Nat) : Prop :=
  ∀ point, (text.take at').getLast? = some point → ¬ IsWordPart point

/-- A reference whose mark stands at this place. -/
private def RefersAt (text : List Nat) (at' number : Nat) : Prop :=
  IsFree text at' ∧ ∃ mark ∈ marks, ∃ digits after, text.drop at' = mark ++ digits ++ after ∧
    Spells digits number ∧ EndsNumeral after

private theorem refers_to_iff (text : List Nat) (number : Nat) :
    RefersTo text number ↔ ∃ at' < text.length, RefersAt text at' number := by
  constructor
  · rintro ⟨before, mark, digits, after, rfl, is_mark, free, spelled, ends⟩
    refine ⟨before.length, ?_, ?_, mark, is_mark, digits, after, by simp, spelled, ends⟩
    · have : 0 < mark.length := by
        simp only [marks, List.mem_cons, List.not_mem_nil, or_false] at is_mark
        rcases is_mark with rfl | rfl <;> simp [points]
      simp only [List.length_append]
      scalar_tac
    · simpa [IsFree] using free
  · rintro ⟨at', -, free, mark, is_mark, digits, after, splits, spelled, ends⟩
    exact ⟨text.take at', mark, digits, after,
      by rw [List.append_assoc, List.append_assoc, ← List.append_assoc mark, ← splits, List.take_append_drop],
      is_mark, free, spelled, ends⟩

private theorem number_start_eq (text : Slice U32) (at' : Usize) (inside : at'.val < text.val.length) :
    (number_start text at' = ok none ∧
      ¬ (IsFree (texts text) at'.val ∧ ∃ mark ∈ marks, mark <+: (texts text).drop at'.val)) ∨
    ∃ start, ∃ mark ∈ marks, number_start text at' = ok (some start) ∧
      start.val = at'.val + mark.length ∧ IsFree (texts text) at'.val ∧
      mark <+: (texts text).drop at'.val := by
  have bound : text.val.length ≤ Usize.max := text.property
  have room (mark : List Nat) (stands : mark <+: (texts text).drop at'.val) :
      at'.val + mark.length ≤ text.val.length := by
    have := stands.length_le
    rw [List.length_drop, texts_length] at this
    scalar_tac
  have search : ∃ found, (do
        let s ← lift (Array.to_slice HASH)
        let b ← has_word text at' s false
        if b then
          let s1 ← lift (Array.to_slice HASH)
          let i := Slice.len s1
          let i1 ← at' + i
          ok (some i1)
        else
          let s1 ← lift (Array.to_slice ISSUES)
          let b1 ← has_word text at' s1 false
          if b1 then
            let s2 ← lift (Array.to_slice ISSUES)
            let i := Slice.len s2
            let i1 ← at' + i
            ok (some i1)
          else ok none) = ok found ∧
      ((found = none ∧ ¬ ∃ mark ∈ marks, mark <+: (texts text).drop at'.val) ∨
        ∃ start, ∃ mark ∈ marks, found = some start ∧ start.val = at'.val + mark.length ∧
          mark <+: (texts text).drop at'.val) := by
    simp only [lift, bind_ok, hash_points, issues_points, hash_size, issues_size,
      has_word_eq text _ at' false (Nat.le_of_lt inside), starts_exactly]
    by_cases hash : points "#" <+: (texts text).drop at'.val
    · have fits := room _ hash
      have size : (points "#").length = 1 := rfl
      rw [size] at fits
      obtain ⟨start, adds, is_start⟩ := ok_of (Usize.add_spec (x := at') (y := 1#usize) (by scalar_tac))
      exact ⟨some start, by simp [hash, adds],
        .inr ⟨start, points "#", by simp [marks], rfl, by rw [size]; scalar_tac, hash⟩⟩
    · by_cases issues : points "issues/" <+: (texts text).drop at'.val
      · have fits := room _ issues
        have size : (points "issues/").length = 7 := rfl
        rw [size] at fits
        obtain ⟨start, adds, is_start⟩ := ok_of (Usize.add_spec (x := at') (y := 7#usize) (by scalar_tac))
        exact ⟨some start, by simp [hash, issues, adds],
          .inr ⟨start, points "issues/", by simp [marks], rfl, by rw [size]; scalar_tac, issues⟩⟩
      · exact ⟨none, by simp [hash, issues], .inl ⟨rfl, by simp [marks, hash, issues]⟩⟩
  obtain ⟨found, finds, is_found⟩ := search
  have judged (free : IsFree (texts text) at'.val) (runs : number_start text at' = ok found) :
      (number_start text at' = ok none ∧
        ¬ (IsFree (texts text) at'.val ∧ ∃ mark ∈ marks, mark <+: (texts text).drop at'.val)) ∨
      ∃ start, ∃ mark ∈ marks, number_start text at' = ok (some start) ∧
        start.val = at'.val + mark.length ∧ IsFree (texts text) at'.val ∧
        mark <+: (texts text).drop at'.val := by
    rcases is_found with ⟨rfl, no_mark⟩ | ⟨start, mark, is_mark, rfl, is_start, stands⟩
    · exact Or.inl (And.intro runs fun both => no_mark both.2)
    · exact Or.inr ⟨start, mark, is_mark, runs, is_start, free, stands⟩
  by_cases first : at'.val = 0
  · have begins : ¬ at' > 0#usize := by scalar_tac
    refine judged (by simp [IsFree, first]) ?_
    simp only [number_start, begins, ite_false]
    exact finds
  · have later : at' > 0#usize := by scalar_tac
    obtain ⟨before, subtracts, is_before⟩ :=
      ok_of (Usize.sub_spec (x := at') (y := 1#usize) (by scalar_tac))
    have is_before : at'.val = before.val + 1 := by scalar_tac
    obtain ⟨point, reads, splits⟩ := point_at text before
      (Nat.lt_of_succ_lt (show before.val + 1 < text.val.length from is_before ▸ inside))
    have last : ((texts text).take at'.val).getLast? = some point.val := by
      have here : (texts text)[before.val]? = some point.val := by
        rw [← Nat.add_zero before.val, ← List.getElem?_drop, splits]; rfl
      rw [is_before, List.take_add_one, here]
      simp
    have free : IsFree (texts text) at'.val ↔ ¬ IsWordPart point.val :=
      ⟨fun free => free _ last, fun no other is_last => Option.some.inj (last.symm.trans is_last) ▸ no⟩
    by_cases word : IsWordPart point.val
    · exact .inl ⟨by simp [number_start, later, subtracts, reads, continues_word_eq, word],
        fun both => free.mp both.1 word⟩
    · refine judged (free.mpr word) ?_
      simp only [number_start, later, ite_true, subtracts, bind_ok, reads, continues_word_eq, word,
        decide_false, Bool.false_eq_true, ite_false]
      exact finds

private theorem marks_differ {mark other rest : List Nat} (is_mark : mark ∈ marks) (is_other : other ∈ marks)
    (stands : mark <+: rest) (stands_too : other <+: rest) : mark = other := by
  obtain ⟨left, rfl⟩ := stands
  obtain ⟨right, same⟩ := stands_too
  simp only [marks, List.mem_cons, List.not_mem_nil, or_false] at is_mark is_other
  rcases is_mark with rfl | rfl <;> rcases is_other with rfl | rfl <;>
    first
    | rfl
    | (simp [points] at same)

/-- What one place adds to the issues that are found. -/
private theorem place_eq (text : Slice U32) (at' : Usize) (issues : alloc.vec.Vec IssueNumber)
    (inside : at'.val < text.val.length) (room : issues.val.length ≤ at'.val) :
    ∃ more, (do
        let o ← number_start text at'
        match o with
        | none => ok issues
        | some start =>
          do
          let o1 ← number_at text start
          match o1 with
          | none => ok issues
          | some p => let (number, _) := p
                      alloc.vec.Vec.push issues number) = ok more ∧
      more.val.length ≤ at'.val + 1 ∧
      ((more = issues ∧ ∀ number, ¬ RefersAt (texts text) at'.val number) ∨
        ∃ issue, more.val = issues.val ++ [issue] ∧ IsCanonical issue ∧
          ∀ number, RefersAt (texts text) at'.val number ↔ value issue = number) := by
  have bound : text.val.length ≤ Usize.max := text.property
  rcases number_start_eq text at' inside with
    ⟨runs, no_mark⟩ | ⟨start, mark, is_mark, runs, is_start, free, stands⟩
  · refine ⟨issues, by simp [runs], by scalar_tac, .inl ⟨rfl, fun number refers => no_mark ?_⟩⟩
    obtain ⟨free, mark, is_mark, digits, after, splits, -⟩ := refers
    exact ⟨free, mark, is_mark, digits ++ after, by rw [splits, List.append_assoc]⟩
  · obtain ⟨rest, is_rest⟩ := id stands
    have from_start : (texts text).drop start.val = rest := by
      rw [is_start, ← List.drop_drop, ← is_rest, List.drop_left]
    have refers_iff (number : Nat) : RefersAt (texts text) at'.val number ↔
        ∃ digits after, rest = digits ++ after ∧ Spells digits number ∧ EndsNumeral after := by
      constructor
      · rintro ⟨-, other, is_other, digits, after, splits, spelled, ends⟩
        have same := marks_differ is_mark is_other stands
          ⟨digits ++ after, by rw [splits, List.append_assoc]⟩
        subst same
        rw [← is_rest, List.append_assoc] at splits
        exact ⟨digits, after, List.append_cancel_left splits, spelled, ends⟩
      · rintro ⟨digits, after, rfl, spelled, ends⟩
        exact ⟨free, mark, is_mark, digits, after, by rw [← is_rest, List.append_assoc], spelled, ends⟩
    rcases number_at_eq text start with
      ⟨reads, no_number⟩ | ⟨issue, stop, digits, after, reads, splits, spelled, ends, -, canonical⟩
    · refine ⟨issues, by simp [runs, reads], by scalar_tac, .inl ⟨rfl, fun number refers => ?_⟩⟩
      obtain ⟨digits, after, is_digits, spelled, -⟩ := (refers_iff number).mp refers
      exact no_number digits after number (from_start.trans is_digits) spelled
    · obtain ⟨more, pushes, is_more⟩ := ok_of (alloc.vec.Vec.push_spec issues issue (by scalar_tac))
      refine ⟨more, by simp [runs, reads, pushes], by rw [is_more]; simpa using room,
        .inr ⟨issue, is_more, canonical, fun number => ?_⟩⟩
      rw [refers_iff]
      constructor
      · rintro ⟨others, left, is_others, ⟨values, all, -, is_number⟩, stops⟩
        obtain ⟨worths, read, -, is_value⟩ := spelled
        obtain ⟨-, rfl⟩ := numeral_unique (splits.symm.trans (from_start.trans is_others)) read all ends stops
        exact is_value.trans is_number.symm
      · rintro rfl
        exact ⟨digits, after, from_start.symm.trans splits, spelled, ends⟩

private theorem then_eq {A B C : Type} {first : Result A} {second : A → Result B} {last : B → Result C} {done : B}
    (runs : (do let x ← first; second x) = ok done) :
    (do let x ← first; let y ← second x; last y) = last done := by
  exact (bind_assoc_eq first second last).symm.trans ((congrArg (· >>= last) runs).trans (bind_tc_ok done last))

private theorem issues_loop_eq (text : Slice U32) (issues : alloc.vec.Vec IssueNumber) (at' : Usize)
    (room : issues.val.length ≤ at'.val) (canonical : ∀ issue ∈ issues.val, IsCanonical issue) :
    ∃ out, referenced_issues_loop text issues at' = ok out ∧ (∀ issue ∈ out.val, IsCanonical issue) ∧
      ∀ number, number ∈ out.val.map value ↔ number ∈ issues.val.map value ∨
        ∃ place, at'.val ≤ place ∧ place < text.val.length ∧ RefersAt (texts text) place number := by
  unfold referenced_issues_loop
  by_cases more : at'.val < text.val.length
  · have further : at' < Slice.len text := by scalar_tac
    have bound : text.val.length ≤ Usize.max := text.property
    obtain ⟨issues1, adds, room, is_added⟩ := place_eq text at' issues more room
    obtain ⟨next, steps, after⟩ := ok_of (Usize.add_spec (x := at') (y := 1#usize) (by scalar_tac))
    have after : next.val = at'.val + 1 := by scalar_tac
    have canonical1 : ∀ issue ∈ issues1.val, IsCanonical issue := by
      rcases is_added with ⟨rfl, -⟩ | ⟨issue, is_more, is_canonical, -⟩
      · exact canonical
      · intro other is_in
        rw [is_more, List.mem_append, List.mem_singleton] at is_in
        rcases is_in with is_in | rfl
        · exact canonical other is_in
        · exact is_canonical
    have here (number : Nat) : number ∈ issues1.val.map value ↔
        number ∈ issues.val.map value ∨ RefersAt (texts text) at'.val number := by
      rcases is_added with ⟨rfl, nothing⟩ | ⟨issue, is_more, -, refers⟩
      · simp [nothing]
      · rw [is_more, refers, List.map_append, List.mem_append, List.map_singleton, List.mem_singleton,
          eq_comm (a := number)]
    obtain ⟨out, loops, is_canonical, found⟩ :=
      issues_loop_eq text issues1 next (by rw [after]; exact room) canonical1
    refine ⟨out, ?_, is_canonical, fun number => ?_⟩
    · simp only [further, ite_true]
      refine (then_eq adds).trans ?_
      simp only [steps, bind_ok, loops]
    · rw [found, here, or_assoc]
      refine or_congr_right ⟨?_, ?_⟩
      · rintro (refers | ⟨place, low, high, refers⟩)
        · exact ⟨at'.val, le_rfl, more, refers⟩
        · exact ⟨place, by rw [after] at low; exact Nat.le_of_succ_le low, high, refers⟩
      · rintro ⟨place, low, high, refers⟩
        rcases Nat.eq_or_lt_of_le low with rfl | beyond
        · exact .inl refers
        · exact .inr ⟨place, by rw [after]; exact beyond, high, refers⟩
  · have outside : ¬ at' < Slice.len text := by scalar_tac
    refine ⟨issues, by simp [outside], canonical, fun number => ?_⟩
    have nothing : ¬ ∃ place, at'.val ≤ place ∧ place < text.val.length ∧
        RefersAt (texts text) place number :=
      fun ⟨place, low, high, _⟩ => more (Nat.lt_of_le_of_lt low high)
    simp [nothing]
termination_by text.val.length - at'.val
decreasing_by scalar_tac

/-- In every text, the issues that are found are exactly those that it refers to. -/
theorem referenced_issues_iff (text : Slice U32) :
    ∃ issues, referenced_issues text = ok issues ∧
      ∀ number, number ∈ issues.val.map value ↔ RefersTo (text.val.map (·.val)) number := by
  change ∃ issues, _ ∧ ∀ number, _ ↔ RefersTo (texts text) number
  obtain ⟨issues, loops, -, found⟩ :=
    issues_loop_eq text (alloc.vec.Vec.new IssueNumber) 0#usize (by simp) (by simp)
  refine ⟨issues, loops, fun number => ?_⟩
  rw [found, refers_to_iff, texts_length]
  simp

/-- The check compares the issue of an entry with the issues of a ledger node. They are the same exactly
when the node refers to the number that the entry names, however either of them writes it. -/
theorem same_issue_iff (field text : Slice U32) (issue : IssueNumber) (issues : alloc.vec.Vec IssueNumber)
    (named : IssueNumber.exactly field = ok (some issue)) (found : referenced_issues text = ok issues) :
    issue ∈ issues.val ↔
      ∃ number, IsIssue (field.val.map (·.val)) number ∧ RefersTo (text.val.map (·.val)) number := by
  obtain ⟨issue', names, is_issue⟩ := exact_issue_iff field
  obtain ⟨issues', finds, is_found⟩ := referenced_issues_iff text
  obtain ⟨other, loops, canonical, -⟩ :=
    issues_loop_eq text (alloc.vec.Vec.new IssueNumber) 0#usize (by simp) (by simp)
  obtain rfl : some issue = issue' := by simpa using named.symm.trans names
  obtain rfl : issues = issues' := by simpa using found.symm.trans finds
  obtain rfl : issues = other := by simpa using found.symm.trans loops
  have canonical_issue : IsCanonical issue := exact_is_canonical field issue named
  constructor
  · intro is_in
    exact ⟨value issue, (is_issue _).mp rfl, (is_found _).mp (List.mem_map_of_mem is_in)⟩
  · rintro ⟨number, is_number, refers⟩
    obtain ⟨other, is_in, same⟩ := List.mem_map.mp ((is_found number).mpr refers)
    have same_value : value issue = number := Option.some.inj ((is_issue number).mpr is_number)
    exact (canonical_eq_iff issue other canonical_issue (canonical other is_in)).mpr
      (same_value.trans same.symm) ▸ is_in

/-- Two entries have the same issue exactly when they name the same number, as `#0311` and `#311` do. -/
theorem same_named_issue_iff (one other : Slice U32) (issue issue' : IssueNumber)
    (named : IssueNumber.exactly one = ok (some issue)) (named' : IssueNumber.exactly other = ok (some issue')) :
    issue = issue' ↔
      ∃ number, IsIssue (one.val.map (·.val)) number ∧ IsIssue (other.val.map (·.val)) number := by
  have names (text : Slice U32) (found : IssueNumber) (is_found : IssueNumber.exactly text = ok (some found))
      (number : Nat) : value found = number ↔ IsIssue (text.val.map (·.val)) number := by
    obtain ⟨result, runs, is_result⟩ := exact_issue_iff text
    obtain rfl : some found = result := by simpa using is_found.symm.trans runs
    exact ⟨fun same => (is_result number).mp (congrArg some same),
      fun is_number => Option.some.inj ((is_result number).mpr is_number)⟩
  rw [canonical_eq_iff issue issue' (exact_is_canonical one issue named) (exact_is_canonical other issue' named')]
  constructor
  · intro same
    exact ⟨_, (names one issue named _).mp same, (names other issue' named' _).mp rfl⟩
  · rintro ⟨number, first, second⟩
    exact ((names one issue named number).mpr first).trans ((names other issue' named' number).mpr second).symm

/-! ### Temporary differences -/

/-- A temporary entry passes exactly when it is open, names its issue and repeats no other. -/
theorem temporary_passes_iff (entry : Temporary) :
    temporary_fault entry = ok none ↔
      entry.is_open = true ∧ entry.names_issue = true ∧ entry.is_repeated = false := by
  obtain ⟨is_open, names_issue, is_repeated⟩ := entry
  cases is_open <;> cases names_issue <;> cases is_repeated <;> simp [temporary_fault]

/-- When every temporary entry passes against the ones before it, all of them are open and name an
issue, and no two have the same issue and topic. The converse holds as well, for lists of every
length. -/
theorem temporary_list_passes_iff {Key : Type} [DecidableEq Key] (entries : List (Bool × Option Key)) :
    (∀ earlier entry later, entries = earlier ++ entry :: later →
      temporary_fault (seen (earlier.filterMap (·.2)) entry.1 entry.2) = ok none) ↔
      (∀ entry ∈ entries, entry.1 = true ∧ entry.2 ≠ none) ∧ (entries.filterMap (·.2)).Nodup := by
  simp only [temporary_passes_iff, seen]
  constructor
  · induction entries using List.reverseRecOn with
    | nil => simp
    | append_singleton init last ih =>
      intro passes
      obtain ⟨all, distinct⟩ := ih fun earlier entry later same =>
        passes earlier entry (later ++ [last]) (by simp [same])
      obtain ⟨is_open, named, fresh⟩ := passes init last [] rfl
      obtain ⟨last_open, last_key⟩ := last
      cases last_key with
      | none => simp at named
      | some key =>
        simp only [Option.mem_def, Option.some.injEq, exists_eq_left', decide_eq_false_iff_not] at fresh
        refine ⟨fun entry is_in => ?_, ?_⟩
        · rcases List.mem_append.mp is_in with is_in | is_in
          · exact all entry is_in
          · simp at is_in; subst is_in; exact ⟨is_open, by simp⟩
        · rw [List.filterMap_append]
          refine List.nodup_append.mpr ⟨distinct, by simp, fun known is_in other is_last => ?_⟩
          simp at is_last
          subst is_last
          rintro rfl
          exact fresh is_in
  · rintro ⟨all, distinct⟩ earlier entry later rfl
    obtain ⟨is_open, named⟩ := all entry (by simp)
    obtain ⟨entry_open, entry_key⟩ := entry
    cases entry_key with
    | none => simp at named
    | some key =>
      refine ⟨is_open, rfl, ?_⟩
      simp only [Option.mem_def, Option.some.injEq, exists_eq_left', decide_eq_false_iff_not]
      intro is_in
      rw [List.filterMap_append] at distinct
      exact (List.nodup_append.mp distinct).2.2 key is_in key (by simp) rfl

/-! ### The ledger and the exit code -/

open Classical in
/-- With usable inputs, the run exits 0 exactly when no ported node refers to the issue of an open
temporary difference. This holds for every ledger and every list of issues. -/
theorem exit_zero_iff {Node Issue : Type} (nodes : List Node) (issues : List Issue)
    (ported : Node → Bool) (refers : Node → Issue → Bool) (conflicts : Usize)
    (counted : conflicts.val = ((nodes ×ˢ issues).filter fun pair =>
      is_conflict (ported pair.1) (refers pair.1 pair.2) = ok true).length) :
    (do let verdict ← run_verdict (some conflicts); exit_code verdict) = ok 0#u8 ↔
      ∀ node ∈ nodes, ported node = true → ∀ issue ∈ issues, refers node issue = false := by
  have empty : (do let verdict ← run_verdict (some conflicts); exit_code verdict) = ok 0#u8 ↔ conflicts.val = 0 := by
    simp only [run_verdict]
    split <;> simp_all [exit_code]
  have conflict (node : Node) (issue : Issue) :
      is_conflict (ported node) (refers node issue) = ok true ↔
        ported node = true ∧ refers node issue = true := by
    cases ported node <;> cases refers node issue <;> simp [is_conflict]
  rw [empty, counted, List.length_eq_zero_iff, List.filter_eq_nil_iff]
  simp only [Prod.forall, List.mem_product, conflict, decide_eq_true_eq]
  constructor
  · intro none node in_nodes is_ported issue in_issues
    simpa [is_ported] using none node issue ⟨in_nodes, in_issues⟩
  · rintro all node issue ⟨in_nodes, in_issues⟩ ⟨is_ported, does_refer⟩
    simp [all node in_nodes is_ported issue in_issues] at does_refer

/-- The run exits 2 exactly when an input cannot be used, so a broken input never looks like a
verdict on the ledger. -/
theorem exit_two_iff (conflicts : Option Usize) :
    (do let verdict ← run_verdict conflicts; exit_code verdict) = ok 2#u8 ↔ conflicts = none := by
  simp only [run_verdict]
  split
  · simp [exit_code]
  · split <;> simp [exit_code]

/-- Every run gets one of the three exit codes. -/
theorem exit_total (conflicts : Option Usize) :
    ∃ code, (do let verdict ← run_verdict conflicts; exit_code verdict) = ok code ∧ code.val ≤ 2 := by
  simp only [run_verdict]
  split
  · exact ⟨2#u8, by simp [exit_code], by simp⟩
  · split
    · exact ⟨0#u8, by simp [exit_code], by simp⟩
    · exact ⟨1#u8, by simp [exit_code], by simp⟩

end PekkoDifferences.Proofs
