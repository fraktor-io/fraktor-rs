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

/-! ### Temporary differences -/

open Classical in
private theorem issue_loop_eq (text : Slice IssueChar) (at' : Usize) :
    is_issue_loop text at' = ok (decide (∀ char ∈ text.val.drop at'.val, char = .Digit)) := by
  unfold is_issue_loop
  by_cases more : at'.val < text.val.length
  · have further : at' < Slice.len text := by scalar_tac
    obtain ⟨char, read, same⟩ := ok_of (Slice.index_usize_spec text at' more)
    obtain ⟨next, adds, after⟩ := ok_of (Usize.add_spec (x := at') (y := 1#usize) (by scalar_tac))
    have after : next.val = at'.val + 1 := by scalar_tac
    have split : text.val.drop at'.val = char :: text.val.drop next.val := by
      rw [List.drop_eq_getElem_cons more, after, same]
    simp only [further, ite_true, read, bind_ok, split, List.forall_mem_cons]
    cases char <;> simp [adds, issue_loop_eq text next]
  · have outside : ¬ at' < Slice.len text := by scalar_tac
    simp [outside, List.drop_eq_nil_of_le (not_lt.mp more)]
termination_by text.val.length - at'.val
decreasing_by all_goals scalar_tac

open Classical in
/-- An issue field is judged for every length, and it passes exactly when it is `#` and one or more
digits. -/
theorem issue_eq (text : Slice IssueChar) : is_issue text = ok (decide (IsIssue text.val)) := by
  by_cases short : text.val.length < 2
  · have small : Slice.len text < 2#usize := by scalar_tac
    have rejected : ¬ IsIssue text.val := by
      rintro ⟨digits, same, some_digits, -⟩
      have := List.length_pos_iff.mpr some_digits
      have size := congrArg List.length same
      rw [List.length_cons] at size
      scalar_tac
    simp [is_issue, small, rejected]
  · have large : ¬ Slice.len text < 2#usize := by scalar_tac
    have long : 2 ≤ text.val.length := Nat.le_of_not_lt short
    obtain ⟨char, read, same⟩ :=
      ok_of (Slice.index_usize_spec text 0#usize (Nat.lt_of_lt_of_le (by decide) long))
    have split : text.val = char :: text.val.drop 1 := by
      have := List.drop_eq_getElem_cons (l := text.val) (i := 0) (Nat.lt_of_lt_of_le (by decide) long)
      simpa [same] using this
    have digits : text.val.drop 1 ≠ [] := by
      intro none
      exact short (Nat.lt_succ_of_le (List.drop_eq_nil_iff.mp none))
    have shape : IsIssue text.val ↔ char = .Hash ∧ ∀ digit ∈ text.val.drop 1, digit = .Digit := by
      constructor
      · rintro ⟨rest, is_text, -, all⟩
        rw [is_text] at split ⊢
        simp at split ⊢
        exact ⟨split.symm, all⟩
      · rintro ⟨rfl, all⟩
        exact ⟨_, split, digits, all⟩
    simp only [is_issue, large, ite_false, read, bind_ok, shape]
    cases char <;> simp [issue_loop_eq]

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
