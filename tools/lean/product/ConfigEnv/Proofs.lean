-- SPDX-License-Identifier: Apache-2.0
import ConfigEnv.Funs
import ConfigEnv.Spec
import Mathlib.Data.Nat.Size

/-! Formal proofs for `fraktor-config-domain::env` (`ForceKeyMangling`, `ListIndexProbe`, #1017).
The rules of the names are in `ConfigEnv.Spec`. The probe follows `HOCON.md:904-908` of Lightbend
`config` v1.4.9. -/

open Aeneas Aeneas.Std Result

namespace fraktor_config_domain
open env.force_key_mangling env.list_index_probe env.mangle_error EnvSpec

/-! ### Runs of underscores and the key they spell -/

private theorem leadingRun_le (bytes : List Std.U8) : leadingRun bytes ≤ bytes.length := by
  induction bytes with
  | nil => simp [leadingRun]
  | cons byte rest ih =>
    simp only [leadingRun, List.length_cons]
    split
    · exact Nat.succ_le_succ ih
    · exact Nat.zero_le _

private theorem leadingRun_append (first second : List Std.U8) :
    leadingRun (first ++ second) =
      if leadingRun first = first.length then first.length + leadingRun second
      else leadingRun first := by
  induction first with
  | nil => simp [leadingRun]
  | cons byte rest ih =>
    simp only [List.cons_append, leadingRun, List.length_cons]
    by_cases h : byte = underscore
    · simp only [h, ↓reduceIte, ih, Nat.add_right_cancel_iff]
      split
      · exact Nat.add_right_comm _ _ _
      · rfl
    · simp [h]

private theorem leadingRun_replicate (count : Nat) :
    leadingRun (List.replicate count underscore) = count := by
  induction count with
  | zero => rfl
  | succ count ih => simp [List.replicate_succ, leadingRun, ih]

private theorem leadingRun_head (bytes : List Std.U8) (h : bytes.head? ≠ some underscore) :
    leadingRun bytes = 0 := by
  cases bytes with
  | nil => rfl
  | cons byte rest =>
    have : byte ≠ underscore := fun e => h (by simp [e])
    simp [leadingRun, this]

/-- A text that does not end with an underscore is no run of underscores. -/
private theorem leadingRun_lt (bytes : List Std.U8) (hne : bytes ≠ [])
    (h : bytes.getLast? ≠ some underscore) : leadingRun bytes < bytes.length := by
  induction bytes with
  | nil => exact absurd rfl hne
  | cons byte rest ih =>
    simp only [leadingRun, List.length_cons]
    split
    · rename_i hbyte
      by_cases hrest : rest = []
      · subst hrest; exact absurd (by simp [hbyte]) h
      · refine Nat.succ_lt_succ (ih hrest ?_)
        obtain ⟨x, xs, rfl⟩ := List.exists_cons_of_ne_nil hrest
        simpa [List.getLast?_cons_cons] using h
    · exact Nat.succ_pos _

private theorem take_leadingRun (bytes : List Std.U8) :
    bytes.take (leadingRun bytes) = List.replicate (leadingRun bytes) underscore := by
  induction bytes with
  | nil => rfl
  | cons byte rest ih =>
    simp only [leadingRun]
    split
    · rename_i h; simp [List.replicate_succ, ih, h]
    · rfl

private theorem key_nil : key [] = some [] := by rw [key]

private theorem key_other (byte : Std.U8) (rest : List Std.U8) (h : byte ≠ underscore) :
    key (byte :: rest) = (key rest).map (byte :: ·) := by
  rw [key]; simp [h]

private theorem key_run (bytes : List Std.U8) (h : 0 < leadingRun bytes) :
    key bytes = (separator (leadingRun bytes)).bind fun mark =>
      (key (bytes.drop (leadingRun bytes))).map (mark :: ·) := by
  cases bytes with
  | nil => simp [leadingRun] at h
  | cons byte rest =>
    by_cases hb : byte = underscore
    · rw [key]; simp [hb, leadingRun]
    · simp [leadingRun, hb] at h

/-- Every text is empty, starts with another byte, or starts with a run. -/
private theorem text_cases (bytes : List Std.U8) :
    bytes = [] ∨ (∃ byte rest, bytes = byte :: rest ∧ byte ≠ underscore) ∨
      0 < leadingRun bytes := by
  cases bytes with
  | nil => exact Or.inl rfl
  | cons byte rest =>
    by_cases hb : byte = underscore
    · exact Or.inr (Or.inr (by simp [leadingRun, hb]))
    · exact Or.inr (Or.inl ⟨byte, rest, rfl, hb⟩)

private theorem drop_shorter (bytes : List Std.U8) (h : 0 < leadingRun bytes) :
    (bytes.drop (leadingRun bytes)).length < bytes.length := by
  have := leadingRun_le bytes
  rw [List.length_drop]
  exact Nat.sub_lt (Nat.lt_of_lt_of_le h this) h

private theorem separator_isSome (count : Nat) (h : 0 < count) :
    (∃ mark, separator count = some mark) ↔ count ≤ 3 := by
  match count with
  | 0 => simp at h
  | 1 | 2 | 3 => simp [separator]
  | n + 4 => simp [separator]

private theorem key_length_le (size : Nat) : ∀ (bytes spelled : List Std.U8),
    bytes.length ≤ size → key bytes = some spelled → spelled.length ≤ bytes.length := by
  induction size with
  | zero =>
    intro bytes spelled hsize hkey
    rw [List.length_eq_zero_iff.mp (Nat.le_zero.mp hsize), key_nil] at hkey
    cases hkey; exact Nat.zero_le _
  | succ size ih =>
    intro bytes spelled hsize hkey
    rcases text_cases bytes with rfl | ⟨byte, rest, rfl, hb⟩ | hrun
    · rw [key_nil] at hkey; cases hkey; exact Nat.le_refl _
    · rw [key_other byte rest hb] at hkey
      obtain ⟨inner, hinner, rfl⟩ := Option.map_eq_some_iff.mp hkey
      exact Nat.succ_le_succ (ih rest inner (Nat.le_of_succ_le_succ hsize) hinner)
    · have hlt := drop_shorter bytes hrun
      rw [key_run bytes hrun] at hkey
      obtain ⟨mark, _, hrest⟩ := Option.bind_eq_some_iff.mp hkey
      obtain ⟨inner, hinner, rfl⟩ := Option.map_eq_some_iff.mp hrest
      have := ih _ inner (Nat.le_of_lt_succ (Nat.lt_of_lt_of_le hlt hsize)) hinner
      exact Nat.lt_of_le_of_lt this hlt

/-- A run between two texts is translated as a whole, apart from both. -/
private theorem key_split (count : Nat) (hcount : 0 < count) (after : List Std.U8)
    (hafter : after.head? ≠ some underscore) (size : Nat) : ∀ before : List Std.U8,
    before.length ≤ size → before.getLast? ≠ some underscore →
    key (before ++ (List.replicate count underscore ++ after)) =
      (key before).bind fun left => (separator count).bind fun mark =>
        (key after).map fun right => left ++ mark :: right := by
  have hall : leadingRun (List.replicate count underscore ++ after) = count := by
    rw [leadingRun_append, leadingRun_replicate, leadingRun_head after hafter]; simp
  have hstart : key (List.replicate count underscore ++ after) =
      (separator count).bind fun mark => (key after).map (mark :: ·) := by
    rw [key_run _ (by rw [hall]; exact hcount), hall]; simp
  induction size with
  | zero =>
    intro before hsize _
    rw [List.length_eq_zero_iff.mp (Nat.le_zero.mp hsize), key_nil]
    simpa using hstart
  | succ size ih =>
    intro before hsize hlast
    rcases text_cases before with rfl | ⟨byte, rest, rfl, hb⟩ | hrun
    · rw [key_nil]; simpa using hstart
    · have hrest : rest.getLast? ≠ some underscore := by
        cases rest with
        | nil => simp
        | cons x xs => simpa [List.getLast?_cons_cons] using hlast
      rw [List.cons_append, key_other _ _ hb, key_other _ _ hb,
        ih rest (Nat.le_of_succ_le_succ hsize) hrest]
      cases key rest <;> cases separator count <;> cases key after <;> simp
    · have hne : before ≠ [] := by rintro rfl; simp [leadingRun] at hrun
      have hlt := leadingRun_lt before hne hlast
      have hsame : leadingRun (before ++ (List.replicate count underscore ++ after)) =
          leadingRun before := by
        rw [leadingRun_append]; simp [Nat.ne_of_lt hlt]
      have hdrop : (before.drop (leadingRun before)).getLast? ≠ some underscore := by
        rw [List.getLast?_drop]; simp [Nat.not_le_of_lt hlt, hlast]
      rw [key_run _ (by rw [hsame]; exact hrun), hsame,
        List.drop_append_of_le_length (Nat.le_of_lt hlt),
        ih _ (Nat.le_of_lt_succ (Nat.lt_of_lt_of_le (drop_shorter before hrun) hsize)) hdrop,
        key_run before hrun]
      cases separator (leadingRun before) <;> cases key (before.drop (leadingRun before)) <;>
        cases separator count <;> cases key after <;> simp

/-- Exactly the texts with four underscores in a row spell no key. -/
private theorem key_none_iff (size : Nat) : ∀ bytes : List Std.U8, bytes.length ≤ size →
    (key bytes = none ↔ List.replicate 4 underscore <:+: bytes) := by
  induction size with
  | zero =>
    intro bytes hsize
    rw [List.length_eq_zero_iff.mp (Nat.le_zero.mp hsize), key_nil]
    simp
  | succ size ih =>
    intro bytes hsize
    rcases text_cases bytes with rfl | ⟨byte, rest, rfl, hb⟩ | hrun
    · rw [key_nil]; simp
    · rw [key_other _ _ hb, Option.map_eq_none_iff, ih rest (Nat.le_of_succ_le_succ hsize),
        List.infix_cons_iff]
      constructor
      · exact Or.inr
      · rintro (⟨tail, htail⟩ | h)
        · simp only [List.replicate_succ, List.cons_append, List.cons.injEq] at htail
          exact absurd htail.1.symm hb
        · exact h
    · have hshort := ih _ (Nat.le_of_lt_succ (Nat.lt_of_lt_of_le (drop_shorter bytes hrun) hsize))
      have hparts := List.take_append_drop (leadingRun bytes) bytes
      rw [take_leadingRun] at hparts
      rw [key_run bytes hrun]
      by_cases hlong : leadingRun bytes ≤ 3
      · obtain ⟨mark, hmark⟩ := (separator_isSome _ hrun).mpr hlong
        rw [hmark, Option.bind_some, Option.map_eq_none_iff, hshort]
        constructor
        · exact fun h => h.trans (List.drop_suffix _ _).isInfix
        · rintro ⟨first, last, h⟩
          rw [List.append_assoc] at h
          have hrunOf := leadingRun_append first (List.replicate 4 underscore ++ last)
          have hfour : 4 ≤ leadingRun (List.replicate 4 underscore ++ last) := by
            rw [leadingRun_append, leadingRun_replicate]; simp
          rw [h] at hrunOf
          have hle := leadingRun_le first
          split at hrunOf
          · scalar_tac
          · refine ⟨first.drop (leadingRun bytes), last, ?_⟩
            rw [← h, List.append_assoc, h, ← List.drop_append_of_le_length (by rw [hrunOf]; exact hle), h]
      · have hnone : separator (leadingRun bytes) = none := by
          cases hs : separator (leadingRun bytes) with
          | none => rfl
          | some mark => exact absurd ((separator_isSome _ hrun).mp ⟨mark, hs⟩) hlong
        rw [hnone]
        simp only [Option.bind_none, true_iff]
        have hsplit : leadingRun bytes = 4 + (leadingRun bytes - 4) := by scalar_tac
        rw [hsplit, List.replicate_add, List.append_assoc] at hparts
        exact ⟨[], _, by simpa using hparts⟩

/-! ### The loops of the extracted code -/

private theorem index_drop (bytes : Slice Std.U8) (idx : Std.Usize) (byte : Std.U8)
    (rest : List Std.U8) (h : bytes.val.drop idx.val = byte :: rest) :
    idx.val < bytes.val.length ∧ Slice.index_usize bytes idx = ok byte ∧
      bytes.val.drop (idx.val + 1) = rest := by
  have hlen : idx.val < bytes.val.length := by
    by_contra hn
    rw [List.drop_eq_nil_iff.mpr (Nat.le_of_not_lt hn)] at h
    cases h
  rw [List.drop_eq_getElem_cons hlen] at h
  injection h with hb hrest
  exact ⟨hlen, by simp [Slice.index_usize, hlen, hb], hrest⟩

private theorem starts_with_loop_spec (varName start : Slice Std.U8)
    (hlen : start.val.length ≤ varName.val.length) : ∀ (rest : List Std.U8) (idx : Std.Usize),
    start.val.drop idx.val = rest → idx.val ≤ start.val.length →
    ForceKeyMangling.starts_with_loop varName start idx ⦃ r =>
      r.val = start.val.length ↔ rest <+: varName.val.drop idx.val ⦄ := by
  intro rest
  induction rest with
  | nil =>
    intro idx hdrop hidx
    rw [ForceKeyMangling.starts_with_loop]
    have hge := List.drop_eq_nil_iff.mp hdrop
    have hnot : ¬ (idx < Slice.len start) := by scalar_tac
    simp only [hnot, ↓reduceIte, WP.spec_ok, List.nil_prefix, iff_true]
    exact Nat.le_antisymm hidx hge
  | cons byte rest ih =>
    intro idx hdrop hidx
    rw [ForceKeyMangling.starts_with_loop]
    obtain ⟨hlt, hread, hnext⟩ := index_drop start idx byte rest hdrop
    have hname : idx.val < varName.val.length := Nat.lt_of_lt_of_le hlt hlen
    obtain ⟨other, more, hother⟩ : ∃ other more, varName.val.drop idx.val = other :: more :=
      ⟨_, _, List.drop_eq_getElem_cons hname⟩
    obtain ⟨_, hreadName, hnextName⟩ := index_drop varName idx other more hother
    have hcond : idx < Slice.len start := by scalar_tac
    simp only [hcond, ↓reduceIte, hread, hreadName, bind_ok, hother]
    by_cases heq : other = byte
    · subst heq
      simp only [bne_self_eq_false, Bool.false_eq_true, ↓reduceIte]
      step as ⟨idx1, hidx1⟩
      refine WP.spec_mono (ih idx1 (by rw [hidx1]; exact hnext) (by scalar_tac)) ?_
      intro r hr
      rw [hr, hidx1, hnextName]
      simp [List.cons_prefix_cons]
    · have hne : (other != byte) = true := by simpa using heq
      simp only [hne, ↓reduceIte, WP.spec_ok, List.cons_prefix_cons]
      constructor
      · intro h; exact absurd h (Nat.ne_of_lt hlt)
      · intro h; exact absurd h.1.symm heq

private theorem starts_with_spec (varName start : Slice Std.U8) :
    ForceKeyMangling.starts_with varName start ⦃ b => b = true ↔ start.val <+: varName.val ⦄ := by
  unfold ForceKeyMangling.starts_with
  by_cases hlen : Slice.len varName < Slice.len start
  · simp only [hlen, ↓reduceIte, WP.spec_ok, Bool.false_eq_true, false_iff]
    intro h
    have := h.length_le
    scalar_tac
  · simp only [hlen, ↓reduceIte]
    refine WP.spec_bind (starts_with_loop_spec varName start (by scalar_tac) start.val 0#usize
      (by simp) (by simp)) ?_
    intro r hr
    simp only [WP.spec_ok, decide_eq_true_eq]
    have : r = Slice.len start ↔ r.val = start.val.length := by
      constructor
      · rintro rfl; simp
      · intro h; scalar_tac
    rw [this, hr]
    simp

private theorem underscores_at_loop_spec (varName : Slice Std.U8) (start : Std.Usize)
    (hstart : start.val ≤ varName.val.length) : ∀ (rest : List Std.U8) (run : Std.Usize),
    varName.val.drop (start.val + run.val) = rest → run.val ≤ 4 →
    start.val + run.val ≤ varName.val.length →
    ForceKeyMangling.underscores_at_loop varName start run ⦃ r =>
      r.val = min 4 (run.val + leadingRun rest) ⦄ := by
  intro rest
  induction rest with
  | nil =>
    intro run hdrop hrun hin
    rw [ForceKeyMangling.underscores_at_loop]
    have hge := List.drop_eq_nil_iff.mp hdrop
    split
    · step as ⟨i1, hi1⟩
      have hnot : ¬ (run < i1) := by scalar_tac
      simp only [hnot, ↓reduceIte, WP.spec_ok, leadingRun]
      scalar_tac
    · simp only [WP.spec_ok, leadingRun]
      scalar_tac
  | cons byte rest ih =>
    intro run hdrop hrun hin
    rw [ForceKeyMangling.underscores_at_loop]
    have hlt : start.val + run.val < varName.val.length := by
      by_contra hn
      rw [List.drop_eq_nil_iff.mpr (Nat.le_of_not_lt hn)] at hdrop
      cases hdrop
    split
    · step as ⟨i1, hi1⟩
      have hcond : run < i1 := by scalar_tac
      simp only [hcond, ↓reduceIte]
      step as ⟨i2, hi2⟩
      obtain ⟨_, hread, hnext⟩ := index_drop varName i2 byte rest (by rw [hi2]; exact hdrop)
      rw [hread, bind_ok]
      by_cases heq : byte = underscore
      · have hsame : (byte != 95#u8) = false := by simp [heq, underscore]
        simp only [hsame, Bool.false_eq_true, ↓reduceIte]
        step as ⟨run1, hrun1⟩
        refine WP.spec_mono (ih run1 ?_ (by scalar_tac) (by scalar_tac)) ?_
        · rw [hrun1, ← hnext, hi2, Nat.add_assoc]
        · intro r hr
          rw [hr, hrun1]
          simp only [leadingRun, heq, ↓reduceIte, Nat.add_assoc, Nat.add_comm 1]
      · have hdiff : (byte != 95#u8) = true := by simpa [underscore] using heq
        simp only [hdiff, ↓reduceIte, WP.spec_ok, leadingRun, heq]
        scalar_tac
    · simp only [WP.spec_ok]
      scalar_tac

private theorem mangle_loop_stops (varName buffer : Slice Std.U8) (read written : Std.Usize) :
    ForceKeyMangling.mangle_loop varName buffer read written false = ok (buffer, written, false) := by
  rw [ForceKeyMangling.mangle_loop]
  simp only [Bool.false_eq_true, ↓reduceIte]

private theorem take_succ_set (bytes : List Std.U8) (idx : Nat) (byte : Std.U8)
    (h : idx < bytes.length) : (bytes.set idx byte).take (idx + 1) = bytes.take idx ++ [byte] := by
  rw [List.take_add_one, List.take_set, List.set_eq_of_length_le (by simp)]
  simp [h]

private theorem mangle_loop_spec (varName : Slice Std.U8) (size : Nat) :
    ∀ (buffer : Slice Std.U8) (read written : Std.Usize),
    varName.val.length - read.val ≤ size → read.val ≤ varName.val.length →
    written.val + (varName.val.length - read.val) ≤ buffer.val.length →
    ForceKeyMangling.mangle_loop varName buffer read written true ⦃ r =>
      match key (varName.val.drop read.val) with
      | none => r.2.2 = false
      | some spelled => r.2.2 = true ∧ r.2.1.val = written.val + spelled.length ∧
          r.1.val.take r.2.1.val = buffer.val.take written.val ++ spelled ⦄ := by
  induction size with
  | zero =>
    intro buffer read written hsize hread hfit
    rw [ForceKeyMangling.mangle_loop]
    have hnot : ¬ (read < Slice.len varName) := by scalar_tac
    have hnil : varName.val.drop read.val = [] := List.drop_eq_nil_iff.mpr (by scalar_tac)
    simp [hnot, hnil, key_nil]
  | succ size ih =>
    intro buffer read written hsize hread hfit
    rw [ForceKeyMangling.mangle_loop]
    by_cases hcond : read < Slice.len varName
    · simp only [↓reduceIte, hcond]
      have hlt : read.val < varName.val.length := by scalar_tac
      unfold ForceKeyMangling.underscores_at
      refine WP.spec_bind (underscores_at_loop_spec varName read hread _ 0#usize rfl (by simp)
        (by simpa using hread)) ?_
      intro run hrun
      replace hrun : run.val = min 4 (leadingRun (varName.val.drop read.val)) := by simpa using hrun
      obtain ⟨byte, rest, hrest⟩ : ∃ byte rest, varName.val.drop read.val = byte :: rest :=
        ⟨_, _, List.drop_eq_getElem_cons hlt⟩
      obtain ⟨_, hget, hnext⟩ := index_drop varName read byte rest hrest
      have hbound := leadingRun_le (varName.val.drop read.val)
      rw [List.length_drop] at hbound
      by_cases hlong : run > 3#usize
      · have hpos : 0 < leadingRun (varName.val.drop read.val) := by scalar_tac
        have hnone : key (varName.val.drop read.val) = none := by
          rw [key_run _ hpos]
          cases hs : separator (leadingRun (varName.val.drop read.val)) with
          | none => rfl
          | some mark =>
            have := (separator_isSome _ hpos).mp ⟨mark, hs⟩
            scalar_tac
        simp [hlong, mangle_loop_stops, hnone]
      · have hexact : run.val = leadingRun (varName.val.drop read.val) := by scalar_tac
        clear hrun
        simp only [hlong, ↓reduceIte, hget, bind_ok]
        -- One step writes `mark` and reads `count` bytes.
        have hstep : ∃ (mark : Std.U8) (count : Std.Usize),
            ForceKeyMangling.key_byte run byte = ok mark ∧
            (if run = 0#usize then ok 1#usize else ok run : Result Std.Usize) = ok count ∧
            0 < count.val ∧ count.val ≤ varName.val.length - read.val ∧
            key (varName.val.drop read.val) =
              (key (varName.val.drop (read.val + count.val))).map (mark :: ·) := by
          by_cases hzero : run.val = 0
          · have hrun0 : run = 0#usize := by scalar_tac
            have hb : byte ≠ underscore := by
              intro h
              rw [hzero, hrest] at hexact
              simp [leadingRun, h] at hexact
            refine ⟨byte, 1#usize, by simp [ForceKeyMangling.key_byte, hrun0], by simp [hrun0],
              by simp, by scalar_tac, ?_⟩
            rw [hrest, key_other _ _ hb, ← hnext]
            rfl
          · have hrun0 : ¬ (run = 0#usize) := by scalar_tac
            have hpos : 0 < leadingRun (varName.val.drop read.val) := by scalar_tac
            have hthree : run.val ≤ 3 := by scalar_tac
            obtain ⟨mark, hmark⟩ := (separator_isSome run.val (by scalar_tac)).mpr hthree
            refine ⟨mark, run, ?_, by simp [hrun0], by scalar_tac, by scalar_tac, ?_⟩
            · have hvals : run.val = 1 ∨ run.val = 2 ∨ run.val = 3 := by scalar_tac
              rcases hvals with h | h | h <;> rw [h] at hmark <;>
                simp only [separator, Option.some.injEq] at hmark <;>
                simp [ForceKeyMangling.key_byte, h, hmark]
            · rw [key_run _ hpos, ← hexact, hmark, List.drop_drop]
              rfl
        obtain ⟨mark, count, hmark, hcount, hpos, hle, hkey⟩ := hstep
        rw [hmark, bind_ok]
        have hroom : written.val < buffer.val.length := by scalar_tac
        step as ⟨buffer1, hbuffer1⟩
        step as ⟨written1, hwritten1⟩
        rw [hcount, bind_ok]
        step as ⟨read1, hread1⟩
        have hlen1 : buffer1.val.length = buffer.val.length := by simp [hbuffer1]
        refine WP.spec_mono (ih buffer1 read1 written1 (by scalar_tac) (by scalar_tac)
          (by rw [hlen1]; scalar_tac)) ?_
        intro r hres
        rw [hread1] at hres
        rw [hkey]
        cases hk : key (varName.val.drop (read.val + count.val)) with
        | none => rw [hk] at hres; exact hres
        | some spelled =>
          rw [hk] at hres
          obtain ⟨hvalid, hend, htake⟩ := hres
          refine ⟨hvalid, by simp only [List.length_cons]; scalar_tac, ?_⟩
          rw [htake, hwritten1]
          have hset : buffer1.val = buffer.val.set written.val mark := by simp [hbuffer1]
          rw [hset, take_succ_set _ _ _ hroom]
          simp
    · have hnil : varName.val.drop read.val = [] := List.drop_eq_nil_iff.mpr (by scalar_tac)
      simp [hcond, hnil, key_nil]

/-! ### `ForceKeyMangling::mangle` -/

/-- What `mangle` answers for a name and a buffer. The four cases cover every input and exclude each
    other: no prefix, a buffer shorter than the rest, a rest without a key, and a written key. -/
def Mangled (whole buffer : List Std.U8)
    (r : core.result.Result (Option Std.Usize) MangleError × Slice Std.U8) : Prop :=
  (¬ forcePrefix <+: whole ∧ r.1 = .Ok none) ∨
  ∃ rest, whole = forcePrefix ++ rest ∧
    ((buffer.length < rest.length ∧ r.1 = .Err .BufferTooSmall) ∨
     (rest.length ≤ buffer.length ∧ key rest = none ∧ r.1 = .Err .LongUnderscoreRun) ∨
     (rest.length ≤ buffer.length ∧ ∃ length : Std.Usize, r.1 = .Ok (some length) ∧
       key rest = some (r.2.val.take length.val) ∧
       (r.2.val.take length.val).length = length.val))

/-- `mangle` follows the rules of the README for every name and every buffer. -/
theorem mangle_meets_spec (varName buffer : Slice Std.U8) :
    ForceKeyMangling.mangle varName buffer ⦃ r => Mangled varName.val buffer.val r ⦄ := by
  unfold ForceKeyMangling.mangle
  have hprefix : (Array.to_slice ForceKeyMangling.PREFIX).val = forcePrefix := by
    simp [ForceKeyMangling.PREFIX, forcePrefix, Array.make]
  simp only [lift, bind_ok]
  generalize Array.to_slice ForceKeyMangling.PREFIX = start at hprefix ⊢
  have hthirteen : start.val.length = 13 := by rw [hprefix]; rfl
  refine WP.spec_bind (starts_with_spec varName start) ?_
  intro b hb
  rw [hprefix] at hb
  cases b with
  | false =>
    simp only [Bool.false_eq_true, ↓reduceIte, WP.spec_ok]
    exact Or.inl ⟨fun h => Bool.false_ne_true (hb.mpr h), rfl⟩
  | true =>
    obtain ⟨rest, hname⟩ := hb.mp rfl
    have hlen : varName.val.length = 13 + rest.length := by
      rw [← hname, List.length_append]; rfl
    simp only [↓reduceIte]
    step as ⟨i2, hi2⟩
    by_cases hsmall : Slice.len buffer < i2
    · simp only [hsmall, ↓reduceIte, WP.spec_ok]
      exact Or.inr ⟨rest, hname.symm, Or.inl ⟨by scalar_tac, rfl⟩⟩
    · simp only [hsmall, ↓reduceIte]
      have hread : (Slice.len start).val = 13 := by scalar_tac
      have hfits : rest.length ≤ buffer.val.length := by scalar_tac
      refine WP.spec_bind (mangle_loop_spec varName varName.val.length buffer (Slice.len start)
        0#usize (Nat.sub_le _ _) (by scalar_tac) (by scalar_tac)) ?_
      rintro ⟨out, written, valid⟩ hres
      have hdrop : varName.val.drop (Slice.len start).val = rest := by
        rw [hread, ← hname]; exact List.drop_left' rfl
      rw [hdrop] at hres
      cases hk : key rest with
      | none =>
        rw [hk] at hres
        simp only at hres
        subst hres
        simp only [uncurry_apply_pair, Bool.false_eq_true, ↓reduceIte, WP.spec_ok]
        exact Or.inr ⟨rest, hname.symm, Or.inr (Or.inl ⟨hfits, hk, rfl⟩)⟩
      | some spelled =>
        rw [hk] at hres
        obtain ⟨hvalid, hend, htake⟩ := hres
        simp only at hvalid hend htake
        subst hvalid
        have hout : out.val.take written.val = spelled := by simpa using htake
        simp only [uncurry_apply_pair, ↓reduceIte, WP.spec_ok]
        exact Or.inr ⟨rest, hname.symm, Or.inr (Or.inr
          ⟨hfits, written, rfl, by rw [hk, hout], by rw [hout]; simpa using hend.symm⟩)⟩

/-- `mangle` gives no key exactly when the name does not start with `CONFIG_FORCE_`. -/
theorem mangle_requires_prefix (varName buffer : Slice Std.U8) :
    ForceKeyMangling.mangle varName buffer ⦃ r =>
      r.1 = .Ok none ↔ ¬ forcePrefix <+: varName.val ⦄ := by
  refine WP.spec_mono (mangle_meets_spec varName buffer) ?_
  rintro r (⟨hno, hr⟩ | ⟨rest, hrest, ⟨_, hr⟩ | ⟨_, _, hr⟩ | ⟨_, _, hr, _⟩⟩)
  · simp [hr, hno]
  all_goals simp [hr, hrest]

private theorem Mangled.written {whole buffer : List Std.U8} {length : Std.Usize}
    {r : core.result.Result (Option Std.Usize) MangleError × Slice Std.U8}
    (h : Mangled whole buffer r) (hr : r.1 = .Ok (some length)) :
    ∃ rest, whole = forcePrefix ++ rest ∧ key rest = some (r.2.val.take length.val) ∧
      (r.2.val.take length.val).length = length.val := by
  rcases h with ⟨_, h⟩ | ⟨rest, hrest, ⟨_, h⟩ | ⟨_, _, h⟩ | ⟨_, other, h, hkey⟩⟩ <;>
    rw [h] at hr <;> cases hr
  exact ⟨rest, hrest, hkey⟩

/-- The key of `before`, then `mark`, then the key of `after` is what `mangle` writes when `count`
    underscores stand between the two. -/
private theorem mangle_run_to (count : Nat) (hcount : 0 < count) (mark : Std.U8)
    (hmark : separator count = some mark) (varName buffer : Slice Std.U8)
    (before after : List Std.U8)
    (hname : varName.val = forcePrefix ++ (before ++ (List.replicate count underscore ++ after)))
    (hbefore : before.getLast? ≠ some underscore) (hafter : after.head? ≠ some underscore) :
    ForceKeyMangling.mangle varName buffer ⦃ r => ∀ length, r.1 = .Ok (some length) →
      ∃ left right, key before = some left ∧ key after = some right ∧
        r.2.val.take length.val = left ++ mark :: right ⦄ := by
  refine WP.spec_mono (mangle_meets_spec varName buffer) ?_
  intro r h length hr
  obtain ⟨rest, hrest, hkey, _⟩ := h.written hr
  rw [← List.append_cancel_left (hname.symm.trans hrest),
    key_split count hcount after hafter before.length before (Nat.le_refl _) hbefore, hmark] at hkey
  obtain ⟨left, hleft, hkey⟩ := Option.bind_eq_some_iff.mp hkey
  rw [Option.bind_some] at hkey
  obtain ⟨right, hright, hkey⟩ := Option.map_eq_some_iff.mp hkey
  exact ⟨left, right, hleft, hright, hkey.symm⟩

/-- A run of exactly three underscores becomes `_` (`README.md:682`). -/
theorem mangle_triple_to_underscore (varName buffer : Slice Std.U8) (before after : List Std.U8)
    (hname : varName.val = forcePrefix ++ (before ++ (List.replicate 3 underscore ++ after)))
    (hbefore : before.getLast? ≠ some underscore) (hafter : after.head? ≠ some underscore) :
    ForceKeyMangling.mangle varName buffer ⦃ r => ∀ length, r.1 = .Ok (some length) →
      ∃ left right, key before = some left ∧ key after = some right ∧
        r.2.val.take length.val = left ++ 95#u8 :: right ⦄ :=
  mangle_run_to 3 (by decide) _ rfl varName buffer before after hname hbefore hafter

/-- A run of exactly two underscores becomes `-` (`README.md:681`). -/
theorem mangle_double_to_dash (varName buffer : Slice Std.U8) (before after : List Std.U8)
    (hname : varName.val = forcePrefix ++ (before ++ (List.replicate 2 underscore ++ after)))
    (hbefore : before.getLast? ≠ some underscore) (hafter : after.head? ≠ some underscore) :
    ForceKeyMangling.mangle varName buffer ⦃ r => ∀ length, r.1 = .Ok (some length) →
      ∃ left right, key before = some left ∧ key after = some right ∧
        r.2.val.take length.val = left ++ 45#u8 :: right ⦄ :=
  mangle_run_to 2 (by decide) _ rfl varName buffer before after hname hbefore hafter

/-- A single underscore becomes `.` (`README.md:680`). -/
theorem mangle_single_to_dot (varName buffer : Slice Std.U8) (before after : List Std.U8)
    (hname : varName.val = forcePrefix ++ (before ++ (List.replicate 1 underscore ++ after)))
    (hbefore : before.getLast? ≠ some underscore) (hafter : after.head? ≠ some underscore) :
    ForceKeyMangling.mangle varName buffer ⦃ r => ∀ length, r.1 = .Ok (some length) →
      ∃ left right, key before = some left ∧ key after = some right ∧
        r.2.val.take length.val = left ++ 46#u8 :: right ⦄ :=
  mangle_run_to 1 (by decide) _ rfl varName buffer before after hname hbefore hafter

/-- A name is rejected for its underscores exactly when four of them follow each other after the
    prefix and the buffer could hold the rest of the name. -/
theorem mangle_long_run_rejected (varName buffer : Slice Std.U8) :
    ForceKeyMangling.mangle varName buffer ⦃ r => r.1 = .Err .LongUnderscoreRun ↔
      ∃ rest, varName.val = forcePrefix ++ rest ∧ rest.length ≤ buffer.val.length ∧
        List.replicate 4 underscore <:+: rest ⦄ := by
  have hrule := fun rest : List Std.U8 => key_none_iff rest.length rest (Nat.le_refl _)
  refine WP.spec_mono (mangle_meets_spec varName buffer) ?_
  rintro r (⟨hno, hr⟩ | ⟨rest, hrest, h⟩)
  · exact ⟨fun h => (nomatch hr.symm.trans h), fun ⟨rest, hrest, _⟩ => absurd ⟨rest, hrest.symm⟩ hno⟩
  · rcases h with ⟨hlen, hr⟩ | ⟨hlen, hkey, hr⟩ | ⟨_, _, hr, hkey, _⟩ <;> rw [hr]
    · refine ⟨fun h => (nomatch h), fun ⟨other, hother, hle, _⟩ => ?_⟩
      rw [← List.append_cancel_left (hrest.symm.trans hother)] at hle
      exact absurd hle (Nat.not_le_of_lt hlen)
    · exact ⟨fun _ => ⟨rest, hrest, hlen, (hrule rest).mp hkey⟩, fun _ => rfl⟩
    · refine ⟨fun h => (nomatch h), fun ⟨other, hother, _, hlong⟩ => ?_⟩
      rw [← List.append_cancel_left (hrest.symm.trans hother), ← hrule, hkey] at hlong
      cases hlong

/-- A key is never longer than the name without its prefix. -/
theorem mangle_len_le_input (varName buffer : Slice Std.U8) :
    ForceKeyMangling.mangle varName buffer ⦃ r => ∀ length, r.1 = .Ok (some length) →
      length.val + forcePrefix.length ≤ varName.val.length ⦄ := by
  refine WP.spec_mono (mangle_meets_spec varName buffer) ?_
  intro r h length hr
  obtain ⟨rest, hrest, hkey, hlength⟩ := h.written hr
  have := key_length_le rest.length rest _ (Nat.le_refl _) hkey
  rw [hlength] at this
  rw [hrest, List.length_append, Nat.add_comm]
  exact Nat.add_le_add_left this _

/-- The answer and the written key depend on the name and the size of the buffer, never on what the
    buffer held before. -/
theorem mangle_deterministic (varName first second : Slice Std.U8)
    (hsize : first.val.length = second.val.length) :
    ForceKeyMangling.mangle varName first ⦃ a => ForceKeyMangling.mangle varName second ⦃ b =>
      a.1 = b.1 ∧ ∀ length, a.1 = .Ok (some length) →
        a.2.val.take length.val = b.2.val.take length.val ⦄ ⦄ := by
  refine WP.spec_mono (mangle_meets_spec varName first) ?_
  intro a ha
  refine WP.spec_mono (mangle_meets_spec varName second) ?_
  intro b hb
  rcases ha with ⟨hnoA, hA⟩ | ⟨rest, hrest, hA⟩ <;> rcases hb with ⟨hnoB, hB⟩ | ⟨other, hother, hB⟩
  · rw [hA, hB]; exact ⟨rfl, fun _ h => nomatch h⟩
  · exact absurd ⟨other, hother.symm⟩ hnoA
  · exact absurd ⟨rest, hrest.symm⟩ hnoB
  · obtain rfl := List.append_cancel_left (hrest.symm.trans hother)
    rcases hA with ⟨hlA, hA⟩ | ⟨hlA, hkA, hA⟩ | ⟨hlA, lengthA, hA, hkA, hcA⟩ <;>
      rcases hB with ⟨hlB, hB⟩ | ⟨hlB, hkB, hB⟩ | ⟨hlB, lengthB, hB, hkB, hcB⟩
    case inr.inr.inr.inr =>
      have htake := Option.some.inj (hkA.symm.trans hkB)
      have hsame : lengthA = lengthB := UScalar.eq_of_val_eq (by rw [← hcA, ← hcB, htake])
      subst hsame
      rw [hA, hB]
      exact ⟨rfl, fun length h => by cases h; exact htake⟩
    all_goals first
      | (rw [hA, hB]; exact ⟨rfl, fun _ h => nomatch h⟩)
      | (rw [hkA] at hkB; cases hkB)
      | exact absurd hlA (by rw [hsize]; exact Nat.not_le_of_lt hlB)
      | exact absurd hlB (by rw [← hsize]; exact Nat.not_le_of_lt hlA)

/-! ### `ListIndexProbe` -/

/-- The probe after `steps` answers from an environment in which `present i` tells whether the
    variable of index `i` is set. -/
def probeAfter (present : Nat → Bool) : Nat → Result ListIndexProbe
  | 0 => ListIndexProbe.new
  | steps + 1 => do
    let probe ← probeAfter present steps
    let asked ← ListIndexProbe.index probe
    match asked with
    | none => ok probe
    | some index => ListIndexProbe.record probe (present index.val)

/-- `gap` is the first index whose variable is not set, or `u64::MAX` when all before it are set. -/
def FirstGap (present : Nat → Bool) (gap : Nat) : Prop :=
  (∀ i, i < gap → present i = true) ∧ gap ≤ U64.max ∧ (gap < U64.max → present gap = false)

/-- Every environment has a first gap in this sense, so the theorems below leave none out. -/
theorem first_gap_exists (present : Nat → Bool) : ∃ gap, FirstGap present gap := by
  have search : ∀ bound, bound ≤ U64.max → (∀ i, i < bound → present i = true) ∨
      ∃ gap, FirstGap present gap := by
    intro bound
    induction bound with
    | zero => exact fun _ => Or.inl fun i h => absurd h (Nat.not_lt_zero i)
    | succ bound ih =>
      intro hle
      rcases ih (Nat.le_of_succ_le hle) with hall | hgap
      · cases hp : present bound with
        | false => exact Or.inr ⟨bound, hall, Nat.le_of_succ_le hle, fun _ => hp⟩
        | true =>
          refine Or.inl fun i hi => ?_
          rcases Nat.lt_succ_iff_lt_or_eq.mp hi with h | rfl
          · exact hall i h
          · exact hp
      · exact Or.inr hgap
  rcases search U64.max (Nat.le_refl _) with hall | hgap
  · exact ⟨U64.max, hall, Nat.le_refl _, fun h => absurd h (Nat.lt_irrefl _)⟩
  · exact hgap

private theorem max_val : core.num.U64.MAX.val = U64.max := by
  simp [core.num.U64.MAX, U64.rMax, U64.max, U64.numBits, UScalarTy.numBits]

private theorem found_step (steps gap bound : Nat) (hlt : steps < gap) (hle : gap ≤ bound) :
    steps + 1 = min (steps + 1) gap ∧
      (steps + 1 = bound ↔ gap < steps + 1 ∨ bound ≤ steps + 1) := by
  constructor <;> scalar_tac

private theorem probeAfter_spec (present : Nat → Bool) (gap : Nat) (hgap : FirstGap present gap)
    (steps : Nat) : probeAfter present steps ⦃ probe =>
      probe.count.val = min steps gap ∧
      (probe.closed = true ↔ gap < steps ∨ U64.max ≤ steps) ⦄ := by
  obtain ⟨hbefore, hle, hat⟩ := hgap
  have hmaxpos : 0 < U64.max := by scalar_tac
  induction steps with
  | zero =>
    simp only [probeAfter, ListIndexProbe.new, WP.spec_ok]
    refine ⟨by simp, ?_⟩
    simp only [Bool.false_eq_true, false_iff]
    scalar_tac
  | succ steps ih =>
    simp only [probeAfter]
    refine WP.spec_bind ih ?_
    rintro ⟨count, closed⟩ ⟨hcount, hclosed⟩
    simp only at hcount hclosed
    cases closed with
    | true =>
      have hdone := hclosed.mp rfl
      simp only [ListIndexProbe.index, ↓reduceIte, bind_ok, WP.spec_ok, true_iff]
      constructor <;> scalar_tac
    | false =>
      have hopen : ¬ (gap < steps ∨ U64.max ≤ steps) := fun h =>
        Bool.false_ne_true (hclosed.mpr h)
      have hsteps : count.val = steps := by scalar_tac
      simp only [ListIndexProbe.index, ListIndexProbe.record, Bool.false_eq_true, ↓reduceIte,
        bind_ok, hsteps]
      by_cases hlt : steps < gap
      · rw [hbefore steps hlt]
        simp only [↓reduceIte]
        step as ⟨i, hi⟩
        have hval : i.val = steps + 1 := by simpa [hsteps] using hi
        have hend : i = core.num.U64.MAX ↔ i.val = U64.max := by
          rw [← max_val]
          exact ⟨fun h => by rw [h], fun h => UScalar.eq_of_val_eq h⟩
        simp only [decide_eq_true_eq, hend, hval]
        exact found_step steps gap U64.max hlt hle
      · have heq : steps = gap := Nat.le_antisymm (Nat.le_of_not_lt fun h => hopen (Or.inl h))
          (Nat.le_of_not_lt hlt)
        rw [heq, hat (heq ▸ Nat.lt_of_not_le fun h => hopen (Or.inr h))]
        simp only [Bool.false_eq_true, ↓reduceIte, WP.spec_ok, true_iff]
        exact ⟨(hsteps.trans heq).trans (Nat.min_eq_right (Nat.le_succ gap)).symm,
          Or.inl (Nat.lt_succ_self gap)⟩

/-- The probe asks for the indices 0, 1, 2, ... in order, up to the first gap and never behind it
    (`HOCON.md:904-907`). -/
theorem probe_stops_at_first_gap (present : Nat → Bool) (gap : Nat) (hgap : FirstGap present gap)
    (steps : Nat) :
    (do let probe ← probeAfter present steps
        ListIndexProbe.index probe) ⦃ asked => ∀ index : Std.U64, asked = some index ↔
          index.val = steps ∧ steps ≤ gap ∧ steps < U64.max ⦄ := by
  refine WP.spec_bind (probeAfter_spec present gap hgap steps) ?_
  rintro ⟨count, closed⟩ ⟨hcount, hclosed⟩
  simp only at hcount hclosed
  cases closed with
  | true =>
    have hdone := hclosed.mp rfl
    simp only [ListIndexProbe.index, ↓reduceIte, WP.spec_ok, reduceCtorEq, false_iff]
    intro index h
    scalar_tac
  | false =>
    have hopen : ¬ (gap < steps ∨ U64.max ≤ steps) := fun h => Bool.false_ne_true (hclosed.mpr h)
    simp only [ListIndexProbe.index, Bool.false_eq_true, ↓reduceIte, WP.spec_ok,
      Option.some.injEq]
    intro index
    constructor
    · rintro rfl
      refine ⟨?_, ?_, ?_⟩ <;> scalar_tac
    · rintro ⟨h, _, _⟩
      exact UScalar.eq_of_val_eq (by scalar_tac)

/-- Once the probe has stopped, its count is the index of the first gap. -/
theorem probe_count_eq_gap_index (present : Nat → Bool) (gap : Nat) (hgap : FirstGap present gap)
    (steps : Nat) :
    probeAfter present steps ⦃ probe => ListIndexProbe.index probe = ok none →
      ∃ count, ListIndexProbe.impl.count probe = ok count ∧ count.val = gap ⦄ := by
  refine WP.spec_mono (probeAfter_spec present gap hgap steps) ?_
  rintro ⟨count, closed⟩ ⟨hcount, hclosed⟩ hstopped
  simp only at hcount hclosed
  cases closed with
  | true =>
    have hdone := hclosed.mp rfl
    have hle := hgap.2.1
    exact ⟨count, rfl, by scalar_tac⟩
  | false => simp [ListIndexProbe.index] at hstopped

/-! ### Environment eligibility and the first lookup of a nested field

`crates/config/kernel/specs/interface/config_resolution_contract.qnt`:
`runEnvironment`, `envNameEligible`, `treeHidesEnv`, and `envFillsMissing`. -/

open env.env_lookup env.field_order

/-- Split on the written form, then distinguish an empty path, a key and a longer path. -/
theorem env_name_eligible (depth : Std.Usize) (dot list : Bool) :
    EnvLookup.for_path depth dot list ⦃ result => namesValue depth.val dot list result ⦄ := by
  cases dot <;> cases list <;> simp only [EnvLookup.for_path, Bool.false_eq_true, ↓reduceIte] <;>
    (try split_ifs) <;> simp [WP.spec_ok, namesValue] <;> scalar_tac

/-- Strict containment excludes the current field itself and every unrelated field. -/
theorem env_enclosing_reference (field depth : Std.Usize) (ancestor reference : Bool) :
    EnvLookup.encloses field depth ancestor reference ⦃ yes =>
      yes = true ↔ ancestor = true ∧ reference = true ∧ field.val < depth.val ⦄ := by
  cases ancestor <;> cases reference <;> simp [EnvLookup.encloses, WP.spec_ok]

/-- Enumerate the three possible look-back states. Any cut retains the exact stack position. -/
theorem env_cycle_suppression (request : EnvLookup) (back : Option Bool) (parent : Option Std.Usize) :
    EnvLookup.in_chain request back parent ⦃ result => chainOutcome request back parent result ⦄ := by
  cases back with
  | none => cases parent <;> simp [EnvLookup.in_chain, chainOutcome, WP.spec_ok]
  | some b => cases b <;> simp [EnvLookup.in_chain, chainOutcome, WP.spec_ok]

/-- A look back closes a cycle when it entered its field again, or when it stands in the only definition of its own
    field. Then no name reaches the environment, whatever encloses the reference. In every other case the reference
    keeps its request (`treeHidesEnv`, the tree `ownAppend`). -/
theorem env_own_append_reads_no_variable (request : EnvLookup) (again append own : Bool) (parent : Option Std.Usize) :
    (do let cycle ← EnvLookup.closes_cycle again append own
        EnvLookup.in_chain request (some cycle) parent) ⦃ result =>
      result = if again = true ∨ (append = true ∧ own = true) then .Blocked else request ⦄ := by
  cases again <;> cases append <;> cases own <;> simp [EnvLookup.closes_cycle, EnvLookup.in_chain, WP.spec_ok]

/-- Even one descendant forces an object, whether or not the exact variable exists. -/
theorem env_object_precedence (children : Std.Usize) :
    EnvLookup.use_object children ⦃ object => object = true ↔ 0 < children.val ⦄ := by
  simp [EnvLookup.use_object, WP.spec_ok]

/-- A field at the top of the document hides its variable. Every nested field can expose it. -/
theorem env_omitted_child (depth : Std.Usize) :
    EnvLookup.exposes_omission depth ⦃ exposed => exposed = false ↔ depth.val ≤ 1 ⦄ := by
  simp only [EnvLookup.exposes_omission, WP.spec_ok, decide_eq_false_iff_not]
  scalar_tac

/-! ### Who learns that a nested field has no value

`standsApart`, `isSettledAsHidden`, `exposesVariable`, `treeHidesEnv` and `envFillsMissing` of the same contract. -/

open env.omission_memory env.known_omission

/-- One step of the resolver. -/
def takeStep (memory : OmissionMemory) : Step → Result OmissionMemory
  | .layer => OmissionMemory.enter_layer memory
  | .container => OmissionMemory.enter_container memory
  | .reference => OmissionMemory.follow memory

/-- The memory at the end of a way, its latest step first. A field of the document starts with the shared one. -/
def memoryAfter : List Step → Result OmissionMemory
  | [] => ok .Shared
  | step :: before => do
    let memory ← memoryAfter before
    takeStep memory step

private theorem led_cons (step : Step) (before : List Step) :
    LedByLayer (step :: before) ↔
      (step = .reference ∧ before.head? = some .layer) ∨ LedByLayer before := by
  unfold LedByLayer
  rw [List.infix_cons_iff]
  refine or_congr ?_ Iff.rfl
  cases before with
  | nil => simp [List.cons_prefix_cons]
  | cons next rest =>
    simp only [List.cons_prefix_cons, List.nil_prefix, and_true, List.head?_cons, Option.some.injEq]
    exact and_congr eq_comm eq_comm

private theorem memoryAfter_spec (way : List Step) : memoryAfter way ⦃ memory =>
    (memory = .Apart ↔ LedByLayer way) ∧
    (memory = .Layer ↔ ¬ LedByLayer way ∧ way.head? = some .layer) ⦄ := by
  induction way with
  | nil => simp [memoryAfter, WP.spec_ok, LedByLayer]
  | cons step before ih =>
    simp only [memoryAfter]
    refine WP.spec_bind ih ?_
    intro memory
    rintro ⟨hapart, hlayer⟩
    rw [led_cons]
    by_cases hled : LedByLayer before <;> by_cases hhead : before.head? = some .layer <;>
      cases memory <;> simp_all <;>
      cases step <;>
      simp [takeStep, OmissionMemory.enter_layer, OmissionMemory.enter_container, OmissionMemory.follow, WP.spec_ok]

/-- On every way, a reference shares its omissions unless it is an operand of a merge layer or such an operand leads to
    it. A list or an object that is written in the layer ends that only when no reference led there. -/
theorem omission_shared_outside_layers (way : List Step) :
    (do let memory ← memoryAfter way
        OmissionMemory.is_shared memory) ⦃ shared => shared = true ↔ ¬ StandsApart way ⦄ := by
  refine WP.spec_bind (memoryAfter_spec way) ?_
  rintro memory ⟨hapart, hlayer⟩
  unfold StandsApart
  by_cases hled : LedByLayer way <;> by_cases hhead : way.head? = some .layer <;>
    cases memory <;> simp_all [OmissionMemory.is_shared, WP.spec_ok]

/-- Behind a reference of a merge layer nothing shares its omissions again, wherever the way goes on to. -/
theorem omission_stays_apart_behind_layer (after before : List Step) :
    memoryAfter (after ++ .reference :: .layer :: before) ⦃ memory => memory = .Apart ⦄ := by
  refine WP.spec_mono (memoryAfter_spec _) ?_
  rintro memory ⟨hapart, _⟩
  exact hapart.mpr ⟨after, before, by simp⟩

/-- A reader passes over the definition when the object around the field has lost it. Readers that do not stand apart
    keep to what the first of them was told, whatever has become of the object. -/
theorem omission_first_reader_settles (way : List Step) (gone : Bool) (first : Option Bool) :
    (do let memory ← memoryAfter way
        OmissionMemory.passes_over memory gone first) ⦃ passes =>
      passes = true ↔ Told (StandsApart way) gone first ⦄ := by
  refine WP.spec_bind (memoryAfter_spec way) ?_
  rintro memory ⟨hapart, hlayer⟩
  unfold Told StandsApart
  by_cases hled : LedByLayer way <;> by_cases hhead : way.head? = some .layer <;>
    cases memory <;> cases first <;> simp_all [OmissionMemory.passes_over, WP.spec_ok]

/-- Reuse is equivalent to stable absence. Only a dropped field or a binding shared by both readers
    can be reused without a private dependency (`HOCON.md:625-628,1536-1539`, Config 1.4.9,
    `config_resolution_contract.qnt` § `runEnvironment`). -/
theorem known_omission_reuse (gone finder reader : Bool) (privates exposures now : Std.U64) (visits here : Std.Usize) :
    (do let known ← KnownOmission.found finder privates exposures visits
        KnownOmission.reuse known gone reader now here) ⦃ reused =>
      (reused.isSome = true ↔ StableAbsence gone finder reader privates.val
        (exposures.val, visits.val) (now.val, here.val)) ∧
      (reused = some .Shared ↔ gone = true ∨ (reader = true ∧ finder = true ∧ privates.val = 0)) ⦄ := by
  have hzero : privates = 0#u64 ↔ privates.val = 0 := by
    constructor
    · rintro rfl
      rfl
    · exact fun h => UScalar.eq_of_val_eq h
  have hnow : exposures = now ↔ exposures.val = now.val :=
    ⟨fun h => by rw [h], fun h => UScalar.eq_of_val_eq h⟩
  have hhere : visits = here ↔ visits.val = here.val :=
    ⟨fun h => by rw [h], fun h => UScalar.eq_of_val_eq h⟩
  simp only [StableAbsence, Prod.mk.injEq, ← hzero, ← hnow, ← hhere]
  cases finder <;> cases reader <;> by_cases h : privates = 0#u64 <;>
    simp [KnownOmission.found, KnownOmission.reuse, h, WP.spec_ok, bind_ok] <;>
    split_ifs <;> simp_all [WP.spec_ok, bind_ok] <;>
    split <;> simp_all [WP.spec_ok]

/-- An omission makes the ones that it is found in private exactly when it is private itself. -/
theorem known_omission_private (finder : Bool) (privates exposures : Std.U64) (visits : Std.Usize) :
    (do let known ← KnownOmission.found finder privates exposures visits
        KnownOmission.is_private known) ⦃ isPrivate =>
      isPrivate = false ↔ finder = true ∧ privates.val = 0 ⦄ := by
  have hzero : privates = 0#u64 ↔ privates.val = 0 := by
    constructor
    · rintro rfl
      rfl
    · exact fun h => UScalar.eq_of_val_eq h
  rw [← hzero]
  cases finder <;> by_cases h : privates = 0#u64 <;>
    simp [KnownOmission.found, KnownOmission.is_private, WP.spec_ok, h]

/-- Appending a code unit evaluates one term of the base-31 polynomial modulo 2^32. -/
theorem field_hash_step (hash : Std.U32) (unit : Std.U16) :
    FieldOrder.extend hash unit ⦃ next => next.val = (31 * hash.val + unit.val) % 2^32 ⦄ := by
  simp only [FieldOrder.extend, lift, bind_ok, WP.spec_ok, core.num.U32.wrapping_add_val_eq,
    core.num.U32.wrapping_mul_val_eq, UScalar.cast_val_eq, UScalar.size_def, UScalarTy.numBits]
  change (hash.val * 31 % 2^32 + unit.val % 2^32) % 2^32 = _
  rw [← Nat.add_mod, Nat.mul_comm]

private theorem bits_half (n : Nat) (h : n ≠ 0) : n.size = (n / 2).size + 1 := by
  cases n using Nat.bitCasesOn with
  | bit b m => rw [Nat.size_bit h, Nat.bit_div_two]

/-- Each halving consumes one bit. Doubling the represented slot count adds that bit
    even when the low bits have already filled the entire hash. -/
private theorem mask_loop_spec (groups : Std.Usize) (mask : Std.U32) :
    FieldOrder.mask_loop groups mask ⦃ result =>
      result.val + 1 ≡ (mask.val + 1) * 2 ^ groups.val.size [MOD 2^32] ⦄ := by
  rw [FieldOrder.mask_loop]
  split
  · rename_i h
    simp only [lift, bind_ok]
    step as ⟨half, hhalf⟩
    refine WP.spec_mono (mask_loop_spec half _) ?_
    intro result count
    refine count.trans ?_
    rw [bits_half groups.val (by scalar_tac), hhalf, pow_succ 2 (groups.val / 2).size]
    rw [show (mask.val + 1) * (2 ^ (groups.val / 2).size * 2) =
      (mask.val * 2 + 1 + 1) * 2 ^ (groups.val / 2).size by ring]
    apply Nat.ModEq.mul_right
    apply Nat.ModEq.add_right
    simp only [Nat.ModEq, core.num.U32.wrapping_add_val_eq, core.num.U32.wrapping_mul_val_eq,
      UScalar.size_def, UScalarTy.numBits]
    change ((mask.val * 2 % 2^32 + 1) % 2^32) % 2^32 = _
    rw [Nat.mod_mod, Nat.mod_add_mod]
  · have hz : groups.val = 0 := by scalar_tac
    simp [WP.spec_ok, hz, Nat.ModEq]
termination_by groups.val
decreasing_by scalar_tac

/-- The mask spans precisely the slots of the object, including zero and maximal field counts. -/
theorem field_mask_width (fields : Std.Usize) :
    FieldOrder.mask fields ⦃ mask => mask.val + 1 ≡ fieldSlots fields.val [MOD 2^32] ⦄ := by
  unfold FieldOrder.mask
  split
  · rename_i hz
    subst fields
    simp only [WP.spec_ok]
    exact Nat.ModEq.refl 16
  · step as ⟨last, hlast⟩
    step as ⟨groups, hg⟩
    refine WP.spec_mono (mask_loop_spec groups _) ?_
    intro mask count
    rw [fieldSlots, pow_add, ← show groups.val = (fields.val - 1) / 12 by scalar_tac]
    exact count

/-- Test an arbitrary bit. The mask gates the parity of the two corresponding input bits. -/
theorem field_rank_bits (hash mask : Std.U32) :
    FieldOrder.rank hash mask ⦃ rank => ∀ i, rank.val.testBit i = rankBit hash.val mask.val i ⦄ := by
  unfold FieldOrder.rank
  step as ⟨upper, hu, _⟩
  simp only [lift, bind_ok, WP.spec_ok, UScalar.val_and, UScalar.val_xor, hu]
  intro i
  simp [rankBit, Nat.testBit_shiftRight, Bool.and_comm, Nat.add_comm]

end fraktor_config_domain
