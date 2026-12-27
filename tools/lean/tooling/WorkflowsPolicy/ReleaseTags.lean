-- SPDX-License-Identifier: Apache-2.0
import WorkflowsPolicy.Funs

/-! Release tags and release notes (#3295). The statements speak about the text of a tag as SemVer and
`docs/guides/releasing.md` write it, as character codes: `v<version>` for a milestone and
`v<version>-nightly.<YYYYMMDD>-<HH>` for a nightly. They hold for every byte string, also for one that
is no UTF-8, has another length, or is empty. The later sections do the same for the header and the footers
of a commit as Conventional Commits 1.0.0 writes them, and for the distance of a commit in parent links. -/

open Aeneas Aeneas.Std Result
namespace workflows_domain.ReleaseTags

open release_tags

/-- The text of a byte string as numbers. -/
def codes (text : List Std.U8) : List Nat := text.map (·.val)

/-- The text that a list of characters spells. -/
def spelled (text : List Char) : List Nat := text.map Char.toNat

def Digit (code : Nat) : Prop := '0'.toNat ≤ code ∧ code ≤ '9'.toNat

instance (code : Nat) : Decidable (Digit code) := inferInstanceAs (Decidable (_ ∧ _))

/-- `date` is `YYYYMMDD` in form: eight digits. -/
def Date (date : List Nat) : Prop := date.length = 8 ∧ ∀ code ∈ date, Digit code

/-- `<nightly>.<YYYYMMDD>-<HH>` in form. -/
def NightlyForm (text : List Nat) : Prop :=
  ∃ date tens ones, Date date ∧ Digit tens ∧ Digit ones ∧
    text = spelled ['n', 'i', 'g', 'h', 't', 'l', 'y', '.'] ++ date ++ spelled ['-'] ++ [tens, ones]

/-- The hour that two digits spell. -/
def hourOf (tens ones : Nat) : Nat := 10 * (tens - '0'.toNat) + (ones - '0'.toNat)

/-- The two digits of an hour. -/
def twoDigits (hour : Nat) : List Nat := ['0'.toNat + hour / 10, '0'.toNat + hour % 10]

/-- The section of the notes that `docs/guides/releasing.md` gives a commit. -/
def sectionOf (word : List Nat) (breaking : Bool) : ReleaseCategory :=
  if breaking then .Breaking
  else if word = spelled ['f', 'e', 'a', 't'] then .Features
  else if word = spelled ['p', 'e', 'r', 'f'] then .Performance
  else if word = spelled ['f', 'i', 'x'] then .BugFixes
  else if word = spelled ['r', 'e', 'f', 'a', 'c', 't', 'o', 'r'] then .Refactors
  else .Other

private theorem returns {α : Type} {m : Result α} {P : α → Prop} (h : m ⦃ r => P r ⦄) :
    ∃ r, m = ok r ∧ P r := by
  cases m with
  | ret r => exact ⟨r, rfl, (WP.spec_ok r).mp h⟩
  | vis e k => exact False.elim ((WP.spec_vis e k).mp h)
  | div => exact False.elim (WP.spec_div.mp h)

private theorem is_digit_eq (byte : Std.U8) : is_digit byte = ok (decide (Digit byte.val)) := by
  have zero : '0'.toNat = 48 := rfl
  have nine : '9'.toNat = 57 := rfl
  unfold is_digit Digit
  by_cases low : 48 ≤ byte.val <;> by_cases high : byte.val ≤ 57 <;>
    simp [zero, nine, UScalar.le_equiv, low, high]

private theorem len_is (text : Slice Std.U8) (n : Std.Usize) :
    Slice.len text = n ↔ text.val.length = n.val := by
  simp [UScalar.eq_equiv, Slice.len]

/-- A text of nineteen bytes, byte by byte. -/
private theorem nineteen {text : List Std.U8} (h : text.length = 19) :
    ∃ a b c d e f g h i j k l m n o p q r s, text = [a, b, c, d, e, f, g, h, i, j, k, l, m, n, o, p, q, r, s] := by
  rcases text with _ | ⟨a, _ | ⟨b, _ | ⟨c, _ | ⟨d, _ | ⟨e, _ | ⟨f, _ | ⟨g, _ | ⟨h, _ | ⟨i, _ | ⟨j, rest⟩⟩⟩⟩⟩⟩⟩⟩⟩⟩ <;>
    simp at h
  rcases rest with _ | ⟨k, _ | ⟨l, _ | ⟨m, _ | ⟨n, _ | ⟨o, _ | ⟨p, _ | ⟨q, _ | ⟨r, _ | ⟨s, _ | ⟨t, rest⟩⟩⟩⟩⟩⟩⟩⟩⟩⟩ <;>
    simp at h
  exact ⟨a, b, c, d, e, f, g, _, i, j, k, l, m, n, o, p, q, r, s, rfl⟩

private theorem eight {date : List Nat} (h : date.length = 8) :
    ∃ a b c d e f g i, date = [a, b, c, d, e, f, g, i] := by
  rcases date with _ | ⟨a, _ | ⟨b, _ | ⟨c, _ | ⟨d, _ | ⟨e, _ | ⟨f, _ | ⟨g, _ | ⟨i, _ | ⟨j, rest⟩⟩⟩⟩⟩⟩⟩⟩⟩ <;>
    simp at h
  exact ⟨a, b, c, d, e, f, g, i, rfl⟩

private theorem nightly_length {text : List Nat} (h : NightlyForm text) : text.length = 19 := by
  obtain ⟨date, tens, ones, ⟨len, _⟩, _, _, eq⟩ := h
  simp [eq, spelled, len]

private theorem is_date_eq {text : Slice Std.U8} {start : Std.Usize} {before after : List Std.U8}
    {a b c d e f g i : Std.U8} (eq : text.val = before ++ [a, b, c, d, e, f, g, i] ++ after)
    (len : before.length = start.val) :
    is_date text start = ok (decide (∀ code ∈ codes [a, b, c, d, e, f, g, i], Digit code)) := by
  have room := text.property
  have at_ : ∀ (n : Std.Usize) (k : Nat) (byte : Std.U8), k < 8 → n.val = start.val + k →
      [a, b, c, d, e, f, g, i][k]? = some byte → Slice.index_usize text n = ok byte := by
    intro n k byte small value byte_at
    have : text.val[n.val]? = some byte := by
      rw [eq, value, ← len, List.append_assoc, List.getElem?_append_right (Nat.le_add_right _ _),
        Nat.add_sub_cancel_left, List.getElem?_append_left (by simpa using small)]
      exact byte_at
    simp [Slice.index_usize, this]
  have bound : start.val + 8 ≤ Usize.max := by
    rw [eq] at room; simp [len] at room; scalar_tac
  have next : ∀ (k : Std.Usize), k.val < 8 → ∃ n, start + k = ok n ∧ n.val = start.val + k.val := by
    intro k small
    exact returns (UScalar.add_spec (x := start) (y := k) (by scalar_tac))
  obtain ⟨n1, s1, v1⟩ := next 1#usize (by decide)
  obtain ⟨n2, s2, v2⟩ := next 2#usize (by decide)
  obtain ⟨n3, s3, v3⟩ := next 3#usize (by decide)
  obtain ⟨n4, s4, v4⟩ := next 4#usize (by decide)
  obtain ⟨n5, s5, v5⟩ := next 5#usize (by decide)
  obtain ⟨n6, s6, v6⟩ := next 6#usize (by decide)
  obtain ⟨n7, s7, v7⟩ := next 7#usize (by decide)
  have r0 : Slice.index_usize text start = ok a := at_ start 0 a (by decide) rfl rfl
  have r1 : Slice.index_usize text n1 = ok b := at_ n1 1 b (by decide) v1 rfl
  have r2 : Slice.index_usize text n2 = ok c := at_ n2 2 c (by decide) v2 rfl
  have r3 : Slice.index_usize text n3 = ok d := at_ n3 3 d (by decide) v3 rfl
  have r4 : Slice.index_usize text n4 = ok e := at_ n4 4 e (by decide) v4 rfl
  have r5 : Slice.index_usize text n5 = ok f := at_ n5 5 f (by decide) v5 rfl
  have r6 : Slice.index_usize text n6 = ok g := at_ n6 6 g (by decide) v6 rfl
  have r7 : Slice.index_usize text n7 = ok i := at_ n7 7 i (by decide) v7 rfl
  by_cases h1 : Digit a.val
  swap
  · simp [is_date, r0, r1, r2, r3, r4, r5, r6, r7, s1, s2, s3, s4, s5, s6, s7, is_digit_eq, codes, h1]
  by_cases h2 : Digit b.val
  swap
  · simp [is_date, r0, r1, r2, r3, r4, r5, r6, r7, s1, s2, s3, s4, s5, s6, s7, is_digit_eq, codes, h1, h2]
  by_cases h3 : Digit c.val
  swap
  · simp [is_date, r0, r1, r2, r3, r4, r5, r6, r7, s1, s2, s3, s4, s5, s6, s7, is_digit_eq, codes, h1, h2, h3]
  by_cases h4 : Digit d.val
  swap
  · simp [is_date, r0, r1, r2, r3, r4, r5, r6, r7, s1, s2, s3, s4, s5, s6, s7, is_digit_eq, codes, h1, h2, h3, h4]
  by_cases h5 : Digit e.val
  swap
  · simp [is_date, r0, r1, r2, r3, r4, r5, r6, r7, s1, s2, s3, s4, s5, s6, s7, is_digit_eq, codes, h1, h2, h3, h4, h5]
  by_cases h6 : Digit f.val
  swap
  · simp [is_date, r0, r1, r2, r3, r4, r5, r6, r7, s1, s2, s3, s4, s5, s6, s7, is_digit_eq, codes, h1, h2, h3, h4, h5, h6]
  by_cases h7 : Digit g.val
  swap
  · simp [is_date, r0, r1, r2, r3, r4, r5, r6, r7, s1, s2, s3, s4, s5, s6, s7, is_digit_eq, codes, h1, h2, h3, h4, h5, h6, h7]
  simp [is_date, r0, r1, r2, r3, r4, r5, r6, r7, s1, s2, s3, s4, s5, s6, s7, is_digit_eq, codes, h1, h2, h3, h4, h5, h6, h7]

open Classical in
/-- The kind of every tag: a milestone has no pre-release part, a nightly has one of the nightly form,
and every other tag, also one with build metadata, names no release. -/
theorem kind_spec (prerelease : Slice Std.U8) (build : Bool) :
    kind_of_tag prerelease build =
      ok (if build then none
        else if codes prerelease.val = [] then some .Milestone
        else if NightlyForm (codes prerelease.val) then some .Nightly
        else none) := by
  cases build
  swap
  · simp [kind_of_tag]
  by_cases empty : prerelease.val = []
  · simp [kind_of_tag, codes, len_is, empty]
  have filled : codes prerelease.val ≠ [] := by simpa [codes] using empty
  by_cases long : prerelease.val.length = 19
  · obtain ⟨a, b, c, d, e, f, g, h, i, j, k, l, m, n, o, p, q, r, s, eq⟩ := nineteen long
    have form : NightlyForm (codes prerelease.val) ↔
        (a.val = 110 ∧ b.val = 105 ∧ c.val = 103 ∧ d.val = 104 ∧ e.val = 116 ∧ f.val = 108 ∧ g.val = 121 ∧
          h.val = 46) ∧ (∀ code ∈ codes [i, j, k, l, m, n, o, p], Digit code) ∧
          q.val = 45 ∧ Digit r.val ∧ Digit s.val := by
      rw [eq]
      constructor
      · rintro ⟨date, tens, ones, ⟨len, digits⟩, dt, d1, eq⟩
        obtain ⟨a', b', c', d', e', f', g', h', rfl⟩ := eight len
        simp [codes, spelled] at eq digits
        simp_all [codes]
      · rintro ⟨⟨h1, h2, h3, h4, h5, h6, h7, h8⟩, digits, dash, t, u⟩
        refine ⟨codes [i, j, k, l, m, n, o, p], r.val, s.val, ⟨rfl, digits⟩, t, u, ?_⟩
        simp [codes, spelled, *]
    have date : is_date prerelease 8#usize = _ :=
      is_date_eq (before := [a, b, c, d, e, f, g, h]) (after := [q, r, s]) (by simpa using eq) rfl
    have start : starts_nightly prerelease = ok (decide (a.val = 110 ∧ b.val = 105 ∧ c.val = 103 ∧
        d.val = 104 ∧ e.val = 116 ∧ f.val = 108 ∧ g.val = 121 ∧ h.val = 46)) := by
      simp [starts_nightly, Slice.index_usize, eq, UScalar.eq_equiv]
      (repeat' split) <;> simp_all
    have at16 : Slice.index_usize prerelease 16#usize = ok q := by simp [Slice.index_usize, eq]
    have at17 : Slice.index_usize prerelease 17#usize = ok r := by simp [Slice.index_usize, eq]
    have at18 : Slice.index_usize prerelease 18#usize = ok s := by simp [Slice.index_usize, eq]
    have full_len : Slice.len prerelease = 19#usize := by rw [len_is, long]; rfl
    have dash : (45#u8).val = 45 := rfl
    simp only [form, filled]
    generalize decN : decide (a.val = 110 ∧ b.val = 105 ∧ c.val = 103 ∧ d.val = 104 ∧ e.val = 116 ∧
      f.val = 108 ∧ g.val = 121 ∧ h.val = 46) = N at start
    generalize decD : decide (∀ code ∈ codes [i, j, k, l, m, n, o, p], Digit code) = D at date
    cases N
    · have no := of_decide_eq_false decN
      simp [kind_of_tag, full_len, start, no]
    have yes := of_decide_eq_true decN
    cases D
    · have no := of_decide_eq_false decD
      simp only [no, false_and, and_false]
      simp [kind_of_tag, full_len, start, date]
    have eight_digits := of_decide_eq_true decD
    simp only [yes]
    by_cases h1 : q.val = 45 <;> by_cases h2 : Digit r.val <;> by_cases h3 : Digit s.val <;>
      simp [kind_of_tag, full_len, start, date, at16, at17, at18, is_digit_eq,
        UScalar.eq_equiv, dash, h1, h2, h3]
    exact eight_digits
  · have other : ¬ NightlyForm (codes prerelease.val) :=
      fun h => long (by simpa [codes] using nightly_length h)
    have none_len : ¬ Slice.len prerelease = 0#usize := by
      rw [len_is]; simpa using empty
    have full_len : ¬ Slice.len prerelease = 19#usize := by rw [len_is]; exact long
    simp [kind_of_tag, none_len, full_len, filled, other]

/-- The two kinds never meet: no text is the pre-release part of a milestone and of a nightly. -/
theorem kinds_separate (text : List Nat) (h : NightlyForm text) : text ≠ [] := by
  intro empty
  have := nightly_length h
  simp [empty] at this

/-- `text` spells the UTC hour `hour` of the day `date` as `YYYYMMDDHH`. -/
def SpellsHour (text date : List Nat) (hour : Nat) : Prop :=
  ∃ tens ones, text = date ++ [tens, ones] ∧ Date date ∧ Digit tens ∧ Digit ones ∧
    hour = hourOf tens ones ∧ hour < 24

/-- The hour of the slot (00 or 12) that a scheduled run belongs to. -/
def slot (hour : Nat) : Nat := if hour < 12 then 0 else 12

private theorem ten {text : List Std.U8} (h : text.length = 10) :
    ∃ a b c d e f g i j k, text = [a, b, c, d, e, f, g, i, j, k] := by
  rcases text with _ | ⟨a, _ | ⟨b, _ | ⟨c, _ | ⟨d, _ | ⟨e, _ | ⟨f, _ | ⟨g, _ | ⟨i, _ | ⟨j, _ | ⟨k, _ | ⟨l, rest⟩⟩⟩⟩⟩⟩⟩⟩⟩⟩⟩ <;>
    simp at h
  exact ⟨a, b, c, d, e, f, g, i, j, k, rfl⟩

/-- For every UTC hour the pre-release part is `nightly.<YYYYMMDD>-<HH>`, with the hour of the slot
for a scheduled run. -/
theorem nightly_spec (time : Slice Std.U8) (scheduled : Bool) (date : List Nat) (hour : Nat)
    (valid : SpellsHour (codes time.val) date hour) :
    ∃ made, nightly_prerelease time scheduled = ok (some made) ∧
      codes made.val = spelled ['n', 'i', 'g', 'h', 't', 'l', 'y', '.'] ++ date ++ spelled ['-'] ++
        twoDigits (if scheduled then slot hour else hour) := by
  obtain ⟨tens, ones, text, ⟨len, digits⟩, dt, d1, is_hour, small⟩ := valid
  have long : time.val.length = 10 := by
    have := congrArg List.length text; simpa [codes, len] using this
  obtain ⟨a, b, c, d, e, f, g, i, j, k, eq⟩ := ten long
  obtain ⟨a', b', c', d', e', f', g', i', rfl⟩ := eight len
  simp [eq, codes] at text
  obtain ⟨rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl, rfl⟩ := text
  have day := is_date_eq (text := time) (start := 0#usize) (before := []) (after := [j, k])
    (by simpa using eq) rfl
  have digits : (∀ code ∈ codes [a, b, c, d, e, f, g, i], Digit code) := digits
  have day := day.trans (by rw [decide_eq_true digits])
  have full_len : Slice.len time = 10#usize := by rw [len_is, long]; rfl
  have read : nightly_prerelease time scheduled ⦃ r => ∃ made, r = some made ∧
      codes made.val = spelled ['n', 'i', 'g', 'h', 't', 'l', 'y', '.'] ++
        [a.val, b.val, c.val, d.val, e.val, f.val, g.val, i.val] ++ spelled ['-'] ++
        twoDigits (if scheduled then slot hour else hour) ⦄ := by
    have low := dt.1; have high := dt.2; have low1 := d1.1; have high1 := d1.2
    have zero : '0'.toNat = 48 := rfl
    have nine : '9'.toNat = 57 := rfl
    simp only [hourOf, zero, nine] at is_hour low high low1 high1
    simp [nightly_prerelease, full_len, day, Slice.index_usize, eq, is_digit_eq, dt, d1]
    cases scheduled <;> step*
    all_goals simp [codes, spelled, twoDigits, zero]
    · constructor <;> scalar_tac
    · unfold slot
      split <;> constructor <;> scalar_tac
  obtain ⟨r, made, value, rfl, form⟩ := returns read
  exact ⟨value, made, form⟩

/-- A text that spells no UTC hour makes no tag. -/
theorem nightly_refuses (time : Slice Std.U8) (scheduled : Bool)
    (invalid : ∀ date hour, ¬ SpellsHour (codes time.val) date hour) :
    nightly_prerelease time scheduled = ok none := by
  by_cases long : time.val.length = 10
  swap
  · have full_len : ¬ Slice.len time = 10#usize := by rw [len_is]; exact long
    simp [nightly_prerelease, full_len]
  have full_len : Slice.len time = 10#usize := by rw [len_is, long]; rfl
  obtain ⟨a, b, c, d, e, f, g, i, j, k, eq⟩ := ten long
  have day := is_date_eq (text := time) (start := 0#usize) (before := []) (after := [j, k])
    (by simpa using eq) rfl
  by_cases digits : ∀ code ∈ codes [a, b, c, d, e, f, g, i], Digit code
  swap
  · have day := day.trans (by rw [decide_eq_false digits])
    simp [nightly_prerelease, full_len, day]
  have day := day.trans (by rw [decide_eq_true digits])
  by_cases dt : Digit j.val
  swap
  · simp [nightly_prerelease, full_len, day, Slice.index_usize, eq, is_digit_eq, dt]
  by_cases d1 : Digit k.val
  swap
  · simp [nightly_prerelease, full_len, day, Slice.index_usize, eq, is_digit_eq, d1]
  have large : ¬ hourOf j.val k.val < 24 := fun small =>
    invalid (codes [a, b, c, d, e, f, g, i]) _
      ⟨j.val, k.val, by simp [eq, codes], ⟨rfl, digits⟩, dt, d1, rfl, small⟩
  have low := dt.1; have high := dt.2; have low1 := d1.1; have high1 := d1.2
  have zero : '0'.toNat = 48 := rfl
  have nine : '9'.toNat = 57 := rfl
  simp only [hourOf, zero, nine] at large low high low1 high1
  have read : nightly_prerelease time scheduled ⦃ r => r = none ⦄ := by
    simp [nightly_prerelease, full_len, day, Slice.index_usize, eq, is_digit_eq, dt, d1]
    step*
  obtain ⟨r, made, rfl⟩ := returns read
  exact made

/-- What `nightly_prerelease` makes is a nightly for `kind_of_tag` and never a milestone. -/
theorem nightly_is_nightly (time made : Slice Std.U8) (scheduled : Bool) (value : Array Std.U8 19#usize)
    (h : nightly_prerelease time scheduled = ok (some value)) (same : made.val = value.val) :
    kind_of_tag made false = ok (some .Nightly) := by
  by_cases valid : ∃ date hour, SpellsHour (codes time.val) date hour
  · obtain ⟨date, hour, valid⟩ := valid
    obtain ⟨other, is_other, form⟩ := nightly_spec time scheduled date hour valid
    have : other = value := by rw [is_other] at h; simpa using h
    subst this
    obtain ⟨tens, ones, _, day, _, _, _, small⟩ := valid
    have slot_small : slot hour < 24 := by unfold slot; split <;> decide
    have two : ∀ n, n < 24 → Digit ('0'.toNat + n / 10) ∧ Digit ('0'.toNat + n % 10) := by decide
    have hours := two (if scheduled then slot hour else hour) (by split <;> assumption)
    have nightly : NightlyForm (codes made.val) :=
      ⟨date, _, _, day, hours.1, hours.2, by rw [same, form, twoDigits]⟩
    have filled : codes made.val ≠ [] := kinds_separate _ nightly
    simp [kind_spec, filled, nightly]
  · have refused := nightly_refuses time scheduled (fun date hour h => valid ⟨date, hour, h⟩)
    rw [refused] at h; simp at h

/-- Precedence of `X.Y.Z` in Semantic Versioning 2.0.0, item 11: the first difference from the left decides. -/
def Precedes (a b : Nat × Nat × Nat) : Prop :=
  a.1 < b.1 ∨ (a.1 = b.1 ∧ (a.2.1 < b.2.1 ∨ (a.2.1 = b.2.1 ∧ a.2.2 < b.2.2)))

/-- The version that takes no nightly is the one that no version precedes, `0.0.0` of
`docs/guides/releasing.md:28`. Each version that a release can raise it to takes one. -/
theorem uninitialized_spec (major minor patch : Std.U64) :
    ∃ skipped, is_uninitialized_version major minor patch = ok skipped ∧
      (skipped = true ↔ ∀ earlier, ¬ Precedes earlier (major.val, minor.val, patch.val)) := by
  refine ⟨decide (major.val = 0 ∧ minor.val = 0 ∧ patch.val = 0), ?_, ?_⟩
  · by_cases h1 : major.val = 0 <;> by_cases h2 : minor.val = 0 <;>
      simp [is_uninitialized_version, UScalar.eq_equiv, h1, h2]
  · rw [decide_eq_true_iff]
    constructor
    · rintro ⟨h1, h2, h3⟩ earlier before
      simp [Precedes, h1, h2, h3] at before
    · intro least
      refine ⟨Nat.eq_zero_of_not_pos fun h => least (0, 0, 0) (.inl h), ?_, ?_⟩
      · exact Nat.eq_zero_of_not_pos fun h => least (major.val, 0, 0) (.inr ⟨rfl, .inl h⟩)
      · exact Nat.eq_zero_of_not_pos fun h => least (major.val, minor.val, 0) (.inr ⟨rfl, .inr ⟨rfl, h⟩⟩)

/-- What a release may start its notes from: a milestone, or for a nightly also a nightly. -/
def Eligible (release : TagKind) (site : TagSite) (depth : Std.Usize) : Prop :=
  site.depth = some depth ∧
    (site.kind = some .Milestone ∨ (release = .Nightly ∧ site.kind = some .Nightly))

/-- Tag `index` is eligible, and among the first `bound` tags no eligible one is nearer or, on the
same commit, later in the list. -/
def Nearest (sites : List TagSite) (release : TagKind) (bound : Nat) (index depth : Std.Usize) : Prop :=
  index.val < bound ∧ (∃ site, sites[index.val]? = some site ∧ Eligible release site depth) ∧
    ∀ j other e, j < bound → sites[j]? = some other → Eligible release other e →
      depth.val ≤ e.val ∧ (e.val = depth.val → j ≤ index.val)

private def Best (sites : List TagSite) (release : TagKind) (bound : Nat) :
    Option (Std.Usize × Std.Usize) → Prop
  | none => ∀ j other e, j < bound → sites[j]? = some other → ¬ Eligible release other e
  | some (index, depth) => Nearest sites release bound index depth

private theorem accepted_depth_eq (release : TagKind) (site : TagSite) :
    ∃ depth, accepted_depth release site = ok depth ∧ ∀ d, depth = some d ↔ Eligible release site d := by
  obtain ⟨kind, depth⟩ := site
  cases release <;> rcases kind with _ | kind <;> try cases kind
  all_goals simp [accepted_depth, Eligible]

private theorem nearer_best (sites : List TagSite) (release : TagKind)
    (best : Option (Std.Usize × Std.Usize)) (index : Std.Usize) (site : TagSite) (depth : Option Std.Usize)
    (before : Best sites release index.val best) (here : sites[index.val]? = some site)
    (found : ∀ d, depth = some d ↔ Eligible release site d) :
    ∃ next, nearer best index depth = ok next ∧ Best sites release (index.val + 1) next := by
  have split_bound : ∀ j, j < index.val + 1 → j < index.val ∨ j = index.val := by
    intro j h; exact Nat.lt_succ_iff_lt_or_eq.mp h
  rcases depth with _ | depth
  · have none_here : ∀ e, ¬ Eligible release site e := by
      intro e h; simpa using (found e).mpr h
    refine ⟨best, by simp [nearer], ?_⟩
    rcases best with _ | ⟨i, d⟩
    · intro j other e hj hother he
      rcases split_bound j hj with h | h
      · exact before j other e h hother he
      · subst h; rw [here] at hother; cases hother; exact none_here e he
    · obtain ⟨lt, ex, least⟩ := before
      refine ⟨Nat.lt_succ_of_lt lt, ex, ?_⟩
      intro j other e hj hother he
      rcases split_bound j hj with h | h
      · exact least j other e h hother he
      · subst h; rw [here] at hother; cases hother; exact absurd he (none_here e)
  · have eligible := (found depth).mp rfl
    have same : ∀ e, Eligible release site e → e = depth := by
      intro e h; have := (found e).mpr h; simpa using this.symm
    have takes : (∀ j other e, j < index.val → sites[j]? = some other → Eligible release other e →
        depth.val ≤ e.val) → Nearest sites release (index.val + 1) index depth := by
      intro least
      refine ⟨Nat.lt_succ_self _, ⟨site, here, eligible⟩, ?_⟩
      intro j other e hj hother he
      refine ⟨?_, fun _ => Nat.lt_succ_iff.mp hj⟩
      rcases split_bound j hj with h | h
      · exact least j other e h hother he
      · subst h; rw [here] at hother; cases hother; rw [same e he]
    rcases best with _ | ⟨i, d⟩
    · exact ⟨some (index, depth), by simp [nearer],
        takes (fun j other e h hother he => absurd he (before j other e h hother))⟩
    · obtain ⟨lt, ex, least⟩ := before
      by_cases closer : depth.val ≤ d.val
      · exact ⟨some (index, depth), by simp [nearer, UScalar.le_equiv, closer],
          takes (fun j other e h hother he => Nat.le_trans closer (least j other e h hother he).1)⟩
      · refine ⟨some (i, d), by simp [nearer, UScalar.le_equiv, closer], Nat.lt_succ_of_lt lt, ex, ?_⟩
        intro j other e hj hother he
        rcases split_bound j hj with h | h
        · exact least j other e h hother he
        · subst h; rw [here] at hother; cases hother
          rw [same e he]
          have farther := Nat.lt_of_not_le closer
          exact ⟨Nat.le_of_lt farther, fun eq => absurd eq (Nat.ne_of_gt farther)⟩

private theorem loop_best (sites : Slice TagSite) (release : TagKind)
    (best : Option (Std.Usize × Std.Usize)) (index : Std.Usize) (bound : index.val ≤ sites.val.length)
    (before : Best sites.val release index.val best) :
    ∃ last, previous_tag_index_loop sites release best index = ok last ∧
      Best sites.val release sites.val.length last := by
  rw [previous_tag_index_loop]
  by_cases more : index.val < sites.val.length
  · have here : sites.val[index.val]? = some (sites.val[index.val]) := List.getElem?_eq_getElem more
    obtain ⟨depth, accepted, found⟩ := accepted_depth_eq release (sites.val[index.val])
    obtain ⟨next, chosen, after⟩ := nearer_best sites.val release best index _ depth before here found
    have room : index.val + 1 ≤ UScalar.max .Usize := by have := sites.property; scalar_tac
    obtain ⟨index1, add, value⟩ := returns (UScalar.add_spec (x := index) (y := 1#usize) (by scalar_tac))
    have value : index1.val = index.val + 1 := by simpa using value
    obtain ⟨last, loop, result⟩ := loop_best sites release next index1 (by rw [value]; exact more)
      (by rw [value]; exact after)
    refine ⟨last, ?_, result⟩
    have read : Slice.index_usize sites index = ok (sites.val[index.val]) := by
      simp [Slice.index_usize, here]
    simp only [Slice.len, UScalar.lt_equiv]
    simp [more, read, accepted, chosen, add, loop]
  · have done : index.val = sites.val.length := Nat.le_antisymm bound (Nat.le_of_not_lt more)
    refine ⟨best, by simp [Slice.len, UScalar.lt_equiv, more], ?_⟩
    rw [← done]; exact before
termination_by sites.val.length - index.val
decreasing_by rw [value]; exact Nat.sub_succ_lt_self _ _ more

/-- The notes of a release start from the nearest eligible tag of its history, for every list of tags.
There is none only when no tag is eligible. -/
theorem previous_tag_spec (sites : Slice TagSite) (release : TagKind) :
    (previous_tag_index sites release = ok none ∧
      ∀ (j : Nat) other depth, sites.val[j]? = some other → ¬ Eligible release other depth) ∨
    ∃ index depth, previous_tag_index sites release = ok (some index) ∧
      Nearest sites.val release sites.val.length index depth := by
  obtain ⟨last, loop, best⟩ := loop_best sites release none 0#usize (Nat.zero_le _)
    (fun j _ _ h => absurd h (Nat.not_lt_zero j))
  rcases last with _ | ⟨index, depth⟩
  · refine .inl ⟨by simp [previous_tag_index, loop], ?_⟩
    intro j other depth hother
    exact best j other depth (List.getElem?_eq_some_iff.mp hother).1 hother
  · exact .inr ⟨index, depth, by simp [previous_tag_index, loop], best⟩

/-- The notes of a milestone never start from a nightly. -/
theorem milestone_ignores_nightlies (sites : Slice TagSite) (index : Std.Usize)
    (h : previous_tag_index sites .Milestone = ok (some index)) :
    ∃ site, sites.val[index.val]? = some site ∧ site.kind = some .Milestone := by
  rcases previous_tag_spec sites .Milestone with ⟨none_, _⟩ | ⟨i, depth, found, _, ⟨site, here, eligible⟩, _⟩
  · simp [none_] at h
  · rw [found] at h
    have same : i = index := by simpa using h
    subst same
    refine ⟨site, here, ?_⟩
    rcases eligible.2 with kind | ⟨nightly, _⟩
    · exact kind
    · cases nightly


/-! ## Commits -/

/-- A letter of the ASCII alphabet. -/
def Letter (code : Nat) : Prop :=
  ('a'.toNat ≤ code ∧ code ≤ 'z'.toNat) ∨ ('A'.toNat ≤ code ∧ code ≤ 'Z'.toNat)

instance (code : Nat) : Decidable (Letter code) := inferInstanceAs (Decidable (_ ∨ _))

/-- A capital letter as its small one, and any other code as it is. -/
def folded (code : Nat) : Nat :=
  if 'A'.toNat ≤ code ∧ code ≤ 'Z'.toNat then code + ('a'.toNat - 'A'.toNat) else code

private theorem codes_injective : Function.Injective (fun byte : Std.U8 => byte.val) := by
  intro a b same
  exact UScalar.eq_equiv _ _ |>.mpr same

private theorem read {α : Type} (text : Slice α) (index : Std.Usize) (more : index.val < text.val.length) :
    Slice.index_usize text index = ok text.val[index.val] := by
  simp [Slice.index_usize, List.getElem?_eq_getElem more]

private theorem next_index {bound : Nat} (index : Std.Usize) (more : index.val < bound)
    (fits : bound ≤ Usize.max) : ∃ after, index + 1#usize = ok after ∧ after.val = index.val + 1 := by
  obtain ⟨after, add, value⟩ := returns (UScalar.add_spec (x := index) (y := 1#usize) (by scalar_tac))
  exact ⟨after, add, by simpa using value⟩

private theorem below {α : Type} (text : Slice α) (index : Std.Usize) :
    (index < Slice.len text) = (index.val < text.val.length) := by
  simp [UScalar.lt_equiv, Slice.len]

private theorem has_at_loop_eq (text : Slice Std.U8) (start : Std.Usize) (word : Slice Std.U8)
    (index : Std.Usize) (room : start.val + index.val ≤ Usize.max) :
    has_at_loop text start word index =
      ok (decide (word.val.drop index.val <+: text.val.drop (start.val + index.val))) := by
  rw [has_at_loop]
  simp only [below]
  by_cases more : index.val < word.val.length
  swap
  · have done : word.val.drop index.val = [] := List.drop_eq_nil_of_le (Nat.le_of_not_lt more)
    simp only [more, ↓reduceIte, done, List.nil_prefix, decide_true]
  obtain ⟨here, add, value⟩ := returns (UScalar.add_spec (x := start) (y := index) (by scalar_tac))
  have word_here := List.drop_eq_getElem_cons more
  have limit : (here ≥ Slice.len text) = ¬ start.val + index.val < text.val.length := by
    simp [UScalar.le_equiv, Slice.len, value]
  simp only [more, ↓reduceIte, add, bind_ok, limit]
  by_cases inside : start.val + index.val < text.val.length
  swap
  · have past : text.val.drop (start.val + index.val) = [] :=
      List.drop_eq_nil_of_le (Nat.le_of_not_lt inside)
    simp only [inside, not_false_eq_true, ↓reduceIte, past, word_here, List.prefix_nil, reduceCtorEq,
      decide_false]
  have text_here := List.drop_eq_getElem_cons inside
  have at_text : Slice.index_usize text here = ok text.val[start.val + index.val] := by
    rw [read text here (by rw [value]; exact inside)]
    simp only [value]
  obtain ⟨after, bump, after_value⟩ := next_index index more word.property
  have rest := has_at_loop_eq text start word after
    (by have := text.property; rw [after_value]; scalar_tac)
  rw [after_value, ← Nat.add_assoc] at rest
  simp only [inside, not_true_eq_false, ↓reduceIte, at_text, read _ _ more, bind_ok, bump, rest,
    word_here, text_here, List.cons_prefix_cons, bne_iff_ne, ne_eq]
  by_cases same : text.val[start.val + index.val] = word.val[index.val]
  · simp only [same, not_true_eq_false, ↓reduceIte, true_and]
  · have other : ¬ word.val[index.val] = text.val[start.val + index.val] := fun h => same h.symm
    simp only [same, other, not_false_eq_true, ↓reduceIte, false_and, decide_false]
termination_by word.val.length - index.val
decreasing_by rw [after_value]; exact Nat.sub_succ_lt_self _ _ more

private theorem has_at_eq (text : Slice Std.U8) (start : Std.Usize) (word : Slice Std.U8) :
    has_at text start word = ok (decide (codes word.val <+: (codes text.val).drop start.val)) := by
  have loop := has_at_loop_eq text start word 0#usize (by simp; scalar_tac)
  rw [has_at, loop]
  simp [codes, ← List.map_drop, List.prefix_map_iff_of_injective codes_injective]

private theorem is_upper_eq (byte : Std.U8) :
    is_upper byte = ok (decide ('A'.toNat ≤ byte.val ∧ byte.val ≤ 'Z'.toNat)) := by
  have first : 'A'.toNat = 65 := rfl
  have last : 'Z'.toNat = 90 := rfl
  unfold is_upper
  by_cases low : 65 ≤ byte.val <;> by_cases high : byte.val ≤ 90 <;>
    simp [first, last, UScalar.le_equiv, low, high]

private theorem is_letter_eq (byte : Std.U8) : is_letter byte = ok (decide (Letter byte.val)) := by
  have first : 'a'.toNat = 97 := rfl
  have last : 'z'.toNat = 122 := rfl
  have low : (byte ≥ 97#u8) = (97 ≤ byte.val) := by simp [UScalar.le_equiv]
  have high : (byte ≤ 122#u8) = (byte.val ≤ 122) := by simp [UScalar.le_equiv]
  simp only [is_letter, Letter, is_upper_eq, bind_ok, decide_eq_true_eq, first, last, low, high]
  by_cases upper : 'A'.toNat ≤ byte.val ∧ byte.val ≤ 'Z'.toNat <;>
    by_cases small : 97 ≤ byte.val <;> simp only [upper, small, ↓reduceIte, or_true, or_false, true_and,
      false_and, decide_true, decide_false]

private theorem lower_eq (byte : Std.U8) : ∃ small, lower byte = ok small ∧ small.val = folded byte.val := by
  simp only [lower, folded, is_upper_eq, bind_ok, decide_eq_true_eq]
  have last : 'Z'.toNat = 90 := rfl
  have shift : 'a'.toNat - 'A'.toNat = 32 := rfl
  by_cases upper : 'A'.toNat ≤ byte.val ∧ byte.val ≤ 'Z'.toNat
  · have high := upper.2
    rw [last] at high
    obtain ⟨small, add, value⟩ := returns (UScalar.add_spec (x := byte) (y := 32#u8) (by scalar_tac))
    exact ⟨small, by simp only [upper, and_self, ↓reduceIte, add], by
      simp only [upper, and_self, ↓reduceIte, shift]; exact value⟩
  · exact ⟨byte, by simp only [upper, ↓reduceIte], by simp only [upper, ↓reduceIte]⟩

private theorem is_type_loop_eq (subject word : Slice Std.U8) (index : Std.Usize)
    (bound : index.val ≤ word.val.length) (fits : word.val.length ≤ subject.val.length) :
    is_type_loop subject word index = ok (decide
      ((((codes subject.val).take word.val.length).map folded).drop index.val =
        (codes word.val).drop index.val)) := by
  rw [is_type_loop]
  simp only [below]
  by_cases more : index.val < word.val.length
  swap
  · have done : index.val = word.val.length := Nat.le_antisymm bound (Nat.le_of_not_lt more)
    simp [done, codes, fits]
  have inside : index.val < subject.val.length := Nat.lt_of_lt_of_le more fits
  obtain ⟨small, made, value⟩ := lower_eq subject.val[index.val]
  obtain ⟨after, bump, after_value⟩ := next_index index more word.property
  have rest := is_type_loop_eq subject word after (by rw [after_value]; exact more) fits
  have left : (((codes subject.val).take word.val.length).map folded).drop index.val =
      folded subject.val[index.val].val ::
        (((codes subject.val).take word.val.length).map folded).drop (index.val + 1) := by
    rw [List.drop_eq_getElem_cons (by simp [codes, more, inside])]
    simp [codes]
  have right : (codes word.val).drop index.val =
      word.val[index.val].val :: (codes word.val).drop (index.val + 1) := by
    rw [List.drop_eq_getElem_cons (by simp [codes, more])]
    simp [codes]
  rw [after_value] at rest
  simp only [more, ↓reduceIte, read _ _ inside, read _ _ more, made, bind_ok, bump, rest, left, right,
    bne_iff_ne, ne_eq, List.cons.injEq]
  by_cases same : small = word.val[index.val]
  · have same' : folded subject.val[index.val].val = word.val[index.val].val := by rw [← value, same]
    simp only [same, same', not_true_eq_false, ↓reduceIte, true_and]
  · have other : ¬ folded subject.val[index.val].val = word.val[index.val].val := by
      rw [← value]; exact fun h => same (codes_injective h)
    simp only [same, other, not_false_eq_true, ↓reduceIte, false_and, decide_false]
termination_by word.val.length - index.val
decreasing_by rw [after_value]; exact Nat.sub_succ_lt_self _ _ more

private theorem is_type_eq (subject word : Slice Std.U8) (stop : Std.Usize)
    (inside : stop.val ≤ subject.val.length) :
    is_type subject stop word =
      ok (decide (((codes subject.val).take stop.val).map folded = codes word.val)) := by
  have length : (stop = Slice.len word) = (stop.val = word.val.length) := by
    simp [UScalar.eq_equiv, Slice.len]
  have past : (stop > Slice.len subject) = False := by
    simpa [UScalar.lt_equiv, Slice.len] using inside
  simp only [is_type, bne_iff_ne, ne_eq, length, past]
  by_cases same : stop.val = word.val.length
  · have loop := is_type_loop_eq subject word 0#usize (Nat.zero_le _) (same ▸ inside)
    simp only [same, not_true_eq_false, ↓reduceIte, loop]
    rfl
  · have other : ¬ ((codes subject.val).take stop.val).map folded = codes word.val := by
      intro h
      have := congrArg List.length h
      simp [codes, Nat.min_eq_left inside] at this
      exact same this
    simp only [same, other, not_false_eq_true, ↓reduceIte, decide_false]

/-- A commit is listed under the section of its type, in capital or in small letters and whatever
bytes the type has; a breaking change goes to its own section whatever its type is. -/
theorem category_spec (subject : Slice Std.U8) (stop : Std.Usize) (breaking : Bool)
    (inside : stop.val ≤ subject.val.length) :
    category_of subject stop breaking =
      ok (sectionOf (((codes subject.val).take stop.val).map folded) breaking) := by
  cases breaking
  swap
  · simp [category_of, sectionOf]
  simp only [category_of, is_type_eq _ _ _ inside, lift, bind_ok, Bool.false_eq_true, ↓reduceIte,
    decide_eq_true_eq, sectionOf]
  have feat : codes (Array.to_slice (Array.make 4#usize [102#u8, 101#u8, 97#u8, 116#u8])).val =
    spelled ['f', 'e', 'a', 't'] := by rfl
  have perf : codes (Array.to_slice (Array.make 4#usize [112#u8, 101#u8, 114#u8, 102#u8])).val =
    spelled ['p', 'e', 'r', 'f'] := by rfl
  have fix : codes (Array.to_slice (Array.make 3#usize [102#u8, 105#u8, 120#u8])).val =
    spelled ['f', 'i', 'x'] := by rfl
  have refactor : codes (Array.to_slice (Array.make 8#usize
      [114#u8, 101#u8, 102#u8, 97#u8, 99#u8, 116#u8, 111#u8, 114#u8])).val =
    spelled ['r', 'e', 'f', 'a', 'c', 't', 'o', 'r'] := by rfl
  rw [feat, perf, fix, refactor]
  repeat' split
  all_goals rfl

/-- How many codes at the start of `text` have the property. -/
private def lead (property : Nat → Bool) (text : List Nat) : Nat := (text.takeWhile property).length

private theorem lead_cons (property : Nat → Bool) (code : Nat) (rest : List Nat) :
    lead property (code :: rest) = if property code then lead property rest + 1 else 0 := by
  unfold lead
  by_cases h : property code <;> simp [h]

private theorem codes_drop {text : List Std.U8} {index : Nat} (more : index < text.length) :
    (codes text).drop index = text[index].val :: (codes text).drop (index + 1) := by
  rw [List.drop_eq_getElem_cons (by simp [codes, more])]
  simp [codes]

private theorem codes_done {text : List Std.U8} {index : Nat} (over : ¬ index < text.length) :
    (codes text).drop index = [] :=
  List.drop_eq_nil_of_le (by simp [codes]; exact Nat.le_of_not_lt over)

private theorem letters_end_loop_eq (subject : Slice Std.U8) (index : Std.Usize) :
    ∃ stop, letters_end_loop subject index = ok stop ∧
      stop.val = index.val + lead (fun c => decide (Letter c)) ((codes subject.val).drop index.val) := by
  rw [letters_end_loop]
  simp only [below]
  by_cases more : index.val < subject.val.length
  swap
  · exact ⟨index, by simp only [more, ↓reduceIte], by simp [codes_done more, lead]⟩
  simp only [more, ↓reduceIte, read _ _ more, bind_ok, is_letter_eq, codes_drop more, lead_cons,
    decide_eq_true_eq]
  by_cases letter : Letter subject.val[index.val].val
  swap
  · exact ⟨index, by simp only [letter, ↓reduceIte], by simp only [letter, ↓reduceIte, Nat.add_zero]⟩
  obtain ⟨after, bump, after_value⟩ := next_index index more subject.property
  obtain ⟨stop, loop, value⟩ := letters_end_loop_eq subject after
  exact ⟨stop, by simp only [letter, ↓reduceIte, bump, bind_ok, loop], by
    rw [value, after_value]; simp only [letter, ↓reduceIte, Nat.add_assoc, Nat.add_comm 1]⟩
termination_by subject.val.length - index.val
decreasing_by rw [after_value]; exact Nat.sub_succ_lt_self _ _ more

private theorem scope_close_loop_eq (subject : Slice Std.U8) (index : Std.Usize) :
    ∃ stop, scope_close_loop subject index = ok stop ∧
      stop.val = index.val + lead (fun c => decide (c ≠ ')'.toNat)) ((codes subject.val).drop index.val) := by
  rw [scope_close_loop]
  simp only [below]
  by_cases more : index.val < subject.val.length
  swap
  · exact ⟨index, by simp only [more, ↓reduceIte], by simp [codes_done more, lead]⟩
  have close : (subject.val[index.val] = 41#u8) = (subject.val[index.val].val = ')'.toNat) := by
    simp [UScalar.eq_equiv]
  simp only [more, ↓reduceIte, read _ _ more, bind_ok, codes_drop more, lead_cons, decide_eq_true_eq,
    bne_iff_ne, ne_eq, close]
  by_cases closes : subject.val[index.val].val = ')'.toNat
  · exact ⟨index, by simp only [closes, not_true_eq_false, ↓reduceIte],
      by simp only [closes, not_true_eq_false, ↓reduceIte, Nat.add_zero]⟩
  obtain ⟨after, bump, after_value⟩ := next_index index more subject.property
  obtain ⟨stop, loop, value⟩ := scope_close_loop_eq subject after
  exact ⟨stop, by simp only [closes, not_false_eq_true, ↓reduceIte, bump, bind_ok, loop], by
    rw [value, after_value]
    simp only [closes, not_false_eq_true, ↓reduceIte, Nat.add_assoc, Nat.add_comm 1, ne_eq]⟩
termination_by subject.val.length - index.val
decreasing_by rw [after_value]; exact Nat.sub_succ_lt_self _ _ more

/-- The scope of a header as it is written. -/
def scopeText : Option (List Nat) → List Nat
  | none => []
  | some scope => spelled ['('] ++ scope ++ spelled [')']

/-- The mark of a breaking change as it is written. -/
def markText (breaking : Bool) : List Nat := if breaking then spelled ['!'] else []

/-- Conventional Commits 1.0.0, items 1, 4, 5 and 13: `<type>[(<scope>)][!]: <description>`, with a type
of letters and a scope that ends at the first closing parenthesis. -/
def Spells (subject type : List Nat) (scope : Option (List Nat)) (breaking : Bool)
    (description : List Nat) : Prop :=
  type ≠ [] ∧ (∀ code ∈ type, Letter code) ∧ (∀ text, scope = some text → ')'.toNat ∉ text) ∧
    description ≠ [] ∧
    subject = type ++ (scopeText scope ++ (markText breaking ++ (spelled [':', ' '] ++ description)))

/-- `header` has the places of the parts of `subject`. -/
def Places (subject : List Nat) (header : Header) : Prop :=
  ∃ type scope description, Spells subject type scope header.breaking description ∧
    header.type_end.val = type.length ∧
    header.scope_end.map (·.val) = scope.map (fun text => type.length + 1 + text.length) ∧
    header.description.val + description.length = subject.length

private theorem lead_stops {property : Nat → Bool} {first : List Nat} {code : Nat} {rest : List Nat}
    (all : ∀ c ∈ first, property c = true) (stop : property code = false) :
    lead property (first ++ code :: rest) = first.length := by
  simp [lead, List.takeWhile_append_of_pos all, stop]

private theorem lead_prefix (property : Nat → Bool) (text : List Nat) :
    ∃ rest, text = text.take (lead property text) ++ rest ∧ rest = text.drop (lead property text) ∧
      (∀ c ∈ text.take (lead property text), property c = true) ∧
      (∀ code more, rest = code :: more → property code = false) := by
  refine ⟨_, (List.take_append_drop _ _).symm, rfl, ?_, ?_⟩
  · intro c h
    induction text with
    | nil => simp at h
    | cons head tail ih =>
      rw [lead_cons] at h
      by_cases p : property head
      · simp only [p, ↓reduceIte, List.take_succ_cons, List.mem_cons] at h
        rcases h with rfl | h
        · exact p
        · exact ih h
      · simp [p] at h
  · intro code more h
    induction text with
    | nil => simp at h
    | cons head tail ih =>
      rw [lead_cons] at h
      by_cases p : property head
      · simp only [p, ↓reduceIte, List.drop_succ_cons] at h
        exact ih h
      · simp only [p, Bool.false_eq_true, ↓reduceIte, List.drop_zero, List.cons.injEq] at h
        rw [← h.1]; simpa using p

private theorem header_after_eq (subject : Slice Std.U8) (type_end after : Std.Usize)
    (scope_end : Option Std.Usize) :
    ∃ made, header_after subject type_end scope_end after = ok made ∧ ∀ header, made = some header ↔
      header.type_end = type_end ∧ header.scope_end = scope_end ∧ ∃ description, description ≠ [] ∧
        (codes subject.val).drop after.val =
          markText header.breaking ++ (spelled [':', ' '] ++ description) ∧
        header.description.val + description.length = subject.val.length := by
  have size : (codes subject.val).length = subject.val.length := by simp [codes]
  have cap := subject.property
  have bang : codes (Array.to_slice (Array.make 1#usize [33#u8])).val = spelled ['!'] := by rfl
  have colon : codes (Array.to_slice (Array.make 2#usize [58#u8, 32#u8])).val = spelled [':', ' '] := by rfl
  -- What follows the mark, from the position `start`.
  have tail : ∀ (breaking : Bool) (start : Std.Usize),
      (codes subject.val).drop after.val = markText breaking ++ (codes subject.val).drop start.val →
      (∀ (other : Bool) rest, (codes subject.val).drop after.val =
        markText other ++ (spelled [':', ' '] ++ rest) → other = breaking) →
      ∃ made, (do
        let b ← ok (decide (spelled [':', ' '] <+: (codes subject.val).drop start.val))
        if b then do
          let i ← start + 2#usize
          if i < Slice.len subject then
            ok (some (Header.mk type_end scope_end breaking i))
          else ok none
        else ok none) = ok made ∧ ∀ header : Header, made = some header ↔
          header.type_end = type_end ∧ header.scope_end = scope_end ∧ ∃ description, description ≠ [] ∧
            (codes subject.val).drop after.val =
              markText header.breaking ++ (spelled [':', ' '] ++ description) ∧
            header.description.val + description.length = subject.val.length := by
    intro breaking start here unique
    simp only [bind_ok, decide_eq_true_eq]
    by_cases match_ : spelled [':', ' '] <+: (codes subject.val).drop start.val
    swap
    · refine ⟨none, by simp only [match_, ↓reduceIte], fun header => ⟨fun h => (by cases h), ?_⟩⟩
      rintro ⟨_, _, description, _, text, _⟩
      have same := unique _ _ text
      rw [same, here, List.append_cancel_left_eq] at text
      exact absurd ⟨description, text.symm⟩ match_
    obtain ⟨description, text⟩ := match_
    have length := congrArg List.length text
    simp only [List.length_append, List.length_drop, size, spelled, List.map_cons, List.map_nil,
      List.length_cons, List.length_nil] at length
    obtain ⟨place, add, value⟩ := returns (UScalar.add_spec (x := start) (y := 2#usize) (by scalar_tac))
    have value : place.val = start.val + 2 := by simpa using value
    have found : spelled [':', ' '] <+: (codes subject.val).drop start.val := ⟨description, text⟩
    simp only [found, ↓reduceIte, add, bind_ok, below]
    by_cases inside : place.val < subject.val.length
    · refine ⟨some (Header.mk type_end scope_end breaking place), by simp only [inside, ↓reduceIte],
        fun header => ⟨?_, ?_⟩⟩
      · intro h
        cases h
        refine ⟨rfl, rfl, description, ?_, by rw [here, text], ?_⟩
        · intro empty; subst empty; simp at length; scalar_tac
        · simp only; scalar_tac
      · rintro ⟨h1, h2, other, _, same, total⟩
        have mark := unique _ _ same
        rw [mark, here, List.append_cancel_left_eq, ← text, List.append_cancel_left_eq] at same
        obtain ⟨a, b, c, d⟩ := header
        simp only at h1 h2 mark total
        subst h1 h2 mark same
        have : d = place := by rw [UScalar.eq_equiv]; scalar_tac
        rw [this]
    · refine ⟨none, by simp only [inside, ↓reduceIte], fun header => ⟨fun h => (by cases h), ?_⟩⟩
      rintro ⟨_, _, other, filled, same, _⟩
      have mark := unique _ _ same
      rw [mark, here, List.append_cancel_left_eq, ← text, List.append_cancel_left_eq] at same
      subst same
      have := List.length_pos_iff.mpr filled
      scalar_tac
  simp only [header_after, has_at_eq, lift, bind_ok, bang, colon, decide_eq_true_eq]
  by_cases marked : spelled ['!'] <+: (codes subject.val).drop after.val
  · obtain ⟨rest, text⟩ := marked
    have length := congrArg List.length text
    simp only [List.length_append, List.length_drop, size, spelled, List.map_cons, List.map_nil,
      List.length_cons, List.length_nil] at length
    obtain ⟨start, add, value⟩ := returns (UScalar.add_spec (x := after) (y := 1#usize) (by scalar_tac))
    have value : start.val = after.val + 1 := by simpa using value
    have marked : spelled ['!'] <+: (codes subject.val).drop after.val := ⟨rest, text⟩
    have next : (codes subject.val).drop start.val = rest := by
      rw [value, ← List.drop_drop, ← text]; rfl
    have := tail true start (by rw [next, ← text]; rfl) (by
      intro other more same
      cases other
      · rw [← text] at same; simp [markText, spelled] at same
      · rfl)
    simpa only [marked, ↓reduceIte, add, bind_ok, decide_true, decide_eq_true_eq] using this
  · have := tail false after (by simp [markText]) (by
      intro other more same
      cases other
      · rfl
      · exact absurd ⟨_, same.symm⟩ marked)
    simpa only [marked, ↓reduceIte, bind_ok, decide_false, decide_eq_true_eq] using this

/-! ## Footers -/

/-- `para` is the last paragraph of `lines` and stands behind a blank line. Blank lines may follow it. -/
def LastParagraph {α : Type} (blank : α → Prop) (lines para : List α) : Prop :=
  ∃ before line after, lines = before ++ line :: (para ++ after) ∧ blank line ∧ para ≠ [] ∧
    (∀ line ∈ para, ¬ blank line) ∧ ∀ line ∈ after, blank line

/-- Nothing but spaces, tabs, and carriage returns. -/
def BlankLine (line : List Nat) : Prop := ∀ code ∈ line, code = ' '.toNat ∨ code = 9 ∨ code = 13

/-- Conventional Commits 1.0.0, items 12, 15 and 16: the token in capital letters, with a space or a
hyphen, and a colon. -/
def BreakingLine (line : List Nat) : Prop :=
  spelled ['B', 'R', 'E', 'A', 'K', 'I', 'N', 'G', ' ', 'C', 'H', 'A', 'N', 'G', 'E', ':'] <+: line ∨
    spelled ['B', 'R', 'E', 'A', 'K', 'I', 'N', 'G', '-', 'C', 'H', 'A', 'N', 'G', 'E', ':'] <+: line

/-- What a token of a footer is made of. -/
def TokenCode (code : Nat) : Prop := Letter code ∨ Digit code ∨ code = '-'.toNat

/-- Conventional Commits 1.0.0, items 8 and 9: a token, and then `: ` or ` #`. -/
def FooterLine (line : List Nat) : Prop :=
  BreakingLine line ∨ ∃ token rest, token ≠ [] ∧ (∀ code ∈ token, TokenCode code) ∧
    (line = token ++ (spelled [':', ' '] ++ rest) ∨ line = token ++ (spelled [' ', '#'] ++ rest))

/-- The footers of a commit are its last paragraph, behind a blank line, when a footer starts it. -/
def BreakingFooter (lines : List (List Nat)) : Prop :=
  ∃ first rest, LastParagraph BlankLine lines (first :: rest) ∧ FooterLine first ∧
    ∃ line ∈ first :: rest, BreakingLine line

instance (code : Nat) : Decidable (TokenCode code) := inferInstanceAs (Decidable (_ ∨ _))

private theorem is_blank_loop_eq (line : Slice Std.U8) (index : Std.Usize) :
    is_blank_loop line index = ok (decide (∀ code ∈ (codes line.val).drop index.val,
      code = ' '.toNat ∨ code = 9 ∨ code = 13)) := by
  rw [is_blank_loop]
  simp only [below]
  by_cases more : index.val < line.val.length
  swap
  · simp [more, codes_done more]
  obtain ⟨after, bump, after_value⟩ := next_index index more line.property
  have rest := is_blank_loop_eq line after
  rw [after_value] at rest
  have e1 : (line.val[index.val] = 32#u8) = (line.val[index.val].val = ' '.toNat) := by simp [UScalar.eq_equiv]
  have e2 : (line.val[index.val] = 9#u8) = (line.val[index.val].val = 9) := by simp [UScalar.eq_equiv]
  have e3 : (line.val[index.val] = 13#u8) = (line.val[index.val].val = 13) := by simp [UScalar.eq_equiv]
  simp only [more, ↓reduceIte, read _ _ more, bind_ok, bne_iff_ne, ne_eq, e1, e2, e3, bump, rest,
    codes_drop more, List.mem_cons, forall_eq_or_imp]
  by_cases h1 : line.val[index.val].val = ' '.toNat
  · simp only [h1, not_true_eq_false, ↓reduceIte, true_or, true_and]
  by_cases h2 : line.val[index.val].val = 9
  · simp only [h2, not_true_eq_false, ↓reduceIte, true_or, or_true, true_and, ite_self]
  by_cases h3 : line.val[index.val].val = 13
  · simp only [h3, not_true_eq_false, ↓reduceIte, or_true, true_and, ite_self]
  · simp only [h1, h2, h3, not_false_eq_true, ↓reduceIte, or_false, false_and, decide_false]
termination_by line.val.length - index.val
decreasing_by rw [after_value]; exact Nat.sub_succ_lt_self _ _ more

private theorem token_end_loop_eq (line : Slice Std.U8) (index : Std.Usize) :
    ∃ stop, token_end_loop line index = ok stop ∧
      stop.val = index.val + lead (fun c => decide (TokenCode c)) ((codes line.val).drop index.val) := by
  rw [token_end_loop]
  simp only [below]
  by_cases more : index.val < line.val.length
  swap
  · exact ⟨index, by simp only [more, ↓reduceIte], by simp [codes_done more, lead]⟩
  have hyphen : (line.val[index.val] = 45#u8) = (line.val[index.val].val = '-'.toNat) := by
    simp [UScalar.eq_equiv]
  simp only [more, ↓reduceIte, read _ _ more, bind_ok, is_letter_eq, is_digit_eq, codes_drop more, lead_cons,
    decide_eq_true_eq, hyphen]
  by_cases token : TokenCode line.val[index.val].val
  swap
  · have none_ := token
    simp only [TokenCode, not_or] at none_
    exact ⟨index, by simp only [none_, ↓reduceIte], by simp only [token, ↓reduceIte, Nat.add_zero]⟩
  obtain ⟨after, bump, after_value⟩ := next_index index more line.property
  obtain ⟨stop, loop, value⟩ := token_end_loop_eq line after
  refine ⟨stop, ?_, by
    rw [value, after_value]; simp only [token, ↓reduceIte, Nat.add_assoc, Nat.add_comm 1]⟩
  simp only [bump, bind_ok, loop]
  rcases token with h | h | h <;> simp only [h, ↓reduceIte, ite_self]
termination_by line.val.length - index.val
decreasing_by rw [after_value]; exact Nat.sub_succ_lt_self _ _ more

open Classical in
/-- The kind of every line, whatever bytes it has. -/
theorem line_spec (line : Slice Std.U8) :
    body_line line = ok (if BlankLine (codes line.val) then .Blank
      else if BreakingLine (codes line.val) then .Breaking
      else if FooterLine (codes line.val) then .Footer
      else .Text) := by
  have blank : is_blank line = ok (decide (BlankLine (codes line.val))) := by
    rw [is_blank, is_blank_loop_eq]; simp only [BlankLine]; congr
  have spaced : codes (Array.to_slice (Array.make 16#usize [66#u8, 82#u8, 69#u8, 65#u8, 75#u8, 73#u8, 78#u8,
      71#u8, 32#u8, 67#u8, 72#u8, 65#u8, 78#u8, 71#u8, 69#u8, 58#u8])).val =
    spelled ['B', 'R', 'E', 'A', 'K', 'I', 'N', 'G', ' ', 'C', 'H', 'A', 'N', 'G', 'E', ':'] := by rfl
  have joined : codes (Array.to_slice (Array.make 16#usize [66#u8, 82#u8, 69#u8, 65#u8, 75#u8, 73#u8, 78#u8,
      71#u8, 45#u8, 67#u8, 72#u8, 65#u8, 78#u8, 71#u8, 69#u8, 58#u8])).val =
    spelled ['B', 'R', 'E', 'A', 'K', 'I', 'N', 'G', '-', 'C', 'H', 'A', 'N', 'G', 'E', ':'] := by rfl
  have colon : codes (Array.to_slice (Array.make 2#usize [58#u8, 32#u8])).val = spelled [':', ' '] := by rfl
  have number : codes (Array.to_slice (Array.make 2#usize [32#u8, 35#u8])).val = spelled [' ', '#'] := by rfl
  obtain ⟨stop, loop, value⟩ := token_end_loop_eq line 0#usize
  have value : stop.val = lead (fun c => decide (TokenCode c)) (codes line.val) := by simpa using value
  have zero : (codes line.val).drop (0#usize).val = codes line.val := rfl
  have positive : (stop > 0#usize) = (0 < stop.val) := by simp [UScalar.lt_equiv]
  -- The token of a footer line is all that `token_end` reads.
  have footer : (0 < stop.val ∧ (spelled [':', ' '] <+: (codes line.val).drop stop.val ∨
      spelled [' ', '#'] <+: (codes line.val).drop stop.val)) ↔
      ∃ token rest, token ≠ [] ∧ (∀ code ∈ token, TokenCode code) ∧
        (codes line.val = token ++ (spelled [':', ' '] ++ rest) ∨
          codes line.val = token ++ (spelled [' ', '#'] ++ rest)) := by
    constructor
    · rintro ⟨some_, ends⟩
      obtain ⟨tail, text, drop, all, _⟩ := lead_prefix (fun c => decide (TokenCode c)) (codes line.val)
      rw [← value] at text drop all
      have filled : (codes line.val).take stop.val ≠ [] := by
        intro empty
        rw [value, List.take_eq_nil_iff] at empty
        rcases empty with zero | nil
        · rw [value, zero] at some_; exact Nat.lt_irrefl _ some_
        · rw [value, nil] at some_; simp [lead] at some_
      rcases ends with ⟨rest, h⟩ | ⟨rest, h⟩
      · exact ⟨_, rest, filled, fun c h => by simpa using all c h, .inl (by rw [h, ← drop]; exact text)⟩
      · exact ⟨_, rest, filled, fun c h => by simpa using all c h, .inr (by rw [h, ← drop]; exact text)⟩
    · rintro ⟨token, rest, filled, all, text⟩
      have all : ∀ c ∈ token, (fun c => decide (TokenCode c)) c = true := fun c h => by simpa using all c h
      have length : stop.val = token.length := by
        rcases text with text | text <;> rw [value, text] <;> exact lead_stops all (by decide)
      rw [length]
      refine ⟨List.length_pos_iff.mpr filled, ?_⟩
      rcases text with text | text <;> rw [text, List.drop_left]
      · exact .inl ⟨rest, rfl⟩
      · exact .inr ⟨rest, rfl⟩
  simp only [body_line, blank, has_at_eq, lift, bind_ok, spaced, joined, colon, number, zero, token_end, loop,
    positive, decide_eq_true_eq]
  by_cases b : BlankLine (codes line.val)
  · simp only [b, ↓reduceIte]
  by_cases h1 : spelled ['B', 'R', 'E', 'A', 'K', 'I', 'N', 'G', ' ', 'C', 'H', 'A', 'N', 'G', 'E', ':'] <+:
      codes line.val
  · have : BreakingLine (codes line.val) := .inl h1
    simp only [b, h1, this, ↓reduceIte]
  by_cases h2 : spelled ['B', 'R', 'E', 'A', 'K', 'I', 'N', 'G', '-', 'C', 'H', 'A', 'N', 'G', 'E', ':'] <+:
      codes line.val
  · have : BreakingLine (codes line.val) := .inr h2
    simp only [b, h1, h2, this, ↓reduceIte]
  have not_breaking : ¬ BreakingLine (codes line.val) := fun h => h.elim h1 h2
  have same : FooterLine (codes line.val) ↔ (0 < stop.val ∧
      (spelled [':', ' '] <+: (codes line.val).drop stop.val ∨
        spelled [' ', '#'] <+: (codes line.val).drop stop.val)) := by
    rw [footer, FooterLine]; simp only [not_breaking, false_or]
  simp only [b, h1, h2, not_breaking, same, ↓reduceIte]
  by_cases h3 : 0 < stop.val <;> by_cases h4 : spelled [':', ' '] <+: (codes line.val).drop stop.val <;>
    by_cases h5 : spelled [' ', '#'] <+: (codes line.val).drop stop.val <;>
    simp only [h3, h4, h5, ↓reduceIte, and_self, and_false, false_and, or_true, or_self, or_false]

private theorem spells_type {subject type : List Nat} {scope : Option (List Nat)} {breaking : Bool}
    {description : List Nat} (spells : Spells subject type scope breaking description) :
    lead (fun c => decide (Letter c)) subject = type.length ∧
      subject.drop type.length =
        scopeText scope ++ (markText breaking ++ (spelled [':', ' '] ++ description)) := by
  obtain ⟨_, letters, _, _, text⟩ := spells
  have all : ∀ c ∈ type, (fun c => decide (Letter c)) c = true := fun c h => by simpa using letters c h
  refine ⟨?_, by rw [text, List.drop_left]⟩
  rw [text]
  cases scope <;> cases breaking <;> exact lead_stops all (by decide)

/-- Conventional Commits headers, for every byte string: a header comes back exactly when the subject
spells one, and then with the places of its parts. -/
private theorem header_eq (subject : Slice Std.U8) : ∃ made, header_of subject = ok made ∧
    ∀ header, made = some header ↔ Places (codes subject.val) header := by
  have size : (codes subject.val).length = subject.val.length := by simp [codes]
  have cap := subject.property
  obtain ⟨type_end, scan, value⟩ := letters_end_loop_eq subject 0#usize
  have value : type_end.val = lead (fun c => decide (Letter c)) (codes subject.val) := by simpa using value
  obtain ⟨tail, text, drop, letters, _⟩ := lead_prefix (fun c => decide (Letter c)) (codes subject.val)
  rw [← value] at text drop letters
  have nothing : (type_end = 0#usize) = (type_end.val = 0) := by simp [UScalar.eq_equiv]
  have paren : codes (Array.to_slice (Array.make 1#usize [40#u8])).val = spelled ['('] := by rfl
  simp only [header_of, letters_end, scan, bind_ok, nothing, lift, has_at_eq, paren, decide_eq_true_eq]
  by_cases empty : type_end.val = 0
  · refine ⟨none, by simp only [empty, ↓reduceIte], fun header => ⟨fun h => (by cases h), ?_⟩⟩
    rintro ⟨type, _, _, spells, _⟩
    have := (spells_type spells).1
    rw [← value, empty] at this
    exact absurd (List.length_eq_zero_iff.mp this.symm) spells.1
  have in_text : type_end.val ≤ subject.val.length := by
    rw [value, ← size]; exact (List.takeWhile_sublist _).length_le
  have type_length : ((codes subject.val).take type_end.val).length = type_end.val := by
    rw [List.length_take, size, Nat.min_eq_left in_text]
  have type_filled : (codes subject.val).take type_end.val ≠ [] := by
    intro h; rw [h] at type_length; exact empty type_length.symm
  have type_letters : ∀ c ∈ (codes subject.val).take type_end.val, Letter c :=
    fun c h => by simpa using letters c h
  simp only [empty, ↓reduceIte]
  by_cases opens : spelled ['('] <+: (codes subject.val).drop type_end.val
  swap
  · obtain ⟨made, run, only_⟩ := header_after_eq subject type_end type_end none
    refine ⟨made, by simp only [opens, ↓reduceIte, run], fun header => (only_ header).trans ⟨?_, ?_⟩⟩
    · rintro ⟨h1, h2, description, filled, rest, total⟩
      refine ⟨_, none, description, ⟨type_filled, type_letters, by simp, filled, ?_⟩, ?_, ?_, ?_⟩
      · rw [scopeText, List.nil_append, ← rest, List.take_append_drop]
      · rw [h1, type_length]
      · rw [h2]; rfl
      · rw [size]; exact total
    · rintro ⟨type, scope, description, spells, h1, h2, total⟩
      obtain ⟨same, rest⟩ := spells_type spells
      rw [← value] at same
      rw [← same] at rest h1
      cases scope with
      | none =>
        exact ⟨UScalar.eq_equiv _ _ |>.mpr h1, by simpa using h2, description, spells.2.2.2.1, by simpa [scopeText] using rest,
          by rw [← size]; exact total⟩
      | some scope => exact absurd ⟨_, by rw [rest, scopeText]; simp only [List.append_assoc]; rfl⟩ opens
  obtain ⟨more, opened⟩ := opens
  have opens : spelled ['('] <+: (codes subject.val).drop type_end.val := ⟨more, opened⟩
  have length := congrArg List.length opened
  simp only [List.length_append, List.length_drop, size, spelled, List.map_cons, List.map_nil,
    List.length_cons, List.length_nil] at length
  have type_inside : type_end.val < subject.val.length :=
    Nat.lt_of_sub_pos (by rw [← length]; exact Nat.add_pos_left (by decide) _)
  obtain ⟨start, add, start_value⟩ := next_index type_end type_inside cap
  have inner : (codes subject.val).drop start.val = more := by
    rw [start_value, ← List.drop_drop, ← opened]; rfl
  obtain ⟨close, scan, close_value⟩ := scope_close_loop_eq subject start
  rw [inner] at close_value
  obtain ⟨rest, scope_text, rest_drop, no_close, stops⟩ := lead_prefix (fun c => decide (c ≠ ')'.toNat)) more
  -- The scope of any spelling ends where the scan does.
  have scope_ends : ∀ type scope breaking description,
      Spells (codes subject.val) type scope breaking description → ∃ inside, scope = some inside ∧
        type.length = type_end.val ∧ close.val = start.val + inside.length ∧
        more = inside ++ ')'.toNat :: (markText breaking ++ (spelled [':', ' '] ++ description)) := by
    intro type scope breaking description spells
    obtain ⟨same, after⟩ := spells_type spells
    rw [← value] at same
    rw [← same, ← opened] at after
    cases scope with
    | none => cases breaking <;> simp [scopeText, markText, spelled] at after
    | some inside =>
      have after : more = inside ++ ')'.toNat :: (markText breaking ++ (spelled [':', ' '] ++ description)) := by
        simpa [scopeText, spelled] using after
      refine ⟨inside, rfl, same.symm, ?_, after⟩
      rw [close_value, after, lead_stops _ (by decide)]
      intro c h
      have := spells.2.2.1 inside rfl
      simp only [ne_eq, decide_eq_true_eq]
      intro eq; exact this (eq ▸ h)
  have past : (close ≥ Slice.len subject) = ¬ close.val < subject.val.length := by
    simp [UScalar.le_equiv, Slice.len]
  simp only [opens, ↓reduceIte, add, bind_ok, scope_close, scan, past]
  by_cases inside : close.val < subject.val.length
  swap
  · refine ⟨none, by simp only [inside, not_false_eq_true, ↓reduceIte], fun header =>
      ⟨fun h => (by cases h), ?_⟩⟩
    rintro ⟨type, scope, description, spells, _⟩
    obtain ⟨text, _, _, ends, whole⟩ := scope_ends _ _ _ _ spells
    have shorter_ : text.length < subject.val.length - start.val := by
      rw [← size, ← List.length_drop, inner, whole, List.length_append]
      exact Nat.lt_add_of_pos_right (Nat.succ_pos _)
    exact absurd (by rw [ends]; exact Nat.add_lt_of_lt_sub' shorter_) inside
  obtain ⟨after, bump, after_value⟩ := next_index close inside cap
  obtain ⟨made, run, only_⟩ := header_after_eq subject type_end after (some close)
  have rest_after : rest = ')'.toNat :: (codes subject.val).drop after.val := by
    have whole : rest = (codes subject.val).drop close.val := by
      rw [rest_drop, ← inner, List.drop_drop, close_value, inner]
    have more_ : close.val < subject.val.length := inside
    rw [codes_drop more_] at whole
    have := stops _ _ whole
    rw [whole, after_value]
    simp only [ne_eq, decide_eq_false_iff_not, not_not] at this
    rw [this]
  refine ⟨made, by simp only [inside, not_true_eq_false, ↓reduceIte, bump, bind_ok, run],
    fun header => (only_ header).trans ⟨?_, ?_⟩⟩
  · rintro ⟨h1, h2, description, filled, tail_, total⟩
    refine ⟨_, some (more.take (lead (fun c => decide (c ≠ ')'.toNat)) more)), description,
      ⟨type_filled, type_letters, ?_, filled, ?_⟩, ?_, ?_, ?_⟩
    · intro text h mem
      cases h
      have := no_close _ mem
      simp at this
    · have whole : (codes subject.val).drop type_end.val = scopeText (some (more.take
          (lead (fun c => decide (c ≠ ')'.toNat)) more))) ++ (markText header.breaking ++ (spelled [':', ' '] ++ description)) := by
        rw [← opened, ← tail_]
        conv => lhs; rw [scope_text, rest_after]
        simp [scopeText, spelled]
      rw [← whole, List.take_append_drop]
    · rw [h1, type_length]
    · have fits : lead (fun c => decide (c ≠ ')'.toNat)) more ≤ more.length := (List.takeWhile_sublist _).length_le
      rw [h2, Option.map_some, Option.map_some, type_length, List.length_take, Nat.min_eq_left fits,
        close_value, start_value]
    · rw [size]; exact total
  · rintro ⟨type, scope, description, spells, h1, h2, total⟩
    obtain ⟨text, rfl, same, ends, whole⟩ := scope_ends _ _ _ _ spells
    refine ⟨UScalar.eq_equiv _ _ |>.mpr (by rw [h1, same]), ?_, description, spells.2.2.2.1, ?_, by rw [← size]; exact total⟩
    · obtain ⟨found, is_found, found_value⟩ : ∃ found, header.scope_end = some found ∧
          found.val = type.length + 1 + text.length := by
        cases h : header.scope_end with
        | none => simp [h] at h2
        | some found => exact ⟨found, rfl, by simpa [h] using h2⟩
      rw [is_found]
      exact congrArg some (UScalar.eq_equiv _ _ |>.mpr (by rw [found_value, ends, start_value, same]))
    · rw [after_value, ends, Nat.add_assoc, ← List.drop_drop, inner, whole, ← List.drop_drop, List.drop_left]
      rfl

/-- The last paragraph of `lines`, read from the end. -/
private def bottom {α : Type} (blank : α → Bool) (lines : List α) : List α :=
  (lines.reverse.dropWhile blank).takeWhile (fun line => !blank line)

/-- What stands above it, read from the end. -/
private def above {α : Type} (blank : α → Bool) (lines : List α) : List α :=
  (lines.reverse.dropWhile blank).dropWhile (fun line => !blank line)

private theorem last_paragraph_iff {α : Type} (blank : α → Bool) (lines para : List α) :
    LastParagraph (fun line => blank line = true) lines para ↔
      para ≠ [] ∧ para = (bottom blank lines).reverse ∧ above blank lines ≠ [] := by
  constructor
  · rintro ⟨before, line, after, rfl, is_blank, filled, full, empty⟩
    have turned : (before ++ line :: (para ++ after)).reverse =
        after.reverse ++ (para.reverse ++ line :: before.reverse) := by simp
    have skip : (after.reverse ++ (para.reverse ++ line :: before.reverse)).dropWhile blank =
        para.reverse ++ line :: before.reverse := by
      rw [List.dropWhile_append_of_pos (by simpa using empty)]
      obtain ⟨last, rest, turned⟩ := List.exists_cons_of_ne_nil (List.reverse_ne_nil_iff.mpr filled)
      have : ¬ blank last = true := full last (by rw [← List.mem_reverse, turned]; simp)
      rw [turned, List.cons_append, List.dropWhile_cons_of_neg this]
    have all : ∀ line ∈ para.reverse, (fun line => !blank line) line = true := by simpa using full
    refine ⟨filled, ?_, ?_⟩
    · rw [bottom, turned, skip, List.takeWhile_append_of_pos all]; simp [is_blank]
    · rw [above, turned, skip, List.dropWhile_append_of_pos all]; simp [is_blank]
  · rintro ⟨filled, rfl, some_⟩
    obtain ⟨line, rest, up⟩ := List.exists_cons_of_ne_nil some_
    have parts : lines.reverse = lines.reverse.takeWhile blank ++ (bottom blank lines ++ line :: rest) := by
      rw [← up, bottom, above, List.takeWhile_append_dropWhile, List.takeWhile_append_dropWhile]
    have is_blank : blank line = true := by
      have := List.head?_dropWhile_not (fun line => !blank line) (lines.reverse.dropWhile blank)
      rw [above] at up
      rw [up] at this
      simpa using this
    refine ⟨rest.reverse, line, (lines.reverse.takeWhile blank).reverse, ?_, is_blank, filled, ?_, ?_⟩
    · have := congrArg List.reverse parts
      simpa using this
    · intro l mem
      have := List.all_eq_true.mp (List.all_takeWhile (p := fun line => !blank line)
        (l := lines.reverse.dropWhile blank)) l (by simpa [bottom] using mem)
      simpa using this
    · intro l mem
      exact List.all_eq_true.mp (List.all_takeWhile (p := blank) (l := lines.reverse)) l (by simpa using mem)

/-- A text has at most one last paragraph. -/
theorem last_paragraph_unique {α : Type} {blank : α → Prop} {lines first second : List α}
    (h1 : LastParagraph blank lines first) (h2 : LastParagraph blank lines second) : first = second := by
  classical
  have same : blank = fun line => decide (blank line) = true := by funext line; simp
  rw [same] at h1 h2
  rw [((last_paragraph_iff _ _ _).mp h1).2.1, ((last_paragraph_iff _ _ _).mp h2).2.1]

private def blankKind : BodyLine → Bool
  | .Blank => true
  | _ => false

private def footerKind : BodyLine → Bool
  | .Breaking => true
  | .Footer => true
  | _ => false

private def breakingKind : BodyLine → Bool
  | .Breaking => true
  | _ => false

/-- What `read_line` keeps, as a function of the lines read so far. -/
private def Kept (lines : List BodyLine) (last : Paragraph) : Prop :=
  last.ended = lines.reverse.head?.any blankKind ∧
    last.footers = (!(above blankKind lines).isEmpty && (bottom blankKind lines).getLast?.any footerKind) ∧
    last.breaking = (last.footers && (bottom blankKind lines).any breakingKind)

private theorem read_line_eq (ended footers breaking : Bool) (line : BodyLine) :
    read_line ⟨ended, footers, breaking⟩ line = ok (match line with
      | .Blank => ⟨true, footers, breaking⟩
      | .Breaking => ⟨false, ended || footers, ended || footers⟩
      | .Footer => ⟨false, ended || footers, breaking && !ended⟩
      | .Text => ⟨false, footers && !ended, breaking && !ended⟩) := by
  cases line <;> cases ended <;> cases footers <;> cases breaking <;> simp [read_line]

private theorem read_line_kept (lines : List BodyLine) (last : Paragraph) (line : BodyLine)
    (kept : Kept lines last) : ∃ next, read_line last line = ok next ∧ Kept (lines ++ [line]) next := by
  obtain ⟨ended, footers, breaking⟩ := last
  refine ⟨_, read_line_eq ended footers breaking line, ?_⟩
  obtain ⟨h1, h2, h3⟩ := kept
  simp only at h1 h2 h3
  subst h3 h2 h1
  simp only [Kept, bottom, above, List.reverse_append, List.reverse_cons, List.reverse_nil, List.nil_append,
    List.singleton_append]
  generalize lines.reverse = turned
  rcases turned with _ | ⟨top, rest⟩
  · cases line <;> decide
  · cases top <;> cases line <;>
      simp only [List.dropWhile_cons, List.takeWhile_cons, List.head?_cons, Option.any_some, blankKind,
        footerKind, breakingKind, Bool.not_true, Bool.not_false, Bool.false_eq_true, ↓reduceIte, Bool.true_or,
        Bool.false_or, Bool.and_true, Bool.and_false, List.isEmpty_cons,
        List.getLast?_singleton, List.getLast?_cons_cons, List.any_cons, List.any_nil, Bool.or_false,
        Bool.or_true, and_self]

private theorem footer_loop_kept (body : Slice BodyLine) (last : Paragraph) (index : Std.Usize)
    (bound : index.val ≤ body.val.length) (kept : Kept (body.val.take index.val) last) :
    ∃ final, has_breaking_footer_loop body last index = ok final ∧ Kept body.val final := by
  rw [has_breaking_footer_loop]
  simp only [below]
  by_cases more : index.val < body.val.length
  swap
  · have done : index.val = body.val.length := Nat.le_antisymm bound (Nat.le_of_not_lt more)
    exact ⟨last, by simp only [more, ↓reduceIte], by rwa [done, List.take_length] at kept⟩
  obtain ⟨after, bump, after_value⟩ := next_index index more body.property
  obtain ⟨next, step, kept⟩ := read_line_kept _ last body.val[index.val] kept
  rw [← List.take_succ_eq_append_getElem more, ← after_value] at kept
  obtain ⟨final, loop, result⟩ := footer_loop_kept body next after (by rw [after_value]; exact more) kept
  exact ⟨final, by simp only [more, ↓reduceIte, read _ _ more, bind_ok, step, bump, loop], result⟩
termination_by body.val.length - index.val
decreasing_by rw [after_value]; exact Nat.sub_succ_lt_self _ _ more

private theorem breaking_is_filled {line : List Nat} (breaking : BreakingLine line) : ¬ BlankLine line := by
  intro blank
  rcases breaking with ⟨rest, text⟩ | ⟨rest, text⟩ <;>
    · have := blank 'B'.toNat (by rw [← text]; simp [spelled])
      revert this; decide

private theorem kind_facts (line : Slice Std.U8) (kind : BodyLine) (read_ : body_line line = ok kind) :
    (blankKind kind = true ↔ BlankLine (codes line.val)) ∧
      (breakingKind kind = true ↔ BreakingLine (codes line.val)) ∧
      (blankKind kind = false → (footerKind kind = true ↔ FooterLine (codes line.val))) := by
  rw [line_spec] at read_
  by_cases blank : BlankLine (codes line.val)
  · have not_breaking : ¬ BreakingLine (codes line.val) := fun h => breaking_is_filled h blank
    simp only [blank, ↓reduceIte, Result.ok.injEq] at read_
    subst read_; simp [blankKind, breakingKind, blank, not_breaking]
  by_cases breaking : BreakingLine (codes line.val)
  · have footer : FooterLine (codes line.val) := .inl breaking
    simp only [blank, breaking, ↓reduceIte, Result.ok.injEq] at read_
    subst read_; simp [blankKind, breakingKind, footerKind, blank, breaking, footer]
  by_cases footer : FooterLine (codes line.val) <;>
    simp only [blank, breaking, footer, ↓reduceIte, Result.ok.injEq] at read_ <;>
    subst read_ <;> simp [blankKind, breakingKind, footerKind, blank, breaking, footer]

private theorem any_breaking {lines : List (Slice Std.U8)} {kinds : List BodyLine}
    (pairs : List.Forall₂ (fun line kind => body_line line = ok kind) lines kinds) :
    kinds.any breakingKind = true ↔ ∃ line ∈ lines, BreakingLine (codes line.val) := by
  induction pairs with
  | nil => simp
  | @cons line kind l k head tail ih =>
    simp only [List.any_cons, Bool.or_eq_true, ih, (kind_facts line kind head).2.1, List.mem_cons,
      exists_eq_or_imp]

/-- The lines of a body as texts. -/
def texts (lines : List (Slice Std.U8)) : List (List Nat) := lines.map (fun line => codes line.val)

private theorem footer_eq (body : Slice BodyLine) (lines : List (Slice Std.U8))
    (same : lines.map body_line = body.val.map ok) :
    ∃ footer, has_breaking_footer body = ok footer ∧ (footer = true ↔ BreakingFooter (texts lines)) := by
  obtain ⟨last, loop, _, footers, breaking⟩ := footer_loop_kept body
    { ended := false, footers := false, breaking := false } 0#usize (Nat.zero_le _) (by simp [Kept, bottom, above])
  refine ⟨last.breaking, by simp only [has_breaking_footer, loop, bind_ok], ?_⟩
  classical
  -- The kinds and the texts have the same last paragraph.
  let blank : Slice Std.U8 → Bool := fun line => decide (BlankLine (codes line.val))
  have pairs : List.Forall₂ (fun line kind => body_line line = ok kind) lines body.val := by
    rw [← List.forall₂_map_left_iff (f := body_line) (R := fun a kind => a = ok kind),
      ← List.forall₂_map_right_iff (f := ok) (R := fun a b => a = b), same, List.forall₂_eq_eq_eq]
  have paras : List.Forall₂ (fun line kind => body_line line = ok kind) (bottom blank lines)
        (bottom blankKind body.val) ∧
      List.Forall₂ (fun line kind => body_line line = ok kind) (above blank lines) (above blankKind body.val) := by
    have turned := List.rel_reverse pairs
    unfold bottom above
    generalize lines.reverse = left at *
    generalize body.val.reverse = right at *
    have cut : ∀ (p : Slice Std.U8 → Bool) (q : BodyLine → Bool), (∀ line kind, body_line line = ok kind →
        p line = q kind) → ∀ l k, List.Forall₂ (fun line kind => body_line line = ok kind) l k →
        List.Forall₂ (fun line kind => body_line line = ok kind) (l.takeWhile p) (k.takeWhile q) ∧
        List.Forall₂ (fun line kind => body_line line = ok kind) (l.dropWhile p) (k.dropWhile q) := by
      intro p q agree l k rel
      induction rel with
      | nil => simp
      | @cons line kind l k head tail ih =>
        have := agree line kind head
        by_cases h : q kind = true
        · rw [h] at this
          simp only [List.takeWhile_cons, List.dropWhile_cons, this, h, ↓reduceIte]
          exact ⟨.cons head ih.1, ih.2⟩
        · simp only [Bool.not_eq_true] at h
          rw [h] at this
          simp only [List.takeWhile_cons, List.dropWhile_cons, this, h, Bool.false_eq_true, ↓reduceIte]
          exact ⟨.nil, .cons head tail⟩
    have agree : ∀ line kind, body_line line = ok kind → blank line = blankKind kind := by
      intro line kind h
      rw [Bool.eq_iff_iff, (kind_facts line kind h).1]; simp [blank]
    have dropped := (cut blank blankKind agree _ _ turned).2
    exact cut _ _ (fun line kind h => by rw [agree line kind h]) _ _ dropped
  have to_texts : ∀ para : List (Slice Std.U8), LastParagraph (fun line => blank line = true) lines para →
      LastParagraph BlankLine (texts lines) (texts para) := by
    rintro para ⟨before, line, after, rfl, h1, h2, h3, h4⟩
    refine ⟨texts before, codes line.val, texts after, by simp [texts], by simpa [blank] using h1,
      by simpa [texts] using h2, ?_, ?_⟩
    · simpa [texts, blank] using h3
    · simpa [texts, blank] using h4
  have from_texts : ∀ para, LastParagraph BlankLine (texts lines) para →
      above blank lines ≠ [] ∧ para = texts (bottom blank lines).reverse := by
    rintro para h
    have h' := h
    obtain ⟨before, line, after, text, h1, h2, h3, h4⟩ := h
    obtain ⟨b, r1, rfl, rfl, tail1⟩ := List.map_eq_append_iff.mp text
    obtain ⟨l, r2, rfl, rfl, tail2⟩ := List.map_eq_cons_iff.mp tail1
    obtain ⟨p, a, rfl, rfl, rfl⟩ := List.map_eq_append_iff.mp tail2
    have := (last_paragraph_iff blank _ p).mp ⟨b, l, a, rfl, by simpa [blank] using h1, by simpa using h2,
      by simpa [blank] using h3, by simpa [blank] using h4⟩
    exact ⟨this.2.2, by rw [← this.2.1]; rfl⟩
  obtain ⟨para_pairs, above_pairs⟩ := paras
  have above_same : (above blankKind body.val).isEmpty = (above blank lines).isEmpty := by
    rw [Bool.eq_iff_iff, List.isEmpty_iff_length_eq_zero, List.isEmpty_iff_length_eq_zero,
      above_pairs.length_eq]
  have para_filled : ∀ line ∈ bottom blank lines, ¬ BlankLine (codes line.val) := by
    intro line mem
    have := List.all_eq_true.mp (List.all_takeWhile (p := fun line => !blank line)
      (l := lines.reverse.dropWhile blank)) line mem
    simpa [blank] using this
  have first_same : (bottom blankKind body.val).getLast?.any footerKind = true ↔
      ∃ first rest, (bottom blank lines).reverse = first :: rest ∧ FooterLine (codes first.val) := by
    have turned := List.rel_reverse para_pairs
    rw [List.getLast?_eq_head?_reverse]
    have filled : ∀ line ∈ (bottom blank lines).reverse, ¬ BlankLine (codes line.val) := by
      simpa using para_filled
    generalize (bottom blank lines).reverse = left at *
    generalize (bottom blankKind body.val).reverse = right at *
    cases turned with
    | nil => simp
    | @cons line kind l k head tail =>
      have facts := kind_facts line kind head
      have not_blank : blankKind kind = false := by
        have := filled line (by simp)
        rw [← facts.1] at this; simpa using this
      simp only [List.head?_cons, Option.any_some, List.cons.injEq]
      rw [facts.2.2 not_blank]
      exact ⟨fun h => ⟨line, l, ⟨rfl, rfl⟩, h⟩, fun ⟨_, _, ⟨rfl, _⟩, h⟩ => h⟩
  have any_same := any_breaking para_pairs
  rw [breaking, footers, Bool.and_eq_true, Bool.and_eq_true, first_same, any_same, above_same]
  constructor
  · rintro ⟨⟨some_, first, rest, para, footer⟩, line, mem, is_breaking⟩
    have para_ := to_texts (bottom blank lines).reverse ((last_paragraph_iff blank lines _).mpr
      ⟨by rw [para]; simp, rfl, by simpa using some_⟩)
    rw [para] at para_
    refine ⟨codes first.val, texts rest, para_, footer, codes line.val, ?_, is_breaking⟩
    have : line ∈ first :: rest := by rw [← para]; simpa using mem
    simpa [texts] using List.mem_map_of_mem (f := fun line : Slice Std.U8 => codes line.val) this
  · rintro ⟨first, rest, para, footer, line, mem, is_breaking⟩
    obtain ⟨some_, text⟩ := from_texts _ para
    obtain ⟨f, r, whole, rfl, rfl⟩ := List.map_eq_cons_iff.mp text.symm
    refine ⟨⟨by simpa using some_, f, r, whole, footer⟩, ?_⟩
    rw [text] at mem
    obtain ⟨l, found, rfl⟩ := List.mem_map.mp mem
    exact ⟨l, by simpa using found, is_breaking⟩

private theorem commit_eq (subject : Slice Std.U8) (body : Slice BodyLine) (lines : List (Slice Std.U8))
    (same : lines.map body_line = body.val.map ok) :
    ∃ footer commit, (footer = true ↔ BreakingFooter (texts lines)) ∧
      classify_commit subject body = ok commit ∧
      (∀ header, commit.header = some header ↔ Places (codes subject.val) header) ∧
      match commit.header with
      | none => commit.category = if footer then .Breaking else .Other
      | some header => commit.category = sectionOf
          (((codes subject.val).take header.type_end.val).map folded) (header.breaking || footer) := by
  obtain ⟨footer, footers, footer_iff⟩ := footer_eq body lines same
  obtain ⟨made, parse, places⟩ := header_eq subject
  refine ⟨footer, ?_⟩
  cases made with
  | none =>
    refine ⟨⟨none, if footer then .Breaking else .Other⟩, footer_iff, ?_, places, rfl⟩
    cases footer <;> simp only [classify_commit, footers, parse, bind_ok, Bool.false_eq_true, ↓reduceIte]
  | some header =>
    have inside : header.type_end.val ≤ subject.val.length := by
      obtain ⟨type, _, _, spells, stop, _⟩ := (places header).mp rfl
      have := congrArg List.length spells.2.2.2.2
      rw [List.length_append, codes, List.length_map] at this
      rw [stop, this]; exact Nat.le_add_right _ _
    refine ⟨⟨some header, sectionOf (((codes subject.val).take header.type_end.val).map folded)
      (header.breaking || footer)⟩, footer_iff, ?_, places, rfl⟩
    cases mark : header.breaking <;>
      simp only [classify_commit, footers, parse, bind_ok, mark, Bool.false_eq_true, ↓reduceIte,
        category_spec _ _ _ inside, Bool.true_or, Bool.false_or]

private theorem same_places {subject type : List Nat} {scope : Option (List Nat)} {breaking : Bool}
    {description : List Nat} {header : Header} (spells : Spells subject type scope breaking description)
    (places : Places subject header) :
    header.breaking = breaking ∧ subject.take header.type_end.val = type := by
  obtain ⟨type', scope', description', spells', stop, _⟩ := places
  obtain ⟨length, tail⟩ := spells_type spells
  obtain ⟨length', tail'⟩ := spells_type spells'
  have types : type'.length = type.length := by rw [← length, ← length']
  refine ⟨?_, by rw [stop, types, spells.2.2.2.2, List.take_left]⟩
  rw [types, tail] at tail'
  -- After the type, and after the first closing parenthesis, a `!` stands in both or in neither.
  have scopes : ∀ {inside rest inside' rest' : List Nat}, ')'.toNat ∉ inside → ')'.toNat ∉ inside' →
      inside ++ ')'.toNat :: rest = inside' ++ ')'.toNat :: rest' → rest = rest' := by
    intro inside rest inside' rest' h h' eq
    have all : ∀ {l : List Nat}, ')'.toNat ∉ l → ∀ c ∈ l, (fun c => decide (c ≠ ')'.toNat)) c = true := by
      intro l h c mem
      simp only [ne_eq, decide_eq_true_eq]
      intro same; exact h (same ▸ mem)
    have one := lead_stops (code := ')'.toNat) (rest := rest) (all h) (by decide)
    have two := lead_stops (code := ')'.toNat) (rest := rest') (all h') (by decide)
    have := (List.append_inj eq (by rw [← one, ← two, eq])).2
    exact (List.cons.inj this).2
  have marks : ∀ {a b : Bool} {x y : List Nat}, markText a ++ (spelled [':', ' '] ++ x) =
      markText b ++ (spelled [':', ' '] ++ y) → b = a := by
    intro a b x y eq
    cases a <;> cases b <;> simp [markText, spelled] at eq <;> rfl
  cases scope with
  | none =>
    cases scope' with
    | none => exact marks (by simpa [scopeText] using tail')
    | some inside => cases breaking <;> simp [scopeText, markText, spelled] at tail'
  | some inside =>
    cases scope' with
    | none => cases h : header.breaking <;> simp [scopeText, markText, spelled, h] at tail'
    | some inside' =>
      exact marks (scopes (spells.2.2.1 _ rfl) (spells'.2.2.1 _ rfl) (by simpa [scopeText, spelled] using tail'))

private theorem places_of {subject : Slice Std.U8} {type : List Nat} {scope : Option (List Nat)}
    {breaking : Bool} {description : List Nat}
    (spells : Spells (codes subject.val) type scope breaking description) :
    ∃ header, Places (codes subject.val) header := by
  have cap := subject.property
  have size : (codes subject.val).length = subject.val.length := by simp [codes]
  have whole := congrArg List.length spells.2.2.2.2
  rw [size] at whole
  have small : ∀ n, n ≤ subject.val.length → ∃ made : Std.Usize, made.val = n := by
    intro n h
    exact ⟨UScalar.ofNatCore n (by have := Nat.le_trans h cap; scalar_tac), by simp⟩
  simp only [List.length_append] at whole
  obtain ⟨type_end, h1⟩ := small type.length (by rw [whole]; exact Nat.le_add_right _ _)
  obtain ⟨start, h2⟩ := small (subject.val.length - description.length) (Nat.sub_le _ _)
  have total : start.val + description.length = (codes subject.val).length := by
    rw [h2, size, Nat.sub_add_cancel]
    rw [whole]; exact Nat.le_trans (Nat.le_add_left _ _) (Nat.le_trans (Nat.le_add_left _ _)
      (Nat.le_trans (Nat.le_add_left _ _) (Nat.le_add_left _ _)))
  cases scope with
  | none => exact ⟨⟨type_end, none, breaking, start⟩, type, none, description, spells, h1, rfl, total⟩
  | some inside =>
    obtain ⟨close, h3⟩ := small (type.length + 1 + inside.length) (by
      rw [whole]
      simp only [scopeText, spelled, List.length_append, List.map_cons, List.map_nil, List.length_cons,
        List.length_nil]
      generalize (markText breaking).length + _ = m
      rw [Nat.add_assoc]
      exact Nat.add_le_add_left (Nat.le_trans (Nat.add_le_add_right (Nat.le_refl _) _)
        (Nat.le_trans (Nat.le_add_right _ 1) (Nat.le_add_right _ m))) _)
    exact ⟨⟨type_end, some close, breaking, start⟩, type, some inside, description, spells, h1,
      by simp [h3], total⟩

/-- A subject spells a header with a `!`. -/
def Marked (subject : List Nat) : Prop :=
  ∃ type scope description, Spells subject type scope true description

/-- A commit goes to the breaking changes exactly when its header has a `!` or its last paragraph is one
of footers that names a breaking change. This holds for every subject and every body, with or without a
header, whatever the type is. -/
theorem breaking_spec (subject : Slice Std.U8) (body : Slice BodyLine) (lines : List (Slice Std.U8))
    (same : lines.map body_line = body.val.map ok) :
    ∃ commit, classify_commit subject body = ok commit ∧
      (commit.category = .Breaking ↔ Marked (codes subject.val) ∨ BreakingFooter (texts lines)) := by
  obtain ⟨footer, commit, footer_iff, run, places, category⟩ := commit_eq subject body lines same
  refine ⟨commit, run, ?_⟩
  rw [← footer_iff]
  cases found : commit.header with
  | none =>
    simp only [found] at category
    have unmarked : ¬ Marked (codes subject.val) := by
      rintro ⟨type, scope, description, spells⟩
      obtain ⟨header, h⟩ := places_of spells
      rw [← places, found] at h
      cases h
    rw [category]
    cases footer <;> simp [unmarked]
  | some header =>
    simp only [found] at category
    have here := (places header).mp found
    have marked : Marked (codes subject.val) ↔ header.breaking = true := by
      constructor
      · rintro ⟨type, scope, description, spells⟩
        exact (same_places spells here).1
      · intro mark
        obtain ⟨type, scope, description, spells, _⟩ := here
        rw [mark] at spells
        exact ⟨type, scope, description, spells⟩
    rw [category, marked]
    cases header.breaking <;> cases footer <;> simp [sectionOf]
    repeat' split
    all_goals simp

/-- A commit without a breaking change goes to the section of its type, in capital or in small letters. -/
theorem section_spec (subject : Slice Std.U8) (body : Slice BodyLine) (lines : List (Slice Std.U8))
    (same : lines.map body_line = body.val.map ok) (type : List Nat) (scope : Option (List Nat))
    (description : List Nat) (spells : Spells (codes subject.val) type scope false description)
    (quiet : ¬ BreakingFooter (texts lines)) :
    ∃ commit header, classify_commit subject body = ok commit ∧ commit.header = some header ∧
      Places (codes subject.val) header ∧ commit.category = sectionOf (type.map folded) false := by
  obtain ⟨footer, commit, footer_iff, run, places, category⟩ := commit_eq subject body lines same
  obtain ⟨header, here⟩ := places_of spells
  have found := (places header).mpr here
  obtain ⟨mark, word⟩ := same_places spells here
  have no_footer : footer = false := by
    cases footer
    · rfl
    · exact absurd (footer_iff.mp rfl) quiet
  simp only [found, word, mark, no_footer, Bool.or_self] at category
  exact ⟨commit, header, run, found, here, category⟩

/-- A subject that spells no header has no parts, and its commit goes to the other changes unless a footer
names a breaking change. -/
theorem no_header_spec (subject : Slice Std.U8) (body : Slice BodyLine) (lines : List (Slice Std.U8))
    (same : lines.map body_line = body.val.map ok)
    (none_ : ∀ type scope breaking description, ¬ Spells (codes subject.val) type scope breaking description) :
    ∃ commit, classify_commit subject body = ok commit ∧ commit.header = none ∧
      (¬ BreakingFooter (texts lines) → commit.category = .Other) := by
  obtain ⟨footer, commit, footer_iff, run, places, category⟩ := commit_eq subject body lines same
  have missing : commit.header = none := by
    cases found : commit.header with
    | none => rfl
    | some header =>
      obtain ⟨type, scope, description, spells, _⟩ := (places header).mp found
      exact absurd spells (none_ _ _ _ _)
  refine ⟨commit, run, missing, fun quiet => ?_⟩
  simp only [missing] at category
  rw [category]
  cases footer
  · rfl
  · exact absurd (footer_iff.mp rfl) quiet

/-- A paragraph above the last one never marks a breaking change, whatever it quotes. -/
theorem quoted_paragraph (lines last : List (List Nat)) (is_last : LastParagraph BlankLine lines last)
    (quiet : ∀ line ∈ last, ¬ BreakingLine line) : ¬ BreakingFooter lines := by
  rintro ⟨first, rest, para, _, line, mem, breaking⟩
  rw [last_paragraph_unique para is_last] at mem
  exact quiet line mem breaking

/-- A last paragraph that starts with prose never marks one either. -/
theorem prose_paragraph (lines : List (List Nat)) (first : List Nat) (rest : List (List Nat))
    (is_last : LastParagraph BlankLine lines (first :: rest)) (prose : ¬ FooterLine first) :
    ¬ BreakingFooter lines := by
  rintro ⟨_, _, para, footer, _⟩
  have := last_paragraph_unique para is_last
  rw [(List.cons.inj this).1] at footer
  exact prose footer

/-! ## Distances -/

/-- A way of `length` parent links leads from commit 0 to `commit`. -/
inductive Way (links : List ParentLink) : Nat → Nat → Prop
  | start : Way links 0 0
  | step {commit length : Nat} {link : ParentLink} : Way links commit length → link ∈ links →
      link.child.val = commit → Way links link.parent.val (length + 1)

/-- The order of `git rev-list --topo-order`: a commit comes before its parents, and the links are listed
by child. -/
def Topological : List ParentLink → Prop
  | [] => True
  | link :: rest => link.child.val < link.parent.val ∧
      (∀ later ∈ rest, link.child.val ≤ later.child.val) ∧ Topological rest

/-- `depth` is the length of a shortest way to `commit`, and `none` stands for no way. -/
def Shortest (links : List ParentLink) (commit : Nat) : Option Std.Usize → Prop
  | none => ∀ length, ¬ Way links commit length
  | some depth => Way links commit depth.val ∧ ∀ length, Way links commit length → depth.val ≤ length

private theorem way_grows {links more : List ParentLink} {commit length : Nat}
    (way : Way links commit length) : Way (links ++ more) commit length := by
  induction way with
  | start => exact .start
  | step _ mem eq ih => exact .step ih (List.mem_append_left _ mem) eq

/-- A new last link only makes ways to its parent. -/
private theorem way_new {links : List ParentLink} {link : ParentLink} {commit length : Nat}
    (down : link.child.val < link.parent.val) (last : ∀ earlier ∈ links, earlier.child.val ≤ link.child.val)
    (way : Way (links ++ [link]) commit length) :
    Way links commit length ∨
      (commit = link.parent.val ∧ ∃ before, length = before + 1 ∧ Way links link.child.val before) := by
  induction way with
  | start => exact .inl .start
  | @step commit length used _ mem eq ih =>
    rcases ih with way | ⟨at_, _⟩
    · rcases List.mem_append.mp mem with old | new
      · exact .inl (.step way old eq)
      · have same : used = link := by simpa using new
        subst same
        exact .inr ⟨rfl, length, rfl, by rw [eq]; exact way⟩
    · -- No link leaves the parent: every child is at most the child of the new link.
      exfalso
      have small : used.child.val ≤ link.child.val := by
        rcases List.mem_append.mp mem with old | new
        · exact last used old
        · have same : used = link := by simpa using new
          rw [same]
      rw [eq, at_] at small
      exact Nat.not_lt_of_le small down

private theorem topological_split {before : List ParentLink} {link : ParentLink} {after : List ParentLink}
    (order : Topological (before ++ link :: after)) :
    link.child.val < link.parent.val ∧ ∀ earlier ∈ before, earlier.child.val ≤ link.child.val := by
  induction before with
  | nil => exact ⟨order.1, by simp⟩
  | cons head tail ih =>
    obtain ⟨_, low, rest⟩ := order
    refine ⟨(ih rest).1, ?_⟩
    intro earlier mem
    rcases List.mem_cons.mp mem with rfl | mem
    · exact low link (by simp)
    · exact (ih rest).2 earlier mem

private theorem shorter_eq (known child : Option Std.Usize)
    (room : ∀ depth, child = some depth → depth.val + 1 ≤ Usize.max) :
    ∃ depth, shorter known child = ok depth ∧
      match (known, child) with
      | (known, none) => depth = known
      | (none, some child) => ∃ made, depth = some made ∧ made.val = child.val + 1
      | (some known, some child) => ∃ made, depth = some made ∧
          made.val = if known.val ≤ child.val then known.val else child.val + 1 := by
  rcases child with _ | child
  · exact ⟨known, by cases known <;> rfl, by cases known <;> rfl⟩
  obtain ⟨made, add, value⟩ := returns (UScalar.add_spec (x := child) (y := 1#usize)
    (by have := room child rfl; scalar_tac))
  have value : made.val = child.val + 1 := by simpa using value
  rcases known with _ | known
  · exact ⟨some made, by simp only [shorter, add, bind_ok], made, rfl, value⟩
  · by_cases near : known.val ≤ child.val
    · exact ⟨some known, by simp only [shorter, UScalar.le_equiv, near, ↓reduceIte], known, rfl,
        by simp only [near, ↓reduceIte]⟩
    · exact ⟨some made, by simp only [shorter, UScalar.le_equiv, near, ↓reduceIte, add, bind_ok], made, rfl,
        by rw [ite_eq_right near]; exact value⟩

private theorem write {α : Type} (table : Slice α) (index : Std.Usize) (value : α)
    (inside : index.val < table.val.length) : ∃ made, Slice.update table index value = ok made ∧
      made.val = table.val.set index.val value :=
  ⟨table.setAtNat index.val value, by simp [Slice.update, List.getElem?_eq_getElem inside, Slice.setAtNat],
    by unfold Slice.setAtNat; simp⟩

/-- The table after the first `bound` links: every depth is a shortest one, and at most `bound`. -/
private def Measured (depths : List (Option Std.Usize)) (links : List ParentLink) (bound : Nat) : Prop :=
  ∀ commit depth, depths[commit]? = some depth → Shortest (links.take bound) commit depth ∧
    ∀ value, depth = some value → value.val ≤ bound

private theorem measure_loop_eq (depths : Slice (Option Std.Usize)) (links : Slice ParentLink)
    (index : Std.Usize) (bound : index.val ≤ links.val.length) (order : Topological links.val)
    (inside : ∀ link ∈ links.val, link.child.val < depths.val.length ∧ link.parent.val < depths.val.length)
    (before : Measured depths.val links.val index.val) :
    ∃ made, measure_depths_loop depths links index = ok made ∧ made.val.length = depths.val.length ∧
      Measured made.val links.val links.val.length := by
  rw [measure_depths_loop]
  simp only [below]
  by_cases more : index.val < links.val.length
  swap
  · have done : index.val = links.val.length := Nat.le_antisymm bound (Nat.le_of_not_lt more)
    exact ⟨depths, by simp only [more, ↓reduceIte], rfl, by rw [← done]; exact before⟩
  obtain ⟨after, bump, after_value⟩ := next_index index more links.property
  generalize here : links.val[index.val] = link
  have mem : link ∈ links.val := by rw [← here]; exact List.getElem_mem more
  obtain ⟨child_in, parent_in⟩ := inside link mem
  have taken : links.val.take (index.val + 1) = links.val.take index.val ++ [link] := by
    rw [List.take_succ_eq_append_getElem more, here]
  have cut : links.val = links.val.take index.val ++ link :: links.val.drop (index.val + 1) := by
    rw [← here, ← List.drop_eq_getElem_cons more, List.take_append_drop]
  obtain ⟨down, last⟩ := topological_split (cut ▸ order)
  have child_known := before link.child.val _ (List.getElem?_eq_getElem child_in)
  have parent_known := before link.parent.val _ (List.getElem?_eq_getElem parent_in)
  obtain ⟨depth, chosen, value⟩ := shorter_eq depths.val[link.parent.val] depths.val[link.child.val] (by
    intro d h
    exact Nat.le_trans (Nat.succ_le_succ (child_known.2 d h)) (Nat.le_trans more links.property))
  obtain ⟨next, written, next_value⟩ := write depths link.parent depth parent_in
  have after_ : Measured next.val links.val after.val := by
    rw [after_value]
    intro commit found at_
    rw [taken]
    by_cases other : commit = link.parent.val
    swap
    · have old : depths.val[commit]? = some found := by
        rwa [next_value, List.getElem?_set_ne (Ne.symm other)] at at_
      obtain ⟨short, small⟩ := before commit found old
      refine ⟨?_, fun v h => Nat.le_succ_of_le (small v h)⟩
      have same : ∀ length, Way (links.val.take index.val ++ [link]) commit length →
          Way (links.val.take index.val) commit length := by
        intro length way
        rcases way_new down last way with old | ⟨eq, _⟩
        · exact old
        · exact absurd eq other
      cases found with
      | none => exact fun length way => short length (same length way)
      | some d => exact ⟨way_grows short.1, fun length way => short.2 length (same length way)⟩
    · subst other
      have new : found = depth := by
        rw [next_value, List.getElem?_set_self parent_in] at at_
        exact (Option.some.inj at_).symm
      subst new
      have cases_ := fun length (way : Way (links.val.take index.val ++ [link]) link.parent.val length) =>
        way_new down last way
      have through : ∀ d, Way (links.val.take index.val) link.child.val d →
          Way (links.val.take index.val ++ [link]) link.parent.val (d + 1) :=
        fun d way => .step (way_grows way) (by simp) rfl
      obtain ⟨child_short, child_small⟩ := child_known
      obtain ⟨parent_short, parent_small⟩ := parent_known
      generalize depths.val[link.child.val] = child at *
      generalize depths.val[link.parent.val] = parent at *
      rcases child with _ | child
      · have same : found = parent := by cases parent <;> exact value
        subst same
        have same : ∀ length, Way (links.val.take index.val ++ [link]) link.parent.val length →
            Way (links.val.take index.val) link.parent.val length := by
          intro length way
          rcases cases_ length way with old | ⟨_, d, _, child_way⟩
          · exact old
          · exact absurd child_way (child_short d)
        refine ⟨?_, fun v h => Nat.le_succ_of_le (parent_small v h)⟩
        cases found with
        | none => exact fun length way => parent_short length (same length way)
        | some d => exact ⟨way_grows parent_short.1, fun length way => parent_short.2 length (same length way)⟩
      have child_small := child_small child rfl
      rcases parent with _ | parent
      · obtain ⟨made, rfl, made_value⟩ := value
        refine ⟨⟨made_value ▸ through _ child_short.1, ?_⟩, ?_⟩
        · intro length way
          rcases cases_ length way with old | ⟨_, d, rfl, child_way⟩
          · exact absurd old (parent_short length)
          · rw [made_value]; exact Nat.succ_le_succ (child_short.2 d child_way)
        · intro v h; cases h; rw [made_value]; exact Nat.succ_le_succ child_small
      · obtain ⟨made, rfl, made_value⟩ := value
        have parent_small := parent_small parent rfl
        by_cases near : parent.val ≤ child.val
        · rw [ite_eq_left near] at made_value
          refine ⟨⟨made_value ▸ way_grows parent_short.1, ?_⟩, ?_⟩
          · intro length way
            rw [made_value]
            rcases cases_ length way with old | ⟨_, d, rfl, child_way⟩
            · exact parent_short.2 length old
            · exact Nat.le_succ_of_le (Nat.le_trans near (child_short.2 d child_way))
          · intro v h; cases h; rw [made_value]; exact Nat.le_succ_of_le parent_small
        · rw [ite_eq_right near] at made_value
          refine ⟨⟨made_value ▸ through _ child_short.1, ?_⟩, ?_⟩
          · intro length way
            rw [made_value]
            rcases cases_ length way with old | ⟨_, d, rfl, child_way⟩
            · exact Nat.le_trans (Nat.lt_of_not_le near) (parent_short.2 length old)
            · exact Nat.succ_le_succ (child_short.2 d child_way)
          · intro v h; cases h; rw [made_value]; exact Nat.succ_le_succ child_small
  have same_length : next.val.length = depths.val.length := by simp [next_value]
  obtain ⟨made, loop, length, result⟩ := measure_loop_eq next links after
    (by rw [after_value]; exact more) order (by rw [same_length]; exact inside) after_
  refine ⟨made, ?_, by rw [length, same_length], result⟩
  simp only [more, ↓reduceIte, read _ _ more, here, bind_ok, child_in, parent_in,
    read _ _ child_in, read _ _ parent_in, chosen, written, bump, loop]
termination_by links.val.length - index.val
decreasing_by rw [after_value]; exact Nat.sub_succ_lt_self _ _ more

/-- For every history in topological order, the table has the length of a shortest way of parent links
from the released commit to each commit, and `none` for a commit that no way leads to. -/
theorem depths_spec (depths : Slice (Option Std.Usize)) (links : Slice ParentLink)
    (empty : ∀ depth ∈ depths.val, depth = none) (order : Topological links.val)
    (inside : ∀ link ∈ links.val, link.child.val < depths.val.length ∧ link.parent.val < depths.val.length) :
    ∃ made, measure_depths depths links = ok made ∧ made.val.length = depths.val.length ∧
      ∀ commit depth, made.val[commit]? = some depth → Shortest links.val commit depth := by
  by_cases none_ : depths.val.length = 0
  · have is_empty : (Slice.len depths = 0#usize) = True := by simp [UScalar.eq_equiv, Slice.len, none_]
    refine ⟨depths, by simp only [measure_depths, is_empty, ↓reduceIte], rfl, ?_⟩
    intro commit depth h
    rw [List.length_eq_zero_iff.mp none_] at h; simp at h
  have filled : 0 < depths.val.length := Nat.pos_of_ne_zero none_
  have some_ : (Slice.len depths = 0#usize) = False := by simpa [UScalar.eq_equiv, Slice.len] using none_
  obtain ⟨first, written, first_value⟩ := write depths 0#usize (some 0#usize) filled
  have first_value : first.val = depths.val.set 0 (some 0#usize) := first_value
  have same_length : first.val.length = depths.val.length := by simp [first_value]
  have start_only : ∀ commit length, Way [] commit length → commit = 0 ∧ length = 0 := by
    intro commit length way
    cases way with
    | start => exact ⟨rfl, rfl⟩
    | step _ mem _ => simp at mem
  obtain ⟨made, loop, length, result⟩ := measure_loop_eq first links
    0#usize (Nat.zero_le _) order (by rw [same_length]; exact inside) (by
      intro commit depth h
      rcases commit with _ | commit
      · have : depth = some 0#usize := by simpa [first_value, filled] using h.symm
        subst this
        exact ⟨⟨.start, fun _ _ => Nat.zero_le _⟩, fun v h => by cases h; exact Nat.le_refl _⟩
      · have old : depth ∈ depths.val := List.mem_of_getElem? (by simpa [first_value] using h)
        have := empty depth old
        subst this
        exact ⟨fun length way => (by have := (start_only _ _ (by simpa using way)).1; cases this),
          fun v h => by cases h⟩)
  refine ⟨made, by simp only [measure_depths, some_, ↓reduceIte, written, bind_ok, loop],
    by rw [length, same_length], ?_⟩
  intro commit depth h
  have := (result commit depth h).1
  rwa [List.take_length] at this

end workflows_domain.ReleaseTags
