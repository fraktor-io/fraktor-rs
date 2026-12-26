-- SPDX-License-Identifier: Apache-2.0
import SpecKind.Funs

/-
`// spec-version:` of a Quint spec (#3000, docs/design/spec-kind.md section 9): the parser and the
gate of `xtask qnt-spec-lint` over the extraction of `tools/xtask/spec-kind-domain`.

The statements translate `tools/xtask/specs/boundary/qnt_spec_lint_version_boundary.qnt`, which
`tools/xtask/tests/qnt_spec_lint_version_mbt.rs` replays. Its sources are the grammar of a version
core in Semantic Versioning 2.0.0, items 2 and 9 to 11 (three dot-separated numerals without leading
zeros, here without the optional suffixes), and the approved policy of issue #3000. `IsSemVer` says
nothing of cursors or bytes read so far.

| Definition of the `.qnt` | Here |
|---|---|
| `isCore`, `Component` | `IsSemVer`, `IsNumeral`: over every byte string, where the model has 20 texts |
| `isLine(c, 0, 2)`, `isOlder` | `IsStrict`, `IsLegacy` |
| `contractHolds`, `gateOf` | `strict_iff`, `stale_row_iff`, `legacy_iff`, `unlisted_legacy_iff` |
| `passesByTheTable` | `new_spec_passes_only_strict`, `no_row_excuses`, `broken_header_fails` |
| `isPureMove`, `verdictOf`, `contractHolds` | `IsPureMove`, `legacy_row_iff` |

| Theorem | Statement |
|---|---|
| `parse_version_iff` | for every byte string and version, the parser gives the version exactly when the string is its numeral form |
| `parse_version_total` | the parser gives an answer for every byte string: no overflow, no index out of range |
| `strict_iff`, `legacy_iff` | which specs pass, over every header and both states of the ratchet |
| `stale_row_iff`, `unlisted_legacy_iff` | which specs fail for their row alone: one too many, or none |
| `new_spec_passes_only_strict` | a spec without a row passes only as `0.2.x` |
| `no_row_excuses`, `broken_header_fails` | an unknown version, a malformed and a duplicate one fail with and without a row |
| `legacy_row_iff` | which rows of the ratchet may stand, the row of a moved spec included |
-/
open Aeneas Aeneas.Std Result

namespace spec_kind_domain

open version.cursor version.semver version.version_header version.version_class version.version_gate

/-! ## The grammar: `isCore` of the `.qnt` -/

def IsDigit (byte : Std.U8) : Prop := 48 ≤ byte.val ∧ byte.val ≤ 57

/-- The number that decimal digits write, the most significant first. -/
def decimalValue (digits : List Std.U8) : Nat :=
  digits.foldl (fun n digit => 10 * n + (digit.val - 48)) 0

/-- `digits` is the decimal numeral of `n`: not empty, digits only, no leading zero. -/
structure IsNumeral (digits : List Std.U8) (n : Nat) : Prop where
  nonempty : digits ≠ []
  decimal : ∀ digit ∈ digits, IsDigit digit
  no_leading_zero : ∀ first rest, digits = first :: rest → first.val = 48 → rest = []
  value : decimalValue digits = n

/-- `text` is `<major>.<minor>.<patch>` and nothing else. -/
def IsSemVer (text : List Std.U8) (v : SpecVersion) : Prop :=
  ∃ major minor patch, text = major ++ 46#u8 :: (minor ++ 46#u8 :: patch) ∧
    IsNumeral major v.major.val ∧ IsNumeral minor v.minor.val ∧ IsNumeral patch v.patch.val

/-! ## Numerals, one digit at a time -/

theorem decimalValue_snoc (digits : List Std.U8) (digit : Std.U8) :
    decimalValue (digits ++ [digit]) = 10 * decimalValue digits + (digit.val - 48) := by
  simp [decimalValue, List.foldl_append]

theorem foldl_digits_ge (digits : List Std.U8) :
    ∀ n : Nat, n ≤ digits.foldl (fun n digit => 10 * n + (digit.val - 48)) n := by
  induction digits with
  | nil => intro n; exact Nat.le_refl n
  | cons digit rest ih =>
    intro n
    simp only [List.foldl_cons]
    exact Nat.le_trans (by scalar_tac) (ih (10 * n + (digit.val - 48)))

/-- A numeral that does not begin with `0` is not zero. -/
theorem decimalValue_pos (first : Std.U8) (rest : List Std.U8) (hd : IsDigit first)
    (hz : first.val ≠ 48) : 0 < decimalValue (first :: rest) := by
  have h := foldl_digits_ge rest (10 * 0 + (first.val - 48))
  have hpos : 0 < 10 * 0 + (first.val - 48) := by
    unfold IsDigit at hd
    scalar_tac
  simpa [decimalValue] using Nat.lt_of_lt_of_le hpos h

theorem numeral_snoc (digits : List Std.U8) (digit : Std.U8) (m : Nat) :
    IsNumeral (digits ++ [digit]) m ↔
      IsDigit digit ∧
        ((digits = [] ∧ m = digit.val - 48) ∨
          ∃ n, IsNumeral digits n ∧ n ≠ 0 ∧ m = 10 * n + (digit.val - 48)) := by
  constructor
  · intro h
    have hdigit : IsDigit digit := h.decimal digit (by simp)
    refine ⟨hdigit, ?_⟩
    cases digits with
    | nil =>
      left
      refine ⟨rfl, ?_⟩
      have := h.value
      simp [decimalValue] at this
      exact this.symm
    | cons first rest =>
      right
      have hfirst : IsDigit first := h.decimal first (by simp)
      have hne : first.val ≠ 48 := by
        intro hz
        have := h.no_leading_zero first (rest ++ [digit]) (by simp) hz
        simp at this
      refine ⟨decimalValue (first :: rest), ⟨by simp, ?_, ?_, rfl⟩, ?_, ?_⟩
      · intro d hd
        exact h.decimal d (List.mem_append_left _ hd)
      · intro f r heq hz
        cases heq
        exact absurd hz hne
      · exact Nat.ne_of_gt (decimalValue_pos first rest hfirst hne)
      · rw [← h.value, decimalValue_snoc]
  · rintro ⟨hdigit, ⟨rfl, rfl⟩ | ⟨n, hn, hn0, rfl⟩⟩
    · refine ⟨by simp, ?_, ?_, by simp [decimalValue]⟩
      · intro d hd
        simp at hd
        exact hd ▸ hdigit
      · intro f r heq _
        simp at heq
        exact heq.2
    · refine ⟨by simp, ?_, ?_, by rw [decimalValue_snoc, hn.value]⟩
      · intro d hd
        rcases List.mem_append.mp hd with hd | hd
        · exact hn.decimal d hd
        · simp at hd
          exact hd ▸ hdigit
      · intro f r heq hz
        cases digits with
        | nil => exact absurd rfl hn.nonempty
        | cons first rest =>
          simp at heq
          have hrest := hn.no_leading_zero first rest rfl (heq.1 ▸ hz)
          subst hrest
          have hv := hn.value
          rw [heq.1] at hv
          simp [decimalValue, hz] at hv
          exact absurd hv hn0

theorem spec_ok_of {α : Type} {m : Result α} {p : α → Prop} (h : m ⦃ r => p r ⦄) :
    ∃ r, m = ok r ∧ p r := by
  cases hm : m with
  | ret r => exact ⟨r, rfl, by simpa [hm] using h⟩
  | _ => simp_all

/-! ## What a cursor stands for -/

/-- The component that is being read: nothing yet, or a whole numeral. -/
def Component (component : Option Std.U32) (digits : List Std.U8) : Prop :=
  match component with
  | none => digits = []
  | some n => IsNumeral digits n.val

def Reads (c : Cursor) (text : List Std.U8) : Prop :=
  match c with
  | .Major o => Component o text
  | .Minor major o => ∃ a b, text = a ++ 46#u8 :: b ∧ IsNumeral a major.val ∧ Component o b
  | .Patch major minor o => ∃ a b c, text = a ++ 46#u8 :: (b ++ 46#u8 :: c) ∧
      IsNumeral a major.val ∧ IsNumeral b minor.val ∧ Component o c

theorem max_sub (x : Std.U32) :
    ∃ i : Std.U32, (core.num.U32.MAX - x) = ok i ∧ i.val = 4294967295 - x.val := by
  have hmax : core.num.U32.MAX.val = 4294967295 := by rfl
  have h := UScalar.sub_spec (x := core.num.U32.MAX) (y := x) (by rw [hmax]; scalar_tac)
  obtain ⟨i, hi, hv⟩ := spec_ok_of h
  exact ⟨i, hi, by rw [hv.1, hmax]⟩

/-- Appending a digit to what was read gives a numeral of a `u32` exactly when the parser does. -/
theorem push_digit_spec (component : Option Std.U32) (digits : List Std.U8) (digit : Std.U8)
    (x : Std.U32) (hc : Component component digits) (hd : IsDigit digit)
    (hx : x.val = digit.val - 48) :
    ∃ r, version.push_digit component x = ok r ∧
      ∀ v : Std.U32, r = .Ok v ↔ IsNumeral (digits ++ [digit]) v.val := by
  have hx9 : x.val ≤ 9 := by unfold IsDigit at hd; scalar_tac
  cases component with
  | none =>
    refine ⟨.Ok x, rfl, fun v => ?_⟩
    have hnil : digits = [] := hc
    subst hnil
    rw [numeral_snoc]
    constructor
    · intro h
      cases h
      exact ⟨hd, Or.inl ⟨rfl, hx⟩⟩
    · rintro ⟨_, ⟨_, hv⟩ | ⟨n, hn, _, _⟩⟩
      · have : x = v := by scalar_tac
        rw [this]
      · exact absurd rfl hn.nonempty
  | some value =>
    have hn : IsNumeral digits value.val := hc
    have hiff : ∀ v : Std.U32, IsNumeral (digits ++ [digit]) v.val ↔
        value.val ≠ 0 ∧ v.val = 10 * value.val + x.val := by
      intro v
      rw [numeral_snoc]
      constructor
      · rintro ⟨_, ⟨hnil, _⟩ | ⟨n, hn', hn0, hv⟩⟩
        · exact absurd hnil hn.nonempty
        · have : n = value.val := hn'.value.symm.trans hn.value
          subst this
          exact ⟨hn0, by rw [hx]; exact hv⟩
      · rintro ⟨h0, hv⟩
        exact ⟨hd, Or.inr ⟨value.val, hn, h0, by rw [hx] at hv; exact hv⟩⟩
    by_cases h0 : value = 0#u32
    · subst h0
      refine ⟨.Err .LeadingZero, by unfold version.push_digit; rfl, fun v => ?_⟩
      rw [hiff v]
      simp
    · have h0' : value.val ≠ 0 := by
        intro h
        exact h0 (by scalar_tac)
      have hprog : version.push_digit (some value) x ⦃ r =>
          ∀ v : Std.U32, r = .Ok v ↔ IsNumeral (digits ++ [digit]) v.val ⦄ := by
        unfold version.push_digit
        split
        · contradiction
        · rename_i value' hsome
          cases hsome
          split
          · exact absurd rfl h0
          · obtain ⟨i, hieq, hi⟩ := max_sub x
            simp only [hieq, bind_ok]
            step as ⟨ i1, hi1 ⟩
            split
            · rename_i hgt
              simp only [WP.spec_ok]
              intro v
              rw [hiff v]
              constructor
              · intro h; cases h
              · rintro ⟨_, hv⟩
                exfalso
                scalar_tac
            · rename_i hgt
              step as ⟨ i2, hi2 ⟩
              step as ⟨ i3, hi3 ⟩
              intro v
              rw [hiff v]
              constructor
              · intro h
                cases h
                exact ⟨h0', by scalar_tac⟩
              · rintro ⟨_, hv⟩
                have : i3 = v := by scalar_tac
                rw [this]
      exact spec_ok_of hprog

/-- A numeral of a `u32` comes from one push onto what stands before its last digit. -/
theorem component_snoc (digits : List Std.U8) (digit : Std.U8) (x v : Std.U32)
    (hx : x.val = digit.val - 48) (h : IsNumeral (digits ++ [digit]) v.val) :
    ∃ o, Component o digits ∧ version.push_digit o x = ok (.Ok v) := by
  have hd := h.decimal digit (by simp)
  have ho : ∃ o, Component o digits := by
    obtain ⟨_, ⟨hnil, _⟩ | ⟨n, hn, _, hv⟩⟩ := (numeral_snoc digits digit v.val).mp h
    · exact ⟨none, hnil⟩
    · have hle : n ≤ Std.U32.max := by scalar_tac
      refine ⟨some (Std.U32.ofNat n (by scalar_tac)), ?_⟩
      simpa [Component] using hn
  obtain ⟨o, ho⟩ := ho
  obtain ⟨r, hr, hiff⟩ := push_digit_spec o digits digit x ho hd hx
  exact ⟨o, ho, by rw [hr, (hiff v).mpr h]⟩

/-! ## One step of the parser -/

theorem step_dot (c : Cursor) : version.step c 46#u8 = version.dot_step c := by
  simp [version.step, version.DOT]

theorem dot_no_digit : ¬ IsDigit 46#u8 := by
  simp [IsDigit]

theorem step_digit (byte : Std.U8) (hd : IsDigit byte) :
    ∃ x : Std.U32, x.val = byte.val - 48 ∧ ∀ c, version.step c byte = version.digit_step c x := by
  have hd' := hd
  unfold IsDigit at hd'
  have hsub : (byte - 48#u8 : Result Std.U8) ⦃ z => z.val = byte.val - 48 ⦄ := by
    step as ⟨ z, hz ⟩
    scalar_tac
  obtain ⟨z, hz, hzv⟩ := spec_ok_of hsub
  refine ⟨UScalar.cast .U32 z, by simp; scalar_tac, fun c => ?_⟩
  have hdot : ¬ byte = 46#u8 := by
    intro h
    exact dot_no_digit (h ▸ hd)
  have hge : byte ≥ 48#u8 := by scalar_tac
  have hle : byte ≤ 57#u8 := by scalar_tac
  simp [version.step, version.DOT, version.ZERO, version.NINE, hdot, hge, hle, hz, lift]

theorem step_other (c : Cursor) (byte : Std.U8) (hd : ¬ IsDigit byte) (hdot : byte ≠ 46#u8) :
    version.step c byte = ok (.Err .UnexpectedByte) := by
  unfold version.step
  simp only [version.DOT, version.ZERO, version.NINE, hdot, ↓reduceIte]
  split
  · split
    · exact absurd (by unfold IsDigit; scalar_tac) hd
    · rfl
  · rfl

theorem snoc_eq_append_cons (text a b : List Std.U8) (byte sep : Std.U8) :
    text ++ [byte] = a ++ sep :: b ↔
      (b = [] ∧ text = a ∧ byte = sep) ∨ ∃ b', b = b' ++ [byte] ∧ text = a ++ sep :: b' := by
  rcases List.eq_nil_or_concat b with rfl | ⟨b', last, rfl⟩
  · constructor
    · intro h
      have := List.append_inj' h rfl
      simp at this
      exact Or.inl ⟨rfl, this⟩
    · rintro (⟨_, rfl, rfl⟩ | ⟨b', hb, _⟩)
      · rfl
      · simp at hb
  · constructor
    · intro h
      have h' : text ++ [byte] = (a ++ sep :: b') ++ [last] := by simpa using h
      have := List.append_inj' h' rfl
      simp at this
      exact Or.inr ⟨b', by simp [this.2], this.1⟩
    · rintro (⟨hb, _⟩ | ⟨b'', hb, rfl⟩)
      · simp at hb
      · simp at hb
        simp [hb.1, hb.2]

/-- From a cursor that stands for a text, one step gives an answer, and the cursor it gives stands
for the text with the byte. -/
theorem step_sound (c : Cursor) (text : List Std.U8) (byte : Std.U8) (hc : Reads c text) :
    ∃ r, version.step c byte = ok r ∧ ∀ c', r = .Ok c' → Reads c' (text ++ [byte]) := by
  by_cases hd : IsDigit byte
  · obtain ⟨x, hx, hstep⟩ := step_digit byte hd
    rw [hstep c]
    cases c with
    | Major o =>
      obtain ⟨r, hr, hiff⟩ := push_digit_spec o text byte x hc hd hx
      cases r with
      | Ok v =>
        refine ⟨_, by simp [version.digit_step, hr]; rfl, fun c' h => ?_⟩
        cases h
        exact (hiff v).mp rfl
      | Err e => exact ⟨.Err e, by simp [version.digit_step, hr], fun c' h => by cases h⟩
    | Minor major o =>
      obtain ⟨a, b, rfl, ha, hb⟩ := hc
      obtain ⟨r, hr, hiff⟩ := push_digit_spec o b byte x hb hd hx
      cases r with
      | Ok v =>
        refine ⟨_, by simp [version.digit_step, hr]; rfl, fun c' h => ?_⟩
        cases h
        exact ⟨a, b ++ [byte], by simp, ha, (hiff v).mp rfl⟩
      | Err e => exact ⟨.Err e, by simp [version.digit_step, hr], fun c' h => by cases h⟩
    | Patch major minor o =>
      obtain ⟨a, b, p, rfl, ha, hb, hp⟩ := hc
      obtain ⟨r, hr, hiff⟩ := push_digit_spec o p byte x hp hd hx
      cases r with
      | Ok v =>
        refine ⟨_, by simp [version.digit_step, hr]; rfl, fun c' h => ?_⟩
        cases h
        exact ⟨a, b, p ++ [byte], by simp, ha, hb, (hiff v).mp rfl⟩
      | Err e => exact ⟨.Err e, by simp [version.digit_step, hr], fun c' h => by cases h⟩
  · by_cases hdot : byte = 46#u8
    · subst hdot
      rw [step_dot]
      cases c with
      | Major o =>
        cases o with
        | none => exact ⟨_, rfl, fun c' h => by cases h⟩
        | some major =>
          refine ⟨_, rfl, fun c' h => ?_⟩
          cases h
          exact ⟨text, [], by simp, hc, rfl⟩
      | Minor major o =>
        cases o with
        | none => exact ⟨_, rfl, fun c' h => by cases h⟩
        | some minor =>
          obtain ⟨a, b, rfl, ha, hb⟩ := hc
          refine ⟨_, rfl, fun c' h => ?_⟩
          cases h
          exact ⟨a, b, [], by simp, ha, hb, rfl⟩
      | Patch major minor o => cases o <;> exact ⟨_, rfl, fun c' h => by cases h⟩
    · exact ⟨_, step_other c byte hd hdot, fun c' h => by cases h⟩

/-- A cursor that stands for a text with a last byte comes from one step. -/
theorem step_complete (c' : Cursor) (text : List Std.U8) (byte : Std.U8)
    (h : Reads c' (text ++ [byte])) :
    ∃ c, Reads c text ∧ version.step c byte = ok (.Ok c') := by
  cases c' with
  | Major o =>
    cases o with
    | none => simp [Reads, Component] at h
    | some v =>
      have hn : IsNumeral (text ++ [byte]) v.val := h
      obtain ⟨x, hx, hstep⟩ := step_digit byte (hn.decimal byte (by simp))
      obtain ⟨o, ho, hpush⟩ := component_snoc text byte x v hx hn
      exact ⟨.Major o, ho, by rw [hstep]; simp [version.digit_step, hpush]⟩
  | Minor major o =>
    obtain ⟨a, b, heq, ha, hb⟩ := h
    rcases (snoc_eq_append_cons text a b byte 46#u8).mp heq with ⟨rfl, rfl, rfl⟩ | ⟨b', rfl, rfl⟩
    · cases o with
      | none => exact ⟨.Major (some major), ha, by rw [step_dot]; rfl⟩
      | some v => exact absurd rfl (IsNumeral.nonempty hb)
    · cases o with
      | none => simp [Component] at hb
      | some v =>
        have hn : IsNumeral (b' ++ [byte]) v.val := hb
        obtain ⟨x, hx, hstep⟩ := step_digit byte (hn.decimal byte (by simp))
        obtain ⟨o, ho, hpush⟩ := component_snoc b' byte x v hx hn
        exact ⟨.Minor major o, ⟨a, b', rfl, ha, ho⟩, by rw [hstep]; simp [version.digit_step, hpush]⟩
  | Patch major minor o =>
    obtain ⟨a, b, p, heq, ha, hb, hp⟩ := h
    have heq' : text ++ [byte] = (a ++ 46#u8 :: b) ++ 46#u8 :: p := by simpa using heq
    rcases (snoc_eq_append_cons text (a ++ 46#u8 :: b) p byte 46#u8).mp heq' with
      ⟨rfl, rfl, rfl⟩ | ⟨p', rfl, rfl⟩
    · cases o with
      | none => exact ⟨.Minor major (some minor), ⟨a, b, rfl, ha, hb⟩, by rw [step_dot]; rfl⟩
      | some v => exact absurd rfl (IsNumeral.nonempty hp)
    · cases o with
      | none => simp [Component] at hp
      | some v =>
        have hn : IsNumeral (p' ++ [byte]) v.val := hp
        obtain ⟨x, hx, hstep⟩ := step_digit byte (hn.decimal byte (by simp))
        obtain ⟨o, ho, hpush⟩ := component_snoc p' byte x v hx hn
        exact ⟨.Patch major minor o, ⟨a, b, p', by simp, ha, hb, ho⟩,
          by rw [hstep]; simp [version.digit_step, hpush]⟩

theorem reads_nil (c : Cursor) (h : Reads c []) : c = .Major none := by
  cases c with
  | Major o =>
    cases o with
    | none => rfl
    | some v => exact absurd rfl (IsNumeral.nonempty h)
  | Minor major o => obtain ⟨a, b, heq, _⟩ := h; simp at heq
  | Patch major minor o => obtain ⟨a, b, p, heq, _⟩ := h; simp at heq

/-- A text has at most one cursor. -/
theorem reads_unique (text : List Std.U8) : ∀ c c', Reads c text → Reads c' text → c = c' := by
  induction text using List.reverseRecOn with
  | nil => intro c c' h h'; rw [reads_nil c h, reads_nil c' h']
  | append_singleton text byte ih =>
    intro c c' h h'
    obtain ⟨c₀, h₀, hs⟩ := step_complete c text byte h
    obtain ⟨c₁, h₁, hs'⟩ := step_complete c' text byte h'
    rw [ih c₀ c₁ h₀ h₁, hs'] at hs
    simpa using hs.symm

/-- Every beginning of a text that has a cursor has one. -/
theorem reads_prefix (rest : List Std.U8) :
    ∀ text c, Reads c (text ++ rest) → ∃ c₀, Reads c₀ text := by
  induction rest using List.reverseRecOn with
  | nil => intro text c h; exact ⟨c, by simpa using h⟩
  | append_singleton rest byte ih =>
    intro text c h
    obtain ⟨c₀, h₀, _⟩ := step_complete c (text ++ rest) byte (by simpa using h)
    exact ih text c₀ h₀

/-! ## The whole parser -/

theorem semver_reads (text : List Std.U8) (v : SpecVersion) :
    IsSemVer text v ↔ Reads (.Patch v.major v.minor (some v.patch)) text := by
  rfl

theorem finish_spec (c : Cursor) (text : List Std.U8) (hc : Reads c text) :
    ∃ r, version.finish c = ok r ∧ ∀ v, r = .Ok v ↔ IsSemVer text v := by
  have hno : ∀ v, IsSemVer text v → c = .Patch v.major v.minor (some v.patch) := by
    intro v hv
    exact reads_unique text c _ hc ((semver_reads text v).mp hv)
  cases c with
  | Major o =>
    cases o <;> exact ⟨_, rfl, fun v => ⟨fun h => (by cases h), fun h => (by cases hno v h)⟩⟩
  | Minor major o =>
    cases o <;> exact ⟨_, rfl, fun v => ⟨fun h => (by cases h), fun h => (by cases hno v h)⟩⟩
  | Patch major minor o =>
    cases o with
    | none => exact ⟨_, rfl, fun v => ⟨fun h => (by cases h), fun h => (by cases hno v h)⟩⟩
    | some patch =>
      refine ⟨_, rfl, fun v => ⟨fun h => ?_, fun h => ?_⟩⟩
      · cases h
        exact hc
      · cases hno v h
        rfl

theorem parse_loop_spec (text : Slice Std.U8) :
    ∀ (k : Nat) (c : Cursor) (i : Std.Usize), i.val + k = text.val.length →
      Reads c (text.val.take i.val) →
      ∃ r, version.parse_version_loop text c i = ok r ∧ ∀ v, r = .Ok v ↔ IsSemVer text.val v := by
  intro k
  induction k with
  | zero =>
    intro c i hi hc
    rw [version.parse_version_loop]
    have hnot : ¬ (i < Slice.len text) := by scalar_tac
    rw [List.take_of_length_le (by scalar_tac)] at hc
    simp only [hnot, ↓reduceIte]
    exact finish_spec c text.val hc
  | succ k ih =>
    intro c i hi hc
    rw [version.parse_version_loop]
    have hlt : i < Slice.len text := by scalar_tac
    have hlt_nat : i.val < text.val.length := by scalar_tac
    have hidx : Slice.index_usize text i = ok (text.val[i.val]'hlt_nat) := by
      simp [Slice.index_usize, hlt_nat]
    have htake : text.val.take (i.val + 1) = text.val.take i.val ++ [text.val[i.val]'hlt_nat] := by
      simp
    simp only [hlt, ↓reduceIte, hidx, bind_ok]
    obtain ⟨r, hr, hsound⟩ := step_sound c _ (text.val[i.val]'hlt_nat) hc
    cases r with
    | Ok next =>
      have hadd : (i + 1#usize : Result Std.Usize) ⦃ j => j.val = i.val + 1 ⦄ := by
        step as ⟨ j, hj ⟩
        scalar_tac
      obtain ⟨j, hj, hjv⟩ := spec_ok_of hadd
      simp only [hr, hj, bind_ok]
      exact ih next j (by scalar_tac) (by rw [hjv, htake]; exact hsound next rfl)
    | Err e =>
      simp only [hr, bind_ok]
      refine ⟨_, rfl, fun v => ⟨fun h => (by cases h), fun h => ?_⟩⟩
      exfalso
      have hreads := (semver_reads text.val v).mp h
      rw [← List.take_append_drop (i.val + 1) text.val] at hreads
      obtain ⟨c₁, h₁⟩ := reads_prefix _ _ _ hreads
      rw [htake] at h₁
      obtain ⟨c₀, h₀, hs⟩ := step_complete c₁ _ _ h₁
      rw [reads_unique _ c₀ c h₀ hc, hr] at hs
      simp at hs

/-- The parser answers for every byte string: no overflow and no index out of range. -/
theorem parse_version_total (text : Slice Std.U8) : ∃ r, version.parse_version text = ok r := by
  obtain ⟨r, hr, _⟩ := parse_loop_spec text text.val.length (.Major none) 0#usize (by simp)
    (by simp [Reads, Component])
  exact ⟨r, hr⟩

/-- The parser gives a version exactly for the text that writes it. -/
theorem parse_version_iff (text : Slice Std.U8) (v : SpecVersion) :
    version.parse_version text = ok (.Ok v) ↔ IsSemVer text.val v := by
  obtain ⟨r, hr, hiff⟩ := parse_loop_spec text text.val.length (.Major none) 0#usize (by simp)
    (by simp [Reads, Component])
  have hr' : version.parse_version text = ok r := hr
  rw [hr']
  constructor
  · intro h
    exact (hiff v).mp (by simpa using h)
  · intro h
    rw [(hiff v).mpr h]

/-! ## The gate -/

/-- `0.1.x`, or no version at all. -/
def IsLegacy (header : VersionHeader) : Prop :=
  header = .Omitted ∨ ∃ v, header = .Declared v ∧ v.major.val = 0 ∧ v.minor.val = 1

/-- `0.2.x`. -/
def IsStrict (header : VersionHeader) : Prop :=
  ∃ v, header = .Declared v ∧ v.major.val = 0 ∧ v.minor.val = 2

/-- The four outcomes for a declared version, by its first two numbers. -/
theorem classify_declared (v : SpecVersion) :
    version.classify_version (.Declared v) = ok (
      if v.major.val = 0 ∧ v.minor.val = 1 then .Legacy
      else if v.major.val = 0 ∧ v.minor.val = 2 then .Strict
      else .Unsupported) := by
  obtain ⟨major, minor, patch⟩ := v
  unfold version.classify_version
  by_cases h0 : major = 0#u32
  · subst h0
    by_cases h1 : minor = 1#u32
    · subst h1
      rfl
    · by_cases h2 : minor = 2#u32
      · subst h2
        rfl
      · have h1' : minor.val ≠ 1 := fun h => h1 (by scalar_tac)
        have h2' : minor.val ≠ 2 := fun h => h2 (by scalar_tac)
        simp only [h1', h2', and_false, ↓reduceIte]
        split
        · split
          · exact absurd rfl h1
          · exact absurd rfl h2
          · rfl
        · rfl
  · have h0' : major.val ≠ 0 := fun h => h0 (by scalar_tac)
    simp only [h0', false_and, ↓reduceIte]
    split
    · exact absurd rfl h0
    · rfl

/-- The rules of `0.2.x` apply exactly to a `0.2.x` spec without a row.
`.qnt`: `contractHolds`, `c.gate == Strict`. -/
theorem strict_iff (header : VersionHeader) (listed : Bool) :
    version.judge_version header listed = ok .Strict ↔ IsStrict header ∧ listed = false := by
  cases header with
  | Declared v =>
    simp only [version.judge_version, classify_declared, bind_ok, IsStrict]
    split_ifs with h1 h2 <;> cases listed <;> simp_all
  | _ => cases listed <;> simp [version.judge_version, version.classify_version, IsStrict]

/-- A warning is enough exactly for a `0.1.x` or unversioned spec with a row.
`.qnt`: `contractHolds`, `c.gate == Legacy`. -/
theorem legacy_iff (header : VersionHeader) (listed : Bool) :
    version.judge_version header listed = ok .Legacy ↔ IsLegacy header ∧ listed = true := by
  cases header with
  | Declared v =>
    simp only [version.judge_version, classify_declared, bind_ok, IsLegacy]
    split_ifs with h1 h2 <;> cases listed <;> simp_all
  | _ => cases listed <;> simp [version.judge_version, version.classify_version, IsLegacy]

/-- A row is stale exactly when its spec is a `0.2.x` one.
`.qnt`: `contractHolds`, `c.gate == StaleRow`. -/
theorem stale_row_iff (header : VersionHeader) (listed : Bool) :
    version.judge_version header listed = ok .StaleRow ↔ IsStrict header ∧ listed = true := by
  cases header with
  | Declared v =>
    simp only [version.judge_version, classify_declared, bind_ok, IsStrict]
    split_ifs with h1 h2 <;> cases listed <;> simp_all
  | _ => cases listed <;> simp [version.judge_version, version.classify_version, IsStrict]

/-- A row is missing exactly when a `0.1.x` or unversioned spec has none.
`.qnt`: `contractHolds`, `c.gate == UnlistedLegacy`. -/
theorem unlisted_legacy_iff (header : VersionHeader) (listed : Bool) :
    version.judge_version header listed = ok .UnlistedLegacy ↔ IsLegacy header ∧ listed = false := by
  cases header with
  | Declared v =>
    simp only [version.judge_version, classify_declared, bind_ok, IsLegacy]
    split_ifs with h1 h2 <;> cases listed <;> simp_all
  | _ => cases listed <;> simp [version.judge_version, version.classify_version, IsLegacy]

/-- What passes: the two verdicts that report no error. -/
def GatePasses (gate : VersionGate) : Prop := gate = .Strict ∨ gate = .Legacy

theorem judge_version_total (header : VersionHeader) (listed : Bool) :
    ∃ gate, version.judge_version header listed = ok gate := by
  cases header with
  | Declared v =>
    simp only [version.judge_version, classify_declared, bind_ok]
    split_ifs <;> cases listed <;> simp
  | _ => cases listed <;> simp [version.judge_version, version.classify_version]

/-- A spec without a row passes only as `0.2.x`: no version and `0.1.x` are errors for a new one.
`.qnt`: `passesByTheTable`. -/
theorem new_spec_passes_only_strict (header : VersionHeader) :
    (∃ gate, version.judge_version header false = ok gate ∧ GatePasses gate) ↔ IsStrict header := by
  constructor
  · rintro ⟨gate, hg, rfl | rfl⟩
    · exact ((strict_iff header false).mp hg).1
    · exact absurd ((legacy_iff header false).mp hg).2 (by simp)
  · intro h
    exact ⟨.Strict, (strict_iff header false).mpr ⟨h, rfl⟩, Or.inl rfl⟩

/-- An unknown version, a malformed one and a duplicate one fail, with a row and without.
`.qnt`: `passesByTheTable`. -/
theorem no_row_excuses (header : VersionHeader) (listed : Bool)
    (hs : ¬ IsStrict header) (hl : ¬ IsLegacy header) :
    ∃ gate, version.judge_version header listed = ok gate ∧ ¬ GatePasses gate := by
  obtain ⟨gate, hg⟩ := judge_version_total header listed
  refine ⟨gate, hg, ?_⟩
  rintro (rfl | rfl)
  · exact hs ((strict_iff header listed).mp hg).1
  · exact hl ((legacy_iff header listed).mp hg).1

/-- A malformed and a duplicate version are neither of the two that can pass.
`.qnt`: `contractHolds`, `c.gate == Malformed` and `c.gate == Duplicate`. -/
theorem broken_header_fails (header : VersionHeader) (listed : Bool)
    (h : header = .Malformed ∨ header = .Duplicate) :
    ∃ gate, version.judge_version header listed = ok gate ∧ ¬ GatePasses gate := by
  apply no_row_excuses <;> rcases h with rfl | rfl <;> simp [IsStrict, IsLegacy]

/-- The base has the row of the old path, no spec is there any more, the text is the same, and no
other row names the old path. `.qnt`: `isPureMove`. -/
def IsPureMove (m : version.legacy_move.LegacyMove) : Prop :=
  m.listed_in_base = true ∧ m.is_gone = true ∧ m.is_unchanged = true ∧ m.is_only_claim = true

/-- A row stands exactly when its spec exists and the base, once it has the ratchet, has the row, or
the row of the spec that moved here without a change. `.qnt`: `contractHolds`, `c.verdict`. -/
theorem legacy_row_iff (on_disk base_has_lock in_base_lock : Bool)
    (moved : Option version.legacy_move.LegacyMove) :
    (version.judge_legacy_row on_disk base_has_lock in_base_lock moved = ok .Kept ↔
      on_disk = true ∧ (base_has_lock = true → in_base_lock = true)) ∧
    (version.judge_legacy_row on_disk base_has_lock in_base_lock moved = ok .Moved ↔
      on_disk = true ∧ base_has_lock = true ∧ in_base_lock = false ∧
        ∃ m, moved = some m ∧ IsPureMove m) ∧
    (version.judge_legacy_row on_disk base_has_lock in_base_lock moved = ok .Added ↔
      on_disk = true ∧ base_has_lock = true ∧ in_base_lock = false ∧ moved = none) ∧
    (version.judge_legacy_row on_disk base_has_lock in_base_lock moved = ok .ImpureMove ↔
      on_disk = true ∧ base_has_lock = true ∧ in_base_lock = false ∧
        ∃ m, moved = some m ∧ ¬ IsPureMove m) ∧
    (version.judge_legacy_row on_disk base_has_lock in_base_lock moved = ok .Missing ↔
      on_disk = false) := by
  cases moved with
  | none =>
    cases on_disk <;> cases base_has_lock <;> cases in_base_lock <;>
      simp [version.judge_legacy_row]
  | some m =>
    obtain ⟨listed, gone, unchanged, sole⟩ := m
    cases on_disk <;> cases base_has_lock <;> cases in_base_lock <;> cases listed <;>
      cases gone <;> cases unchanged <;> cases sole <;>
      simp [version.judge_legacy_row, IsPureMove]

end spec_kind_domain
