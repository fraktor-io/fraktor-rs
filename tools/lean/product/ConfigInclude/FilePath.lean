-- SPDX-License-Identifier: Apache-2.0
import ConfigInclude.Ipv6

/-! File names of URL and resource origins (#1024, SCN-CDOC-030).
Apache Pekko v2.0.0 uses config 1.4.9 (`project/Dependencies.scala:63`).
Its `config/src/test/scala/com/typesafe/config/impl/ConfigValueTest.scala:714-746,919`
covers file names and URL origins. This is a pure projection (`docs/design/config-forward-specs.md:61`).

Compare the borrowed bytes with a path defined by the URL grammar. The scheme ends at
an ASCII colon. After two slashes the authority contains no slash, so the first one
after it belongs to the path (RFC 3986 sections 3.2 and 3.3). These delimiters also
make the selected offset a UTF-8 boundary for every UTF-8 input. -/

namespace UrlSpec

/-- The path after the literal `file:` scheme, possibly empty. With an authority
there must be a slash after it, and the path includes that slash. -/
def filePath (text : List Nat) : Option (List Nat) :=
  if text.take 5 = [102, 105, 108, 101, 58] then
    let rest := text.drop 5
    if rest.take 2 = [47, 47] then
      (splitFirst 47 (rest.drop 2)).map fun fields => 47 :: fields.2
    else some rest
  else none

end UrlSpec

open Aeneas Aeneas.Std Result

namespace fraktor_config_domain
open include.url_rule

private theorem file_scheme_spec (input : Slice Std.U8) :
    UrlRule.has_file_scheme input ⦃ b =>
      b = true ↔ (input.val.map (·.val)).take 5 = [102, 105, 108, 101, 58] ⦄ := by
  unfold UrlRule.has_file_scheme
  simp only
  split
  · rw [← part_all input]
    have bytes (n : Nat) (h : n < 5) := part_cons input n input.val.length (by scalar_tac) (le_refl _)
    rw [bytes 0 (by decide), bytes 1 (by decide), bytes 2 (by decide), bytes 3 (by decide), bytes 4 (by decide)]
    simp only [List.take_succ_cons, List.take_zero, List.cons.injEq, eq_self, and_true]
    step with byte_spec as ⟨f, hf⟩
    change f.val = (input.val[0]!).val at hf
    rw [← hf]
    split
    swap
    · rename_i hn
      have h : f.val ≠ 102 := by simpa using hn
      simp [h]
    subst f
    step with byte_spec as ⟨i, hi⟩
    change i.val = (input.val[1]!).val at hi
    rw [← hi]
    split
    swap
    · rename_i hn
      have h : i.val ≠ 105 := by simpa using hn
      simp [h]
    subst i
    step with byte_spec as ⟨l, hl⟩
    change l.val = (input.val[2]!).val at hl
    rw [← hl]
    split
    swap
    · rename_i hn
      have h : l.val ≠ 108 := by simpa using hn
      simp [h]
    subst l
    step with byte_spec as ⟨e, he⟩
    change e.val = (input.val[3]!).val at he
    rw [← he]
    split
    swap
    · rename_i hn
      have h : e.val ≠ 101 := by simpa using hn
      simp [h]
    subst e
    step with byte_spec as ⟨colon, hcolon⟩
    change colon.val = (input.val[4]!).val at hcolon
    rw [← hcolon]
    simp
    exact ⟨fun h => by subst colon; rfl, fun h => UScalar.eq_of_val_eq h⟩
  · simp only [WP.spec_ok, Bool.false_eq_true, false_iff]
    intro h
    have := congrArg List.length h
    simp only [List.length_take, List.length_map, List.length_cons, List.length_nil] at this
    scalar_tac

private theorem suffix_eq (input : Slice Std.U8) (n : Nat) :
    part input n input.val.length = (input.val.map (·.val)).drop n := by
  unfold part
  rw [List.take_of_length_le (by simp)]

private theorem slash_suffix (input : Slice Std.U8) (n : Nat) (h : 7 ≤ n) (hl : n < input.val.length)
    (hs : UrlSpec.splitFirst 47 (part input 7 input.val.length) =
      some (part input 7 n, part input (n + 1) input.val.length)) :
    part input n input.val.length = 47 :: part input (n + 1) input.val.length := by
  have he := (split_some _ _ _ _ hs).1
  have hd := congrArg (List.drop (n - 7)) he
  rw [suffix_eq, List.drop_drop, Nat.add_sub_of_le h,
    List.drop_left' (part_length input 7 n (by scalar_tac)), ← suffix_eq] at hd
  exact hd

/-- For all byte strings the extracted decision terminates and the selected suffix is
exactly the file path. Every start is in bounds, just after a colon or on a slash. -/
theorem file_path_start_spec (input : Slice Std.U8) :
    UrlRule.file_path_start input ⦃ start =>
      start.map (fun i => (input.val.map (·.val)).drop i.val) = UrlSpec.filePath (input.val.map (·.val)) ∧
      ∀ i, start = some i → i.val ≤ input.val.length ∧
        (((input.val.map (·.val)).take i.val).getLast? = some 58 ∨
         ((input.val.map (·.val)).drop i.val).head? = some 47) ⦄ := by
  unfold UrlRule.file_path_start UrlSpec.filePath
  step with file_scheme_spec as ⟨b, hb⟩
  split
  · rename_i ht
    have hs := hb.mp ht
    rw [ite_eq_left hs]
    have hlen : 5 ≤ input.val.length := by
      have := congrArg List.length hs
      simp only [List.length_take, List.length_map, List.length_cons, List.length_nil] at this
      scalar_tac
    have colon : ((input.val.map (·.val)).take 5).getLast? = some 58 := by rw [hs]; rfl
    rw [← suffix_eq input 5]
    split
    · have hshort : (part input 5 input.val.length).take 2 ≠ [47, 47] := by
        intro h
        have := congrArg List.length h
        rw [List.length_take, part_length input _ _ (le_refl _)] at this
        simp only [List.length_cons, List.length_nil] at this
        scalar_tac
      rw [ite_eq_right hshort]
      simp [suffix_eq, colon, hlen]
    · have h5 := part_cons input 5 input.val.length (by scalar_tac) (le_refl _)
      have h6 := part_cons input 6 input.val.length (by scalar_tac) (le_refl _)
      step with byte_spec as ⟨a, ha⟩
      change a.val = (input.val[5]!).val at ha
      rw [← ha] at h5
      split
      · rename_i hne
        have hn : a.val ≠ 47 := by simpa using hne
        rw [ite_eq_right (by rw [h5]; simp [hn])]
        simp [suffix_eq, colon, hlen]
      · rename_i heq
        have hv : a.val = 47 := by simpa using heq
        step with byte_spec as ⟨c, hc⟩
        change c.val = (input.val[6]!).val at hc
        rw [← hc] at h6
        split
        · rename_i hne
          have hn : c.val ≠ 47 := by simpa using hne
          rw [ite_eq_right (by rw [h5, h6]; simp [hn])]
          simp [suffix_eq, colon, hlen]
        · rename_i heq2
          have hv2 : c.val = 47 := by simpa using heq2
          rw [h5, h6, hv, hv2]
          simp only [List.take_succ_cons, List.take_zero, ↓reduceIte, List.drop_succ_cons, List.drop_zero]
          step as ⟨slash, lo, hi, hit, _⟩
          change UrlSpec.splitFirst 47 (part input 7 input.val.length) =
            (if slash.val < input.val.length then some (part input 7 slash.val,
              part input (slash.val + 1) input.val.length) else none) at hit
          split
          · rw [ite_eq_right (by scalar_tac)] at hit
            simp [hit]
          · have lt : slash.val < input.val.length := by scalar_tac
            rw [ite_eq_left lt] at hit
            have path := slash_suffix input slash.val lo lt hit
            simp [hit, ← suffix_eq, path, Nat.le_of_lt lt]
  · rename_i hf
    rw [ite_eq_right (mt hb.mpr hf)]
    simp

end fraktor_config_domain
