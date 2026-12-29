/-
The `Named` and `NoCommonName` cases of `subjectNames` in
`crates/remote/adaptor-std/specs/interface/remote_peer_subject_verifier_contract.qnt`.
`X509Readers.scala:32-36` takes the first CN. These proofs cover its tag and content before decoding.
-/
import RemoteTls.Funs
import RemoteTls.Spec

open Aeneas Aeneas.Std Result
open fraktor_remote_domain.tls.common_name_encoding

namespace RemoteTls.EncodingProofs

/- Informal: the low eight bits come from the new byte. The shifted prefix supplies all higher bits. -/
theorem append_octet {w : Nat} (x : BitVec w) (y : BitVec 8) :
    y.setWidth (w + 8) ||| (x.setWidth (w + 8) <<< 8) = x ++ y := by
  apply BitVec.eq_of_getLsbD_eq
  intro i hi
  simp only [BitVec.getLsbD_or, BitVec.getLsbD_shiftLeft, BitVec.getLsbD_setWidth, BitVec.getLsbD_append]
  by_cases h : i < 8
  · simp [hi, h]
  · have hsub : i - 8 < w + 8 := by scalar_tac
    simp [hi, h, hsub, BitVec.getLsbD_of_ge y i (Nat.le_of_not_lt h)]

/- Informal: the most significant byte is on the left of the concatenation. -/
theorem four_bytes (a b c d : BitVec 8) :
    (BitVec.fromBEBytes [a, b, c, d]).cast (rfl : 8 * [a, b, c, d].length = 32) =
      a ++ b ++ c ++ d := by
  change BitVec.fromLEBytes [d, c, b, a] = a ++ b ++ c ++ d
  rw [← append_octet, ← append_octet, ← append_octet]
  simp [BitVec.fromLEBytes]

/- Informal: fewer than four bytes can encode only the empty string. -/
theorem short_iff (bytes : List (BitVec 8)) (h : bytes.length < 4) :
    Spec.IsUniversalString bytes ↔ bytes = [] := by
  match bytes with
  | [] | [_] | [_, _] | [_, _, _] => simp [Spec.IsUniversalString]
  | _ :: _ :: _ :: _ :: _ => simp at h; scalar_tac

/- Informal: induct on the remaining length. A scalar consumes four bytes, an invalid word rejects
the whole string, and a final fragment of one to three bytes cannot be a scalar. -/
theorem universal_string_loop_spec (value : Slice U8) :
    ∀ (n : Nat) (index : Usize), value.length - index.val = n → index.val ≤ value.length →
      CommonNameEncoding.is_universal_string_loop value index ⦃ r =>
        r = true ↔ Spec.IsUniversalString ((value.val.drop index.val).map U8.bv) ⦄ := by
  intro n
  induction n using Nat.strong_induction_on with
  | ind n ih =>
    intro index hn hin
    rw [CommonNameEncoding.is_universal_string_loop]
    step as ⟨ left, hleft ⟩
    split
    · rename_i hfour
      step as ⟨ a, ha ⟩
      step as ⟨ j, hj ⟩
      step as ⟨ b, hb ⟩
      step as ⟨ k, hk ⟩
      step as ⟨ c, hc ⟩
      step as ⟨ l, hl ⟩
      step as ⟨ d, hd ⟩
      step as ⟨ point, hpoint ⟩
      have heq : point.val = (a.bv ++ b.bv ++ c.bv ++ d.bv).toNat := by
        change point.bv.toNat = _
        rw [hpoint]
        exact congrArg BitVec.toNat (four_bytes _ _ _ _)
      have htail : value.val.drop index.val = a :: b :: c :: d :: value.val.drop (index.val + 4) := by
        rw [List.drop_eq_getElem_cons (by scalar_tac), List.drop_eq_getElem_cons (by scalar_tac),
          List.drop_eq_getElem_cons (by scalar_tac), List.drop_eq_getElem_cons (by scalar_tac)]
        simp [ha, hb, hc, hd, hj, hk, hl]
      rw [htail]
      simp only [List.map_cons, Spec.IsUniversalString, ← heq]
      by_cases hs : Spec.IsScalar point.val
      · have hmax : ¬ point > 1114111#u32 := by unfold Spec.IsScalar at hs; scalar_tac
        have hpair : point ≥ 55296#u32 → ¬ point ≤ 57343#u32 := by unfold Spec.IsScalar at hs; scalar_tac
        simp +contextual only [hmax, ↓reduceIte, hs, true_and, hpair, ite_self]
        step as ⟨ next, hnext ⟩
        rw [← hnext]
        exact ih _ (by scalar_tac) next rfl (by scalar_tac)
      · unfold Spec.IsScalar at hs
        split
        · simp [WP.spec_ok, Spec.IsScalar, hs]
        · have hlo : point ≥ 55296#u32 := by scalar_tac
          have hhi : point ≤ 57343#u32 := by scalar_tac
          simp [hlo, hhi, WP.spec_ok, Spec.IsScalar, hs]
    · rename_i hshort
      rw [WP.spec_ok, short_iff _ (by simp only [List.length_map, List.length_drop]; scalar_tac)]
      simp only [decide_eq_true_eq, List.map_eq_nil_iff, List.drop_eq_nil_iff]
      scalar_tac

/- Informal: the initial suffix is the whole input, including the empty string. -/
theorem universal_string_iff (value : Slice U8) :
    CommonNameEncoding.is_universal_string value ⦃ r =>
      r = true ↔ Spec.IsUniversalString (value.val.map U8.bv) ⦄ := by
  exact universal_string_loop_spec value _ 0#usize rfl (Nat.zero_le _)

/-- X.680 assigns a distinct universal tag to each string type. Four of them use the same decoder.
Only UniversalString requires the value to be a sequence of Unicode scalars before decoding. -/
def Answers (tag : Nat) (bytes : List (BitVec 8)) (answer : Option CommonNameEncoding) : Prop :=
  (answer = some .Utf8 ↔ tag = 12) ∧
  (answer = some .Latin1 ↔ tag ∈ [19, 20, 22, 27]) ∧
  (answer = some .Utf16Be ↔ tag = 30) ∧
  (answer = some .Utf32Be ↔ tag = 28 ∧ Spec.IsUniversalString bytes) ∧
  (answer = none ↔ ¬ Spec.HasText tag bytes)

/- Informal: the tag fixes the decoder. For UniversalString apply the whole-string equivalence
before distinguishing a name from an absent name. Every unlisted tag must give no name. -/
theorem common_name_encoding_iff (tag : U8) (value : Slice U8) :
    CommonNameEncoding.of tag value ⦃ r => Answers tag.val (value.val.map U8.bv) r ⦄ := by
  unfold CommonNameEncoding.of
  split <;> try solve | simp +decide [WP.spec_ok, Answers, Spec.HasText]
  · step with universal_string_iff as ⟨ ok, hok ⟩
    split <;> simp +decide [WP.spec_ok, Answers, Spec.HasText, ← hok, *]
  · rename_i h12 h19 h20 h22 h27 h28 h30
    have miss {t : U8} (h : tag ≠ t) : tag.val ≠ t.val := fun e => h (UScalar.eq_of_val_eq e)
    have m12 : tag.val ≠ 12 := miss h12
    have m19 : tag.val ≠ 19 := miss h19
    have m20 : tag.val ≠ 20 := miss h20
    have m22 : tag.val ≠ 22 := miss h22
    have m27 : tag.val ≠ 27 := miss h27
    have m28 : tag.val ≠ 28 := miss h28
    have m30 : tag.val ≠ 30 := miss h30
    simp [WP.spec_ok, Answers, Spec.HasText, *]

end RemoteTls.EncodingProofs
