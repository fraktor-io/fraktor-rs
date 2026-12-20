import HeavyQueueGuard
import RestartHistory.Funs
import ActorPathUid.Spec

/-!
Refinement of `parseUidBytes` in `crates/fraktor-actor/specs/actor_address.qnt`.
Proves that `ActorPathUid::parse_bytes` and `ActorPathUid::parse` never overflow
or panic and agree with `ActorPathUid.Spec.parseUidBytes` for every byte slice.
Path-level URI extraction, missing-fragment handling, and serialization
(`parseActorPath`) are verified by the Rust MBT replay (`address_mbt_test`).
-/

namespace ActorPathUid.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_kernel_domain

abbrev RustUid := actor.actor_path_uid.ActorPathUid

theorem undefined_is_zero :
    actor.actor_path_uid.ActorPathUid.UNDEFINED.value = 0#i32 ∧
    actor.actor_path_uid.ActorPathUid.is_defined actor.actor_path_uid.ActorPathUid.UNDEFINED = ok false := by
  constructor
  · simp [actor.actor_path_uid.ActorPathUid.UNDEFINED]
  · simp [actor.actor_path_uid.ActorPathUid.is_defined, actor.actor_path_uid.ActorPathUid.UNDEFINED]

theorem is_defined_iff_nonzero (uid : RustUid) :
    actor.actor_path_uid.ActorPathUid.is_defined uid = ok (uid.value != 0#i32) := rfl

private theorem bmp_zeros_map :
    actor.actor_path_uid.BMP_DECIMAL_DIGIT_ZEROS.val.map (fun x => x.val) = Spec.bmpDecimalDigitZeros := by
  unfold actor.actor_path_uid.BMP_DECIMAL_DIGIT_ZEROS Spec.bmpDecimalDigitZeros
  decide

private theorem bmp_zeros_le :
    ∀ x ∈ actor.actor_path_uid.BMP_DECIMAL_DIGIT_ZEROS.val, x.val ≤ 65296 := by
  unfold actor.actor_path_uid.BMP_DECIMAL_DIGIT_ZEROS
  decide

private theorem bmp_zeros_len :
    actor.actor_path_uid.BMP_DECIMAL_DIGIT_ZEROS.val.length = 37 := by
  unfold actor.actor_path_uid.BMP_DECIMAL_DIGIT_ZEROS
  decide

private def bmpDigitMatches (cp : Nat) (index : Nat) (opt : Option U8) : Prop :=
  match Spec.bmpDecimalDigitFrom cp (Spec.bmpDecimalDigitZeros.drop index) with
  | none => opt = none
  | some d => ∃ u, opt = some u ∧ u.val = d ∧ d ≤ 9

private theorem bmp_decimal_digit_loop_refines (code_point : U32) (index : Usize)
    (hIdx : index.val ≤ 37) :
    actor.actor_path_uid.bmp_decimal_digit_loop code_point index
      ⦃ opt => bmpDigitMatches code_point.val index.val opt ⦄ := by
  unfold actor.actor_path_uid.bmp_decimal_digit_loop
  refine loop.spec_decr_nat
    (fun idx : Usize => 37 - idx.val)
    (fun idx =>
      idx.val ≤ 37 ∧
      (∀ opt, bmpDigitMatches code_point.val idx.val opt →
        bmpDigitMatches code_point.val index.val opt))
    _ _ _ ?_ ?_
  · rintro idx ⟨hIdx', hImp⟩
    unfold actor.actor_path_uid.bmp_decimal_digit_loop.body
    dsimp only
    step as ⟨s, hs⟩
    have hSLen : s.length = 37 := by
      simp [hs, Slice.length, Array.to_slice]
    split
    · rename_i hLt
      have hLtVal : idx.val < 37 := by scalar_tac
      have hLtArr : idx.val < actor.actor_path_uid.BMP_DECIMAL_DIGIT_ZEROS.val.length := by
        rw [bmp_zeros_len]; exact hLtVal
      step as ⟨base, hBase⟩
      have hBaseMem : base ∈ actor.actor_path_uid.BMP_DECIMAL_DIGIT_ZEROS.val := by
        rw [hBase]
        exact List.getElem_mem hLtArr
      have hBaseLe : base.val ≤ 65296 := bmp_zeros_le base hBaseMem
      have hDrop : Spec.bmpDecimalDigitZeros.drop idx.val = base.val :: Spec.bmpDecimalDigitZeros.drop (idx.val + 1) := by
        rw [← bmp_zeros_map, ← List.map_drop]
        have hDropArr : actor.actor_path_uid.BMP_DECIMAL_DIGIT_ZEROS.val.drop idx.val =
            base :: actor.actor_path_uid.BMP_DECIMAL_DIGIT_ZEROS.val.drop (idx.val + 1) := by
          rw [← List.cons_getElem_drop_succ (h := hLtArr), ← hBase]
        rw [hDropArr, List.map_cons, List.map_drop]
      split
      · rename_i hGe
        step as ⟨i1, hi1⟩
        split
        · rename_i hLe
          step as ⟨i2, hi2⟩
          step with UScalar.cast_inBounds_spec .U8 i2 (by scalar_tac) as ⟨i3, hi3⟩
          apply hImp
          simp only [bmpDigitMatches, hDrop, Spec.bmpDecimalDigitFrom]
          have hInRange : base.val ≤ code_point.val ∧ code_point.val ≤ base.val + 9 := by scalar_tac
          simp only [hInRange, and_self, ↓reduceIte]
          exact ⟨i3, rfl, by scalar_tac, by scalar_tac⟩
        · rename_i hGt
          step as ⟨idx1, hIdx1⟩
          refine ⟨by scalar_tac, ?_, by scalar_tac⟩
          intro opt hOpt
          apply hImp
          have hNotRange : ¬(base.val ≤ code_point.val ∧ code_point.val ≤ base.val + 9) := by
            intro hR; scalar_tac
          have hIdx1Val : idx1.val = idx.val + 1 := by scalar_tac
          simp only [bmpDigitMatches, hDrop, Spec.bmpDecimalDigitFrom, hNotRange, ↓reduceIte]
          simpa [bmpDigitMatches, hIdx1Val] using hOpt
      · rename_i hLtBase
        step as ⟨idx1, hIdx1⟩
        refine ⟨by scalar_tac, ?_, by scalar_tac⟩
        intro opt hOpt
        apply hImp
        have hNotRange : ¬(base.val ≤ code_point.val ∧ code_point.val ≤ base.val + 9) := by
          intro hR; scalar_tac
        have hIdx1Val : idx1.val = idx.val + 1 := by scalar_tac
        simp only [bmpDigitMatches, hDrop, Spec.bmpDecimalDigitFrom, hNotRange, ↓reduceIte]
        simpa [bmpDigitMatches, hIdx1Val] using hOpt
    · rename_i hNotLt
      have hEq : idx.val = 37 := by scalar_tac
      have hDropNil : Spec.bmpDecimalDigitZeros.drop idx.val = [] := by
        rw [hEq]
        decide
      refine (WP.spec_ok _).2 ?_
      apply hImp
      simp [bmpDigitMatches, hDropNil, Spec.bmpDecimalDigitFrom]
  · exact ⟨hIdx, fun _ h => h⟩

private theorem bmp_decimal_digit_refines (code_point : U32) :
    actor.actor_path_uid.bmp_decimal_digit code_point
      ⦃ opt =>
        match Spec.bmpDecimalDigit code_point.val with
        | none => opt = none
        | some d => ∃ u, opt = some u ∧ u.val = d ∧ d ≤ 9 ⦄ := by
  simpa [actor.actor_path_uid.bmp_decimal_digit, bmpDigitMatches, Spec.bmpDecimalDigit] using
    bmp_decimal_digit_loop_refines code_point 0#usize (by decide)

private def decodeMatches (bytes : Slice U8) (index : Usize) (opt : Option (U8 × Usize)) : Prop :=
  match Spec.decodeBmpDecimalDigit (bytes.val.drop index.val) with
  | none => opt = none
  | some (d, w) =>
    ∃ du wu, opt = some (du, wu) ∧ du.val = d ∧ wu.val = w ∧ d ≤ 9 ∧ 1 ≤ w ∧ index.val + w ≤ bytes.length

private theorem decode_two_byte_refines (bytes : Slice U8) (index : Usize) (b0 : U8)
    (hLt : index.val < bytes.length)
    (hB0 : bytes.val[index.val] = b0)
    (hB0Lo : 194 ≤ b0.val) (hB0Hi : b0.val ≤ 223) :
    actor.actor_path_uid.decode_two_byte_bmp_digit bytes index b0
      ⦃ opt => decodeMatches bytes index opt ⦄ := by
  unfold actor.actor_path_uid.decode_two_byte_bmp_digit
  dsimp only
  have hDrop0 : bytes.val.drop index.val = b0 :: bytes.val.drop (index.val + 1) := by
    rw [← List.cons_getElem_drop_succ (h := hLt), hB0]
  have hNotAscii : ¬(48 ≤ b0.val ∧ b0.val ≤ 57) := by intro h; scalar_tac
  have hTwoRange : 194 ≤ b0.val ∧ b0.val ≤ 223 := ⟨hB0Lo, hB0Hi⟩
  split
  · rename_i hGe; exfalso; scalar_tac
  · rename_i hNotGe
    step as ⟨i2, hi2⟩
    split
    · rename_i hShort
      have hRestNil : bytes.val.drop (index.val + 1) = [] := by
        apply List.drop_eq_nil_of_le
        scalar_tac
      simp [WP.spec_ok, decodeMatches, hDrop0, Spec.decodeBmpDecimalDigit, hNotAscii, hTwoRange, hRestNil]
    · rename_i hNotShort
      have hLt1 : index.val + 1 < bytes.length := by scalar_tac
      step as ⟨i3, hi3⟩
      step as ⟨b1, hB1⟩
      have hDrop1 : bytes.val.drop (index.val + 1) = b1 :: bytes.val.drop (index.val + 2) := by
        have hB1' : bytes.val[index.val + 1] = b1 := by simpa [hi3] using hB1.symm
        rw [← List.cons_getElem_drop_succ (h := hLt1), hB1']
      split
      · rename_i hB1Lt
        have hBad : ¬(128 ≤ b1.val ∧ b1.val ≤ 191) := by intro h; scalar_tac
        simp [WP.spec_ok, decodeMatches, hDrop0, hDrop1, Spec.decodeBmpDecimalDigit, hNotAscii, hTwoRange, hBad]
      · rename_i hB1Ge
        split
        · rename_i hB1Gt
          have hBad : ¬(128 ≤ b1.val ∧ b1.val ≤ 191) := by intro h; scalar_tac
          simp [WP.spec_ok, decodeMatches, hDrop0, hDrop1, Spec.decodeBmpDecimalDigit, hNotAscii, hTwoRange, hBad]
        · rename_i hB1Le
          have hGood : 128 ≤ b1.val ∧ b1.val ≤ 191 := by scalar_tac
          step as ⟨i4, hi4⟩
          step with UScalar.cast_inBounds_spec .U32 i4 (by scalar_tac) as ⟨i5, hi5⟩
          step as ⟨i6, hi6⟩
          step as ⟨i7, hi7⟩
          step with UScalar.cast_inBounds_spec .U32 i7 (by scalar_tac) as ⟨i8, hi8⟩
          step as ⟨cp, hCp⟩
          have hCpVal : cp.val = (b0.val - 192) * 64 + (b1.val - 128) := by scalar_tac
          step with bmp_decimal_digit_refines cp as ⟨o, hO⟩
          rw [hCpVal] at hO
          cases hSpec : Spec.bmpDecimalDigit ((b0.val - 192) * 64 + (b1.val - 128)) with
          | none =>
            simp only [hSpec] at hO
            subst hO
            simp [WP.spec_ok, decodeMatches, hDrop0, hDrop1, Spec.decodeBmpDecimalDigit, hNotAscii, hTwoRange, hGood, hSpec]
          | some d =>
            simp only [hSpec] at hO
            obtain ⟨u, rfl, hUVal, hDLe⟩ := hO
            simp only [WP.spec_ok, decodeMatches, hDrop0, hDrop1, Spec.decodeBmpDecimalDigit, hNotAscii, hTwoRange, hGood, hSpec, ↓reduceIte]
            exact ⟨u, 2#usize, rfl, hUVal, rfl, hDLe, by decide, by scalar_tac⟩

private theorem decode_three_byte_refines (bytes : Slice U8) (index : Usize) (b0 : U8)
    (hLt : index.val < bytes.length)
    (hB0 : bytes.val[index.val] = b0)
    (hB0Lo : 224 ≤ b0.val) (hB0Hi : b0.val ≤ 239) :
    actor.actor_path_uid.decode_three_byte_bmp_digit bytes index b0
      ⦃ opt => decodeMatches bytes index opt ⦄ := by
  unfold actor.actor_path_uid.decode_three_byte_bmp_digit
  dsimp only
  have hDrop0 : bytes.val.drop index.val = b0 :: bytes.val.drop (index.val + 1) := by
    rw [← List.cons_getElem_drop_succ (h := hLt), hB0]
  have hNotAscii : ¬(48 ≤ b0.val ∧ b0.val ≤ 57) := by intro h; scalar_tac
  have hNotTwo : ¬(194 ≤ b0.val ∧ b0.val ≤ 223) := by intro h; scalar_tac
  have hThreeRange : 224 ≤ b0.val ∧ b0.val ≤ 239 := ⟨hB0Lo, hB0Hi⟩
  split
  · rename_i hGe; exfalso; scalar_tac
  · rename_i hNotGe
    step as ⟨i2, hi2⟩
    split
    · rename_i hShort
      have hRestLen : (bytes.val.drop (index.val + 1)).length < 2 := by
        rw [List.length_drop]; scalar_tac
      cases hR : bytes.val.drop (index.val + 1) with
      | nil =>
        simp [WP.spec_ok, decodeMatches, hDrop0, hR, Spec.decodeBmpDecimalDigit, hNotAscii, hNotTwo, hThreeRange]
      | cons x xs =>
        cases xs with
        | nil =>
          simp [WP.spec_ok, decodeMatches, hDrop0, hR, Spec.decodeBmpDecimalDigit, hNotAscii, hNotTwo, hThreeRange]
        | cons y ys =>
          rw [hR] at hRestLen; simp at hRestLen
    · rename_i hNotShort
      have hLt1 : index.val + 1 < bytes.length := by scalar_tac
      have hLt2 : index.val + 2 < bytes.length := by scalar_tac
      step as ⟨i3, hi3⟩
      step as ⟨b1, hB1⟩
      step as ⟨i4, hi4⟩
      step as ⟨b2, hB2⟩
      have hDrop1 : bytes.val.drop (index.val + 1) = b1 :: b2 :: bytes.val.drop (index.val + 3) := by
        have hB1' : bytes.val[index.val + 1] = b1 := by simpa [hi3] using hB1.symm
        have hB2' : bytes.val[index.val + 2] = b2 := by simpa [hi4] using hB2.symm
        rw [← List.cons_getElem_drop_succ (h := hLt1), hB1', ← List.cons_getElem_drop_succ (h := hLt2), hB2']
      have hMinB1 : (if b0 = 224#u8 then ok 160#u8 else ok 128#u8 : Result U8) =
          ok (if b0 = 224#u8 then 160#u8 else 128#u8) := by split <;> rfl
      rw [hMinB1, Aeneas.Std.bind_ok]
      set minB1U : U8 := if b0 = 224#u8 then 160#u8 else 128#u8
      have hMinB1Val : minB1U.val = if b0.val = 224 then 160 else 128 := by
        by_cases h224 : b0 = 224#u8
        · simp [minB1U, h224]
        · have hV : b0.val ≠ 224 := fun h => h224 (UScalar.eq_of_val_eq h)
          simp [minB1U, h224, hV]
      split
      · rename_i hB1Lt
        have hBad : ¬((if b0.val = 224 then 160 else 128) ≤ b1.val ∧ b1.val ≤ 191 ∧ 128 ≤ b2.val ∧ b2.val ≤ 191) := by
          intro h; scalar_tac
        simp [WP.spec_ok, decodeMatches, hDrop0, hDrop1, Spec.decodeBmpDecimalDigit, hNotAscii, hNotTwo, hThreeRange, hBad]
      · rename_i hB1Ge
        split
        · rename_i hB1Gt
          have hBad : ¬((if b0.val = 224 then 160 else 128) ≤ b1.val ∧ b1.val ≤ 191 ∧ 128 ≤ b2.val ∧ b2.val ≤ 191) := by
            intro h; scalar_tac
          simp [WP.spec_ok, decodeMatches, hDrop0, hDrop1, Spec.decodeBmpDecimalDigit, hNotAscii, hNotTwo, hThreeRange, hBad]
        · rename_i hB1Le
          split
          · rename_i hB2Lt
            have hBad : ¬((if b0.val = 224 then 160 else 128) ≤ b1.val ∧ b1.val ≤ 191 ∧ 128 ≤ b2.val ∧ b2.val ≤ 191) := by
              intro h; scalar_tac
            simp [WP.spec_ok, decodeMatches, hDrop0, hDrop1, Spec.decodeBmpDecimalDigit, hNotAscii, hNotTwo, hThreeRange, hBad]
          · rename_i hB2Ge
            split
            · rename_i hB2Gt
              have hBad : ¬((if b0.val = 224 then 160 else 128) ≤ b1.val ∧ b1.val ≤ 191 ∧ 128 ≤ b2.val ∧ b2.val ≤ 191) := by
                intro h; scalar_tac
              simp [WP.spec_ok, decodeMatches, hDrop0, hDrop1, Spec.decodeBmpDecimalDigit, hNotAscii, hNotTwo, hThreeRange, hBad]
            · rename_i hB2Le
              have hGood : (if b0.val = 224 then 160 else 128) ≤ b1.val ∧ b1.val ≤ 191 ∧ 128 ≤ b2.val ∧ b2.val ≤ 191 := by
                scalar_tac
              have hB1Lo128 : 128 ≤ b1.val := by
                by_cases h224 : b0.val = 224 <;> simp [h224] at hGood <;> scalar_tac
              step as ⟨i5, hi5⟩
              step with UScalar.cast_inBounds_spec .U32 i5 (by scalar_tac) as ⟨i6, hi6⟩
              step as ⟨i7, hi7⟩
              step as ⟨i8, hi8⟩
              step with UScalar.cast_inBounds_spec .U32 i8 (by scalar_tac) as ⟨i9, hi9⟩
              step as ⟨i10, hi10⟩
              step as ⟨i11, hi11⟩
              step as ⟨i12, hi12⟩
              step with UScalar.cast_inBounds_spec .U32 i12 (by scalar_tac) as ⟨i13, hi13⟩
              step as ⟨cp, hCp⟩
              have hCpVal : cp.val = (b0.val - 224) * 4096 + (b1.val - 128) * 64 + (b2.val - 128) := by scalar_tac
              step with bmp_decimal_digit_refines cp as ⟨o, hO⟩
              rw [hCpVal] at hO
              cases hSpec : Spec.bmpDecimalDigit ((b0.val - 224) * 4096 + (b1.val - 128) * 64 + (b2.val - 128)) with
              | none =>
                simp only [hSpec] at hO
                subst hO
                simp [WP.spec_ok, decodeMatches, hDrop0, hDrop1, Spec.decodeBmpDecimalDigit, hNotAscii, hNotTwo, hThreeRange, hGood, hSpec]
              | some d =>
                simp only [hSpec] at hO
                obtain ⟨u, rfl, hUVal, hDLe⟩ := hO
                simp only [WP.spec_ok, decodeMatches, hDrop0, hDrop1, Spec.decodeBmpDecimalDigit, hNotAscii, hNotTwo, hThreeRange, hGood, hSpec, ↓reduceIte]
                exact ⟨u, 3#usize, rfl, hUVal, rfl, hDLe, by decide, by scalar_tac⟩

private theorem decode_bmp_decimal_digit_refines (bytes : Slice U8) (index : Usize) :
    actor.actor_path_uid.decode_bmp_decimal_digit bytes index
      ⦃ opt => decodeMatches bytes index opt ⦄ := by
  unfold actor.actor_path_uid.decode_bmp_decimal_digit
  dsimp only
  split
  · rename_i hGe
    have hNil : bytes.val.drop index.val = [] := List.drop_eq_nil_of_le (by scalar_tac)
    simp [WP.spec_ok, decodeMatches, hNil, Spec.decodeBmpDecimalDigit]
  · rename_i hNotGe
    have hLt : index.val < bytes.length := by scalar_tac
    step as ⟨b0, hB0⟩
    have hDrop0 : bytes.val.drop index.val = b0 :: bytes.val.drop (index.val + 1) := by
      rw [← List.cons_getElem_drop_succ (h := hLt), hB0]
    split
    · rename_i hGe48
      split
      · rename_i hLe57
        step as ⟨i1, hi1⟩
        have hAscii : 48 ≤ b0.val ∧ b0.val ≤ 57 := by scalar_tac
        simp only [decodeMatches, hDrop0, Spec.decodeBmpDecimalDigit, hAscii, and_self, ↓reduceIte]
        exact ⟨i1, 1#usize, rfl, by scalar_tac, rfl, by scalar_tac, by decide, by scalar_tac⟩
      · rename_i hGt57
        split
        · rename_i hGe194
          split
          · rename_i hLe223
            exact decode_two_byte_refines bytes index b0 hLt hB0.symm (by scalar_tac) (by scalar_tac)
          · rename_i hGt223
            split
            · rename_i hGe224
              split
              · rename_i hLe239
                exact decode_three_byte_refines bytes index b0 hLt hB0.symm (by scalar_tac) (by scalar_tac)
              · rename_i hGt239
                have h1 : ¬(48 ≤ b0.val ∧ b0.val ≤ 57) := by intro h; scalar_tac
                have h2 : ¬(194 ≤ b0.val ∧ b0.val ≤ 223) := by intro h; scalar_tac
                have h3 : ¬(224 ≤ b0.val ∧ b0.val ≤ 239) := by intro h; scalar_tac
                simp [WP.spec_ok, decodeMatches, hDrop0, Spec.decodeBmpDecimalDigit, h1, h2, h3]
            · rename_i hLt224
              exfalso; scalar_tac
        · rename_i hLt194
          split
          · exfalso; scalar_tac
          · rename_i hLt224
            have h1 : ¬(48 ≤ b0.val ∧ b0.val ≤ 57) := by intro h; scalar_tac
            have h2 : ¬(194 ≤ b0.val ∧ b0.val ≤ 223) := by intro h; scalar_tac
            have h3 : ¬(224 ≤ b0.val ∧ b0.val ≤ 239) := by intro h; scalar_tac
            simp [WP.spec_ok, decodeMatches, hDrop0, Spec.decodeBmpDecimalDigit, h1, h2, h3]
    · rename_i hLt48
      split
      · exfalso; scalar_tac
      · split
        · exfalso; scalar_tac
        · have h1 : ¬(48 ≤ b0.val ∧ b0.val ≤ 57) := by intro h; scalar_tac
          have h2 : ¬(194 ≤ b0.val ∧ b0.val ≤ 223) := by intro h; scalar_tac
          have h3 : ¬(224 ≤ b0.val ∧ b0.val ≤ 239) := by intro h; scalar_tac
          simp [WP.spec_ok, decodeMatches, hDrop0, Spec.decodeBmpDecimalDigit, h1, h2, h3]

private def loopMatches (limit : Int) (bytes : List U8) (valid : Bool) (acc : Int) (index : Nat)
    (res : Bool × I64) : Prop :=
  if valid then
    match Spec.foldDigits limit (bytes.drop index) acc with
    | none => res.1 = false
    | some mag => res.1 = true ∧ res.2.val = mag
  else
    res.1 = false

theorem parse_bytes_loop_refines (bytes : Slice U8) (limit : I64)
    (hLimitLo : 0 ≤ limit.val) (hLimitHi : limit.val ≤ 2147483648)
    (valid : Bool) (acc : I64) (index : Usize)
    (hIdx : index.val ≤ bytes.length)
    (hAccLo : valid = true → 0 ≤ acc.val)
    (hAccHi : valid = true → acc.val ≤ limit.val) :
    actor.actor_path_uid.ActorPathUid.parse_bytes_loop bytes limit valid acc index
      ⦃ res => loopMatches limit.val bytes.val valid acc.val index.val res ⦄ := by
  unfold actor.actor_path_uid.ActorPathUid.parse_bytes_loop
  refine loop.spec_decr_nat
    (fun st : Bool × I64 × Usize => (bytes.length - st.2.2.val) + if st.1 then 1 else 0)
    (fun st =>
      st.2.2.val ≤ bytes.length ∧
      (st.1 = true → 0 ≤ st.2.1.val ∧ st.2.1.val ≤ limit.val) ∧
      (∀ res, loopMatches limit.val bytes.val st.1 st.2.1.val st.2.2.val res →
        loopMatches limit.val bytes.val valid acc.val index.val res))
    _ _ _ ?_ ?_
  · rintro ⟨v, a, idx⟩ ⟨hIdx', hAcc', hImp⟩
    unfold actor.actor_path_uid.ActorPathUid.parse_bytes_loop.body
    dsimp only
    split
    · rename_i hLt
      split
      · rename_i hValid
        have ⟨hALo, hAHi⟩ := hAcc' hValid
        have hLtVal : idx.val < bytes.length := by scalar_tac
        have hDropNe : bytes.val.drop idx.val ≠ [] := by
          intro hNil
          have := List.drop_eq_nil_iff.mp hNil
          scalar_tac
        obtain ⟨hd, tl, hDropCons⟩ := List.exists_cons_of_ne_nil hDropNe
        step with decode_bmp_decimal_digit_refines bytes idx as ⟨o, hO⟩
        unfold decodeMatches at hO
        cases hDec : Spec.decodeBmpDecimalDigit (bytes.val.drop idx.val) with
        | none =>
          simp only [hDec] at hO
          subst hO
          refine (WP.spec_ok _).2 ⟨hIdx', by simp, ?_, by scalar_tac⟩
          intro res hRes
          apply hImp
          simp only [loopMatches, hValid, ↓reduceIte] at hRes ⊢
          rw [hDropCons, Spec.foldDigits_cons, ← hDropCons, hDec]
          simpa [loopMatches] using hRes
        | some dw =>
          rcases dw with ⟨digit, width⟩
          simp only [hDec] at hO
          obtain ⟨du, wu, rfl, hDuVal, hWuVal, hDigLe, hWPos, hIdxWLe⟩ := hO
          step as ⟨i1, hi1⟩
          step with UScalar.hcast_inBounds_spec .I64 du (by scalar_tac) as ⟨i2, hi2⟩
          step as ⟨next_acc, hNextAcc⟩
          have hNextVal : next_acc.val = a.val * 10 + (digit : Int) := by scalar_tac
          split
          · rename_i hOver
            refine (WP.spec_ok _).2 ⟨hIdx', by simp, ?_, by scalar_tac⟩
            intro res hRes
            apply hImp
            simp only [loopMatches, hValid, ↓reduceIte] at hRes ⊢
            rw [hDropCons, Spec.foldDigits_cons, ← hDropCons, hDec]
            have hOverInt : a.val * 10 + (digit : Int) > limit.val := by scalar_tac
            simp only [hOverInt, ↓reduceIte]
            simpa [loopMatches] using hRes
          · rename_i hNotOver
            step as ⟨idx1, hIdx1⟩
            have hIdx1Val : idx1.val = idx.val + width := by scalar_tac
            refine ⟨by scalar_tac, fun _ => ⟨by scalar_tac, by scalar_tac⟩, ?_, by scalar_tac⟩
            intro res hRes
            apply hImp
            simp only [loopMatches, hValid, ↓reduceIte] at hRes ⊢
            rw [hDropCons, Spec.foldDigits_cons, ← hDropCons, hDec]
            have hNotOverInt : ¬(a.val * 10 + (digit : Int) > limit.val) := by scalar_tac
            simp only [hNotOverInt, ↓reduceIte]
            have hDropEq : (bytes.val.drop idx.val).drop width = bytes.val.drop idx1.val := by
              rw [List.drop_drop, hIdx1Val, Nat.add_comm]
            rw [hDropEq]
            simpa [hNextVal] using hRes
      · rename_i hNotValid
        have hVFalse : v = false := by cases v <;> simp_all
        refine (WP.spec_ok _).2 ?_
        apply hImp
        simp [loopMatches, hVFalse]
    · rename_i hNotLt
      have hEq : idx.val = bytes.length := by scalar_tac
      have hDropNil : bytes.val.drop idx.val = [] := List.drop_eq_nil_of_le (by scalar_tac)
      refine (WP.spec_ok _).2 ?_
      apply hImp
      cases v
      · simp [loopMatches]
      · simp only [loopMatches, ↓reduceIte, hDropNil]
        rw [Spec.foldDigits.eq_def]
        simp
  · exact ⟨hIdx, fun hv => ⟨hAccLo hv, hAccHi hv⟩, fun _ h => h⟩

private def parseDigitsAfterSign (negative : Bool) (digits : List U8) : Option Int :=
  match digits with
  | [] => none
  | _ :: _ =>
    let limit : Int := if negative then 2147483648 else 2147483647
    match Spec.foldDigits limit digits 0 with
    | none => none
    | some mag => some (if negative then -mag else mag)

private theorem parse_bytes_after_sign (bytes : Slice U8) (negative : Bool) (start : Usize)
    (hStart : start.val ≤ bytes.length) :
    (let i := Slice.len bytes
     if start = i then ok none
     else do
       let limit ← if negative then ok 2147483648#i64 else ok 2147483647#i64
       let (valid, acc) ←
         actor.actor_path_uid.ActorPathUid.parse_bytes_loop bytes limit true 0#i64 start
       if valid then
         let signed ← if negative then -. acc else ok acc
         let i1 ← lift (IScalar.cast .I32 signed)
         let apu ← actor.actor_path_uid.ActorPathUid.new i1
         ok (some apu)
       else ok none)
      ⦃ opt =>
        match parseDigitsAfterSign negative (bytes.val.drop start.val) with
        | none => opt = none
        | some v => ∃ uid, opt = some uid ∧ uid.value.val = v ∧ -2147483648 ≤ v ∧ v ≤ 2147483647 ⦄ := by
  by_cases hEnd : start = Slice.len bytes
  · rw [ite_eq_left hEnd]
    have hDropNil : bytes.val.drop start.val = [] := by
      apply List.drop_eq_nil_of_le
      scalar_tac
    simp [WP.spec_ok, parseDigitsAfterSign, hDropNil]
  · rw [ite_eq_right hEnd]
    have hDropNe : bytes.val.drop start.val ≠ [] := by
      intro hNil
      have : bytes.length ≤ start.val := List.drop_eq_nil_iff.mp hNil
      scalar_tac
    obtain ⟨d, ds, hDropCons⟩ := List.exists_cons_of_ne_nil hDropNe
    cases negative
    · simp only [Bool.false_eq_true, ↓reduceIte, Aeneas.Std.bind_ok]
      step with parse_bytes_loop_refines bytes 2147483647#i64 (by decide) (by decide) true 0#i64 start hStart (fun _ => by decide) (fun _ => by decide) as ⟨valid, acc, hLoop⟩
      simp only [loopMatches, ↓reduceIte, hDropCons] at hLoop
      cases hFold : Spec.foldDigits 2147483647 (d :: ds) 0 with
      | none =>
        simp only [hFold] at hLoop
        simp [WP.spec_ok, hLoop, parseDigitsAfterSign, hDropCons, hFold]
      | some mag =>
        simp only [hFold] at hLoop
        obtain ⟨hV, hAccVal⟩ := hLoop
        have ⟨hMagLo, hMagHi⟩ := Spec.foldDigits_bounds 2147483647 (d :: ds) 0 mag (by decide) (by decide) hFold
        simp only [hV, ↓reduceIte]
        step with IScalar.cast_inBounds_spec .I32 acc (by scalar_tac) as ⟨i1, hi1⟩
        unfold actor.actor_path_uid.ActorPathUid.new
        simp only [Aeneas.Std.bind_ok, WP.spec_ok, parseDigitsAfterSign, hDropCons, Bool.false_eq_true, ↓reduceIte, hFold]
        exact ⟨{ value := i1 }, rfl, by scalar_tac, by scalar_tac, by scalar_tac⟩
    · simp only [↓reduceIte, Aeneas.Std.bind_ok]
      step with parse_bytes_loop_refines bytes 2147483648#i64 (by decide) (by decide) true 0#i64 start hStart (fun _ => by decide) (fun _ => by decide) as ⟨valid, acc, hLoop⟩
      simp only [loopMatches, ↓reduceIte, hDropCons] at hLoop
      cases hFold : Spec.foldDigits 2147483648 (d :: ds) 0 with
      | none =>
        simp only [hFold] at hLoop
        simp [WP.spec_ok, hLoop, parseDigitsAfterSign, hDropCons, hFold]
      | some mag =>
        simp only [hFold] at hLoop
        obtain ⟨hV, hAccVal⟩ := hLoop
        have ⟨hMagLo, hMagHi⟩ := Spec.foldDigits_bounds 2147483648 (d :: ds) 0 mag (by decide) (by decide) hFold
        simp only [hV, ↓reduceIte]
        step as ⟨signed, hSigned⟩
        step with IScalar.cast_inBounds_spec .I32 signed (by scalar_tac) as ⟨i1, hi1⟩
        unfold actor.actor_path_uid.ActorPathUid.new
        simp only [Aeneas.Std.bind_ok, WP.spec_ok, parseDigitsAfterSign, hDropCons, ↓reduceIte, hFold]
        exact ⟨{ value := i1 }, rfl, by scalar_tac, by scalar_tac, by scalar_tac⟩

theorem parse_bytes_refines (bytes : Slice U8) :
    actor.actor_path_uid.ActorPathUid.parse_bytes bytes
      ⦃ opt =>
        match Spec.parseUidBytes bytes.val with
        | none => opt = none
        | some v => ∃ uid, opt = some uid ∧ uid.value.val = v ∧ -2147483648 ≤ v ∧ v ≤ 2147483647 ⦄ := by
  unfold actor.actor_path_uid.ActorPathUid.parse_bytes
  step as ⟨empty, hEmpty⟩
  split
  · rename_i hIsEmpty
    have hNil : bytes.val = [] := by
      cases hList : bytes.val with
      | nil => rfl
      | cons x xs =>
        simp [hList, Slice.length, hIsEmpty] at hEmpty
    simp [WP.spec_ok, Spec.parseUidBytes, hNil]
  · rename_i hNonEmpty
    cases hList : bytes.val with
    | nil =>
      exfalso
      apply hNonEmpty
      simp [hList, Slice.length] at hEmpty
      exact hEmpty
    | cons b rest =>
      have hLen : bytes.length = rest.length + 1 := by simp [Slice.length, hList]
      step as ⟨first, hFirst⟩
      have hFirstEq : first = b := by simpa [hList] using hFirst
      subst hFirstEq
      have hDrop1 : bytes.val.drop 1 = rest := by simp [hList]
      split
      · simp only [Aeneas.Std.bind_ok]
        have h45 : (45#8#uscalar : U8).val = 45 := rfl
        have hAfter := parse_bytes_after_sign bytes true 1#usize (by scalar_tac)
        have hEq : Spec.parseUidBytes (45#8#uscalar :: rest) = parseDigitsAfterSign true (bytes.val.drop (1#usize : Usize).val) := by
          rw [hList]
          simp [Spec.parseUidBytes, parseDigitsAfterSign, h45]
          cases rest <;> rfl
        rw [hEq]
        exact hAfter
      · simp only [Aeneas.Std.bind_ok]
        have h43 : (43#8#uscalar : U8).val = 43 := rfl
        have hAfter := parse_bytes_after_sign bytes false 1#usize (by scalar_tac)
        have hEq : Spec.parseUidBytes (43#8#uscalar :: rest) = parseDigitsAfterSign false (bytes.val.drop (1#usize : Usize).val) := by
          rw [hList]
          simp [Spec.parseUidBytes, parseDigitsAfterSign, h43]
          cases rest <;> rfl
        rw [hEq]
        exact hAfter
      · rename_i x hNotMinus hNotPlus
        simp only [Aeneas.Std.bind_ok]
        have hFirstNe45 : first.val ≠ 45 := fun h => hNotMinus (UScalar.eq_of_val_eq h)
        have hFirstNe43 : first.val ≠ 43 := fun h => hNotPlus (UScalar.eq_of_val_eq h)
        have hAfter := parse_bytes_after_sign bytes false 0#usize (by scalar_tac)
        have hEq : Spec.parseUidBytes (first :: rest) = parseDigitsAfterSign false (bytes.val.drop (0#usize : Usize).val) := by
          rw [hList]
          simp [Spec.parseUidBytes, parseDigitsAfterSign, hFirstNe45, hFirstNe43]
          rfl
        rw [hEq]
        exact hAfter

theorem parse_refines (text : Str) :
    actor.actor_path_uid.ActorPathUid.parse text
      ⦃ opt =>
        match Spec.parseUidBytes text.val with
        | none => opt = none
        | some v => ∃ uid, opt = some uid ∧ uid.value.val = v ∧ -2147483648 ≤ v ∧ v ≤ 2147483647 ⦄ := by
  unfold actor.actor_path_uid.ActorPathUid.parse
  simp only [core.str.Str.as_bytes]
  have hBind := Aeneas.Std.bind_ok (α := Slice U8) text actor.actor_path_uid.ActorPathUid.parse_bytes
  exact Eq.mpr (congrArg (fun m => WP.spec m _) hBind) (parse_bytes_refines text)

/-- The Aeneas-extracted `ActorPathUid::parse_bytes` returns `some _` if and only if
`ActorPathUid.Spec.isValidUidBytes` holds on `bytes.val`. -/
theorem parse_bytes_accepts_iff_predicate (bytes : Slice U8) :
    actor.actor_path_uid.ActorPathUid.parse_bytes bytes
      ⦃ opt => (∃ uid, opt = some uid) ↔ Spec.isValidUidBytes bytes.val = true ⦄ := by
  apply WP.spec_mono (parse_bytes_refines bytes)
  intro opt hOpt
  cases hSpec : Spec.parseUidBytes bytes.val with
  | none =>
    simp only [hSpec] at hOpt
    subst hOpt
    simp [Spec.isValidUidBytes, hSpec]
  | some v =>
    simp only [hSpec] at hOpt
    obtain ⟨uid, rfl, _⟩ := hOpt
    simp [Spec.isValidUidBytes, hSpec]

/-- The Aeneas-extracted `ActorPathUid::parse` returns `some _` if and only if
`ActorPathUid.Spec.isValidUidBytes` holds on `text.val`. -/
theorem constructor_accepts_iff_predicate (text : Str) :
    actor.actor_path_uid.ActorPathUid.parse text
      ⦃ opt => (∃ uid, opt = some uid) ↔ Spec.isValidUidBytes text.val = true ⦄ := by
  apply WP.spec_mono (parse_refines text)
  intro opt hOpt
  cases hSpec : Spec.parseUidBytes text.val with
  | none =>
    simp only [hSpec] at hOpt
    subst hOpt
    simp [Spec.isValidUidBytes, hSpec]
  | some v =>
    simp only [hSpec] at hOpt
    obtain ⟨uid, rfl, _⟩ := hOpt
    simp [Spec.isValidUidBytes, hSpec]

theorem parse_bytes_rejects_empty (bytes : Slice U8) (h : bytes.val = []) :
    actor.actor_path_uid.ActorPathUid.parse_bytes bytes ⦃ opt => opt = none ⦄ := by
  simpa [h, Spec.parseUidBytes] using parse_bytes_refines bytes

theorem parse_bytes_rejects_non_digit_single (bytes : Slice U8) (b : U8)
    (h : bytes.val = [b]) (hNotDigit : b.val < 48 ∨ b.val > 57) :
    actor.actor_path_uid.ActorPathUid.parse_bytes bytes ⦃ opt => opt = none ⦄ := by
  have hNotAscii : ¬(48 ≤ b.val ∧ b.val ≤ 57) := by
    intro hA; cases hNotDigit <;> scalar_tac
  have hDecNone : Spec.decodeBmpDecimalDigit [b] = none := by
    simp only [Spec.decodeBmpDecimalDigit, hNotAscii, ↓reduceIte]
    split <;> simp
  have hSpecNone : Spec.parseUidBytes [b] = none := by
    simp only [Spec.parseUidBytes]
    by_cases hSign : b.val = 45 ∨ b.val = 43
    · simp [hSign]
    · simp only [hSign, ↓reduceIte]
      rw [Spec.foldDigits_cons, hDecNone]
  simpa [h, hSpecNone] using parse_bytes_refines bytes

end ActorPathUid.Proofs
