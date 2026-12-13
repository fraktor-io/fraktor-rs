import HeavyQueueGuard
import RestartHistory.Funs
import ActorPathUid.Spec

/-!
Refinement of `parseUidBytes` and `parseActorPath` in
`crates/fraktor-actor/specs/actor_address.qnt`.
Proves that `ActorPathUid::parse_bytes` and `ActorPathUid::parse` never overflow
or panic and agree with `ActorPathUid.Spec.parseUidBytes` for every byte slice.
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
        step as ⟨byte, hByte⟩
        have hDrop : bytes.val.drop idx.val = byte :: bytes.val.drop (idx.val + 1) := by
          rw [← List.cons_getElem_drop_succ (h := hLtVal), hByte]
        split
        · rename_i hByteGe
          split
          · rename_i hByteLe
            step as ⟨i1, hi1⟩
            step with UScalar.hcast_inBounds_spec .I64 i1 (by scalar_tac) as ⟨digit, hDigit⟩
            step as ⟨i2, hi2⟩
            step as ⟨next_acc, hNextAcc⟩
            have hNotBad : ¬(byte.val < 48 ∨ byte.val > 57) := by
              intro hOr
              cases hOr <;> scalar_tac
            have hNextVal : next_acc.val = a.val * 10 + ((byte.val : Int) - 48) := by
              scalar_tac
            split
            · rename_i hOver
              refine (WP.spec_ok _).2 ⟨hIdx', by simp, ?_, by scalar_tac⟩
              intro res hRes
              apply hImp
              simp only [loopMatches, hValid, ↓reduceIte, hDrop, Spec.foldDigits, hNotBad] at hRes ⊢
              have hOverInt : a.val * 10 + ((byte.val : Int) - 48) > limit.val := by scalar_tac
              simp only [hOverInt, ↓reduceIte]
              simpa [loopMatches] using hRes
            · rename_i hNotOver
              step as ⟨idx1, hIdx1⟩
              refine ⟨by scalar_tac, fun _ => ⟨by scalar_tac, by scalar_tac⟩, ?_, by scalar_tac⟩
              intro res hRes
              apply hImp
              simp only [loopMatches, hValid, ↓reduceIte, hDrop, Spec.foldDigits, hNotBad] at hRes ⊢
              have hNotOverInt : ¬(a.val * 10 + ((byte.val : Int) - 48) > limit.val) := by scalar_tac
              simp only [hNotOverInt, ↓reduceIte]
              have hIdx1Val : idx1.val = idx.val + 1 := by scalar_tac
              simpa [hIdx1Val, hNextVal] using hRes
          · rename_i hByteGt
            refine (WP.spec_ok _).2 ⟨hIdx', by simp, ?_, by scalar_tac⟩
            intro res hRes
            apply hImp
            simp only [loopMatches, hValid, ↓reduceIte, hDrop, Spec.foldDigits] at hRes ⊢
            have hBad : byte.val < 48 ∨ byte.val > 57 := Or.inr (by scalar_tac)
            simp only [hBad, ↓reduceIte]
            simpa [loopMatches] using hRes
        · rename_i hByteLt
          refine (WP.spec_ok _).2 ⟨hIdx', by simp, ?_, by scalar_tac⟩
          intro res hRes
          apply hImp
          simp only [loopMatches, hValid, ↓reduceIte, hDrop, Spec.foldDigits] at hRes ⊢
          have hBad : byte.val < 48 ∨ byte.val > 57 := Or.inl (by scalar_tac)
          simp only [hBad, ↓reduceIte]
          simpa [loopMatches] using hRes
      · rename_i hNotValid
        have hVFalse : v = false := by cases v <;> simp_all
        refine (WP.spec_ok _).2 ?_
        apply hImp
        simp [loopMatches, hVFalse]
    · rename_i hNotLt
      have hEq : idx.val = bytes.length := by scalar_tac
      refine (WP.spec_ok _).2 ?_
      apply hImp
      cases v
      · simp [loopMatches]
      · simp [loopMatches, hEq, Spec.foldDigits]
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
      · -- first = '-' (45)
        simp only [Aeneas.Std.bind_ok]
        have h45 : (45#8#uscalar : U8).val = 45 := rfl
        have hAfter := parse_bytes_after_sign bytes true 1#usize (by scalar_tac)
        have hEq : Spec.parseUidBytes (45#8#uscalar :: rest) = parseDigitsAfterSign true (bytes.val.drop (1#usize : Usize).val) := by
          rw [hList]
          simp [Spec.parseUidBytes, parseDigitsAfterSign, h45]
          cases rest <;> rfl
        rw [hEq]
        exact hAfter
      · -- first = '+' (43)
        simp only [Aeneas.Std.bind_ok]
        have h43 : (43#8#uscalar : U8).val = 43 := rfl
        have hAfter := parse_bytes_after_sign bytes false 1#usize (by scalar_tac)
        have hEq : Spec.parseUidBytes (43#8#uscalar :: rest) = parseDigitsAfterSign false (bytes.val.drop (1#usize : Usize).val) := by
          rw [hList]
          simp [Spec.parseUidBytes, parseDigitsAfterSign, h43]
          cases rest <;> rfl
        rw [hEq]
        exact hAfter
      · -- other first byte (not '-' and not '+')
        rename_i x hNotMinus hNotPlus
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

theorem parse_bytes_rejects_empty (bytes : Slice U8) (h : bytes.val = []) :
    actor.actor_path_uid.ActorPathUid.parse_bytes bytes ⦃ opt => opt = none ⦄ := by
  simpa [h, Spec.parseUidBytes] using parse_bytes_refines bytes

theorem parse_bytes_rejects_non_digit_single (bytes : Slice U8) (b : U8)
    (h : bytes.val = [b]) (hNotDigit : b.val < 48 ∨ b.val > 57) :
    actor.actor_path_uid.ActorPathUid.parse_bytes bytes ⦃ opt => opt = none ⦄ := by
  have hSpecNone : Spec.parseUidBytes [b] = none := by
    simp only [Spec.parseUidBytes]
    by_cases hSign : b.val = 45 ∨ b.val = 43
    · simp [hSign]
    · simp [hSign, Spec.foldDigits, hNotDigit]
  simpa [h, hSpecNone] using parse_bytes_refines bytes

end ActorPathUid.Proofs
