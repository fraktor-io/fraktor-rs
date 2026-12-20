import HeavyQueueGuard
import ActorSystemName.Funs
import ActorSystemName.Spec
/-
Proofs that the ActorSystem name validation rule satisfies the invariants of
`crates/fraktor-actor/specs/actor_system_name.qnt` (GAP-LC-003, #132) and
that the Aeneas-extracted `InvalidActorSystemNameException::check` refines
`isValidSystemName` for all byte slices of arbitrary length.

| `actor_system_name.qnt`         | theorem                                  |
|---------------------------------|------------------------------------------|
| `emptyAlwaysRejected`           | `empty_rejected`                         |
| `leadingSymbolAlwaysRejected`   | `leading_hyphen_rejected`, `leading_underscore_rejected` |
| `invalidInnerAlwaysRejected`    | `invalid_inner_rejected`                 |
| `validAlwaysAccepted`           | `valid_single_accepted`, `valid_iff_head_alnum_and_tail_inner` |
| `outcomeMatchesPredicate`       | `rust_check_matches_spec`, `is_valid_name_bytes_refines`, `constructor_accepts_iff_predicate` |
-/

namespace ActorSystemName.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_kernel ActorSystemName.Spec

theorem empty_rejected : isValidSystemName [] = false := rfl

theorem leading_hyphen_rejected (rest : List CharClass) :
    isValidSystemName (.hyphen :: rest) = false := rfl

theorem leading_underscore_rejected (rest : List CharClass) :
    isValidSystemName (.underscore :: rest) = false := rfl

theorem leading_other_rejected (rest : List CharClass) :
    isValidSystemName (.other :: rest) = false := rfl

theorem invalid_inner_rejected (first : CharClass) (pre suf : List CharClass) :
    isValidSystemName (first :: (pre ++ .other :: suf)) = false := by
  simp [isValidSystemName, isInnerAllowed]

theorem valid_single_accepted : isValidSystemName [.asciiAlnum] = true := rfl

theorem valid_iff_head_alnum_and_tail_inner (chars : List CharClass) :
    isValidSystemName chars = true ↔
      ∃ rest, chars = .asciiAlnum :: rest ∧ ∀ c ∈ rest, isInnerAllowed c = true := by
  cases chars with
  | nil =>
      simp [isValidSystemName]
  | cons first rest =>
      cases first <;> simp [isValidSystemName, isLeadingAllowed]

theorem append_inner_preserves_valid (chars : List CharClass) (c : CharClass)
    (hValid : isValidSystemName chars = true) (hInner : isInnerAllowed c = true) :
    isValidSystemName (chars ++ [c]) = true := by
  cases chars with
  | nil =>
      simp [isValidSystemName] at hValid
  | cons first rest =>
      simp [isValidSystemName] at hValid ⊢
      exact ⟨hValid.1, hValid.2, hInner⟩

private theorem classify_leading (c : Char) :
    isLeadingAllowed (classifyChar c) = isAsciiAlnum c := by
  unfold classifyChar
  by_cases hAlnum : isAsciiAlnum c = true
  · simp [hAlnum, isLeadingAllowed]
  · simp only [hAlnum, Bool.false_eq_true, ↓reduceIte]
    by_cases hHyphen : (c == '-') = true
    · simp [hHyphen, isLeadingAllowed]
    · simp only [hHyphen, Bool.false_eq_true, ↓reduceIte]
      by_cases hUnderscore : (c == '_') = true
      · simp [hUnderscore, isLeadingAllowed]
      · simp [hUnderscore, isLeadingAllowed]

private theorem classify_inner (c : Char) :
    isInnerAllowed (classifyChar c) = (isAsciiAlnum c || c == '-' || c == '_') := by
  unfold classifyChar
  by_cases hAlnum : isAsciiAlnum c = true
  · simp [hAlnum, isInnerAllowed]
  · simp only [hAlnum, Bool.false_eq_true, ↓reduceIte, Bool.false_or]
    by_cases hHyphen : (c == '-') = true
    · simp [hHyphen, isInnerAllowed]
    · simp only [hHyphen, Bool.false_eq_true, ↓reduceIte, Bool.false_or]
      by_cases hUnderscore : (c == '_') = true
      · simp [hUnderscore, isInnerAllowed]
      · simp [hUnderscore, isInnerAllowed]

private theorem all_inner_map (rest : List Char) :
    (rest.map classifyChar).all isInnerAllowed =
      rest.all (fun c => isAsciiAlnum c || c == '-' || c == '_') := by
  induction rest with
  | nil => rfl
  | cons hd tl ih =>
      simp [List.all, classify_inner, ih]

theorem rust_check_matches_spec (chars : List Char) :
    rustCheckChars chars = isValidSystemName (chars.map classifyChar) := by
  cases chars with
  | nil => rfl
  | cons first rest =>
      simp only [rustCheckChars, List.map_cons, isValidSystemName, classify_leading, all_inner_map]

private theorem is_ascii_alnum_byte_refines (byte : U8) :
    kernel.actor.actor_system.invalid_actor_system_name_exception.is_ascii_alnum_byte byte =
      ok (isAsciiAlnumByte byte) := by
  unfold kernel.actor.actor_system.invalid_actor_system_name_exception.is_ascii_alnum_byte
    isAsciiAlnumByte
  repeat' split
  all_goals
    congr 1
    apply Bool.eq_iff_iff.mpr
    simp only [eq_self, Bool.false_eq_true, decide_eq_true_eq, true_iff, false_iff]
    first
    | (exfalso; scalar_tac)
    | exact Or.inl ⟨by scalar_tac, by scalar_tac⟩
    | exact Or.inr (Or.inl ⟨by scalar_tac, by scalar_tac⟩)
    | (intro h; rcases h with ⟨_, _⟩ | ⟨_, _⟩ | ⟨_, _⟩ <;> scalar_tac)
    | (constructor
       · intro h
         exact Or.inr (Or.inr ⟨by scalar_tac, by scalar_tac⟩)
       · intro h
         rcases h with ⟨_, _⟩ | ⟨_, _⟩ | ⟨_, _⟩ <;> scalar_tac)

private theorem is_inner_name_byte_refines (byte : U8) :
    kernel.actor.actor_system.invalid_actor_system_name_exception.is_inner_name_byte byte =
      ok (isInnerAllowed (classifyByte byte)) := by
  unfold kernel.actor.actor_system.invalid_actor_system_name_exception.is_inner_name_byte
  rw [is_ascii_alnum_byte_refines, bind_ok]
  unfold classifyByte
  cases hAlnum : isAsciiAlnumByte byte
  · simp only [Bool.false_eq_true, ↓reduceIte]
    by_cases h45 : byte = 45#u8
    · subst h45
      simp [isInnerAllowed]
    · have h45v : byte.val ≠ 45 := fun h => h45 (UScalar.eq_of_val_eq h)
      simp only [h45, h45v, ↓reduceIte]
      by_cases h95 : byte = 95#u8
      · subst h95
        simp [isInnerAllowed]
      · have h95v : byte.val ≠ 95 := fun h => h95 (UScalar.eq_of_val_eq h)
        simp [h95, h95v, isInnerAllowed]
  · simp [isInnerAllowed]

private theorem classify_byte_leading (b : U8) :
    isLeadingAllowed (classifyByte b) = isAsciiAlnumByte b := by
  unfold classifyByte
  cases hAlnum : isAsciiAlnumByte b
  · simp only [Bool.false_eq_true, ↓reduceIte]
    by_cases h45 : b.val = 45
    · simp [h45, isLeadingAllowed]
    · simp only [h45, ↓reduceIte]
      by_cases h95 : b.val = 95 <;> simp [h95, isLeadingAllowed]
  · simp [isLeadingAllowed]

private theorem is_valid_name_bytes_loop_refines (bytes : Slice U8) (index : Usize)
    (hIdx : index.val ≤ bytes.length) :
    kernel.actor.actor_system.invalid_actor_system_name_exception.is_valid_name_bytes_loop bytes index
      ⦃ ok_flag => ok_flag = ((bytes.val.drop index.val).map classifyByte).all isInnerAllowed ⦄ := by
  unfold kernel.actor.actor_system.invalid_actor_system_name_exception.is_valid_name_bytes_loop
  refine loop.spec_decr_nat
    (fun idx : Usize => bytes.length - idx.val)
    (fun idx =>
      idx.val ≤ bytes.length ∧
      ((bytes.val.drop idx.val).map classifyByte).all isInnerAllowed =
        ((bytes.val.drop index.val).map classifyByte).all isInnerAllowed)
    _ _ _ ?_ ?_
  · rintro idx ⟨hIdx', hEq⟩
    unfold kernel.actor.actor_system.invalid_actor_system_name_exception.is_valid_name_bytes_loop.body
    dsimp only
    split
    · rename_i hLt
      have hLtVal : idx.val < bytes.length := by scalar_tac
      step as ⟨byte, hByte⟩
      have hDrop : bytes.val.drop idx.val = byte :: bytes.val.drop (idx.val + 1) := by
        rw [← List.cons_getElem_drop_succ (h := hLtVal), hByte]
      rw [is_inner_name_byte_refines, bind_ok]
      cases hInner : isInnerAllowed (classifyByte byte)
      · simp only [Bool.false_eq_true, ↓reduceIte, WP.spec_ok]
        rw [← hEq, hDrop]
        simp [hInner]
      · simp only [↓reduceIte]
        step as ⟨idx1, hIdx1⟩
        have hIdx1Val : idx1.val = idx.val + 1 := by scalar_tac
        refine ⟨by scalar_tac, ?_, by scalar_tac⟩
        rw [← hEq, hDrop, hIdx1Val]
        simp [hInner]
    · rename_i hNotLt
      have hDropNil : bytes.val.drop idx.val = [] := List.drop_eq_nil_of_le (by scalar_tac)
      simp only [WP.spec_ok]
      rw [← hEq, hDropNil]
      rfl
  · exact ⟨hIdx, rfl⟩

/-- The Aeneas-extracted byte validator agrees with `ActorSystemName.Spec.isValidSystemName`
for every byte slice of arbitrary length. -/
theorem is_valid_name_bytes_refines (bytes : Slice U8) :
    kernel.actor.actor_system.invalid_actor_system_name_exception.is_valid_name_bytes bytes
      ⦃ ok_flag => ok_flag = isValidSystemName (bytes.val.map classifyByte) ⦄ := by
  unfold kernel.actor.actor_system.invalid_actor_system_name_exception.is_valid_name_bytes
  step as ⟨empty, hEmpty⟩
  split
  · rename_i hIsEmpty
    have hNil : bytes.val = [] := by
      cases hList : bytes.val with
      | nil => rfl
      | cons x xs =>
        simp [hList, Slice.length, hIsEmpty] at hEmpty
    simp [WP.spec_ok, hNil, isValidSystemName]
  · rename_i hNonEmpty
    cases hList : bytes.val with
    | nil =>
      exfalso
      apply hNonEmpty
      simp [hList, Slice.length] at hEmpty
      exact hEmpty
    | cons first rest =>
      have hLen : bytes.length = rest.length + 1 := by simp [Slice.length, hList]
      step as ⟨b0, hB0⟩
      have hB0Eq : b0 = first := by simpa [hList] using hB0
      rw [hB0Eq, is_ascii_alnum_byte_refines, bind_ok]
      cases hLead : isAsciiAlnumByte first
      · simp only [Bool.false_eq_true, ↓reduceIte, WP.spec_ok]
        simp [isValidSystemName, classify_byte_leading, hLead]
      · simp only [↓reduceIte]
        have hDrop1 : bytes.val.drop (1#usize : Usize).val = rest := by simp [hList]
        apply WP.spec_mono (is_valid_name_bytes_loop_refines bytes 1#usize (by scalar_tac))
        intro ok_flag hLoop
        simpa [hList, hDrop1, isValidSystemName, classify_byte_leading, hLead] using hLoop

/-- The Aeneas-extracted `InvalidActorSystemNameException::check` accepts `text` (`Ok ()`)
if and only if `ActorSystemName.Spec.isValidSystemName` holds on its classified bytes. -/
theorem constructor_accepts_iff_predicate (text : Str)
    (hUtf8 : ∃ s, alloc.string.String.Insts.CoreConvertFromShared0Str.from text = ok s) :
    kernel.actor.actor_system.invalid_actor_system_name_exception.InvalidActorSystemNameException.check text
      ⦃ res => res = .Ok () ↔ isValidSystemName (text.val.map classifyByte) = true ⦄ := by
  unfold kernel.actor.actor_system.invalid_actor_system_name_exception.InvalidActorSystemNameException.check
  simp only [core.str.Str.as_bytes]
  have hBind := Aeneas.Std.bind_ok (α := Slice U8) text (fun s : Slice U8 => (do
    let b ← kernel.actor.actor_system.invalid_actor_system_name_exception.is_valid_name_bytes s
    if b then ok (core.result.Result.Ok ())
    else do
      let s1 ← alloc.string.String.Insts.CoreConvertFromShared0Str.from text
      ok (core.result.Result.Err { «name» := s1 })
    : Result (core.result.Result Unit
        kernel.actor.actor_system.invalid_actor_system_name_exception.InvalidActorSystemNameException)))
  refine Eq.mpr (congrArg (fun m => WP.spec m _) hBind) ?_
  apply WP.spec_bind (is_valid_name_bytes_refines text)
  intro valid hValid
  cases hSpec : isValidSystemName (text.val.map classifyByte)
  · rw [hSpec] at hValid
    subst hValid
    obtain ⟨s, hs⟩ := hUtf8
    simp only [Bool.false_eq_true, ↓reduceIte]
    rw [hs, bind_ok]
    simp [WP.spec_ok]
  · rw [hSpec] at hValid
    subst hValid
    simp [WP.spec_ok]

end ActorSystemName.Proofs
