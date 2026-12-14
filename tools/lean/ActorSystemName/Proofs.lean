import HeavyQueueGuard
/-
Proofs that the ActorSystem name validation rule satisfies the invariants of
`crates/fraktor-actor/specs/actor_system_name.qnt` (GAP-LC-003, #132) and
that `InvalidActorSystemNameException::check` refines `isValidSystemName`
for all character lists of arbitrary length.

| `actor_system_name.qnt`         | theorem                                  |
|---------------------------------|------------------------------------------|
| `emptyAlwaysRejected`           | `empty_rejected`                         |
| `leadingSymbolAlwaysRejected`   | `leading_hyphen_rejected`, `leading_underscore_rejected` |
| `invalidInnerAlwaysRejected`    | `invalid_inner_rejected`                 |
| `validAlwaysAccepted`           | `valid_single_accepted`, `valid_iff_head_alnum_and_tail_inner` |
| `outcomeMatchesPredicate`       | `rust_check_matches_spec`                |
-/
import ActorSystemName.Spec

namespace ActorSystemName.Proofs

open ActorSystemName.Spec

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

end ActorSystemName.Proofs
