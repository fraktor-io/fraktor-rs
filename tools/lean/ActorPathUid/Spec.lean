import HeavyQueueGuard
import Aeneas

/-!
Pure specification of `parseUidBytes` from `crates/fraktor-actor/specs/actor_address.qnt`.
Accepts an optional leading ASCII `+` (43) or `-` (45) followed by one or more
UTF-8-encoded Unicode BMP `Nd` decimal digits whose signed value lies in
`[-2147483648, 2147483647]`.
-/

namespace ActorPathUid.Spec

open Aeneas.Std

def bmpDecimalDigitZeros : List Nat :=
  [ 48, 1632, 1776, 1984, 2406, 2534, 2662, 2790, 2918, 3046, 3174, 3302,
    3430, 3558, 3664, 3792, 3872, 4160, 4240, 6112, 6160, 6470, 6608, 6784,
    6800, 6992, 7088, 7232, 7248, 42528, 43216, 43264, 43472, 43504, 43600,
    44016, 65296 ]

def bmpDecimalDigitFrom (cp : Nat) : List Nat → Option Nat
  | [] => none
  | base :: rest =>
    if base ≤ cp ∧ cp ≤ base + 9 then some (cp - base)
    else bmpDecimalDigitFrom cp rest

def bmpDecimalDigit (cp : Nat) : Option Nat :=
  bmpDecimalDigitFrom cp bmpDecimalDigitZeros

theorem bmpDecimalDigitFrom_le_nine (cp : Nat) (bases : List Nat) (d : Nat)
    (h : bmpDecimalDigitFrom cp bases = some d) : d ≤ 9 := by
  induction bases with
  | nil => simp [bmpDecimalDigitFrom] at h
  | cons base rest ih =>
    simp only [bmpDecimalDigitFrom] at h
    split at h
    · rename_i hRange
      simp only [Option.some.injEq] at h
      subst h
      scalar_tac
    · exact ih h

theorem bmpDecimalDigit_le_nine (cp : Nat) (d : Nat)
    (h : bmpDecimalDigit cp = some d) : d ≤ 9 :=
  bmpDecimalDigitFrom_le_nine cp bmpDecimalDigitZeros d h

def decodeBmpDecimalDigit : List U8 → Option (Nat × Nat)
  | [] => none
  | b0 :: rest =>
    if 48 ≤ b0.val ∧ b0.val ≤ 57 then
      some (b0.val - 48, 1)
    else if 194 ≤ b0.val ∧ b0.val ≤ 223 then
      match rest with
      | b1 :: _ =>
        if 128 ≤ b1.val ∧ b1.val ≤ 191 then
          let cp := (b0.val - 192) * 64 + (b1.val - 128)
          match bmpDecimalDigit cp with
          | some d => some (d, 2)
          | none => none
        else none
      | [] => none
    else if 224 ≤ b0.val ∧ b0.val ≤ 239 then
      match rest with
      | b1 :: b2 :: _ =>
        let minB1 := if b0.val = 224 then 160 else 128
        if minB1 ≤ b1.val ∧ b1.val ≤ 191 ∧ 128 ≤ b2.val ∧ b2.val ≤ 191 then
          let cp := (b0.val - 224) * 4096 + (b1.val - 128) * 64 + (b2.val - 128)
          match bmpDecimalDigit cp with
          | some d => some (d, 3)
          | none => none
        else none
      | _ => none
    else none

theorem decodeBmpDecimalDigit_props (bytes : List U8) (d w : Nat)
    (h : decodeBmpDecimalDigit bytes = some (d, w)) :
    d ≤ 9 ∧ 1 ≤ w ∧ w ≤ bytes.length := by
  cases bytes with
  | nil => simp [decodeBmpDecimalDigit] at h
  | cons b0 rest =>
    simp only [decodeBmpDecimalDigit] at h
    split at h
    · simp only [Option.some.injEq, Prod.mk.injEq] at h
      obtain ⟨rfl, rfl⟩ := h
      exact ⟨by scalar_tac, by decide, by scalar_tac⟩
    · split at h
      · cases rest with
        | nil => simp at h
        | cons b1 rest1 =>
          simp only at h
          split at h
          · cases hDig : bmpDecimalDigit ((b0.val - 192) * 64 + (b1.val - 128)) with
            | none => simp [hDig] at h
            | some dig =>
              simp only [hDig, Option.some.injEq, Prod.mk.injEq] at h
              obtain ⟨rfl, rfl⟩ := h
              exact ⟨bmpDecimalDigit_le_nine _ _ hDig, by decide, by simp⟩
          · simp at h
      · split at h
        · cases rest with
          | nil => simp at h
          | cons b1 rest1 =>
            cases rest1 with
            | nil => simp at h
            | cons b2 rest2 =>
              dsimp only at h
              by_cases hRange :
                  (if b0.val = 224 then 160 else 128) ≤ b1.val ∧
                  b1.val ≤ 191 ∧ 128 ≤ b2.val ∧ b2.val ≤ 191
              · cases hDig : bmpDecimalDigit ((b0.val - 224) * 4096 + (b1.val - 128) * 64 + (b2.val - 128)) with
                | none => simp [hRange, hDig] at h
                | some dig =>
                  simp [hRange, hDig] at h
                  obtain ⟨rfl, rfl⟩ := h
                  exact ⟨bmpDecimalDigit_le_nine _ _ hDig, by decide, by simp⟩
              · simp [hRange] at h
        · simp at h

def foldDigits (limit : Int) (bytes : List U8) (acc : Int) : Option Int :=
  match bytes with
  | [] => some acc
  | b :: bs =>
    match hDec : decodeBmpDecimalDigit (b :: bs) with
    | none => none
    | some (digit, width) =>
      let nextAcc := acc * 10 + (digit : Int)
      if nextAcc > limit then none
      else foldDigits limit ((b :: bs).drop width) nextAcc
termination_by bytes.length
decreasing_by
  have ⟨_, hWPos, hWLe⟩ := decodeBmpDecimalDigit_props (b :: bs) digit width hDec
  simp only [List.length_drop]
  scalar_tac

theorem foldDigits_cons (limit : Int) (b : U8) (bs : List U8) (acc : Int) :
    foldDigits limit (b :: bs) acc =
      match decodeBmpDecimalDigit (b :: bs) with
      | none => none
      | some (digit, width) =>
        if acc * 10 + (digit : Int) > limit then none
        else foldDigits limit ((b :: bs).drop width) (acc * 10 + (digit : Int)) := by
  rw [foldDigits.eq_def]
  dsimp only
  split <;> rename_i hDec <;> simp [hDec]

theorem foldDigits_bounds (limit : Int) (bytes : List U8) (acc : Int) (res : Int)
    (hAccLo : 0 ≤ acc) (hAccHi : acc ≤ limit)
    (h : foldDigits limit bytes acc = some res) :
    0 ≤ res ∧ res ≤ limit := by
  induction n : bytes.length using Nat.strong_induction_on generalizing bytes acc with
  | ind k ih =>
    unfold foldDigits at h
    cases bytes with
    | nil =>
      simp only [Option.some.injEq] at h
      subst h
      exact ⟨hAccLo, hAccHi⟩
    | cons b bs =>
      dsimp only at h
      split at h
      · contradiction
      · rename_i digit width hDec
        split at h
        · contradiction
        · rename_i hBound
          have ⟨hDigLe, hWPos, hWLe⟩ := decodeBmpDecimalDigit_props (b :: bs) digit width hDec
          have hDropLt : ((b :: bs).drop width).length < k := by
            rw [← n, List.length_drop]
            scalar_tac
          have hNextLo : 0 ≤ acc * 10 + (digit : Int) := by scalar_tac
          have hNextHi : acc * 10 + (digit : Int) ≤ limit := by scalar_tac
          exact ih ((b :: bs).drop width).length hDropLt ((b :: bs).drop width) (acc * 10 + (digit : Int))
            hNextLo hNextHi h rfl

def parseUidBytes (bytes : List U8) : Option Int :=
  match bytes with
  | [] => none
  | first :: rest =>
    let negative := first.val = 45
    let hasSign := first.val = 45 ∨ first.val = 43
    let digits := if hasSign then rest else first :: rest
    let limit : Int := if negative then 2147483648 else 2147483647
    match digits with
    | [] => none
    | _ :: _ =>
      match foldDigits limit digits 0 with
      | none => none
      | some mag => some (if negative then -mag else mag)

def isValidUidBytes (bytes : List U8) : Bool :=
  (parseUidBytes bytes).isSome

theorem parseUidBytes_in_i32_range (bytes : List U8) (v : Int)
    (h : parseUidBytes bytes = some v) :
    -2147483648 ≤ v ∧ v ≤ 2147483647 := by
  cases bytes with
  | nil => simp [parseUidBytes] at h
  | cons first rest =>
    simp only [parseUidBytes] at h
    cases hDigits : (if first.val = 45 ∨ first.val = 43 then rest else first :: rest) with
    | nil =>
      rw [hDigits] at h
      simp at h
    | cons d ds =>
      rw [hDigits] at h
      cases hFold : foldDigits (if first.val = 45 then 2147483648 else 2147483647) (d :: ds) 0 with
      | none =>
        rw [hFold] at h
        simp at h
      | some mag =>
        rw [hFold] at h
        simp only [Option.some.injEq] at h
        by_cases hNeg : first.val = 45
        · simp only [hNeg, ↓reduceIte] at hFold h
          have ⟨hLo, hHi⟩ := foldDigits_bounds 2147483648 (d :: ds) 0 mag (by decide) (by decide) hFold
          subst h
          scalar_tac
        · simp only [hNeg, ↓reduceIte] at hFold h
          have ⟨hLo, hHi⟩ := foldDigits_bounds 2147483647 (d :: ds) 0 mag (by decide) (by decide) hFold
          subst h
          scalar_tac

end ActorPathUid.Spec
