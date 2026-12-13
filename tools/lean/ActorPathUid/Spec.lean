import HeavyQueueGuard
import Aeneas

/-!
Pure specification of `parseUidBytes` from `crates/fraktor-actor/specs/actor_address.qnt`.
Accepts an optional leading `+` (43) or `-` (45) followed by one or more ASCII decimal
digits (`48..=57`) whose signed value lies in `[-2147483648, 2147483647]`.
-/

namespace ActorPathUid.Spec

open Aeneas.Std

def foldDigits (limit : Int) : List U8 → Int → Option Int
  | [], acc => some acc
  | byte :: rest, acc =>
    if byte.val < 48 ∨ byte.val > 57 then none
    else
      let nextAcc := acc * 10 + ((byte.val : Int) - 48)
      if nextAcc > limit then none
      else foldDigits limit rest nextAcc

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

theorem foldDigits_bounds (limit : Int) (digits : List U8) (acc : Int) (res : Int)
    (hAccLo : 0 ≤ acc) (hAccHi : acc ≤ limit)
    (h : foldDigits limit digits acc = some res) :
    0 ≤ res ∧ res ≤ limit := by
  induction digits generalizing acc with
  | nil =>
    simp [foldDigits] at h
    subst h
    exact ⟨hAccLo, hAccHi⟩
  | cons byte rest ih =>
    simp only [foldDigits] at h
    split at h
    · contradiction
    · rename_i hDigit
      split at h
      · contradiction
      · rename_i hBound
        have hGe : 48 ≤ byte.val := Nat.le_of_not_lt (fun hlt => hDigit (Or.inl hlt))
        have hNextLo : 0 ≤ acc * 10 + ((byte.val : Int) - 48) := by scalar_tac
        have hNextHi : acc * 10 + ((byte.val : Int) - 48) ≤ limit := by scalar_tac
        exact ih (acc * 10 + ((byte.val : Int) - 48)) hNextLo hNextHi h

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
