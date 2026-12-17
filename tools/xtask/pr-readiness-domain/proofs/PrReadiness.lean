-- SPDX-License-Identifier: Apache-2.0
-- Abstract decisions. No claim of correspondence to extracted Rust.
namespace PrReadiness
inductive Verdict where
  | error | failure | pending | success
  deriving DecidableEq
open Verdict

inductive Merge where
  | mergeable | conflicting | unknown | invalid
  deriving DecidableEq

def decideStatus (complete : Bool) (m : Merge) (paginated blocked : Bool) : Verdict :=
  if !complete || m == .invalid then error
  else if m == .conflicting || blocked then failure
  else if paginated then pending
  else if m == .unknown then pending
  else success

theorem greenRequiresEvidence (c p b : Bool) (m : Merge) :
    decideStatus c m p b = success → c = true ∧ m = .mergeable ∧ p = false ∧ b = false := by
  cases c <;> cases m <;> cases p <;> cases b <;> decide

theorem pendingExactly (c p b : Bool) (m : Merge) :
    decideStatus c m p b = pending ↔ c = true ∧ (m = .unknown ∨ (m = .mergeable ∧ p = true)) ∧ b = false := by
  cases c <;> cases m <;> cases p <;> cases b <;> decide

theorem blockedUnknown (p : Bool) : decideStatus true .unknown p true = failure := by
  cases p <;> decide

def rank : Verdict → Nat
  | .error => 0
  | .failure => 1
  | .pending => 2
  | .success => 3

def combine (a b : Verdict) : Verdict := if rank a ≤ rank b then a else b

theorem combinedGreen (a b : Verdict) : combine a b = success ↔ a = success ∧ b = success := by
  cases a <;> cases b <;> decide

#print axioms pendingExactly
#print axioms blockedUnknown
#print axioms combinedGreen

def acceptListing (initial short equalMap : Bool) : Bool :=
  (initial && short) || (!initial && equalMap)

theorem pagedRequiresConfirmation (i e : Bool) :
    acceptListing i false e = true → i = false ∧ e = true := by
  cases i <;> cases e <;> decide

def correction (last : Verdict) : Verdict := if last = success then pending else last

theorem noGreenCorrection (v : Verdict) : correction v ≠ success := by
  cases v <;> decide

theorem failureUnaffected : correction failure = failure := by decide

#print axioms greenRequiresEvidence
#print axioms pagedRequiresConfirmation
#print axioms noGreenCorrection
#print axioms failureUnaffected
end PrReadiness

namespace PrReadiness
def afterLost (observed : Verdict) (matchesEcho : Bool) : Verdict :=
  if matchesEcho then observed else correction observed

theorem lossWithoutEvidence (observed : Verdict) : afterLost observed false ≠ Verdict.success := by
  cases observed <;> decide

def allowed (calls elapsed : Nat) (correcting : Bool) : Bool :=
  if correcting then calls < 200 && elapsed < 480 else calls < 160 && elapsed < 400

theorem correctionBudget (calls elapsed : Nat) (h : allowed calls elapsed true) :
    calls < 200 ∧ elapsed < 480 := by
  change (decide (calls < 200) && decide (elapsed < 480)) = true at h
  have split : ∀ a b : Bool, (a && b) = true → a = true ∧ b = true := by decide
  have parts := split _ _ h
  exact ⟨of_decide_eq_true parts.1, of_decide_eq_true parts.2⟩

#print axioms lossWithoutEvidence
#print axioms correctionBudget
end PrReadiness

namespace PrReadiness
def encode : Verdict → String
  | .pending => "pending"
  | .success => "success"
  | .failure => "failure"
  | .error => "error"

-- Finite correspondence vectors exercised by the Rust target.
#eval show IO Unit from do
  let bits := [false,true]
  for m in [Merge.mergeable,Merge.conflicting,Merge.unknown,Merge.invalid] do
    for pages in bits do
      for blocked in bits do
        IO.println ("case " ++ encode (decideStatus true m pages blocked))
  for initial in bits do
    for short in bits do
      for equal in bits do
        IO.println s!"case {acceptListing initial short equal}"
  for n in [0,159,160,199,200] do
    for t in [0,399,400,479,480] do
      for c in bits do
        IO.println s!"case {allowed n t c}"
  for observed in [Verdict.success,Verdict.failure,Verdict.error,Verdict.pending] do
    for echo in bits do
      IO.println ("case " ++ encode (afterLost observed echo))
end PrReadiness

namespace PrReadiness
def fits (used ms reserved reread : Nat) : Bool :=
  let normal := 1 + reread
  let total := normal + reserved
  (used + total ≤ 200 && ms + total * 4000 ≤ 480000) &&
    (used + normal ≤ 160 && ms + normal * 4000 ≤ 400000)

theorem protectedAfterAdmission (used ms reserved reread : Nat)
    (h : fits used ms reserved reread) :
    used + (1 + reread + reserved) ≤ 200 ∧
    ms + (1 + reread + reserved) * 4000 ≤ 480000 := by
  have split : ∀ a b : Bool, (a && b) = true → a = true ∧ b = true := by decide
  unfold fits at h
  have h₁ := (split _ _ h).1
  have h₂ := split _ _ h₁
  exact ⟨of_decide_eq_true h₂.1, of_decide_eq_true h₂.2⟩

#print axioms protectedAfterAdmission
#eval show IO Unit from do
  for used in [104,105,106] do
    for ms in [100000,100001] do
      for reserved in [83,84] do
        IO.println s!"case {fits used ms reserved 11}"
end PrReadiness

namespace PrReadiness
def canSend (blocked deferred correcting : Bool) : Bool :=
  !blocked && (correcting || !deferred)

theorem deferredProtectsCorrection (d : Bool) : canSend false d true = true := by
  cases d <;> decide

theorem noRepeatAfterFailedCorrection (d c : Bool) : canSend true d c = false := by
  cases d <;> cases c <;> decide

#print axioms deferredProtectsCorrection
#print axioms noRepeatAfterFailedCorrection
end PrReadiness
