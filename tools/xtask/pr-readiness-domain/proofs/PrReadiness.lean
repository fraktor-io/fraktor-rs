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
-- One attempt may take `slot` ms: a write 4 s, a read its wait, a 12 s timeout and 1 s overhead.
-- Each reread call and each reserved correction counts one 4 s write slot.
def fits (used ms slot reserved reread : Nat) : Bool :=
  let normal := 1 + reread
  let total := normal + reserved
  (used + total ≤ 200 && ms + slot + (reread + reserved) * 4000 ≤ 480000) &&
    (used + normal ≤ 160 && ms + slot + reread * 4000 ≤ 400000)

theorem protectedAfterAdmission (used ms slot reserved reread : Nat)
    (h : fits used ms slot reserved reread) :
    used + (1 + reread + reserved) ≤ 200 ∧
    ms + slot + (reread + reserved) * 4000 ≤ 480000 := by
  have split : ∀ a b : Bool, (a && b) = true → a = true ∧ b = true := by decide
  unfold fits at h
  have h₁ := (split _ _ h).1
  have h₂ := split _ _ h₁
  exact ⟨of_decide_eq_true h₂.1, of_decide_eq_true h₂.2⟩

-- An admitted attempt, retry or not, ends by the 480 s deadline inside the 600 s job timeout.
theorem attemptEndsBeforeDeadline (used ms slot reserved reread : Nat)
    (h : fits used ms slot reserved reread) : ms + slot ≤ 480000 :=
  Nat.le_trans (Nat.le_add_right _ _) (protectedAfterAdmission used ms slot reserved reread h).2

-- Admission only gets harder as time passes or as an attempt grows: what is refused now stays
-- refused for a later or slower attempt.
theorem budgetMonotone (used ms ms' slot slot' reserved reread : Nat)
    (early : ms ≤ ms') (short : slot ≤ slot') (h : fits used ms' slot' reserved reread) :
    fits used ms slot reserved reread := by
  unfold fits at *
  simp only [Bool.and_eq_true, decide_eq_true_eq] at *
  have step : ∀ k bound, ms' + slot' + k ≤ bound → ms + slot + k ≤ bound :=
    fun k bound hk => Nat.le_trans (Nat.add_le_add_right (Nat.add_le_add early short) k) hk
  exact ⟨⟨h.1.1, step _ _ h.1.2⟩, h.2.1, step _ _ h.2.2⟩

#print axioms protectedAfterAdmission
#print axioms attemptEndsBeforeDeadline
#print axioms budgetMonotone
#eval show IO Unit from do
  for used in [104,105,106] do
    for ms in [100000,100001] do
      for reserved in [83,84] do
        IO.println s!"case {fits used ms 4000 reserved 11}"
  for slot in [4000,13000,15000] do
    for ms in [383000,385000,386000,388000] do
      for reserved in [0,21] do
        IO.println s!"case {fits 0 ms slot reserved 0}"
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

namespace PrReadiness
-- Mirrors retry.rs. Only a read the client stopped waiting for is repeated.
inductive Call where
  | read | write

inductive Failure where
  | timedOut | transient | fatal

inductive Attempt where
  | first | second | third

def retry : Call → Failure → Attempt → Option (Attempt × Nat)
  | .read, .timedOut, .first => some (.second, 1000)
  | .read, .timedOut, .second => some (.third, 2000)
  | _, _, _ => none

theorem fatalNeverRetried (c : Call) (a : Attempt) : retry c .fatal a = none := by
  cases c <;> cases a <;> rfl

theorem writeNeverRetried (f : Failure) (a : Attempt) : retry .write f a = none := by
  cases f <;> cases a <;> rfl

-- Attempts and total wait of one call whose every attempt fails with `f`, given `fuel` retries.
def exhaust : Nat → Call → Failure → Attempt → Nat × Nat
  | 0, _, _, _ => (1, 0)
  | fuel + 1, c, f, a =>
    match retry c f a with
    | none => (1, 0)
    | some (next, wait) =>
      let rest := exhaust fuel c f next
      (rest.1 + 1, rest.2 + wait)

-- However much fuel is offered, a call ends after at most three attempts and three seconds of
-- waiting.
theorem boundedRetry (fuel : Nat) (c : Call) (f : Failure) :
    (exhaust fuel c f .first).1 ≤ 3 ∧ (exhaust fuel c f .first).2 ≤ 3000 := by
  rcases fuel with _ | _ | _ | fuel <;> cases c <;> cases f <;> simp [exhaust, retry]

inductive Delivery where
  | idle | settled | inFlight | overtakable | blocked

-- Mirrors delivery.rs.
def posted : Delivery → Bool → Bool → Delivery
  | .blocked, _, _ => .blocked
  | .inFlight, true, _ => .overtakable
  | .overtakable, true, _ => .overtakable
  | _, true, _ => .settled
  | _, false, true => .blocked
  | _, false, false => .inFlight

def mustRepair : Delivery → Bool
  | .inFlight | .overtakable | .blocked => true
  | _ => false

-- A write that timed out is not repeated. It stays in flight, and a correction sent after it
-- leaves the run in a state the next run must repair.
theorem timedOutWriteSafe (a : Attempt) :
    retry .write .timedOut a = none ∧
      posted .idle false false = .inFlight ∧
      mustRepair (posted .idle false false) = true ∧
      mustRepair (posted (posted .idle false false) true true) = true := by
  cases a <;> exact ⟨rfl, rfl, rfl, rfl⟩

#print axioms fatalNeverRetried
#print axioms writeNeverRetried
#print axioms boundedRetry
#print axioms timedOutWriteSafe

def encodeAttempt : Attempt → String
  | .first => "First"
  | .second => "Second"
  | .third => "Third"

#eval show IO Unit from do
  for c in [Call.read, Call.write] do
    for f in [Failure.timedOut, Failure.transient, Failure.fatal] do
      for a in [Attempt.first, Attempt.second, Attempt.third] do
        match retry c f a with
        | none => IO.println "case none"
        | some (next, wait) => IO.println s!"case {encodeAttempt next} {wait}"
end PrReadiness
