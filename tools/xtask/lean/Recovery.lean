-- SPDX-License-Identifier: Apache-2.0
import XtaskReleaseDomain.Funs

open Aeneas Aeneas.Std Result
open xtask_release_domain

namespace RecoveryPolicy

theorem reservation_with_digest_rejected (prior bound : Bool) :
    receipt_valid prior false true bound = ok false := by
  cases prior <;> cases bound <;> rfl

theorem completion_exact (prior digest bound : Bool) :
    receipt_valid prior true digest bound = ok true ↔
    prior = true ∧ digest = true ∧ bound = true := by
  cases prior <;> cases digest <;> cases bound <;> simp [receipt_valid]

theorem registry_exact (origin checksum available : Bool) :
    confirmed origin checksum available = ok true ↔
    origin = true ∧ checksum = true ∧ available = true := by
  cases origin <;> cases checksum <;> cases available <;> simp [confirmed]

theorem approval_exact (authored admin independent bound : Bool) :
    recoverable authored admin independent bound = ok true ↔
    authored = true ∧ admin = true ∧ independent = true ∧ bound = true := by
  cases authored <;> cases admin <;> cases independent <;> cases bound <;> simp [recoverable]

theorem grant_half_open (issued now expires : Std.U64) :
    fresh issued now expires = ok true ↔ issued ≤ now ∧ now < expires := by
  by_cases start : issued ≤ now <;> by_cases finish : now < expires <;>
    simp [fresh, start, finish]

theorem missing_receipt (i n : Std.U64) (started : Bool) :
    unsent i n false started = ok none := by rfl

private theorem one_more : (1#u64 + 1#u64 : Result Std.U64) = ok 2#u64 := by
  rfl

theorem last_package :
    unsent 1#u64 2#u64 true false = ok (some 1#u64) ∧
    unsent 1#u64 2#u64 true true = ok none := by
  have step1 : ¬(1#u64 ≥ 2#u64) := by scalar_tac
  simp [unsent, one_more, bind_ok, step1]

theorem lost_response :
    unsent 1#u64 3#u64 true true = ok (some 2#u64) := by
  have step1 : ¬(1#u64 ≥ 3#u64) := by scalar_tac
  simp [unsent, one_more, bind_ok, step1]

theorem external_never_advances (inherits : Bool) :
    advances false inherits = ok false := by rfl

#print axioms reservation_with_digest_rejected
#print axioms completion_exact
#print axioms registry_exact
#print axioms approval_exact
#print axioms grant_half_open
#print axioms missing_receipt
#print axioms last_package
#print axioms lost_response
#print axioms external_never_advances

theorem intent_matches_exact (count nameMatches version digest : Bool) :
    intent_matches count nameMatches version digest = ok true ↔
      count = true ∧ nameMatches = true ∧ version = true ∧ digest = true := by
  cases count <;> cases nameMatches <;> cases version <;> cases digest <;> simp [intent_matches]

#print axioms intent_matches_exact

end RecoveryPolicy
