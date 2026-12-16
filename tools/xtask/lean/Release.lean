-- SPDX-License-Identifier: Apache-2.0
import XtaskReleaseDomain.Funs

open Aeneas Aeneas.Std Result
open xtask_release_domain

namespace ReleasePolicy

theorem stale_rejected (e : Evidence) :
    decide false e = ok Decision.Reject := by
  cases e <;> rfl

theorem only_complete_advances (e : Evidence) :
    decide true e = ok Decision.Advance ↔ e = Evidence.Complete := by
  cases e <;> simp [xtask_release_domain.decide]

theorem pending_survives : decide true Evidence.Missing = ok Decision.Tag := by rfl

theorem reserved_never_retags : decide true Evidence.Reserved = ok Decision.Publish := by rfl

theorem exact_evidence (t m r v : Bool) :
    evidence t m r v = ok Evidence.Complete ↔
      t = true ∧ m = true ∧ r = true ∧ v = true := by
  cases t <;> cases m <;> cases r <;> cases v <;> simp [evidence]

theorem only_verified (a b c d e : Bool) :
    completed a b c d e = ok true ↔
      a = true ∧ b = true ∧ c = true ∧ d = true ∧ e = true := by
  cases a <;> cases b <;> cases c <;> cases d <;> cases e <;> simp [completed]

theorem dependency_identity (dev ext localPath selected : Bool) :
    dependency_allowed dev ext localPath selected = ok true ↔
      dev = true ∨ (ext = true ∧ localPath = false) ∨
      (ext = false ∧ localPath = true ∧ selected = true) := by
  cases dev <;> cases ext <;> cases localPath <;> cases selected <;> simp [dependency_allowed]

theorem eligible_exact (path lib pub : Bool) :
    eligible path lib pub = ok true ↔ path = true ∧ lib = true ∧ pub = true := by
  cases path <;> cases lib <;> cases pub <;> simp [eligible]

theorem increasing_stable (s i : Bool) :
    ordered s i = ok true ↔ s = true ∧ i = true := by
  cases s <;> cases i <;> simp [ordered]

#print axioms stale_rejected
#print axioms only_complete_advances
#print axioms pending_survives
#print axioms reserved_never_retags
#print axioms exact_evidence
#print axioms only_verified
#print axioms dependency_identity
#print axioms eligible_exact
#print axioms increasing_stable

end ReleasePolicy
