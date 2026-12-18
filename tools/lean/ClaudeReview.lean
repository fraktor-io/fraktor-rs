-- SPDX-License-Identifier: Apache-2.0
import ClaudeReview.Funs

open Aeneas Aeneas.Std Result claude_review_domain

namespace ClaudeReview

/-- Without the API key nothing is reviewed, whatever else the gate observed. -/
theorem no_key_skips (t : Trigger) (a : Association) (p m s i r : Bool) :
    claude_review_domain.decide ⟨t, a, false, p, m, s, i, r⟩ = ok Decision.NoKey := by
  simp [claude_review_domain.decide]

/-- A pull request from another repository is never reviewed, on either trigger. -/
theorem fork_never_reviewed (t : Trigger) (a : Association) (k p m i r : Bool) :
    claude_review_domain.decide ⟨t, a, k, p, m, false, i, r⟩ ≠ ok Decision.Review := by
  cases t <;> cases a <;> cases k <;> cases p <;> cases m <;>
    simp [claude_review_domain.decide, claude_review_domain.writer]

/-- A comment starts a review exactly when a writer mentions `@claude` on a same-repository pull
request while the key is configured. Scope and earlier summaries do not matter. -/
theorem comment_review_iff (a : Association) (k p m s i r : Bool) :
    claude_review_domain.decide ⟨.Comment, a, k, p, m, s, i, r⟩ = ok Decision.Review ↔
      k = true ∧ p = true ∧ m = true ∧ s = true ∧ a ≠ Association.Other := by
  cases a <;> cases k <;> cases p <;> cases m <;> cases s <;>
    simp [claude_review_domain.decide, claude_review_domain.writer]

/-- Someone outside the repository's owners, members and collaborators never starts a review. -/
theorem outsider_never_triggers (k p m s i r : Bool) :
    claude_review_domain.decide ⟨.Comment, .Other, k, p, m, s, i, r⟩ ≠ ok Decision.Review := by
  cases k <;> cases p <;> cases m <;> simp [claude_review_domain.decide, claude_review_domain.writer]

/-- An automatic run reviews exactly a scoped, same-repository head that has no summary yet. -/
theorem automatic_review_iff (t : Trigger) (ht : t = .Opened ∨ t = .ReadyForReview) (a : Association)
    (k p m s i r : Bool) :
    claude_review_domain.decide ⟨t, a, k, p, m, s, i, r⟩ = ok Decision.Review ↔
      k = true ∧ p = true ∧ s = true ∧ i = true ∧ r = false := by
  rcases ht with rfl | rfl <;> cases k <;> cases p <;> cases s <;> cases i <;> cases r <;>
    simp [claude_review_domain.decide]

/-- Promoting a Draft whose head already carries a summary does not review it again. -/
theorem reviewed_head_skipped (t : Trigger) (ht : t = .Opened ∨ t = .ReadyForReview) (a : Association)
    (m : Bool) :
    claude_review_domain.decide ⟨t, a, true, true, m, true, true, true⟩ = ok Decision.Reviewed := by
  rcases ht with rfl | rfl <;> simp [claude_review_domain.decide]

end ClaudeReview
