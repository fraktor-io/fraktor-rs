-- SPDX-License-Identifier: Apache-2.0
import Cohesion.Funs

open Aeneas Aeneas.Std Result

namespace cohesion_domain

theorem unlocked_overflow (n limit : U32) (h : n > limit) :
    rejects n limit none = ok true := by
  change ok (decide (n > limit)) = ok true
  rw [decide_eq_true h]

theorem mismatch (n limit cap : U32) (h : n ≠ cap) :
    rejects n limit (some cap) = ok true := by
  by_cases bounded : n ≤ limit
  · simp only [rejects, if_pos bounded]
  · have different : (n != cap) = true := by
      rw [bne_iff_ne, ne_eq, UScalar.neq_to_neq_val]
      exact UScalar.neq_to_neq_val.mp h
    simp only [rejects, if_neg bounded, different]

theorem growth (n limit cap : U32) (h : cap < n) :
    rejects n limit (some cap) = ok true := by
  have larger : cap.val < n.val := (UScalar.lt_equiv cap n).mp h
  exact mismatch n limit cap (UScalar.ne_of_val_ne (Nat.ne_of_gt larger))

theorem stale (n limit cap : U32) (h : n ≤ limit) :
    rejects n limit (some cap) = ok true := by
  simp only [rejects, if_pos h]

theorem prefix_overflow (n : U32) (h : n > PREFIX_LIMIT) :
    rejects n PREFIX_LIMIT none = ok true :=
  unlocked_overflow n PREFIX_LIMIT h

theorem exact_lock (n limit : U32) (h : limit < n) :
    rejects n limit (some n) = ok false := by
  have larger : limit.val < n.val := (UScalar.lt_equiv limit n).mp h
  have unbounded : ¬ n ≤ limit := fun bounded =>
    Nat.not_le_of_gt larger ((UScalar.le_equiv n limit).mp bounded)
  simp only [rejects, if_neg unbounded, bne_self_eq_false]

end cohesion_domain
