-- SPDX-License-Identifier: Apache-2.0
import ComplexityPolicy.Funs

open Aeneas Aeneas.Std Result

namespace complexity_domain

theorem within_limit (score limit : Usize) (severity : Severity) (h : score.val ≤ limit.val) :
    classify score limit severity = ok Finding.WithinLimit := by
  have le := (UScalar.le_equiv score limit).mpr h
  simp [classify, le]

theorem warning_over_limit (score limit : Usize) (h : limit.val < score.val) :
    classify score limit Severity.Warn = ok Finding.Warning := by
  have ge : ¬ score ≤ limit := fun le => Nat.not_le.mpr h ((UScalar.le_equiv score limit).mp le)
  simp [classify, ge]

theorem error_over_limit (score limit : Usize) (h : limit.val < score.val) :
    classify score limit Severity.Error = ok Finding.Error := by
  have ge : ¬ score ≤ limit := fun le => Nat.not_le.mpr h ((UScalar.le_equiv score limit).mp le)
  simp [classify, ge]

theorem error_exact (score limit : Usize) (severity : Severity) :
    classify score limit severity = ok Finding.Error ↔ limit.val < score.val ∧ severity = Severity.Error := by
  by_cases h : score.val ≤ limit.val
  · simp [within_limit score limit severity h, Nat.not_lt.mpr h]
  · have over := Nat.not_le.mp h
    cases severity with
    | Warn => simp [warning_over_limit score limit over]
    | Error => simp [error_over_limit score limit over, over]

end complexity_domain
