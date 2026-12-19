-- SPDX-License-Identifier: Apache-2.0
import WasmReports.Funs

open Aeneas Aeneas.Std Result
namespace wasm_reports_domain

/-- A report that passed every check and left nothing behind. -/
def Report.passed (r : Report) : Prop :=
  r.complete = true ∧ r.ok = true ∧ r.timers_closed = true ∧ r.pumps_drained = true

/-- CI accepts the two reports exactly when both passed and left nothing behind, and they name
the same artifact and count the same pongs and ticks. -/
theorem agree_iff (p : Pair) :
    verdict p = ok Verdict.Agree ↔
      p.node.passed ∧ p.browser.passed ∧ p.same_artifact = true ∧ p.same_counts = true := by
  obtain ⟨⟨nc, no, nt, np⟩, ⟨bc, bo, bt, bp⟩, sa, sc⟩ := p
  cases nc <;> cases no <;> cases nt <;> cases np <;> cases bc <;> cases bo <;> cases bt <;> cases bp <;>
    cases sa <;> cases sc <;> simp [verdict, Report.passed]

/-- A report with `ok: false` is never accepted, whatever the other facts say. -/
theorem node_not_ok_never_agrees (p : Pair) (h : p.node.ok = false) : verdict p ≠ ok Verdict.Agree := by
  obtain ⟨⟨nc, no, nt, np⟩, ⟨bc, bo, bt, bp⟩, sa, sc⟩ := p
  simp only at h
  subst h
  cases nc <;> cases nt <;> cases np <;> cases bc <;> cases bo <;> cases bt <;> cases bp <;> cases sa <;>
    cases sc <;> simp [verdict]

theorem browser_not_ok_never_agrees (p : Pair) (h : p.browser.ok = false) :
    verdict p ≠ ok Verdict.Agree := by
  obtain ⟨⟨nc, no, nt, np⟩, ⟨bc, bo, bt, bp⟩, sa, sc⟩ := p
  simp only at h
  subst h
  cases nc <;> cases no <;> cases nt <;> cases np <;> cases bc <;> cases bt <;> cases bp <;> cases sa <;>
    cases sc <;> simp [verdict]

/-- Two reports naming different artifacts are never accepted. -/
theorem other_artifact_never_agrees (p : Pair) (h : p.same_artifact = false) :
    verdict p ≠ ok Verdict.Agree := by
  obtain ⟨⟨nc, no, nt, np⟩, ⟨bc, bo, bt, bp⟩, sa, sc⟩ := p
  simp only at h
  subst h
  cases nc <;> cases no <;> cases nt <;> cases np <;> cases bc <;> cases bo <;> cases bt <;> cases bp <;>
    cases sc <;> simp [verdict]

/-- An incomplete report is named as such before any other fact is read. -/
theorem incomplete_first (p : Pair) (h : p.node.complete = false ∨ p.browser.complete = false) :
    verdict p = ok Verdict.Incomplete := by
  obtain ⟨⟨nc, no, nt, np⟩, ⟨bc, bo, bt, bp⟩, sa, sc⟩ := p
  simp only at h
  cases nc <;> cases bc <;> simp_all [verdict]

/-- The verdict never fails. -/
theorem total (p : Pair) : ∃ v, verdict p = ok v := by
  obtain ⟨⟨nc, no, nt, np⟩, ⟨bc, bo, bt, bp⟩, sa, sc⟩ := p
  cases nc <;> cases no <;> cases nt <;> cases np <;> cases bc <;> cases bo <;> cases bt <;> cases bp <;>
    cases sa <;> cases sc <;> exact ⟨_, rfl⟩

end wasm_reports_domain
