-- SPDX-License-Identifier: Apache-2.0
import WasmReports.Funs

open Aeneas Aeneas.Std Result
namespace wasm_reports_domain

/-- A report that passed every check and left nothing behind. -/
def Report.passed (r : Report) : Prop :=
  r.complete = true ∧ r.ok = true ∧ r.timers_closed = true ∧ r.pumps_drained = true

/-- With both reports, CI accepts them exactly when both passed and left nothing behind, and they
name the same artifact and count the same pongs and ticks. -/
theorem both_agree_iff (p : Pair) :
    both p = ok Verdict.Agree ↔
      p.node.passed ∧ p.browser.passed ∧ p.same_artifact = true ∧ p.same_counts = true := by
  obtain ⟨⟨nc, no, nt, np⟩, br, ⟨bc, bo, bt, bp⟩, sa, sc⟩ := p
  cases nc <;> cases no <;> cases nt <;> cases np <;> cases bc <;> cases bo <;> cases bt <;> cases bp <;>
    cases sa <;> cases sc <;> simp [both, Report.passed]

/-- With both reports, the verdict is never that Chrome did not run. -/
theorem both_never_not_run (p : Pair) : both p ≠ ok Verdict.BrowserNotRun := by
  obtain ⟨⟨nc, no, nt, np⟩, br, ⟨bc, bo, bt, bp⟩, sa, sc⟩ := p
  cases nc <;> cases no <;> cases nt <;> cases np <;> cases bc <;> cases bo <;> cases bt <;> cases bp <;>
    cases sa <;> cases sc <;> simp [both]

/-- The Node report alone never agrees. -/
theorem alone_never_agrees (r : Report) : alone r ≠ ok Verdict.Agree := by
  obtain ⟨c, o, t, d⟩ := r
  cases c <;> cases o <;> cases t <;> cases d <;> simp [alone]

/-- The Node report alone says that Chrome did not run exactly when Node passed. -/
theorem alone_not_run_iff (r : Report) : alone r = ok Verdict.BrowserNotRun ↔ r.passed := by
  obtain ⟨c, o, t, d⟩ := r
  cases c <;> cases o <;> cases t <;> cases d <;> simp [alone, Report.passed]

/-- CI accepts the run exactly when Chrome ran, both reports passed and left nothing behind, and
they name the same artifact and count the same pongs and ticks. -/
theorem agree_iff (p : Pair) :
    verdict p = ok Verdict.Agree ↔
      p.browser_run = true ∧ p.node.passed ∧ p.browser.passed ∧ p.same_artifact = true ∧
        p.same_counts = true := by
  cases h : p.browser_run
  · simp [verdict, h, alone_never_agrees]
  · simp [verdict, h, both_agree_iff]

/-- A run without Chrome never passes. -/
theorem no_chrome_never_agrees (p : Pair) (h : p.browser_run = false) : verdict p ≠ ok Verdict.Agree := by
  simp [verdict, h, alone_never_agrees]

/-- The verdict says that Chrome did not run exactly when it did not and Node passed. -/
theorem not_run_iff (p : Pair) :
    verdict p = ok Verdict.BrowserNotRun ↔ p.browser_run = false ∧ p.node.passed := by
  cases h : p.browser_run
  · simp [verdict, h, alone_not_run_iff]
  · simp [verdict, h, both_never_not_run]

/-- A report with `ok: false` is never accepted, whatever the other facts say. -/
theorem node_not_ok_never_agrees (p : Pair) (h : p.node.ok = false) : verdict p ≠ ok Verdict.Agree := by
  rw [Ne, agree_iff]
  simp [Report.passed, h]

theorem browser_not_ok_never_agrees (p : Pair) (h : p.browser.ok = false) :
    verdict p ≠ ok Verdict.Agree := by
  rw [Ne, agree_iff]
  simp [Report.passed, h]

/-- Two reports naming different artifacts are never accepted. -/
theorem other_artifact_never_agrees (p : Pair) (h : p.same_artifact = false) :
    verdict p ≠ ok Verdict.Agree := by
  rw [Ne, agree_iff]
  simp [h]

/-- An incomplete Node report is named as such before any other fact is read. -/
theorem node_incomplete_first (p : Pair) (h : p.node.complete = false) :
    verdict p = ok Verdict.Incomplete := by
  obtain ⟨⟨nc, no, nt, np⟩, br, ⟨bc, bo, bt, bp⟩, sa, sc⟩ := p
  simp only at h
  subst h
  cases br <;> simp [verdict, both, alone]

/-- The verdict never fails. -/
theorem total (p : Pair) : ∃ v, verdict p = ok v := by
  obtain ⟨⟨nc, no, nt, np⟩, br, ⟨bc, bo, bt, bp⟩, sa, sc⟩ := p
  cases br <;> cases nc <;> cases no <;> cases nt <;> cases np <;> cases bc <;> cases bo <;> cases bt <;>
    cases bp <;> cases sa <;> cases sc <;> exact ⟨_, rfl⟩

end wasm_reports_domain
