-- SPDX-License-Identifier: Apache-2.0
import WorkflowsPolicy.Funs

/-! The jobs whose success `check` of `ci.yml` requires itself.

The statements follow `tools/xtask/specs/workflows_policy.qnt`, module
`workflows_policy_check_needs_model`: `check` passes only when each of these jobs ended as `success`,
and it names the first one that did not. They range over every outcome of every job, with no hypothesis
about a combination that GitHub does not report. They do not speak about the text of `ci.yml` or about
how the result of a job is read: the replay and the tests of `xtask` cover both. -/

open Aeneas Aeneas.Std Result
namespace workflows_domain.CheckNeeds

open check_needs short_checks

/-- How a job ended. -/
def ended (needs : CheckNeeds) : CheckNeed → StepOutcome
  | .Shards => needs.shards
  | .Loom => needs.loom
  | .Tests => needs.tests
  | .Lints => needs.lints
  | .LintsBuild => needs.lints_build

/-- The order in which `check` asks for the jobs. -/
def rank : CheckNeed → Nat
  | .Shards => 0
  | .Loom => 1
  | .Tests => 2
  | .Lints => 3
  | .LintsBuild => 4

/-- What the answer of `check` has to mean. -/
def Answer (needs : CheckNeeds) : Option CheckNeed → Prop
  | none => ∀ need, ended needs need = .Success
  | some named => ended needs named ≠ .Success ∧
      ∀ earlier, rank earlier < rank named → ended needs earlier = .Success

private theorem succeeded_eq (outcome : StepOutcome) :
    ∃ good, succeeded outcome = ok good ∧ (good = true ↔ outcome = .Success) := by
  cases outcome <;> simp [succeeded]

/-- Every combination of outcomes gets an answer, and it means what `Answer` says. -/
theorem unmet_need_spec (needs : CheckNeeds) :
    ∃ answer, unmet_need needs = ok answer ∧ Answer needs answer := by
  obtain ⟨shards, shardsEq, shardsGood⟩ := succeeded_eq needs.shards
  obtain ⟨loom, loomEq, loomGood⟩ := succeeded_eq needs.loom
  obtain ⟨tests, testsEq, testsGood⟩ := succeeded_eq needs.tests
  obtain ⟨lints, lintsEq, lintsGood⟩ := succeeded_eq needs.lints
  obtain ⟨build, buildEq, buildGood⟩ := succeeded_eq needs.lints_build
  simp only [unmet_need, shardsEq, loomEq, testsEq, lintsEq, buildEq, bind_ok]
  cases shards <;> cases loom <;> cases tests <;> cases lints <;> cases build <;>
    refine ⟨_, rfl, ?_⟩ <;>
    simp_all only [Answer, ended, ne_eq, Bool.false_eq_true, false_iff, true_iff, not_false_eq_true,
      true_and] <;>
    intro need <;> cases need <;> simp_all [rank]

/-- `check` goes on exactly when every job succeeded. -/
theorem accepted_iff (needs : CheckNeeds) :
    unmet_need needs = ok none ↔ ∀ need, ended needs need = .Success := by
  obtain ⟨answer, computed, meaning⟩ := unmet_need_spec needs
  cases answer with
  | none => exact ⟨fun _ => meaning, fun _ => computed⟩
  | some named =>
    rw [computed]
    exact ⟨fun accepted => by simp at accepted, fun all => absurd (all named) meaning.1⟩

/-- One job that failed, was cancelled or skipped, or is missing is enough to refuse the run, whatever
the other jobs did. -/
theorem one_unmet_rejected (needs : CheckNeeds) (need : CheckNeed)
    (unmet : ended needs need ≠ .Success) : unmet_need needs ≠ ok none :=
  fun accepted => unmet ((accepted_iff needs).mp accepted need)

end workflows_domain.CheckNeeds
