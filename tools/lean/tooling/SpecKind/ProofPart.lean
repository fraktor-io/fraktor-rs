-- SPDX-License-Identifier: Apache-2.0
import SpecKind.Funs

/-
The proof parts of a 1-step induction (#3212): the verdict of `xtask spec-kind` and
`xtask qnt-spec-lint` on a spec that names a `proof_part_of`, over the extraction of
`tools/xtask/spec-kind-domain`.

The statements translate the numbered list of docs/design/spec-kind.md section 4.4, over every
input and without a hypothesis that leaves one out.

| Theorem | Rule |
|---|---|
| `proof_part_total` | every registration gets a verdict, and none that is a part breaks a rule |
| `proof_part_eligible_iff` | a spec is a part only when rules 1 to 5 all hold |
| `proof_part_broken_iff` | a rejection names the first broken rule in the order of the list |
-/
open Aeneas Aeneas.Std Result

namespace spec_kind_domain

open proof_part.eligibility proof_part.named_parent proof_part.parent_entry proof_part.part_entry
  proof_part.sole_entry proof_part.source_facts proof_part.steps

/-- Rule 1: the one entry for the spec names another existing spec and takes one step. -/
def KeepsRule1 (entry : PartEntry) (facts : SourceFacts) : Prop :=
  ∃ sole, entry = .Sole sole ∧ sole.parent = .Another facts ∧ sole.max_steps = .One ∧
    (sole.full_max_steps = .Absent ∨ sole.full_max_steps = .One)

/-- Rules 2 to 5: the parent is registered and no part itself, both are models, and the part has
its model from the parent alone. -/
def KeepsRules2To5 (facts : SourceFacts) : Prop :=
  facts.parent_entry = .Whole ∧
  (facts.part_header = .Kind .Impl ∧ facts.parent_header = .Kind .Impl) ∧
  facts.imports_parent = true ∧
  facts.declares_own = false ∧ facts.imports_foreign_state = false

/-- The rule of 2 to 5 that a rejection names is broken. -/
def BreaksRules2To5 (facts : SourceFacts) : Eligibility → Prop
  | .ParentEntryNotSole => facts.parent_entry = .NotSole
  | .ParentIsPart => facts.parent_entry = .Part
  | .NotImpl => ¬ (facts.part_header = .Kind .Impl ∧ facts.parent_header = .Kind .Impl)
  | .OwnDeclaration => facts.declares_own = true
  | .ParentNotImported => facts.imports_parent = false
  | .ForeignState => facts.imports_foreign_state = true
  | _ => False

/-- The rule that a rejection names is broken. -/
def Breaks (entry : PartEntry) : Eligibility → Prop
  | .Eligible => False
  | .EntryNotSole => entry = .NotSole
  | .ParentMalformed => ∃ s, entry = .Sole s ∧ s.parent = .Malformed
  | .ParentMissing => ∃ s, entry = .Sole s ∧ s.parent = .Missing
  | .ParentItself => ∃ s, entry = .Sole s ∧ s.parent = .Itself
  | .StepsNotOne => ∃ s, entry = .Sole s ∧ s.max_steps ≠ .One
  | .FullStepsNotOne => ∃ s, entry = .Sole s ∧ s.full_max_steps = .Other
  | verdict => ∃ s f, entry = .Sole s ∧ s.parent = .Another f ∧ BreaksRules2To5 f verdict

/-- The place of a rejection in the order in which the rules are read. -/
def place : Eligibility → Nat
  | .EntryNotSole => 0
  | .ParentMalformed => 1
  | .ParentMissing => 2
  | .ParentItself => 3
  | .StepsNotOne => 4
  | .FullStepsNotOne => 5
  | .ParentEntryNotSole => 6
  | .ParentIsPart => 7
  | .NotImpl => 8
  | .OwnDeclaration => 9
  | .ParentNotImported => 10
  | .ForeignState => 11
  | .Eligible => 12

theorem proof_part_is_impl : proof_part.is_impl (.Kind .Impl) = ok true := by
  simp [proof_part.is_impl]

/-- Only the header of an `impl` spec counts as one. -/
theorem proof_part_is_not_impl (header : declared.Declared) (h : header ≠ .Kind .Impl) :
    proof_part.is_impl header = ok false := by
  cases header with
  | Kind k => cases k <;> simp_all [proof_part.is_impl]
  | _ => simp [proof_part.is_impl]

/-- Each later rejection either has a later place or names a rule that holds. -/
local macro "later" : tactic => `(tactic|
  (intro w hw
   cases w <;> first
     | (simp [place]; done)
     | (simp [BreaksRules2To5] at hw; done)
     | (simp [Breaks, BreaksRules2To5] at hw; done)))

/-- What is read behind a well-formed registration: the verdict, by the first rule that fails. -/
theorem proof_part_sources (f : SourceFacts) :
    ∃ v, proof_part.judge_sources f = ok v ∧ (v = .Eligible ↔ KeepsRules2To5 f) ∧
      (v = .Eligible → ∀ w, ¬ BreaksRules2To5 f w) ∧
      (v ≠ .Eligible → BreaksRules2To5 f v ∧ ∀ w, BreaksRules2To5 f w → place v ≤ place w) := by
  rcases f with ⟨entry, part, parent, own, direct, foreign⟩
  cases entry with
  | NotSole =>
    exact ⟨.ParentEntryNotSole, by simp [proof_part.judge_sources], by simp [KeepsRules2To5],
      by simp, fun _ => ⟨by simp [BreaksRules2To5], by later⟩⟩
  | Part =>
    exact ⟨.ParentIsPart, by simp [proof_part.judge_sources], by simp [KeepsRules2To5],
      by simp, fun _ => ⟨by simp [BreaksRules2To5], by later⟩⟩
  | Whole =>
    by_cases h1 : part = .Kind .Impl
    · by_cases h2 : parent = .Kind .Impl
      · subst h1 h2
        cases own with
        | true =>
          exact ⟨.OwnDeclaration, by simp [proof_part.judge_sources, proof_part_is_impl],
            by simp [KeepsRules2To5], by simp, fun _ => ⟨by simp [BreaksRules2To5], by later⟩⟩
        | false =>
          cases direct with
          | false =>
            exact ⟨.ParentNotImported, by simp [proof_part.judge_sources, proof_part_is_impl],
              by simp [KeepsRules2To5], by simp, fun _ => ⟨by simp [BreaksRules2To5], by later⟩⟩
          | true =>
            cases foreign with
            | true =>
              exact ⟨.ForeignState, by simp [proof_part.judge_sources, proof_part_is_impl],
                by simp [KeepsRules2To5], by simp, fun _ => ⟨by simp [BreaksRules2To5], by later⟩⟩
            | false =>
              exact ⟨.Eligible, by simp [proof_part.judge_sources, proof_part_is_impl],
                by simp [KeepsRules2To5], fun _ w => by cases w <;> simp [BreaksRules2To5],
                by simp⟩
      · subst h1
        exact ⟨.NotImpl,
          by simp [proof_part.judge_sources, proof_part_is_impl, proof_part_is_not_impl _ h2],
          by simp [KeepsRules2To5, h2], by simp,
          fun _ => ⟨by simp [BreaksRules2To5, h2], by later⟩⟩
    · exact ⟨.NotImpl, by simp [proof_part.judge_sources, proof_part_is_not_impl _ h1],
        by simp [KeepsRules2To5, h1], by simp,
        fun _ => ⟨by simp [BreaksRules2To5, h1], by later⟩⟩

/-- Behind a registration that keeps rule 1, only rules 2 to 5 can be broken. -/
theorem proof_part_breaks_sources (f : SourceFacts) (full : Steps) (h : full ≠ .Other)
    (w : Eligibility) : Breaks (.Sole ⟨.Another f, .One, full⟩) w ↔ BreaksRules2To5 f w := by
  cases w <;> simp [Breaks, BreaksRules2To5, h]

/-- Every registration gets one verdict: a part when all rules hold and none is broken, else the
first broken rule. -/
theorem proof_part_total (entry : PartEntry) :
    ∃ v, proof_part.judge_part entry = ok v ∧
      (v = .Eligible ↔ ∃ facts, KeepsRule1 entry facts ∧ KeepsRules2To5 facts) ∧
      (v = .Eligible → ∀ w, ¬ Breaks entry w) ∧
      (v ≠ .Eligible → Breaks entry v ∧ ∀ w, Breaks entry w → place v ≤ place w) := by
  cases entry with
  | NotSole =>
    exact ⟨.EntryNotSole, by simp [proof_part.judge_part], by simp [KeepsRule1], by simp,
      fun _ => ⟨by simp [Breaks], by later⟩⟩
  | Sole s =>
    rcases s with ⟨p, m, n⟩
    cases p with
    | Malformed =>
      exact ⟨.ParentMalformed, by simp [proof_part.judge_part, proof_part.judge_sole_entry],
        by simp [KeepsRule1], by simp, fun _ => ⟨by simp [Breaks], by later⟩⟩
    | Missing =>
      exact ⟨.ParentMissing, by simp [proof_part.judge_part, proof_part.judge_sole_entry],
        by simp [KeepsRule1], by simp, fun _ => ⟨by simp [Breaks], by later⟩⟩
    | Itself =>
      exact ⟨.ParentItself, by simp [proof_part.judge_part, proof_part.judge_sole_entry],
        by simp [KeepsRule1], by simp, fun _ => ⟨by simp [Breaks], by later⟩⟩
    | Another f =>
      have behind (full : Steps) (h : full ≠ .Other)
          (hj : proof_part.judge_part (.Sole ⟨.Another f, .One, full⟩) =
            proof_part.judge_sources f) :
          ∃ v, proof_part.judge_part (.Sole ⟨.Another f, .One, full⟩) = ok v ∧
            (v = .Eligible ↔ ∃ facts, KeepsRule1 (.Sole ⟨.Another f, .One, full⟩) facts ∧
              KeepsRules2To5 facts) ∧
            (v = .Eligible → ∀ w, ¬ Breaks (.Sole ⟨.Another f, .One, full⟩) w) ∧
            (v ≠ .Eligible → Breaks (.Sole ⟨.Another f, .One, full⟩) v ∧
              ∀ w, Breaks (.Sole ⟨.Another f, .One, full⟩) w → place v ≤ place w) := by
        obtain ⟨v, hv, hkeeps, hnone, hfirst⟩ := proof_part_sources f
        have hfull : full = .Absent ∨ full = .One := by cases full <;> simp at h ⊢
        refine ⟨v, hj.trans hv, ?_, ?_, ?_⟩
        · simp [hkeeps, KeepsRule1, hfull]
        · simpa only [proof_part_breaks_sources f full h] using hnone
        · simpa only [proof_part_breaks_sources f full h] using hfirst
      cases m with
      | One =>
        cases n with
        | Other =>
          exact ⟨.FullStepsNotOne,
            by simp [proof_part.judge_part, proof_part.judge_sole_entry],
            by simp [KeepsRule1], by simp, fun _ => ⟨by simp [Breaks], by later⟩⟩
        | Absent =>
          exact behind _ (by simp) (by simp [proof_part.judge_part, proof_part.judge_sole_entry])
        | One =>
          exact behind _ (by simp) (by simp [proof_part.judge_part, proof_part.judge_sole_entry])
      | _ =>
        exact ⟨.StepsNotOne, by simp [proof_part.judge_part, proof_part.judge_sole_entry],
          by simp [KeepsRule1], by simp, fun _ => ⟨by simp [Breaks], by later⟩⟩

/-- A spec is a proof part exactly when all rules hold. -/
theorem proof_part_eligible_iff (entry : PartEntry) :
    proof_part.judge_part entry = ok .Eligible ↔
      ∃ facts, KeepsRule1 entry facts ∧ KeepsRules2To5 facts := by
  obtain ⟨v, hv, hkeeps, _⟩ := proof_part_total entry
  rw [hv, ← hkeeps]
  simp

theorem proof_part_place_injective (a b : Eligibility) (h : place a = place b) : a = b := by
  cases a <;> cases b <;> first | rfl | simp [place] at h

/-- A spec is rejected with `verdict` exactly when it breaks that rule and no earlier one. -/
theorem proof_part_broken_iff (entry : PartEntry) (verdict : Eligibility) :
    (verdict ≠ .Eligible ∧ proof_part.judge_part entry = ok verdict) ↔
      Breaks entry verdict ∧ ∀ other, Breaks entry other → place verdict ≤ place other := by
  obtain ⟨v, hv, _, hnone, hfirst⟩ := proof_part_total entry
  rw [hv]
  constructor
  · rintro ⟨h, hok⟩
    have same : v = verdict := by simpa using hok
    subst same
    exact hfirst h
  · rintro ⟨hb, hlow⟩
    have hne : v ≠ .Eligible := fun h => hnone h _ hb
    obtain ⟨b, low⟩ := hfirst hne
    have h := proof_part_place_injective v verdict (Nat.le_antisymm (low _ hb) (hlow _ b))
    subst h
    exact ⟨hne, rfl⟩

end spec_kind_domain
