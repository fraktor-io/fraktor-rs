-- SPDX-License-Identifier: Apache-2.0
import SpecKind.Funs

/-
The `CAUTION` notes of the `interface` specs against `docs/pekko-differences/` (#3014): the two
verdicts of `xtask qnt-spec-lint` over the extraction of `tools/xtask/spec-kind-domain`.

The statements translate the rules of docs/design/spec-kind.md section 9.6, over every input and
without a hypothesis that leaves one out.

| Theorem | Rule |
|---|---|
| `caution_citation_iff` | which citation gets which verdict |
| `caution_orphan_iff` | `caution-orphan`: the cited issue is the one of a lasting difference |
| `caution_link_iff` | which pair of an entry and a spec gets which verdict |
| `caution_link_stands_iff` | `caution-link`, `caution-row`: a pair has its note or its row, never both and never none |
-/
open Aeneas Aeneas.Std Result

namespace spec_kind_domain

open caution.citation_verdict caution.link_verdict caution.standing

/-- `caution-orphan` reports the citation. -/
def IsOrphanFinding (verdict : CitationVerdict) : Prop :=
  verdict = .Orphan ∨ verdict = .NotLasting

/-- The pair passes: with its note, or with the warning of its row. -/
def LinkStands (verdict : LinkVerdict) : Prop :=
  verdict = .Noted ∨ verdict = .Legacy

/-- The day decides only for the issue of a lasting difference. An issue with no entry and one with
temporary entries alone stay apart, whatever the day. -/
theorem caution_citation_iff (standing : Standing) (records_the_day : Bool) :
    (caution.judge_citation standing records_the_day = ok .Recorded ↔
      standing = .Lasting ∧ records_the_day = true) ∧
    (caution.judge_citation standing records_the_day = ok .DayNotRecorded ↔
      standing = .Lasting ∧ records_the_day = false) ∧
    (caution.judge_citation standing records_the_day = ok .NotLasting ↔ standing = .Temporary) ∧
    (caution.judge_citation standing records_the_day = ok .Orphan ↔ standing = .Absent) := by
  cases standing <;> cases records_the_day <;> simp [caution.judge_citation]

/-- Every citation gets a verdict, and it is a finding of `caution-orphan` exactly when no lasting
difference has the issue. -/
theorem caution_orphan_iff (standing : Standing) (records_the_day : Bool) :
    ∃ verdict, caution.judge_citation standing records_the_day = ok verdict ∧
      (IsOrphanFinding verdict ↔ standing ≠ .Lasting) := by
  cases standing <;> cases records_the_day <;> simp [caution.judge_citation, IsOrphanFinding]

/-- The note and the row decide together. -/
theorem caution_link_iff (is_noted is_listed : Bool) :
    (caution.judge_link is_noted is_listed = ok .Noted ↔ is_noted = true ∧ is_listed = false) ∧
    (caution.judge_link is_noted is_listed = ok .Legacy ↔ is_noted = false ∧ is_listed = true) ∧
    (caution.judge_link is_noted is_listed = ok .Missing ↔ is_noted = false ∧ is_listed = false) ∧
    (caution.judge_link is_noted is_listed = ok .StaleRow ↔ is_noted = true ∧ is_listed = true) := by
  cases is_noted <;> cases is_listed <;> simp [caution.judge_link]

/-- Every pair gets a verdict, and it stands exactly when it has one of the note and the row. -/
theorem caution_link_stands_iff (is_noted is_listed : Bool) :
    ∃ verdict, caution.judge_link is_noted is_listed = ok verdict ∧
      (LinkStands verdict ↔ is_noted ≠ is_listed) := by
  cases is_noted <;> cases is_listed <;> simp [caution.judge_link, LinkStands]

end spec_kind_domain
